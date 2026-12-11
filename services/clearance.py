"""
Clearance mirror sync.

The main inventory sync (perform_inventory_sync in app.py) shows only normal
stock — it excludes the Clearance + Damaged locations. This module runs as a
second pass and does the mirror of that: it takes the stock sitting in the
Clearance + Damaged locations and pushes it onto a *separate* Shopify product
per SKU ('{base_sku}{suffix}', e.g. 'ABC123-CLR') so that clearance stock can:

  - carry its own discounted price, steeper the closer it is to expiry (see
    the tiered discount below),
  - live only in the Clearance collection (not the main catalogue),
  - surface an expiry date pulled from the Odoo lot(s).

Because the two location sets are disjoint (main sync excludes exactly what this
pass includes), a product with stock in both Pick/Bulk and Clearance shows the
full quantity on its normal listing and the clearance quantity on its mirror —
no double counting.

Orders for a '-CLR' SKU route back to the correct Odoo product for free:
services/orders.py already strips a trailing '-<suffix>' to re-resolve the base
product, and sends the exact (discounted) line price to Odoo with
manual_price=True. No order-side code is needed here.

Mirrors are tracked in the ClearanceMirror table so stale ones (clearance stock
gone to 0) can be zeroed out and set to draft.

A lot must clear TWO filters to be sold as clearance:

  1. Date required: the lot must carry a best-before date. Stock with no date
     is never mirrored into Clearance — the date is what qualifies stock for
     the collection, and a dated "Clearance" badge is the whole point of the
     mirror. Dateless stock stays on the normal listing, untouched.
  2. Food-safety cutoff: any lot within `clearance_expiry_cutoff_days`
     (default 15) of its best-before date, or already past it, is excluded
     from the sellable quantity entirely — it never reaches the mirror's stock
     count or the displayed expiry date, regardless of how much sits in Odoo.

Both filters are applied per LOT, not per product, so a mixed batch sells only
the lots that qualify. Because filter 1 runs first, every live mirror is
guaranteed to carry an expiry date.

If either filter drops a product's sellable clearance quantity to 0, it is
treated exactly like normal stock running out: the mirror is zeroed/drafted
and, if the base product had been hidden because only clearance stock
remained, the base product is restored to active (showing its normal stock)
via the existing zero-out/reactivate lifecycle — no separate code path needed.

Tiered discount: the mirror's price is NOT a single flat percentage — it
steepens the closer the product's SOONEST sellable lot is to its best-before
date (the same date shown on the "Best before" badge, so date and discount
always agree):

  <= 30 days left  -> clearance_discount_pct_30 (default 50%)
  <= 60 days left  -> clearance_discount_pct_60 (default 40%)
  <= 90 days left  -> clearance_discount_pct_90 (default 30%, also the floor
                       for anything further out than 90 days, though that
                       isn't expected in practice)

A mixed batch (lots at different distances from expiry) prices the WHOLE
mirror off the most urgent qualifying lot rather than under-discounting the
near-expiry portion — the same one-price-per-mirror trade-off already
accepted for the expiry badge itself.

Manual price override: a per-SKU price set via the dashboard (ClearanceMirror.
manual_price, see set_manual_price) skips the tiered calculation entirely for
that SKU on every sync until cleared — for cases where a specific product
needs hand-set pricing instead of the automatic tiers.
"""

import math
import shopify
from datetime import datetime

from models import db, ProductMap, ClearanceMirror
from services import clearance_manual as manual
from utils import (
    get_odoo_connection, log_event, setup_shopify_session,
    get_config, set_config, get_shop_company_id,
)


def _truthy(val):
    """AppSetting values come back as parsed JSON (True/False) or raw strings."""
    if isinstance(val, bool):
        return val
    if val is None:
        return False
    return str(val).strip().lower() in ('true', '1', 'yes', 'on')


def _int_list(val):
    out = []
    for v in (val or []):
        try:
            out.append(int(v))
        except (TypeError, ValueError):
            continue
    return out


def _read_lot_expiry(odoo, lot_ids, shop_url=None):
    """
    Return {lot_id: 'YYYY-MM-DD'} for lots that carry a best-before/expiry date.

    Odoo's product_expiry module stores several dates on the lot; the merchant's
    "Best before" is usually `use_date`, not `expiration_date`, so read all of
    them and take the first populated one (use_date preferred). Model was
    renamed stock.production.lot -> stock.lot. Degrades gracefully and logs a
    sample so we can see which field is actually populated.
    """
    out = {}
    if not lot_ids:
        return out
    pref = ['use_date', 'expiration_date', 'removal_date', 'life_date', 'alert_date']
    for model in ('stock.lot', 'stock.production.lot'):
        recs = None
        # Try progressively safer field sets — a field that doesn't exist makes
        # the whole read fail, so fall back, and finally read all fields.
        for fset in (['use_date', 'expiration_date', 'removal_date'],
                     ['expiration_date'], None):
            try:
                kw = {'fields': fset} if fset else {}
                recs = odoo.models.execute_kw(
                    odoo.db, odoo.uid, odoo.password, model, 'read', [lot_ids], kw)
                break
            except Exception:
                recs = None
                continue
        if recs is None:
            continue  # model not present — try the other name
        if recs and shop_url:
            try:
                s = {f: recs[0].get(f) for f in pref if f in recs[0]}
                log_event('Clearance', 'Info',
                          f"Expiry debug (model {model}, lot {recs[0].get('name')}): {s}",
                          shop_url=shop_url)
            except Exception:
                pass
        for r in recs:
            for f in pref:
                v = r.get(f)
                if v:
                    out[r['id']] = str(v)[:10]
                    break
        return out
    return out


def _split_lots_by_expiry(rows, lot_expiry, today, cutoff_days):
    """
    Decide how much of one product's clearance stock is actually sellable.

    Pure function (no Odoo/Shopify/db) so the rules can be tested directly.

    `rows` is [(lot_id_or_None, qty), ...] for a single product.

    A lot must clear both filters to be sold as clearance:
      1. It must carry a parseable best-before date. No lot, no populated date
         field, or an unparseable one → held out of Clearance entirely; that
         stock stays on the normal listing.
      2. Its date must be more than `cutoff_days` away (food-safety).

    Returns (sellable_qty, earliest_sellable_expiry_or_None,
             excluded_qty, undated_qty). Because filter 1 runs first, the
    expiry is never None whenever sellable_qty > 0.
    """
    sellable_qty = 0.0
    sellable_expiries = []
    excluded_qty = 0.0
    undated_qty = 0.0

    for lot_id, qty in rows:
        exp_str = lot_expiry.get(lot_id) if lot_id else None
        exp_date = None
        if exp_str:
            try:
                exp_date = datetime.strptime(str(exp_str)[:10], '%Y-%m-%d').date()
            except (ValueError, TypeError):
                exp_date = None
        # Filter 1 — dateless stock is not clearance material.
        if exp_date is None:
            undated_qty += qty
            continue
        # Filter 2 — food-safety cutoff.
        if (exp_date - today).days <= cutoff_days:
            excluded_qty += qty
            continue
        sellable_qty += qty
        sellable_expiries.append(str(exp_str)[:10])

    expiry = min(sellable_expiries) if sellable_expiries else None
    return sellable_qty, expiry, excluded_qty, undated_qty


def _discount_pct_for_days(days_left, pct_30, pct_60, pct_90):
    """
    Steeper discount the closer a product's SOONEST sellable lot is to its
    best-before date. Pure function — no Odoo/Shopify/db.

    `days_left` is always > the food-safety cutoff by the time pricing runs
    (anything within the cutoff was already excluded from `in_stock_pids`
    upstream), so this only ever prices genuinely sellable stock.

    Bands mirror the cutoff's own boundary style (<=, same edge each side):
      <= 30 days  -> pct_30 (steepest)
      <= 60 days  -> pct_60
      <= 90 days  -> pct_90
      >  90 days  -> pct_90 (floor — clearance stock isn't expected to sit
                     this far out, but still gets at least the base discount)
    """
    if days_left <= 30:
        return pct_30
    if days_left <= 60:
        return pct_60
    return pct_90


def _resolve_shopify_location_id(shop_url):
    """Same target location the main inventory sync pushes to."""
    saved = get_config('shopify_target_location_id', None, shop_url=shop_url)
    if saved:
        try:
            return int(saved)
        except (TypeError, ValueError):
            pass
    try:
        active = [l for l in shopify.Location.find() if l.active]
        if active:
            return active[0].id
    except Exception:
        pass
    return None


def _set_inventory(location_id, inventory_item_id, qty):
    """Set available qty, connecting the item to the location first if needed
    (a freshly-created mirror variant isn't stocked at the location yet)."""
    try:
        shopify.InventoryLevel.set(location_id=location_id,
                                   inventory_item_id=inventory_item_id,
                                   available=int(qty))
        return
    except Exception:
        pass
    try:
        shopify.InventoryLevel.connect(location_id, inventory_item_id)
    except Exception:
        pass
    shopify.InventoryLevel.set(location_id=location_id,
                               inventory_item_id=inventory_item_id,
                               available=int(qty))


def _find_product_id_by_sku(sku):
    """Locate an existing Shopify product by a variant SKU (avoids duplicate
    mirror creation if a row was lost). Returns legacy product id or None."""
    try:
        client = shopify.GraphQL()
        import json as _json
        res = _json.loads(client.execute(
            '{ productVariants(first: 1, query: "sku:\'%s\'") '
            '{ edges { node { sku product { legacyResourceId } } } } }'
            % sku.replace("'", "\\'")))
        for edge in res.get('data', {}).get('productVariants', {}).get('edges', []):
            node = edge.get('node', {})
            if (node.get('sku') or '').strip() == sku:
                return int(node['product']['legacyResourceId'])
    except Exception:
        pass
    return None


def _get_base_shopify_product(base_sku):
    """Fetch the base Shopify product for a SKU. Uses the GraphQL exact-SKU
    lookup (shopify.Variant.find(params={'sku': ...}) is unreliable — it does
    not filter server-side and can return the wrong product, which caused the
    draft to target the wrong product)."""
    pid = _find_product_id_by_sku(base_sku)
    if pid:
        try:
            return shopify.Product.find(pid)
        except Exception:
            return None
    return None


def _draft_base_product(shop_url, base_sku, row):
    """
    Draft the normal product because its only remaining stock is clearance
    stock (sold via the mirror). Records base_drafted=True ONLY when we
    actually transition it active->draft — so a product the merchant drafted
    for some other reason is never claimed (and never auto-reactivated) by us.
    Does not commit; the caller does.
    """
    # Always resolve the base fresh by SKU (do NOT trust a cached
    # base_shopify_product_id — an earlier bug cached the wrong product id).
    prod = _get_base_shopify_product(base_sku)
    if prod is None:
        return
    row.base_shopify_product_id = str(prod.id)
    if getattr(prod, 'status', None) == 'active':
        prod.status = 'draft'
        try:
            prod.save()
            row.base_drafted = True
            log_event('Clearance', 'Info',
                      f"Drafted normal product {base_sku} — only clearance stock remains",
                      shop_url=shop_url)
        except Exception as e:
            log_event('Clearance', 'Warning', f"Could not draft {base_sku}: {e}", shop_url=shop_url)


def _reactivate_base_if_ours(shop_url, row):
    """Re-activate the normal product, but only if WE drafted it. Does not
    commit; the caller does.

    Two things this has to get right, both learned the hard way:

    1. Setting a product to 'draft' in Shopify REMOVES its Online Store
       publication, and setting status back to 'active' does NOT restore it.
       Re-activating alone therefore left products reading ACTIVE in the admin
       while being completely absent from the storefront. Re-publish
       explicitly.
    2. base_drafted must only be cleared once the product is confirmed active
       AND published. Clearing it after a failed lookup made the connector
       forget it had ever drafted the product, so nothing would ever restore
       it and the product stayed hidden permanently.
    """
    if not row.base_drafted:
        return
    if manual.is_held(shop_url, row.base_sku):
        return
    # Resolve fresh by SKU (ignore any stale/wrong cached id).
    prod = _get_base_shopify_product(row.base_sku)
    if prod is None:
        # Do NOT clear base_drafted here — it is the only record that this
        # product still needs restoring. Leave it set and retry next run.
        log_event('Clearance', 'Warning',
                  f"Could not resolve {row.base_sku} in Shopify to re-activate — "
                  f"leaving it flagged for retry.", shop_url=shop_url)
        return

    changed = False
    if getattr(prod, 'status', None) != 'active':
        prod.status = 'active'
        changed = True
    # Restore the Online Store publication that drafting removed.
    if not getattr(prod, 'published_at', None) or getattr(prod, 'published_scope', None) != 'global':
        prod.published_at = datetime.utcnow().isoformat()
        prod.published_scope = 'global'
        changed = True

    if changed:
        try:
            prod.save()
            log_event('Clearance', 'Info',
                      f"Re-activated and re-published normal product {row.base_sku} — "
                      f"stock available again", shop_url=shop_url)
        except Exception as e:
            log_event('Clearance', 'Warning',
                      f"Could not re-activate {row.base_sku}: {e}", shop_url=shop_url)
            return
    row.base_drafted = False


def _write_clearance_metafields(product_id, expiry):
    """Write the theme-facing signals on the mirror product:
      - clearance.is_clearance (boolean) — always true; the theme keys the
        'Clearance' badge off this (product tag 'Clearance' is set too).
      - clearance.expiry_date (date)     — earliest lot expiry, or cleared.
    """
    owner = f"gid://shopify/Product/{product_id}"
    client = shopify.GraphQL()

    metafields = [{
        'ownerId': owner,
        'namespace': 'clearance',
        'key': 'is_clearance',
        'value': 'true',
        'type': 'boolean',
    }]
    if expiry:
        metafields.append({
            'ownerId': owner,
            'namespace': 'clearance',
            'key': 'expiry_date',
            'value': expiry,
            'type': 'date',
        })

    client.execute("""
        mutation($metafields: [MetafieldsSetInput!]!) {
          metafieldsSet(metafields: $metafields) {
            userErrors { field message }
          }
        }""", {'metafields': metafields})

    # No expiry → clear any stale value so the theme never shows an old date.
    if not expiry:
        try:
            client.execute("""
                mutation($metafields: [MetafieldIdentifierInput!]!) {
                  metafieldsDelete(metafields: $metafields) {
                    userErrors { field message }
                  }
                }""", {'metafields': [{
                'ownerId': owner,
                'namespace': 'clearance',
                'key': 'expiry_date',
            }]})
        except Exception:
            pass


def _add_to_collection(product_id, collection_id):
    """Add the mirror to the manual Clearance collection. Idempotent-ish:
    Shopify errors if it's already a member, which we swallow."""
    if not collection_id:
        return
    try:
        shopify.Collect.create({'product_id': int(product_id),
                                'collection_id': int(collection_id)})
    except Exception:
        pass


def list_manual_price_overrides(shop_url):
    """Dashboard 'Active Manual Overrides' list — every SKU currently pinned
    to a hand-set clearance price. Without this, setting overrides on many
    SKUs one at a time is easy to lose track of, since the SKU/price boxes
    clear after each Apply — this is the record of what's actually pinned."""
    rows = ClearanceMirror.query.filter(
        ClearanceMirror.shop_url == shop_url,
        ClearanceMirror.manual_price.isnot(None),
    ).order_by(ClearanceMirror.base_sku).all()
    return [{'base_sku': r.base_sku, 'clr_sku': r.clr_sku,
             'manual_price': float(r.manual_price), 'is_active': r.is_active}
            for r in rows]


def set_manual_price(shop_url, base_sku, price):
    """
    Dashboard "Manual Price Override" action. Sets (or clears, price=None) a
    per-SKU price that permanently overrides the tiered discount calculation
    for that clearance mirror — every future sync respects it via the check
    in _upsert_mirror, until it's cleared again. Applies immediately here too
    (reactivates the mirror + pushes the price to Shopify right now),
    independent of whether clearance_enabled is on — this is for the "just
    this one SKU, right now" case, e.g. while the rest of clearance is paused.

    Only re-prices/reactivates an EXISTING mirror — it does not create one
    from scratch, since that needs Odoo stock/qty context this function
    doesn't have. A SKU that has never been through a clearance sync has no
    mirror product yet to price.

    Returns (ok: bool, message: str) for the dashboard to show directly.
    """
    row = ClearanceMirror.query.filter_by(shop_url=shop_url, base_sku=base_sku).first()
    if not row:
        return False, (f"No clearance mirror found for SKU '{base_sku}' — it has never "
                       f"been through a clearance sync, so there's no mirror product to price yet.")

    row.manual_price = price
    db.session.commit()

    if price is None:
        log_event('Clearance', 'Info', f"Manual price override cleared for {base_sku}.", shop_url=shop_url)
        return True, f"Manual override cleared for {base_sku} — it'll use the tiered discount on its next sync."

    if not setup_shopify_session(shop_url):
        return True, f"Override saved for {base_sku}, but couldn't reach Shopify to apply it right now — it'll apply on the next sync."

    sp = None
    if row.shopify_product_id:
        try:
            sp = shopify.Product.find(int(row.shopify_product_id))
        except Exception:
            sp = None
    if sp is None:
        existing_id = _find_product_id_by_sku(row.clr_sku)
        if existing_id:
            try:
                sp = shopify.Product.find(existing_id)
            except Exception:
                sp = None
    if sp is None:
        return True, f"Override saved for {base_sku}, but its Shopify mirror couldn't be found to apply it now."

    try:
        if sp.status != 'active':
            sp.status = 'active'
        variant = None
        for v in (sp.variants or []):
            if (v.sku or '').strip() == row.clr_sku:
                variant = v
                break
        if variant is None and sp.variants:
            variant = sp.variants[0]
        if variant is not None:
            variant.price = str(price)
        sp.save()
        row.is_active = True
        row.shopify_product_id = str(sp.id)
        row.last_synced_at = datetime.utcnow()
        db.session.commit()
    except Exception as e:
        return False, f"Override saved for {base_sku}, but applying it to Shopify failed: {e}"

    log_event('Clearance', 'Success',
              f"Manual price ${price} applied to {base_sku} ({row.clr_sku}), reactivated.",
              shop_url=shop_url)
    return True, f"{base_sku} is live at ${price:.2f}."


def _upsert_mirror(shop_url, pid, base_sku, clr_sku, info,
                   clr_price, base_price, final_qty, expiry,
                   shopify_location_id, collection_id, normal_qty=None):
    """Create or update the mirror product + variant, push qty, write expiry.

    normal_qty: the product's stock in the normal (Pick/Bulk) locations, used
    to decide the base product's visibility. None = don't manage the base
    product (normal stock couldn't be determined)."""
    row = ClearanceMirror.query.filter_by(shop_url=shop_url, base_sku=base_sku).first()

    # Manual price override (set from the dashboard) takes priority over the
    # tiered discount calculation the caller passed in — every sync respects
    # it until it's explicitly cleared, so a manually-priced SKU is never
    # silently reset back to the auto-calculated price.
    if row and row.manual_price is not None:
        clr_price = float(row.manual_price)

    sp = None
    if row and row.shopify_product_id:
        try:
            sp = shopify.Product.find(int(row.shopify_product_id))
        except Exception:
            sp = None
    if sp is None:
        existing_id = _find_product_id_by_sku(clr_sku)
        if existing_id:
            try:
                sp = shopify.Product.find(existing_id)
            except Exception:
                sp = None

    created = False
    if sp is None:
        # --- Create a fresh mirror, copying the base product's look ---
        base = _get_base_shopify_product(base_sku)
        sp = shopify.Product()
        sp.published_scope = 'global'  # Online Store + Point of Sale
        sp.title = f"{(info.get('name') or base_sku)} (Clearance)"
        sp.status = 'active'
        sp.tags = 'Clearance'
        sp.body_html = (getattr(base, 'body_html', None)
                        or info.get('description_sale') or '')
        # Deliberately NO vendor and NO product_type on the mirror: those are
        # what the store's smart collections (Nestlé, Explore, vendor/type
        # pages) match on, so leaving them blank keeps clearance items out of
        # every collection except the manual Clearance one.
        sp.variants = [shopify.Variant({
            'option1': 'Default Title',
            'sku': clr_sku,
            'price': str(clr_price),
            'inventory_management': 'shopify',
        })]
        sp.save()
        if getattr(sp, 'errors', None) and sp.errors.full_messages():
            raise RuntimeError(f"Shopify rejected mirror: {sp.errors.full_messages()}")
        created = True

        # Copy images (once, on creation) so the clearance listing looks right
        if base is not None and getattr(base, 'images', None):
            for img in base.images:
                try:
                    src = getattr(img, 'src', None)
                    if src:
                        shopify.Image({'product_id': sp.id, 'src': src}).save()
                except Exception:
                    pass
    else:
        # --- Update existing mirror ---
        if sp.status != 'active':
            sp.status = 'active'
        variant = None
        for v in (sp.variants or []):
            if (v.sku or '').strip() == clr_sku:
                variant = v
                break
        if variant is None and sp.variants:
            variant = sp.variants[0]
            variant.sku = clr_sku
        if variant is not None:
            variant.price = str(clr_price)
            variant.inventory_management = 'shopify'
        # Keep the mirror "inert" so smart collections can't pull it in:
        # ONLY the Clearance tag (strips any 'New' etc. added by other apps),
        # and no vendor / product_type. Re-asserted every sync.
        sp.tags = 'Clearance'
        sp.vendor = ''
        sp.product_type = ''
        sp.save()

    variant = sp.variants[0]
    inv_item_id = variant.inventory_item_id

    # compare_at_price → shows the original crossed out on the storefront
    if base_price and base_price > clr_price:
        try:
            variant.compare_at_price = str(base_price)
            variant.save()
        except Exception:
            pass

    if collection_id and created:
        _add_to_collection(sp.id, collection_id)

    _set_inventory(shopify_location_id, inv_item_id, final_qty)

    try:
        _write_clearance_metafields(sp.id, expiry)
    except Exception as e:
        log_event('Clearance', 'Warning', f"Clearance metafields failed for {clr_sku}: {e}", shop_url=shop_url)

    # --- Persist the mapping ---
    if not row:
        row = ClearanceMirror(shop_url=shop_url, base_sku=base_sku, clr_sku=clr_sku,
                              odoo_product_id=pid)
        db.session.add(row)
    row.clr_sku = clr_sku
    row.odoo_product_id = pid
    row.shopify_product_id = str(sp.id)
    row.shopify_variant_id = str(variant.id)
    row.inventory_item_id = str(inv_item_id) if inv_item_id else None
    row.last_qty = int(final_qty)
    row.is_active = True
    row.last_synced_at = datetime.utcnow()

    # Normal-product lifecycle: hide it when its only stock is clearance,
    # bring it back when normal stock returns.
    if normal_qty is not None and normal_qty <= 0:
        _draft_base_product(shop_url, base_sku, row)
    else:
        _reactivate_base_if_ours(shop_url, row)

    db.session.commit()

    return created


def _hold_blocked_pick(shop_url, pid, sel, suffix):
    """A picked product with nothing sellable (too close to its best-before):
    keep the normal listing hidden. Its copy is drafted by _zero_out_stale."""
    row = ClearanceMirror.query.filter_by(shop_url=shop_url, base_sku=sel.base_sku).first()
    if not row:
        row = ClearanceMirror(shop_url=shop_url, base_sku=sel.base_sku,
                              clr_sku=f"{sel.base_sku}{suffix}", odoo_product_id=pid,
                              is_active=False, base_drafted=False)
        db.session.add(row)
    if not row.base_drafted:
        _draft_base_product(shop_url, sel.base_sku, row)


def _zero_out_stale(shop_url, active_base_skus, shopify_location_id):
    """Any previously-active mirror whose base SKU no longer has clearance
    stock is zeroed and drafted (kept, not deleted, so it can come back)."""
    # is_active=True rows are the stale mirrors to retire. base_drafted rows
    # that are already inactive still matter: if a previous run failed to
    # restore the base product, nothing else ever looks at them again and the
    # product stays hidden for good. Sweep both.
    rows = ClearanceMirror.query.filter(
        ClearanceMirror.shop_url == shop_url,
        db.or_(ClearanceMirror.is_active == True,          # noqa: E712
               ClearanceMirror.base_drafted == True),      # noqa: E712
    ).all()
    drafted = 0
    for row in rows:
        if row.base_sku in active_base_skus:
            continue
        if not row.is_active:
            # Already retired; it is only here because the base product still
            # needs restoring from a previous failed attempt.
            try:
                _reactivate_base_if_ours(shop_url, row)
                db.session.commit()
            except Exception as e:
                db.session.rollback()
                log_event('Clearance', 'Warning',
                          f"Base restore retry failed for {row.base_sku}: {e}",
                          shop_url=shop_url)
            continue
        try:
            if row.inventory_item_id:
                _set_inventory(shopify_location_id, int(row.inventory_item_id), 0)
            if row.shopify_product_id:
                try:
                    p = shopify.Product.find(int(row.shopify_product_id))
                    if p and p.status != 'draft':
                        p.status = 'draft'
                        p.save()
                except Exception:
                    pass
            # Clearance stock is gone — bring the normal product back if we
            # had drafted it (only-clearance state has ended).
            _reactivate_base_if_ours(shop_url, row)
            row.is_active = False
            row.last_qty = 0
            row.last_synced_at = datetime.utcnow()
            db.session.commit()
            drafted += 1
        except Exception as e:
            db.session.rollback()
            log_event('Clearance', 'Warning',
                      f"Zero-out failed for {row.clr_sku}: {e}", shop_url=shop_url)
    return drafted


def deactivate_clearance_mirrors(shop_url):
    """
    "Pause Clearance" — hides every currently-active mirror and turns the
    feature off, in one call. Unlike perform_clearance_sync, this does NOT
    early-return on clearance_enabled, since the entire point is to be
    callable to turn it off (a disabled sync no-ops and never runs
    _zero_out_stale, so simply flipping clearance_enabled off on its own
    would leave existing mirrors live and discounted — this is what actually
    retracts them).

    Reuses _zero_out_stale with an EMPTY active_base_skus set, so every
    is_active mirror row is treated as stale: drafted + zeroed, and any base
    product the connector drafted for having only clearance stock is
    reactivated. No saved settings (locations, discount tiers, collection id,
    suffix, cutoff days) are touched — re-enabling later (check the box, then
    either wait for the next scheduled sync or hit Force Clearance Sync)
    brings everything straight back exactly as configured.

    Returns the number of mirrors drafted, or -1 if it couldn't even start
    (no Shopify session / no active location).
    """
    if not setup_shopify_session(shop_url):
        log_event('Clearance', 'Error', 'Deactivate failed: could not start Shopify session.', shop_url=shop_url)
        return -1

    shopify_location_id = _resolve_shopify_location_id(shop_url)
    if not shopify_location_id:
        log_event('Clearance', 'Error', 'Deactivate failed: no active Shopify location found.', shop_url=shop_url)
        return -1

    set_config('clearance_enabled', False, shop_url=shop_url)
    drafted = _zero_out_stale(shop_url, set(), shopify_location_id)

    log_event('Clearance', 'Success',
              f"Clearance paused — {drafted} mirror(s) drafted/hidden, sync disabled. "
              f"Settings kept as-is; re-enable + sync to bring it all back.",
              shop_url=shop_url)
    return drafted


def perform_clearance_sync(shop_url):
    """
    Second inventory pass — push Clearance + Damaged stock onto discounted
    mirror products. Safe no-op when clearance is disabled. Relies on an active
    Flask app context (caller supplies it, matching the other service jobs).
    """
    if not _truthy(get_config('clearance_enabled', False, shop_url=shop_url)):
        return

    clearance_locs = _int_list(get_config('clearance_locations', [], shop_url=shop_url))
    if not clearance_locs:
        log_event('Clearance', 'Warning',
                  'Clearance sync enabled but no clearance locations selected.',
                  shop_url=shop_url)
        return

    log_event('Clearance', 'Info', 'Starting Clearance Sync...', shop_url=shop_url)

    # Tiered discount — steeper the closer a product's soonest sellable lot is
    # to its best-before date. Replaces the old single flat clearance_discount_pct.
    def _tier_pct(key, default):
        try:
            return float(get_config(key, default, shop_url=shop_url))
        except (TypeError, ValueError):
            return default
    tier_pct_30 = _tier_pct('clearance_discount_pct_30', 50.0)
    tier_pct_60 = _tier_pct('clearance_discount_pct_60', 40.0)
    tier_pct_90 = _tier_pct('clearance_discount_pct_90', 30.0)
    suffix = get_config('clearance_sku_suffix', '-CLR', shop_url=shop_url) or '-CLR'
    collection_id = get_config('clearance_collection_id', None, shop_url=shop_url)

    # Food-safety cutoff: never sell stock that's already expired or expiring too
    # soon to be legally sellable. Applies to lots that carry a date; lots with
    # no date are held out of Clearance entirely by the date-required filter
    # below, so they never reach this check.
    try:
        expiry_cutoff_days = int(get_config('clearance_expiry_cutoff_days', 15, shop_url=shop_url))
    except (TypeError, ValueError):
        expiry_cutoff_days = 15

    odoo = get_odoo_connection(shop_url)
    if not odoo or not setup_shopify_session(shop_url):
        log_event('Clearance', 'Error', 'Connection failed (Odoo or Shopify).', shop_url=shop_url)
        return

    shopify_location_id = _resolve_shopify_location_id(shop_url)
    if not shopify_location_id:
        log_event('Clearance', 'Error', 'No active Shopify location found.', shop_url=shop_url)
        return

    # Base SKU -> Odoo product id, from the local map (skip mirror SKUs).
    base_by_pid = {}
    maps = ProductMap.query.filter(
        ProductMap.shop_url == shop_url,
        ProductMap.odoo_product_id > 0,
    ).all()
    for m in maps:
        if not m.sku or m.sku.endswith(suffix):
            continue
        base_by_pid.setdefault(m.odoo_product_id, m.sku)

    # Hand-picked products: remember which Odoo product each one is.
    picked = manual.selections_by_sku(shop_url)
    picked_by_pid = {}
    for m in maps:
        if m.sku in picked:
            picked_by_pid[m.odoo_product_id] = picked[m.sku]
            base_by_pid[m.odoo_product_id] = m.sku

    all_pids = list(base_by_pid.keys())
    if not all_pids:
        log_event('Clearance', 'Info', 'No mapped products to check.', shop_url=shop_url)
        return

    # Stock sitting in the clearance/damaged locations, with lots for expiry.
    try:
        quant_domain = [
            ['product_id', 'in', all_pids],
            ['location_id', 'child_of', clearance_locs],
        ]
        quants = odoo.models.execute_kw(
            odoo.db, odoo.uid, odoo.password,
            'stock.quant', 'search_read', [quant_domain],
            {'fields': ['product_id', 'quantity', 'lot_id']})
    except Exception as e:
        log_event('Clearance', 'Error', f"Odoo clearance stock fetch failed: {e}", shop_url=shop_url)
        return

    # Hand-picked products also sell from their normal-location stock.
    picks_readable = False
    target, exclude, _ = manual.stock_locations(shop_url)
    exclude = exclude + clearance_locs   # never count the same stock twice
    if picked_by_pid and target:
        try:
            quants = quants + manual.fetch_normal_quants(odoo, picked_by_pid.keys(), target, exclude)
            picks_readable = True
        except Exception as e:
            log_event('Clearance', 'Warning',
                      f"Normal-stock read failed, hand-picked items left as they are: {e}", shop_url=shop_url)

    # Keep quantity per LOT (not aggregated yet) — the expiry cutoff below needs
    # to exclude specific lots' quantity, not just tag the product with a date.
    pid_lot_rows = {}   # pid -> [(lot_id_or_None, qty), ...]
    all_lot_ids_seen = set()
    for q in quants:
        prod = q.get('product_id')
        if not prod:
            continue
        pid = prod[0]
        lot = q.get('lot_id')
        lot_id = lot[0] if lot and lot[0] else None
        if lot_id:
            all_lot_ids_seen.add(lot_id)
        pid_lot_rows.setdefault(pid, []).append((lot_id, float(q.get('quantity') or 0.0)))

    log_event('Clearance', 'Info',
              f"Expiry: {sum(1 for rows in pid_lot_rows.values() if any(l for l, _ in rows))}/"
              f"{len(pid_lot_rows)} clearance products carry lots ({len(all_lot_ids_seen)} distinct lots).",
              shop_url=shop_url)
    lot_expiry = _read_lot_expiry(odoo, sorted(all_lot_ids_seen), shop_url=shop_url)

    # Two independent filters run per lot, and a lot must pass both to be sold
    # as clearance:
    #
    #   1. It must CARRY a best-before date. Dateless stock is never clearance —
    #      the date is what qualifies stock for the Clearance collection, and a
    #      mirror with no date would render a dateless "Clearance" badge. That
    #      stock stays on the normal listing, untouched.
    #   2. Its date must sit outside the food-safety cutoff window.
    #
    # Filter 1 is why every live mirror is guaranteed to have an expiry date.
    today = datetime.utcnow().date()
    pid_qty = {}
    pid_expiry = {}
    excluded_products = {}  # pid -> qty withheld for being expired/near-expiry
    undated_products = {}   # pid -> qty withheld for carrying no date at all
    for pid, rows in pid_lot_rows.items():
        sellable_qty, expiry, excluded_qty, undated_qty = _split_lots_by_expiry(
            rows, lot_expiry, today, expiry_cutoff_days)
        if sellable_qty > 0:
            pid_qty[pid] = sellable_qty
            pid_expiry[pid] = expiry
        if excluded_qty > 0:
            excluded_products[pid] = excluded_qty
        if undated_qty > 0:
            undated_products[pid] = undated_qty

    if undated_products:
        total_undated_units = sum(undated_products.values())
        fully_undated = sum(1 for pid in undated_products if pid_qty.get(pid, 0) <= 0)
        log_event('Clearance', 'Info',
                  f"No best-before date: {len(undated_products)} product(s), "
                  f"{total_undated_units:.0f} unit(s) held back from Clearance. "
                  f"{fully_undated} product(s) kept entirely as normal listings.",
                  shop_url=shop_url)

    if excluded_products:
        total_excluded_units = sum(excluded_products.values())
        fully_blocked = sum(1 for pid in excluded_products if pid_qty.get(pid, 0) <= 0)
        log_event('Clearance', 'Warning',
                  f"Expiry safety cutoff ({expiry_cutoff_days} days): {len(excluded_products)} product(s), "
                  f"{total_excluded_units:.0f} unit(s) excluded from sale — expired or expiring too soon. "
                  f"{fully_blocked} product(s) fully removed from Clearance.",
                  shop_url=shop_url)

    # Decide what each hand-picked product may do this run.
    held_skus = set()       # leave the copy exactly as it is
    if picked and not picks_readable:
        for pid, sel in picked_by_pid.items():
            pid_qty.pop(pid, None)
            held_skus.add(sel.base_sku)
    elif picks_readable:
        for pid, sel in list(picked_by_pid.items()):
            rows = pid_lot_rows.get(pid, [])
            verdict = manual.judge(sum(q for _, q in rows), pid_qty.get(pid, 0),
                                   excluded_products.get(pid, 0), undated_products.get(pid, 0))
            if verdict == 'stocked_out':
                picked_by_pid.pop(pid)
                manual.end_selection(shop_url, sel, 'stocked out')
                continue
            sel.status = verdict
            sel.best_before = pid_expiry.get(pid) or manual.any_date(rows, lot_expiry)
            if verdict != manual.STATUS_LIVE:
                _hold_blocked_pick(shop_url, pid, sel, suffix)
        db.session.commit()

    in_stock_pids = [pid for pid, q in pid_qty.items() if q > 0]

    # Pack + pricing data only for products that actually have clearance stock.
    prod_info = {}
    if in_stock_pids:
        try:
            recs = odoo.models.execute_kw(
                odoo.db, odoo.uid, odoo.password,
                'product.product', 'read', [in_stock_pids],
                {'fields': ['default_code', 'name', 'list_price',
                            'sh_is_secondary_unit', 'qty_per_pack', 'description_sale']})
            for r in recs:
                prod_info[r['id']] = r
        except Exception as e:
            log_event('Clearance', 'Error', f"Odoo product read failed: {e}", shop_url=shop_url)
            return

    # Normal-location stock for the same products — decides whether the base
    # product is hidden (only clearance left) or shown. Computed the same way
    # the main sync computes displayed stock (target locations minus excludes),
    # so the draft decision matches what Shopify actually shows. Requires the
    # clearance locations to be in the exclude list (as the UI instructs).
    target_locs = _int_list(get_config('inventory_locations', [], shop_url=shop_url))
    exclude_locs = _int_list(get_config('inventory_locations_exclude', [], shop_url=shop_url))
    manage_base = bool(target_locs)
    normal_stock = {}
    if in_stock_pids and target_locs:
        try:
            ndomain = [['product_id', 'in', in_stock_pids], ['location_id', 'child_of', target_locs]]
            if exclude_locs:
                ndomain.append(['location_id', 'not in', exclude_locs])
            ngroups = odoo.models.execute_kw(
                odoo.db, odoo.uid, odoo.password,
                'stock.quant', 'read_group',
                [ndomain, ['product_id', 'quantity'], ['product_id']])
            for g in ngroups:
                if g.get('product_id'):
                    normal_stock[g['product_id'][0]] = float(g.get('quantity') or 0.0)
        except Exception as e:
            manage_base = False
            log_event('Clearance', 'Warning',
                      f"Normal-stock read failed — base products won't be drafted this run: {e}",
                      shop_url=shop_url)
    elif not target_locs:
        log_event('Clearance', 'Info',
                  'No inventory (normal) locations configured — skipping normal-product draft logic.',
                  shop_url=shop_url)

    log_event('Clearance', 'Info',
              f"{len(in_stock_pids)} products with clearance stock "
              f"(locations {clearance_locs}, tiered discount: "
              f"<=30d {tier_pct_30:.0f}%, <=60d {tier_pct_60:.0f}%, <=90d {tier_pct_90:.0f}%).",
              shop_url=shop_url)

    processed = 0
    active_base_skus = set()
    for pid in in_stock_pids:
        info = prod_info.get(pid, {})
        base_sku = info.get('default_code') or base_by_pid.get(pid)
        if not base_sku:
            continue

        raw_qty = pid_qty.get(pid, 0.0)
        is_pack = info.get('sh_is_secondary_unit', False)
        qty_per_pack = float(info.get('qty_per_pack') or 1.0)

        final_qty = raw_qty
        if is_pack and qty_per_pack > 1.0 and not base_sku.endswith('-UNIT'):
            divided = math.floor(raw_qty / qty_per_pack)
            final_qty = divided if divided > 0 else int(raw_qty)
        final_qty = int(final_qty)
        if final_qty <= 0:
            continue

        # Price off the SOONEST sellable lot's expiry — the same date already
        # shown on the "Best before" badge, so the displayed date and the
        # applied discount always agree. A mixed batch (some lots further out
        # than others) prices the whole mirror at the more urgent tier rather
        # than under-discounting the near-expiry portion.
        expiry_str = pid_expiry.get(pid)
        days_left = None
        if expiry_str:
            try:
                days_left = (datetime.strptime(expiry_str, '%Y-%m-%d').date() - today).days
            except (ValueError, TypeError):
                days_left = None
        discount_pct = (_discount_pct_for_days(days_left, tier_pct_30, tier_pct_60, tier_pct_90)
                        if days_left is not None else tier_pct_90)
        pick = picked_by_pid.get(pid)
        if pick is not None:
            discount_pct = float(pick.discount_pct)
        price_factor = max(0.0, 1.0 - discount_pct / 100.0)

        base_price = float(info.get('list_price') or 0.0)
        clr_price = round(base_price * price_factor, 2)
        clr_sku = f"{base_sku}{suffix}"

        normal_qty = normal_stock.get(pid, 0.0) if manage_base else None
        if pick is not None:
            normal_qty = 0   # picked products sell only as clearance
        try:
            _upsert_mirror(shop_url, pid, base_sku, clr_sku, info,
                           clr_price, base_price, final_qty, pid_expiry.get(pid),
                           shopify_location_id, collection_id, normal_qty=normal_qty)
            active_base_skus.add(base_sku)
            processed += 1
        except Exception as e:
            db.session.rollback()
            log_event('Clearance', 'Warning',
                      f"Mirror upsert failed for {base_sku}: {e}", shop_url=shop_url)

    drafted = _zero_out_stale(shop_url, active_base_skus | held_skus, shopify_location_id)

    log_event('Clearance', 'Success',
              f"Clearance sync complete. {processed} mirror(s) live, {drafted} drafted (stock gone).",
              shop_url=shop_url)
