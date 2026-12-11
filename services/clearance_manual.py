"""
Hand-picked clearance.

Staff pick products (by name/SKU, collection or tag) and give each one a
discount %. A picked product sells ONLY as its '-CLR' clearance copy: the normal
listing stays drafted until the product is removed from clearance or its stock
runs out. The clearance sync (services/clearance.py) does the Shopify work; this
module holds the picks and decides what each one may sell.

Same safety rules as location-based clearance: a lot is only sold if it carries
a best-before date more than the cutoff (default 15 days) away.
"""

import json
from datetime import datetime

import shopify

from models import db, ProductMap, ClearanceMirror, ClearanceSelection
from utils import get_config, get_odoo_connection, log_event

MIN_PCT = 1.0
MAX_PCT = 90.0
PREVIEW_LIMIT = 250

STATUS_PENDING = 'pending'
STATUS_LIVE = 'live'
STATUS_BLOCKED_DATE = 'blocked_date'
STATUS_NO_DATE = 'no_date'


def _int_list(values):
    out = []
    for v in (values or []):
        try:
            out.append(int(v))
        except (TypeError, ValueError):
            continue
    return out


def parse_pct(value):
    """A discount between 1 and 90, else None."""
    try:
        pct = float(value)
    except (TypeError, ValueError):
        return None
    return pct if MIN_PCT <= pct <= MAX_PCT else None


def clearance_enabled(shop_url):
    return str(get_config('clearance_enabled', False, shop_url=shop_url)).strip().lower() in ('true', '1', 'yes', 'on')


def selections_by_sku(shop_url):
    return {s.base_sku: s for s in ClearanceSelection.query.filter_by(shop_url=shop_url).all()}


def is_held(shop_url, base_sku):
    """True while the normal listing must stay hidden because staff picked it.
    Pausing clearance releases every hold."""
    if not clearance_enabled(shop_url):
        return False
    return ClearanceSelection.query.filter_by(shop_url=shop_url, base_sku=base_sku).first() is not None


def end_selection(shop_url, selection, why):
    db.session.delete(selection)
    db.session.commit()
    log_event('Clearance', 'Info', f"{selection.base_sku} removed from hand-picked clearance: {why}",
              shop_url=shop_url)


# --- stock -----------------------------------------------------------------

def stock_locations(shop_url):
    """(normal, excluded, clearance) location ids from settings."""
    return (_int_list(get_config('inventory_locations', [], shop_url=shop_url)),
            _int_list(get_config('inventory_locations_exclude', [], shop_url=shop_url)),
            _int_list(get_config('clearance_locations', [], shop_url=shop_url)))


def fetch_normal_quants(odoo, pids, target_locs, exclude_locs):
    """Stock of these products in the normal locations. Raises if Odoo fails,
    so a failed read is never mistaken for 'stocked out'."""
    if not pids:
        return []
    domain = [['product_id', 'in', list(pids)], ['location_id', 'child_of', target_locs]]
    if exclude_locs:
        domain.append(['location_id', 'not in', exclude_locs])
    return odoo.models.execute_kw(
        odoo.db, odoo.uid, odoo.password,
        'stock.quant', 'search_read', [domain],
        {'fields': ['product_id', 'quantity', 'lot_id']})


def quant_rows(quants):
    """{product_id: [(lot_id_or_None, qty), ...]}"""
    out = {}
    for q in quants:
        prod = q.get('product_id')
        if not prod:
            continue
        lot = q.get('lot_id')
        out.setdefault(prod[0], []).append((lot[0] if lot and lot[0] else None,
                                            float(q.get('quantity') or 0.0)))
    return out


def any_date(rows, lot_expiry):
    """Soonest best-before on any stocked lot, sellable or not, for display."""
    return min((lot_expiry[l] for l, q in rows if q > 0 and l in lot_expiry), default=None)


def judge(total_qty, sellable_qty, excluded_qty, undated_qty):
    """What one picked product may do. Pure.
    Returns 'stocked_out', STATUS_LIVE, STATUS_BLOCKED_DATE or STATUS_NO_DATE."""
    if total_qty <= 0:
        return 'stocked_out'
    if sellable_qty > 0:
        return STATUS_LIVE
    if excluded_qty > 0:
        return STATUS_BLOCKED_DATE
    return STATUS_NO_DATE


# --- finding products in Shopify -------------------------------------------

def _graphql(query, variables=None):
    res = json.loads(shopify.GraphQL().execute(query, variables or {}))
    if res.get('errors'):
        raise RuntimeError(str(res['errors'])[:300])
    return res.get('data') or {}


def list_collections():
    data = _graphql('{ collections(first: 250, sortKey: TITLE) { nodes { id title } } }')
    return [{'id': c['id'], 'title': c['title']} for c in data.get('collections', {}).get('nodes', [])]


def _quote(term):
    return term.replace('\\', ' ').replace('"', ' ').replace("'", ' ').strip()


def find_shopify_products(mode, value):
    """mode: 'search' (name or SKU), 'collection' (gid) or 'tag'.
    Returns (products [{title, skus, status}], capped)."""
    fields = 'title status variants(first: 20) { nodes { sku } }'
    out, cursor = [], None
    while len(out) < PREVIEW_LIMIT:
        if mode == 'collection':
            data = _graphql(
                'query($id: ID!, $after: String) { collection(id: $id) { '
                'products(first: 100, after: $after) { nodes { %s } pageInfo { hasNextPage endCursor } } } }' % fields,
                {'id': value, 'after': cursor})
            conn = (data.get('collection') or {}).get('products')
        else:
            term = _quote(value)
            q = f"tag:'{term}'" if mode == 'tag' else f"title:*{term}* OR sku:{term}*"
            data = _graphql(
                'query($q: String, $after: String) { products(first: 100, query: $q, after: $after) '
                '{ nodes { %s } pageInfo { hasNextPage endCursor } } }' % fields,
                {'q': q, 'after': cursor})
            conn = data.get('products')
        if not conn:
            break
        for node in conn['nodes']:
            skus = [(v.get('sku') or '').strip() for v in node['variants']['nodes']]
            out.append({'title': node['title'], 'status': node['status'], 'skus': [s for s in skus if s]})
        if not conn['pageInfo']['hasNextPage']:
            return out[:PREVIEW_LIMIT], len(out) > PREVIEW_LIMIT
        cursor = conn['pageInfo']['endCursor']
    return out[:PREVIEW_LIMIT], True


def _base_skus(products, suffix, mapped):
    """One mapped base SKU per product (clearance copies skipped)."""
    out = []
    for p in products:
        skus = [s for s in p['skus'] if s in mapped and not s.endswith(suffix)]
        if not skus:
            continue
        plain = [s for s in skus if not s.endswith('-UNIT')]
        out.append((sorted(plain or skus, key=len)[0], p['title']))
    return out


# --- eligibility -------------------------------------------------------------

def check_products(shop_url, sku_titles):
    """For [(base_sku, title)] say what stock and best-before each has and
    whether it can go into clearance."""
    from services.clearance import _read_lot_expiry, _split_lots_by_expiry

    target, exclude, clearance_locs = stock_locations(shop_url)
    if not target:
        raise RuntimeError('No inventory locations are selected in Settings.')
    odoo = get_odoo_connection(shop_url)
    if not odoo:
        raise RuntimeError('Could not connect to Odoo.')

    maps = ProductMap.query.filter(
        ProductMap.shop_url == shop_url,
        ProductMap.sku.in_([s for s, _ in sku_titles])).all()
    pid_of = {m.sku: m.odoo_product_id for m in maps if m.odoo_product_id and m.odoo_product_id > 0}
    pids = sorted(set(pid_of.values()))

    quants = fetch_normal_quants(odoo, pids, target, exclude + clearance_locs)
    if clearance_locs and pids:
        quants = quants + odoo.models.execute_kw(
            odoo.db, odoo.uid, odoo.password, 'stock.quant', 'search_read',
            [[['product_id', 'in', pids], ['location_id', 'child_of', clearance_locs]]],
            {'fields': ['product_id', 'quantity', 'lot_id']})
    rows = quant_rows(quants)
    lots = sorted({lot for r in rows.values() for lot, _ in r if lot})
    expiry = _read_lot_expiry(odoo, lots)
    try:
        cutoff = int(get_config('clearance_expiry_cutoff_days', 15, shop_url=shop_url))
    except (TypeError, ValueError):
        cutoff = 15

    picked = selections_by_sku(shop_url)
    today = datetime.utcnow().date()
    out = []
    for sku, title in sku_titles:
        pid = pid_of.get(sku)
        item_rows = rows.get(pid, [])
        sellable, best_before, excluded, undated = _split_lots_by_expiry(item_rows, expiry, today, cutoff)
        verdict = judge(sum(q for _, q in item_rows), sellable, excluded, undated)
        reason = {
            'stocked_out': 'No stock in Odoo',
            STATUS_BLOCKED_DATE: f'Best before is within {cutoff} days or past',
            STATUS_NO_DATE: 'No best-before date in Odoo. Add the date to the lot first',
        }.get(verdict, '')
        if pid is None:
            reason = 'Not linked to Odoo'
        if sku in picked:
            reason = 'Already in hand-picked clearance'
        out.append({'sku': sku, 'title': title, 'qty': sellable, 'best_before': best_before or any_date(item_rows, expiry),
                    'eligible': not reason, 'reason': reason})
    return out


def preview(shop_url, mode, value):
    suffix = get_config('clearance_sku_suffix', '-CLR', shop_url=shop_url) or '-CLR'
    products, capped = find_shopify_products(mode, value)
    skus = [s for p in products for s in p['skus']]
    mapped = {m.sku for m in ProductMap.query.filter(
        ProductMap.shop_url == shop_url, ProductMap.sku.in_(skus)).all()} if skus else set()
    return check_products(shop_url, _base_skus(products, suffix, mapped)), capped


# --- changing the picks ------------------------------------------------------

def add_selections(shop_url, items):
    """items: [{sku, title, pct}]. Only eligible products are added.
    Returns (added_skus, [(sku, why_not)])."""
    wanted, rejected = {}, []
    for it in items:
        sku = str(it.get('sku') or '').strip()
        pct = parse_pct(it.get('pct'))
        if not sku:
            continue
        if pct is None:
            rejected.append((sku, 'Discount must be between 1 and 90'))
            continue
        wanted[sku] = (str(it.get('title') or sku)[:255], pct)
    if not wanted:
        return [], rejected

    added = []
    for res in check_products(shop_url, [(s, t) for s, (t, _) in wanted.items()]):
        sku = res['sku']
        if not res['eligible']:
            rejected.append((sku, res['reason']))
            continue
        title, pct = wanted[sku]
        db.session.add(ClearanceSelection(
            shop_url=shop_url, base_sku=sku, title=title, discount_pct=pct,
            best_before=res['best_before'], status=STATUS_PENDING))
        # An old hand-set $ price must not silently replace the chosen %.
        row = ClearanceMirror.query.filter_by(shop_url=shop_url, base_sku=sku).first()
        if row:
            row.manual_price = None
        added.append(sku)
    db.session.commit()
    if added:
        log_event('Clearance', 'Info', f"Added to hand-picked clearance: {', '.join(added)[:400]}",
                  shop_url=shop_url)
    return added, rejected


def set_pct(shop_url, sku, pct):
    sel = ClearanceSelection.query.filter_by(shop_url=shop_url, base_sku=sku).first()
    pct = parse_pct(pct)
    if not sel or pct is None:
        return False
    sel.discount_pct = pct
    row = ClearanceMirror.query.filter_by(shop_url=shop_url, base_sku=sku).first()
    if row:
        row.manual_price = None
    db.session.commit()
    return True


def remove_selection(shop_url, sku):
    sel = ClearanceSelection.query.filter_by(shop_url=shop_url, base_sku=sku).first()
    if not sel:
        return False
    end_selection(shop_url, sel, 'removed by staff')
    return True


def list_selections(shop_url):
    rows = ClearanceSelection.query.filter_by(shop_url=shop_url).order_by(ClearanceSelection.added_at.desc()).all()
    return [{'sku': s.base_sku, 'title': s.title, 'pct': float(s.discount_pct),
             'best_before': s.best_before, 'status': s.status} for s in rows]
