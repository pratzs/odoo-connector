from datetime import datetime, timedelta

import pytest

import services.clearance as clearance
import services.clearance_manual as manual
from models import db, ProductMap, ClearanceMirror, ClearanceSelection
from utils import set_config

SHOP = 'test.myshopify.com'
NORMAL, CLR = 100, 200


def day(n):
    return (datetime.utcnow().date() + timedelta(days=n)).isoformat()


class Product:
    def __init__(self, status='active'):
        self.status, self.id = status, 1
        self.published_at, self.published_scope = 'x', 'global'

    def save(self):
        return True


class Odoo:
    """quants: {pid: [(location, lot, qty)]}; lots: {lot: date or False}"""
    db = uid = password = 'x'

    def __init__(self):
        self.quants, self.lots, self.fail_normal = {}, {}, False
        self.models = self

    def execute_kw(self, db_, uid, pw, model, method, args, kw=None):
        if model == 'stock.lot':
            return [{'id': i, 'use_date': self.lots.get(i, False)} for i in args[0]]
        if model == 'product.product':
            return [{'id': i, 'default_code': f'SKU{i}', 'name': f'P{i}', 'list_price': 10.0} for i in args[0]]
        domain = args[0]
        pids = set(domain[0][2])
        locs = set(domain[1][2])
        if self.fail_normal and NORMAL in locs:
            raise RuntimeError('odoo down')
        for d in domain[2:]:
            locs -= set(d[2])
        found = [{'product_id': [p, 'n'], 'location_id': l, 'lot_id': [lot, 'l'] if lot else False, 'quantity': q}
                 for p in pids for l, lot, q in self.quants.get(p, []) if l in locs]
        if method == 'read_group':
            return [{'product_id': f['product_id'], 'quantity': f['quantity']} for f in found]
        return found


@pytest.fixture
def world(app_ctx, monkeypatch):
    odoo, bases, sales = Odoo(), {}, {}
    for pid in (1, 2):
        db.session.add(ProductMap(shop_url=SHOP, sku=f'SKU{pid}', odoo_product_id=pid,
                                  shopify_variant_id=str(pid)))
        bases[f'SKU{pid}'] = Product()
    db.session.commit()
    for k, v in {'clearance_enabled': True, 'clearance_locations': [CLR], 'inventory_locations': [NORMAL],
                 'inventory_locations_exclude': [CLR]}.items():
        set_config(k, v, shop_url=SHOP)

    def upsert(shop, pid, base_sku, clr_sku, info, price, base_price, qty, expiry, loc, coll, normal_qty=None):
        row = ClearanceMirror.query.filter_by(shop_url=shop, base_sku=base_sku).first()
        if not row:
            row = ClearanceMirror(shop_url=shop, base_sku=base_sku, clr_sku=clr_sku,
                                  odoo_product_id=pid, base_drafted=False)
            db.session.add(row)
        row.is_active = True
        sales[base_sku] = (price, qty, expiry)
        if normal_qty is not None and normal_qty <= 0:
            clearance._draft_base_product(shop, base_sku, row)
        else:
            clearance._reactivate_base_if_ours(shop, row)
        db.session.commit()

    for mod in (clearance, manual):
        monkeypatch.setattr(mod, 'get_odoo_connection', lambda s: odoo)
    monkeypatch.setattr(clearance, 'setup_shopify_session', lambda s: True)
    monkeypatch.setattr(clearance, '_resolve_shopify_location_id', lambda s: 9)
    monkeypatch.setattr(clearance, '_get_base_shopify_product', lambda sku: bases.get(sku))
    monkeypatch.setattr(clearance, '_upsert_mirror', upsert)

    class W:
        pass
    w = W()
    w.odoo, w.bases, w.sales = odoo, bases, sales

    def run():
        sales.clear()
        clearance.perform_clearance_sync(SHOP)
    w.run = run
    return w


def pick(sku='SKU1', pct=40, **kw):
    return manual.add_selections(SHOP, [dict(sku=sku, title=sku, pct=pct, **kw)])


def stock(w, days=100, qty=24, loc=NORMAL, pid=1, lot=11):
    w.odoo.quants.setdefault(pid, []).append((loc, lot, qty))
    w.odoo.lots[lot] = f'{day(days)} 00:00:00' if days is not None else False


def test_pick_sells_only_as_clearance_at_its_own_percentage(world):
    stock(world)
    assert pick()[0] == ['SKU1']
    world.run()
    assert world.sales['SKU1'] == (6.0, 24, day(100))
    assert world.bases['SKU1'].status == 'draft'
    assert world.bases['SKU2'].status == 'active'


def test_within_15_days_and_undated_cannot_be_added(world):
    stock(world, days=15)
    stock(world, days=None, pid=2, lot=22)
    assert 'within 15 days' in pick()[1][0][1]
    assert 'No best-before' in pick('SKU2')[1][0][1]


@pytest.mark.parametrize('pct', [0, 95, 'abc', None])
def test_bad_percentage_rejected(world, pct):
    stock(world)
    assert pick(pct=pct)[0] == []


def test_stays_hidden_when_it_becomes_too_close_to_date(world):
    stock(world)
    pick()
    world.run()
    world.odoo.lots[11] = day(10)
    world.run()
    assert 'SKU1' not in world.sales
    assert world.bases['SKU1'].status == 'draft'
    assert manual.list_selections(SHOP)[0]['status'] == 'blocked_date'
    assert manual.list_selections(SHOP)[0]['best_before'] == day(10)


def test_stock_out_ends_the_pick_and_restores_normal_listing(world, monkeypatch):
    monkeypatch.setattr(clearance, '_set_inventory', lambda *a: None)
    stock(world)
    pick()
    world.run()
    world.odoo.quants[1] = []
    world.run()
    assert ClearanceSelection.query.count() == 0
    assert world.bases['SKU1'].status == 'active'


def test_remove_restores_normal_listing(world):
    stock(world)
    pick()
    world.run()
    manual.remove_selection(SHOP, 'SKU1')
    world.run()
    assert world.bases['SKU1'].status == 'active'
    assert 'SKU1' not in world.sales


def test_odoo_failure_changes_nothing(world):
    stock(world)
    pick()
    world.run()
    world.odoo.fail_normal = True
    world.run()
    assert ClearanceSelection.query.count() == 1
    assert world.bases['SKU1'].status == 'draft'
    assert ClearanceMirror.query.one().is_active


def test_empty_stock_locations_never_end_a_pick(world):
    stock(world)
    pick()
    world.run()
    set_config('inventory_locations', [], shop_url=SHOP)
    world.run()
    assert ClearanceSelection.query.count() == 1
    assert world.bases['SKU1'].status == 'draft'


def test_clearance_location_stock_is_added_once_and_pick_percentage_wins(world):
    stock(world, qty=24)
    stock(world, qty=6, loc=CLR, days=50, lot=12)
    pick(pct=10)
    world.run()
    assert world.sales['SKU1'] == (9.0, 30, day(50))


def test_pause_releases_picked_products(world, monkeypatch):
    monkeypatch.setattr(clearance, '_set_inventory', lambda *a: None)
    stock(world)
    pick()
    world.run()
    clearance.deactivate_clearance_mirrors(SHOP)
    assert world.bases['SKU1'].status == 'active'
    assert ClearanceSelection.query.count() == 1
