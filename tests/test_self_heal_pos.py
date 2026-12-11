import services.self_heal as heal
from utils import get_config

SHOP = 'test.myshopify.com'


def fake_shopify(monkeypatch, keeps):
    scopes, saves = {}, []

    class P:
        def __init__(self, pid):
            self.id, self.published_scope = pid, scopes.get(pid, 'web')

        def save(self):
            saves.append(self.id)
            if keeps(self.id):
                scopes[self.id] = self.published_scope
            return True

    monkeypatch.setattr(heal.shopify.Product, 'find', lambda pid: P(pid))
    return saves


def targets(n):
    return [{'id': i, 'sku': f'S{i}'} for i in range(1, n + 1)]


def test_refused_publishing_stops_quickly_and_pauses(app_ctx, monkeypatch):
    saves = fake_shopify(monkeypatch, lambda i: False)
    fixed, bad, not_kept, paused = heal._publish_to_pos(targets(1800), SHOP)
    assert paused and len(saves) == heal.POS_GIVE_UP_AFTER and not fixed
    assert get_config('self_heal_pos_paused_until', '', shop_url=SHOP)
    assert heal._publish_to_pos(targets(1800), SHOP) == ([], [], [], True)
    assert len(saves) == heal.POS_GIVE_UP_AFTER


def test_working_publishing_is_capped_per_run(app_ctx, monkeypatch):
    fake_shopify(monkeypatch, lambda i: True)
    fixed, bad, not_kept, paused = heal._publish_to_pos(targets(100), SHOP)
    assert len(fixed) == heal.POS_PER_RUN and not paused


def test_single_refused_product_is_not_retried(app_ctx, monkeypatch):
    saves = fake_shopify(monkeypatch, lambda i: i != 2)
    heal._publish_to_pos(targets(3), SHOP)
    saves.clear()
    heal._publish_to_pos(targets(3), SHOP)
    assert 2 not in saves


def test_only_online_only_products_are_selected(monkeypatch):
    class P:
        def __init__(self, pid, scope):
            self.id, self.published_scope, self.title, self.variants = pid, scope, 't', []

    # Shopify returns everything, whatever filter is asked for.
    monkeypatch.setattr(heal.shopify.Product, 'find', lambda **kw: [P(1, 'global'), P(2, 'web')])
    assert [t['id'] for t in heal._active_not_on_pos()] == [2]
