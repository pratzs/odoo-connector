from services.brands import resolve_vendor, HOUSE_VENDOR


def v(name, extra=''):
    return resolve_vendor(name, extra)[0]


def test_known_brands_from_the_start_of_the_name():
    assert v('MARS BAR 53G 1X48') == 'Mars'
    assert v("WHITTAKER'S BLOCK 250G") == "Whittaker's"
    assert v('JACK LINKS BEEF JERKY 25G') == "Jack Link's"
    assert v('THE NATURAL CONFECTIONERY CO SNAKES') == 'TNCC'


def test_longest_brand_wins():
    assert v('H2 COCO PEACH 500ML') == 'H2 Coco'
    assert v('H2 MELON 1.25L') == 'H2'


def test_sub_brands_and_leading_sizes():
    assert v('14pc Extra Spearmint 27g x 24ct') == "Wrigley's"
    assert v('44g Snickers x 50ct') == 'Mars'
    assert v('KIT KAT CHUNKY 48G') == 'Nestlé'


def test_short_aliases_do_not_swallow_other_words():
    assert v('AEROGARD SPRAY 150G') == 'Aerogard'


def test_generic_lines_get_the_house_vendor():
    assert v('RESEALABLE ZIP BAG 130X155MM 1X1000') == HOUSE_VENDOR
    assert v('CANDY TOY FASHION SCOOTER 1X12') == HOUSE_VENDOR
    assert v('') == HOUSE_VENDOR


def test_unknown_brand_falls_back_to_its_first_word():
    assert v('KRAKEN COLA 330ML 1X24') == 'Kraken'
    assert v("RETRO'S TANGY APPLE 330ML") == "Retro's"


def test_shop_aliases_override():
    assert v('KRAKEN COLA 330ML 1X24', 'kraken=Kraken Cola Co') == 'Kraken Cola Co'
