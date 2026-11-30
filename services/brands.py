"""Brand detection for the Shopify vendor field.

Odoo has no brand field, so the brand is read from the start of the product name: the longest known brand (or alias)
that the name starts with, after skipping a leading size such as "14pc", "44g" or "2 x". Names that start with a
generic word (bags, candles, cups...) get the house vendor. A name that matches nothing falls back to its first word,
title-cased, so a new brand still shows up on its own; add it to BRANDS (or to the shop's `brand_aliases` setting,
one `alias=Brand` per line) to give it its proper spelling.

Canonical names follow the Dutch Rusk shop, whose vendors are kept clean by its brand-order job.
"""
import re
import unicodedata

HOUSE_VENDOR = 'Worthy Products'

# Canonical brand -> extra name prefixes that mean that brand. The brand name itself always counts as a prefix.
BRANDS = {
    "21 Century": [], "890 Below": [], "A&W": [], "Acecook": [], "Ajax": [], "All Good": [], "Allen's": ["allens"], "Aloe Mate": ["aloe vera"],
    "Amos": [], "Arizona": [], "Arnott's": ["arnotts", "arnott"], "Athena": [], "Avalon": [], "Balaji": ["balaji snack"],
    "Band-Aid": ["band aid"], "Bazooka": ["ring pop", "push pop", "juicy drop"], "Betty Crocker": [], "Bic": [], "Big Nuts": [],
    "Bonjela": [], "Boomerang": [], "Bundaberg": [], "C4": ["c4 nutrition"], "Cadbury": [], "California Scent": [],
    "Calypso": [], "Canada Dry": [], "Candycove": ["candy cove"], "Carefree": [], "Carousel": [], "Cavendish & Harvey": ["cavendish"],
    "Ch'i": ["chi drink", "chi sparkling", "chi coconut"], "Chupa Chups": ["chupa"], "Clipper": ["lighter clipper"],
    "Coca-Cola": ["coca cola", "coke"], "Coco Royal": [], "Cocolabu": [], "Colgate": [], "Cosmic": [], "Dettol": [],
    "Ding Dong": [], "Disprin": [], "Dove": [], "Dr Pepper": [], "Dragon": ["dragon sweets"], "Duracell": [], "Durex": [],
    "Energizer": [], "Exeter": [], "Extreme Z": [], "Face Twisters": [], "Fanta": [], "Ferrarelle": [], "Ferrero": ["ferrero rocher", "raffaello"],
    "Fini": [], "Flair": [], "Florestal": [], "Foxton": [], "Freegells": ["sugar free chewing gum freegells"], "Fruity Burst": [],
    "Gaviscon": [], "Ghouliez": [], "Gillette": [], "Golden Circle": [], "Goodlife": [], "H2 Coco": ["h2coco", "h2 coconut"], "H2": ["h2 juice", "h2 melon"],
    "Halls": [], "Haribo": [], "Haus Boom": [], "Healtheries": [], "Heartland": [], "Hemp": [], "Herr's": ["herrs"], "Hershey's": ["hershey", "hersheys"],
    "Hi-Chew": ["hi chew"], "Hostess": ["twinkies"], "Hubbards": [], "Ice Breakers": [], "Ice Cool": [], "Iddy": [], "Indomie": ["indome"],
    "Jack Link's": ["jack links", "jack link"], "Jack N Jill": [], "Jarritos": [], "Jelly Belly": [], "Jess": [], "Jojo": ["busters"],
    "Johnson's": ["johnsons", "johnson and johnson"], "Kara": [], "Kiddicare": [], "Kids Frenzy": [], "Kinder": [], "Kiwi": [],
    "Kool-Aid": ["kool aid"], "Lava Lush": [], "Lemsip": [], "Libra": [], "Life Savers": [], "Lipton": [], "Lolliland": [],
    "LOL": ["lol surprise"], "Long Drink": [], "Lotte": [], "Lynx": [], "Macleans": [], "Mars": ["snickers", "twix", "bounty", "m and m", "mms",
    "maltesers", "malteser", "skittles", "milky way", "starburst", "galaxy", "pods"], "Maxell": [], "Mehiko": [], "Mentos": [],
    "Miaowi": [], "Millions": [], "Ministars": [], "Mogu Mogu": [], "Monster": [], "Mother Earth": ["mother"], "Muddy Bears": [],
    "Musashi": [], "My Toffee": [], "Nescafe": [], "Nestlé": ["nestle", "kit kat", "kitkat", "smarties", "milkybar", "aero",
    "chokito", "pixie caramel", "scorched almonds", "rowntrees"], "Newport": [], "Nippy's": ["nippys"], "Nivea": [],
    "Nongshim": [], "Nurofen": [], "Nutella": [], "O'Brien": ["obrien"], "OKF": [], "Oreo": [], "Oriental": [], "Oxyshred": [],
    "Palmolive": [], "Panadol": [], "Panasonic": [], "Pascall": ["pascal"], "Peak": [], "PEZ": [], "Phoenix": [], "Podravka": [],
    "Ponds": [], "Popday": ["popday popcorn"], "Pringles": [], "Quick Eze": [], "Rainbow": [], "Raw": [], "Red Bull": [],
    "Reese's": ["reeses", "reese"], "Rexona": [], "Ribena": [], "Riclan": [], "RJ's": ["rjs", "rj"], "Robinsons": [], "Samyang": [],
    "Saqani Waka": ["saqani"], "Schweppes": [], "Shake 2 Go": [], "Sheila G's": ["sheila gs"], "Slimey": [], "Sony": [],
    "Speed Demon": [], "Squishmallow": [], "Starbucks": [], "Strepsils": [], "Sunciti": [], "Surf": [], "Sweetarts": [],
    "Sweets NZ": [], "Sweetway": [], "T'Best": ["tbest"], "Takis": [], "Tasti": [], "Terra": [], "Tic Tac": [], "TNCC": ["the naturals",
    "the natural confectionery", "the natural confectionary", "natural confectionery"], "TNT": [], "Tradie": [], "Trolli": [],
    "Van Holten's": ["van holtens"], "Vaseline": [], "Vegeta": [], "Warheads": [], "Watties": ["wattie's"], "Whittaker's": ["whittakers", "whittaker"],
    "Wom": [], "Wonka": ["nerds", "laffy taffy"], "Wrigley's": ["wrigley", "wrigleys", "extra", "eclipse", "juicy fruit", "5 gum", "hubba bubba",
    "airwaves", "doublemint", "pk"], "Yum Star": ["yum"], "Zazzy": [], "Zess": [], "Zig Zag": [], "Zippo": [], "Zombie Chews": ["zombie chew"],
    "Zuru": [], "Calippo": [],
    "Loli": [], "Wicked Fizz": ["wicked"], "Vidal": [], "Russ Energy": ["russ"], "Miskets": [], "Cookie Dough Bites": [],
    "Mountain Dew": [], "Retro's": ["retros"], "Yoloduck": [], "Skull": [], "7UP": ["7 up"], "Chia Sisters": ["chia"],
    "Choki Choki": ["choki"], "Old Jamaica": [], "Terry's": ["terrys"], "Paw Patrol": [], "SpongeBob": ["spongebob"],
    "Minions": [], "Disney": [], "Barbie": [], "Minecraft": [], "Spidey": [], "Nowco": [], "Jommi": [], "Tabasco": [],
    "Liberty": [], "Atlas": [], "Dusky": [], "Mystic": [], "GP": [], "BC": [], "Ranch": [], "Scorched": [],
}

# Product names that start with these words are generic lines, not brands.
GENERIC = {
    'candy', 'candle', 'candles', 'resealable', 'eco', 'rubbish', 'paper', 'plastic', 'cotton', 'party', 'wooden', 'reusable',
    'bio', 'nail', 'kids', 'green', 'torch', 'eftpos', 'aluminium', 'office', 'big', 'cello', 'sticky', 'wall', 'lighter',
    'lighters', 'cutlery', 'food', 'birthday', 'bubbles', 'playing', 'pallet', 'lunch', 'body', 'lip', 'freeze', 'mallow',
    'marshmallow', 'sour', 'sugar', 'super', 'delicious', 'u', 'red', 'golden', 'korea', 'jelly', 'fruity', 'my', 'all',
    'long', 'ice', 'cotton', 'tissue', 'straw', 'straws', 'cup', 'cups', 'plate', 'plates', 'bag', 'bags', 'gift', 'balloon',
    'balloons', 'spoon', 'fork', 'napkin', 'napkins', 'foil', 'gas', 'butane', 'charcoal', 'mixed', 'assorted', 'premium',
    'new', 'mini', 'giant', 'jumbo', 'classic', 'original', 'chocolate', 'choc', 'gummy', 'gummies', 'lollipop', 'lollipops',
    'lollies', 'lolly', 'mints', 'gum', 'chips', 'drink', 'drinks', 'water', 'juice', 'soda', 'tea', 'coffee', 'milk', 'snack',
    'snacks', 'nuts', 'popcorn', 'pop', 'baby', 'face', 'hand', 'hair', 'toilet', 'kitchen', 'dish', 'laundry', 'battery',
    'batteries', 'cable', 'charger', 'usb', 'phone', 'aux', 'acq', 'speaker', 'earphones', 'toy', 'toys', 'slime', 'magic',
    'unicorn', 'spinner', 'fidget', 'squishy', 'rainbow-coloured', 'pen', 'pens', 'pencil', 'tape', 'glue', 'scissors', 'note',
    'card', 'cards', 'box', 'tray', 'display', 'shipper', 'outer', 'clearance', 'sample', 'samples', 'test', 'worthy',
    'meal', 'repair', 'software', 'tennis', 'freight', 'delivery', 'shipping', 'expenses', 'expense',
}

_SIZE = re.compile(r"^(\d+(\.\d+)?\s*(g|kg|gm|ml|l|ltr|lt|pc|pcs|pk|pack|ct|x|s)?\s*(x\s*\d+\s*)?)+\s+", re.I)


def _norm(s):
    s = unicodedata.normalize('NFD', (s or '').lower())
    s = ''.join(ch for ch in s if unicodedata.category(ch) != 'Mn')
    s = re.sub(r"[’'`.]", '', s).replace('&', ' and ')
    return re.sub(r'\s+', ' ', re.sub(r'[^a-z0-9 ]+', ' ', s)).strip()


def _build(extra_lines=''):
    pairs = []
    for brand, aliases in BRANDS.items():
        for a in [brand] + list(aliases):
            pairs.append((_norm(a), brand))
    for line in (extra_lines or '').splitlines():
        if '=' in line:
            a, b = line.split('=', 1)
            if a.strip() and b.strip():
                pairs.append((_norm(a), b.strip()))
    # longest alias first so "h2 coco" wins over "h2", "the naturals" over "the"
    return sorted({p for p in pairs if p[0]}, key=lambda p: -len(p[0]))


_DEFAULT = _build()


def _title(word):
    if word.isupper() and len(word) <= 3:
        return word
    return word[:1].upper() + word[1:].lower()


def resolve_vendor(product_name, extra_aliases=''):
    """Brand for a product name. Returns (vendor, how) where how is 'known', 'generic' or 'guess'."""
    table = _build(extra_aliases) if extra_aliases else _DEFAULT
    raw = (product_name or '').strip()
    if not raw:
        return HOUSE_VENDOR, 'generic'
    candidates = [_norm(raw)]
    stripped = _SIZE.sub('', raw)
    if stripped != raw:
        candidates.append(_norm(stripped))
    for n in candidates:
        squashed = n.replace(' ', '')
        for alias, brand in table:
            if n == alias or n.startswith(alias + ' ') or (len(alias) >= 6 and squashed.startswith(alias.replace(' ', ''))):
                return brand, 'known'
    first = re.split(r'\s+', _SIZE.sub('', raw) or raw)[0]
    if not first or _norm(first) in GENERIC or not re.search(r'[A-Za-z]', first):
        return HOUSE_VENDOR, 'generic'
    return _title(first), 'guess'
