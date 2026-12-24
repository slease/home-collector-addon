"""The camera descriptions' cleaner (since add-on 1.0.93). Home Assistant writes one sentence for a camera into a text helper, such as
"8:56 PM: A person in a red jacket is at the door." The sentence comes from an AI model, so it is treated as untrusted text: this
file decides whether a line may leave the house, and the site checks it again on arrival with the same rules (its own copy) and
more. The rules and the test cases are kept equal to the site's by a test.

clean(state) answers one of:
  None                          nothing to send (blank, unknown, unavailable)
  "H:MM AM: <sentence>"         a clean line: markup and links stripped, plain ASCII
  "H:MM AM: [failed]"           Home Assistant said the description failed
  "H:MM AM: [held]", "[held]"   the line was dropped: it had a number of three digits or more, something shaped like a plate, a word
                                that says who someone is ("neighbor's" passes only right before a place, such as a driveway), a name
                                (any capitalized word that is not on the short list), or no time.
                                Only this mark leaves the house, so the site can count it; the text never does and is never logged.
Python 3 standard library only.
"""
import re
import unicodedata

MAX_TEXT = 240
STARTERS = frozenset((
    'a an the no one two three four five six several multiple many some someone nobody another both there this it he she they in '
    'on at near by from with behind beside outside under only also just still now currently possibly likely visible person people '
    'man woman child children kid kids boy girl adult adults visitor visitors delivery driver carrier courier worker workers '
    'package packages parcel parcels box boxes bag bags envelope mail vehicle vehicles car cars truck trucks van vans pickup sedan '
    'motorcycle bicycle bike scooter trailer dog dogs cat cats bird birds animal deer squirrel rabbit front porch doorway door '
    'driveway yard lawn garage street sidewalk empty clear quiet parked dark darkness night nighttime daytime daylight snow rain '
    'fog wet sunny shadow shadows white black gray grey silver red blue green brown tan orange yellow gold young older tall small '
    'large wearing holding carrying standing walking nothing none unknown unclear image camera view scene glare lights holiday '
    'decorations smiling bearded long curly partially distant pizza'
).split())
CAPS = frozenset((
    'suv suvs ev evs atv rv ups usps fedex dhl amazon prime ontrac walmart kroger doordash instacart uber tesla ford chevy '
    'chevrolet gmc toyota honda nissan jeep ram dodge hyundai kia subaru mazda bmw audi mercedes benz lexus volkswagen vw volvo '
    'rivian porsche cadillac buick acura infiniti model y s x f t l christmas halloween thanksgiving easter santa claus led am pm '
    'usa texas'
).split())
RULES = {
    'IDENTITY': r'\b(?:homeowners?|house ?owners?|owners?|residents?|occupants?|tenants?|neighbou?r(?!(?:\x27s|s\x27) (?:driveway|house|garage|yard|fence|lawn|porch|car port)\b)s?|family members?|household|the family|husband|wife|spouse|sons?|daughters?|mother|father|mom|mommy|mum|dad|daddy|parents?|brother|sister|siblings?|grand(?:ma|pa|mother|father|parents?|son|daughter|child|children|kids?)|aunt|uncle|cousin|nephew|niece|babysitter|nanny|boyfriend|girlfriend|landlord|named|name ?tag|(?:is|was|as|be|appears|looks like|same|a) (?:known|familiar)|recogni[sz]\w*|identified|identifies|same (?:person|man|woman|child|boy|girl|individual|visitor|driver)|lives? (?:here|there|at))\b',
    'FAILED': r'\b(?:description|analysis|request) failed\b|\bno description\b',
    'DIGITS': r'\d[\s,./-]*\d[\s,./-]*\d',
    'SPELLED': r'\b[A-Z0-9]\b(?:[ ,.-]+\b[A-Z0-9]\b){2,}',
    'PLATE_WORDS': r'\bplates?\b[^.;]{0,30}\b(?:reads?|reading|numbers?|says?|is|are|shows?|with)\b|\b(?:license|licence) (?:number|tag)\b',
    'PLATE_SPACED': r'\b[A-Z]{1,4} \d{2,5}\b|\b\d{2,4} [A-Z]{2,4}\b',
    'MIXED': r'\b(?=[a-z0-9-]*\d)(?=[a-z0-9-]*[a-z])[a-z0-9-]{5,10}\b',
    'MIXED_OK': r'^(?:\d{1,2}-?(?:doors?|foot|feet|inch|packs?|wheel|wheeler|gallon|person|year|month|runner|seater|story|car|day|hour|minute)(?:-[a-z]+)?|[a-z]+-\d0s|\d{1,2}(?:st|nd|rd|th))$',
    'TRUCKS': r'\bf-?[1-4]50\b',
    'CLOCK': r'^\s*(\d{1,2}):(\d{2})\s*([ap])\.?\s*m\.?\s*[:,-]\s*(.*)$',
}
_RE = {k: re.compile(v, re.ASCII | (0 if k in ('DIGITS', 'SPELLED', 'PLATE_SPACED') else re.I)) for k, v in RULES.items()}


def plain(v):
    """Markup, links and odd characters out; None when letters outside plain ASCII are left. Pure."""
    t = unicodedata.normalize('NFKD', v)
    t = t.replace('\u2018', "'").replace('\u2019', "'").replace('\u201c', '"').replace('\u201d', '"')
    t = re.sub('\\s*[\u2013\u2014]\\s*', ', ', t)
    t = ''.join('' if unicodedata.category(c) in ('Cf', 'Mn') else ' ' if unicodedata.category(c) == 'Cc' else c for c in t)
    t = re.sub(r'<[^<>]*>', '', t)
    t = re.sub(r'\[([^\[\]]*)\]\([^()]*\)', r'\1', t)
    t = re.sub(r'\b(?:https?|ftp|file|javascript|data):\S+|\bwww\.\S+|\S+@\S+', ' ', t, flags=re.I)
    t = re.sub(r'&#?[a-z0-9]+;', ' ', t, flags=re.I)
    if any(c.isalpha() and ord(c) > 126 for c in t):
        return None
    t = re.sub(r'[^ -~]|[*_`#>|~{}<\[\]\\]', ' ', t)
    return re.sub(r'\s+([,.;!?])', r'\1', ' '.join(t.split()))


def named(t):
    """True when a capitalized word could be a name: at a sentence's start any word not on STARTERS or CAPS, elsewhere any not on
    CAPS. Pure."""
    for m in re.finditer(r"[A-Za-z][A-Za-z']*", t, re.ASCII):
        w = m.group(0)
        if not w[0].isupper():
            continue
        k = re.sub(r"'s?$", '', w.lower())
        before = t[:m.start()].rstrip(' "\'(')
        if k in CAPS or (k in STARTERS and (not before or before[-1] in '.!?:;')):
            continue
        return True
    return False


def held(t):
    """True when the sentence must not be sent or kept. Pure."""
    s = _RE['TRUCKS'].sub('truck', t)
    if any(_RE[k].search(s) for k in ('IDENTITY', 'DIGITS', 'SPELLED', 'PLATE_WORDS', 'PLATE_SPACED')):
        return True
    if any(not _RE['MIXED_OK'].search(m.group(0)) for m in _RE['MIXED'].finditer(s)):
        return True
    return named(t)


def clean(state):
    """One helper's state as the line to send, or None. Pure; never raises for text."""
    if not isinstance(state, str) or state.strip().lower() in ('', 'unknown', 'unavailable', 'none'):
        return None
    t = plain(state)
    m = _RE['CLOCK'].match(t) if t is not None else None
    if not m or not 1 <= int(m.group(1)) <= 12 or int(m.group(2)) > 59:
        return '[held]'
    at = '%d:%s %sM: ' % (int(m.group(1)), m.group(2), m.group(3).upper())
    s = m.group(4).strip(' "\'')
    if _RE['FAILED'].search(s):
        return at + '[failed]'
    if len(s) > MAX_TEXT or len(re.findall(r'[A-Za-z]{2,}', s)) < 2 or held(s):
        return at + '[held]'
    return at + s
