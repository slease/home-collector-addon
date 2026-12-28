#!/usr/bin/env python3
"""The Home collector's Home Assistant log job (add-on 1.0.95, roadmap R-0624 1.1). collector.py's JOBS entry 'halog' calls run()
every minute while push_url is set. It does NOTHING, and reads nothing, until the owner allows the log on the site: the answer to
the add-on's ordinary push then carries halog { on: true, ask? }, which collector.py hands over as cfg['halog'].

While it is on:
  - Every hour (and at once when the owner taps Refresh now, a new `ask`) it asks Home Assistant for its own list of warnings and
    errors, the websocket command system_log/list, through the Supervisor's proxy with the access this add-on already has
    (homeassistant_api). That list is already grouped, with counts. The raw log file is never opened, and an entry's traceback
    (its `exception`) is never looked at beyond being left out.
  - Each entry's text goes through clean_line() at once. A line it is not sure of is dropped whole, never trimmed to look safe, and
    only the count of dropped lines is kept. Home Assistant clears its own list on a restart, so the cleaned groups are kept here
    between reads (this job's state, /data/jobs/halog.json: cleaned text only), and dropped a day after they were last seen.
  - It posts only when the site asks (once a day, and for a Refresh now), what the last 24 hours held:
      POST <site>/halog  { v: 1, ask, dropped, cut, groups: [{ level, name, source, text, count, first, last }] }
    A refusal (the owner turned it off, an older site) is quiet: the job waits an hour, and turning it off empties what is kept here.
The add-on's own Log gets counts only, never a line. The same rules run again on the site (src/ha-log.js), against the same invented
cases (tools/ha-log-cases.json). Read against Home Assistant's own source, not checked against a live one: every field is optional.

Python 3 standard library only.
"""
import json
import os
import re
import unicodedata

WS_URL_HOST, WS_PATH = 'supervisor', '/core/websocket'
UA = 'lease-home-collector/halog-1'
READ_EVERY_S = 3600
SEND_EVERY_S = 86400
WAIT_S = 3600
TEXT_MAX, RAW_MAX, NAME_MAX = 240, 4000, 120
MAX_GROUPS = 50      # sent
KEEP_GROUPS = 200    # kept here between sends
LEVELS = ('WARNING', 'ERROR', 'CRITICAL')
ASK_RE = re.compile(r'^[0-9]{10,16}$')

# ---- the cleaner. Every rule here has the same rule in src/ha-log.js, and tools/ha-log-cases.json runs both.

# Said by Home Assistant with an address and a sign-in name in it, and worth knowing: sent as this fixed sentence, nothing of the line.
FIXED = {'homeassistant.components.http.ban': 'A sign-in to Home Assistant failed. The details are left out.'}
OK_CHARS = re.compile('^[\\x20-\\x7e\u00a0-\u024f\u2010-\u2026\u2032\u2033\u20ac\u2190-\u2193\u2212]*$')
DROP = [re.compile(p, re.I) for p in (
    r'[a-z][a-z0-9+.-]*:/{1,2}\S', r'\bwww\.', r'web ?hook', r'/api/\S', r'\?\S+=',                    # web addresses
    r'\b[a-z0-9-]+(?:\.[a-z0-9-]+)*\.(?:com|org|net|io|co|cloud|dev|app|me|us|tv|info|biz|edu|gov|ai|uk|de|local|lan|internal|home|arpa|casa|link|xyz|online|site)\b(?!\.py)',
    r'\b(?=[a-z0-9.-]*[a-z])[a-z0-9.-]+:\d{2,5}\b',                                                         # host:port
    r'\S@\S',                                                                                            # emails, user@host
    r'pass(?:word|wd|phrase|code|key)', r'\bpass\b\s*[=:]', r'\bp(?:ass)?wd\b', r'\bcreds?\b', r'\bkeys?\b', r'\binvit', r'\bbasic\b\s+\S{6,}', r'\b(?:sk|pk|gh[opsu]|xox[a-z]|glpat|AKIA)[_-]', r'token', r'secret', r'credential', r'bearer', r'cookie', r'\bjwt\b',
    r'api[ _-]?key', r'(?:access|private|public|client|encryption|shared|license|psk|ssh|wifi|wi-fi)[ _-]?key', r'\bpsk\b', r'\bssid\b',
    r'\w*(?:key|auth|sig|signature|session|hash|nonce|otp|pin|user|login|account|serial|imei|vin)\w*["\']?\s*[=:]',
    r'log(?:ged)?[ _-]?in\b', r'\blogon\b', r'\busers?\b', r'user ?name', r'\botp', r'\bserials?\b', r'\bsn\b', r'\bimei\b', r'\bvin\b', r'\bpws\b', r'\bnetwork (?:name|0x)', r'\bslug\b', r'authoriz', r'one[ -]time', r'privkey', r'\.(?:pem|p12|pfx|key|crt)\b', r'begin [a-z ]*key',
    r'\bpin\b', r'\b(?:unlock|disarm|arm)(?:ed|ing)?\b.*\d', r'\bkeypad\b', r'\bcode\b\W*(?:is|was)?\W*\d{4,}', r'\b(?:alarm|door|gate|garage|lock|keypad|entry|safe)[ _-]?(?:code|pin)\b', r'\bcombo\b',
    r'\b[0-9a-f]{2}([:_-])[0-9a-f]{2}(?:\1[0-9a-f]{2}){2,}\b', r'\b[0-9a-f]{4}\.[0-9a-f]{4}\.[0-9a-f]{4}\b',            # MAC addresses
    r'(?:[0-9a-f]{0,4}:){3,}[0-9a-f]{0,4}',                                                             # IPv6, long hex with colons
    r'\\x[0-9a-f]{2}', r'%[0-9a-f]{2}', r'&#', r'\\u[0-9a-f]{4}',                                        # encoded text
    r'\{[^{}]*:', r'\b(?:payload|headers?|body|params?)\b\s*[=:]', r'\bdata\b\s*[=:]\s*[\[{(\'"b]',                                  # dumped data
    r'\bphrase\b', r'\bverification\b', r'(?-i:\b[A-F]{6,}\b)', r'\b(?=(?:[ -]?\d){5})\d+(?:[ -]\d+)+\b', r'\d{7,}', r'\b\d{3}[ .-]\d{3}[ .-]\d{4}\b', r'(?:\d[ -]?){13,}', r'\d{1,3}\.\d{4,}',               # long numbers, phones, cards, a place
)]
IP_RE = re.compile(r'(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?::\d{1,5}|/\d{1,2})?(?![\d.])')
PERSON_RE = re.compile(r'\b(?:person|device_tracker)\.[a-z0-9_]+', re.I)
PHONE_RE = re.compile(r'\bmobile_app_[a-z0-9_]+', re.I)
TIME_RE = re.compile(r'\b\d{4}-\d\d-\d\d(?:[ T]\d\d:\d\d(?::\d\d(?:\.\d+)?)?(?:Z|[+-]\d\d:?\d\d)?)?\b|(?<![\w:])\d\d:\d\d(?::\d\d(?:\.\d+)?)?(?![\w:])')
NUM_RE = re.compile(r'(?<![\w.])\d{4,6}(?![\w])')   # a number that could be a code: never shown (a longer one drops the line)
# A word mixing letters and digits is taken for a key, an id or a password unless it is one of these, so a secret nobody listed is
# dropped too. An entity id is read piece by piece (binary_sensor.back_door_2 passes, sensor.esp_4f2a does not).
MIXED_RE = re.compile(r'[A-Za-z0-9]*(?:[A-Za-z]\d|\d[A-Za-z])[A-Za-z0-9]*')
MIXED_OK = re.compile(r'(?:\d{1,4}(?:ms|s|sec|m|min|h|d|x|w|kw|wh|kwh|mwh|v|ma|a|hz|khz|mhz|ghz|b|kb|mb|gb|tb|c|f|db|dbm|fps|p|k|st|nd|rd|th)|v\d{1,3}|esp32|esp8266|sqlite3|python3|utf8|utf16|h264|h265|mp3|mp4|ipv4|ipv6|http2|mqtt5|co2|pm25|pm10|o2|tls1)', re.I)
RUN_RE = re.compile(r'[A-Za-z0-9+/=_-]{12,}')
HUMP_RE = re.compile(r'[A-Z]?[a-z]+|[A-Z]+')


def odd_run(run):
    """Does a long run of letters and digits look made by a machine (a key, a hash, an id)? Pure."""
    if len(run) >= 20 and re.search(r'[A-Z]', run) and re.search(r'[a-z]', run) and re.search(r'\d', run) and '/' not in run:
        return True
    for p in re.split(r'[_/=+-]+', run):
        has_digit, has_letter = bool(re.search(r'\d', p)), bool(re.search(r'[A-Za-z]', p))
        if len(p) >= 12 and has_digit and has_letter:
            return True
        if len(p) >= 12 and re.fullmatch(r'[0-9A-Fa-f]+', p):
            return True
        if len(p) >= 20 and not has_digit and len(p) / max(1, len(HUMP_RE.findall(p))) < 4:   # ConnectionRefusedError passes, aBxQz... does not
            return True
        if len(p) >= 20 and p in (p.lower(), p.upper()):
            return True
    return False


def clean_line(v):
    """One log line as short plain text with nothing private in it, or None: dropped whole when any rule here is not sure. The rules
    read the whole line before it is cut, so a secret is never cut in half and passed. Pure."""
    if not isinstance(v, str) or len(v) > RAW_MAX:
        return None
    t = unicodedata.normalize('NFKC', v)
    t = next((x for x in re.split(r'[\r\n]+', t) if x.strip()), '')
    if any(unicodedata.category(c) in ('Cf', 'Co', 'Cs', 'Cn') for c in t):   # hidden characters: someone is hiding something, or the text is broken
        return None
    t = ' '.join(re.sub(r'[\x00-\x1f\x7f-\x9f]', ' ', t).split())
    if not t or not OK_CHARS.match(t):
        return None
    t = TIME_RE.sub('(time)', t)
    if any(p.search(t) for p in DROP):
        return None
    if any(not MIXED_OK.fullmatch(m) for m in MIXED_RE.findall(t)):
        return None
    if any(odd_run(m) for m in RUN_RE.findall(t)):
        return None
    t = NUM_RE.sub('(number)', IP_RE.sub('(address)', t))
    t = PHONE_RE.sub('(phone)', PERSON_RE.sub('(person)', t))
    t = ' '.join(re.sub(r'[<>{}\[\]`|\\]', ' ', t).split())
    if len(re.findall(r'[A-Za-z]', t)) < 3:
        return None
    return t if len(t) <= TEXT_MAX else t[:TEXT_MAX - 1].rstrip() + '\u2026'


def clean_name(v):
    """A logger's name or a source file: letters, digits, dots, slashes, dashes only, and past the same rules, else None. Pure."""
    if not isinstance(v, str) or not re.fullmatch(r'[A-Za-z0-9_./-]{1,%d}' % NAME_MAX, v):
        return None
    return v if clean_line(v) == v else None


def num(v):
    return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) and 0 < v < 4e9 else None


def groups_of(entries):
    """Home Assistant's system_log/list as cleaned groups. -> (groups, dropped). Pure."""
    out, dropped = [], 0
    for e in entries if isinstance(entries, list) else []:
        if not isinstance(e, dict) or e.get('level') not in LEVELS:
            continue
        name = clean_name(e.get('name'))
        msg = e.get('message')
        msg = msg[-1] if isinstance(msg, list) and msg else msg   # the same place with different words: the newest
        text = FIXED.get(e.get('name')) or clean_line(msg)
        last = num(e.get('timestamp'))
        if not name or not text or not last:
            dropped += 1
            continue
        src = e.get('source')
        src = clean_name(src[0]) if isinstance(src, (list, tuple)) and src else None
        n = e.get('count')
        first = num(e.get('first_occurred'))
        out.append({'level': e['level'], 'name': name, 'source': src, 'text': text,
                    'count': n if isinstance(n, int) and not isinstance(n, bool) and 1 <= n <= 1000000 else 1,
                    'first': int(min(first or last, last)), 'last': int(last)})
    return out, dropped


def key_of(g):
    return g['level'] + '|' + g['name'] + '|' + (g['source'] or '') + '|' + g['text']


def merge(kept, fresh, now):
    """What is kept here with what was just read. Home Assistant counts from its own start (first), so the same first is the same
    count grown, and a new first after a restart adds on. Oldest go past KEEP_GROUPS. Pure."""
    by = {key_of(g): dict(g) for g in kept}
    for g in fresh:
        k, o = key_of(g), by.get(key_of(g))
        if not o:
            by[k] = dict(g, run=g['first'], base=0)
        elif o.get('run') == g['first']:
            o['count'], o['last'] = (o.get('base') or 0) + g['count'], max(o['last'], g['last'])
        elif g['last'] > o['last']:
            o['base'], o['run'] = o['count'], g['first']
            o['count'], o['last'] = o['base'] + g['count'], g['last']
    out = sorted(by.values(), key=lambda g: -g['last'])
    return out[:KEEP_GROUPS]


def to_send(kept, since):
    """The groups seen since the last send, worst and newest first, at most MAX_GROUPS. -> (groups, cut). Pure."""
    rank = {'CRITICAL': 0, 'ERROR': 1, 'WARNING': 2}
    live = [g for g in kept if g['last'] >= since]
    live.sort(key=lambda g: (rank[g['level']], -g['last']))
    keep = ('level', 'name', 'source', 'text', 'count', 'first', 'last')
    return [{k: g[k] for k in keep} for g in live[:MAX_GROUPS]], max(0, len(live) - MAX_GROUPS)


# ---- Home Assistant and the site

def token():
    t = os.environ.get('SUPERVISOR_TOKEN')
    if t:
        return t
    try:
        with open('/run/s6/container_environment/SUPERVISOR_TOKEN') as f:
            return f.read().strip()
    except OSError:
        return None


def site_base(cfg):
    s = str(cfg.get('push_url') or '').rstrip('/')
    if s.endswith('/push'):
        s = s[:-5]
    return s if re.match(r'^https://theleases\.org/collector/[A-Za-z0-9_-]{20,64}$', s) else ''


def link_module(cap=4 * 1024 * 1024):
    """house_link.py's small WebSocket client, as this job's own copy so its message limit can be larger here."""
    import importlib.util
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'house_link.py')
    spec = importlib.util.spec_from_file_location('halog_ws', path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    m.FRAME_MAX = cap
    return m


def read_ha(tok, make=None, kind_of='system_log/list', cap=4 * 1024 * 1024):
    """Home Assistant's system_log/list (or another list command, kind_of: clients_job.py's, 1.0.106) through the Supervisor, or None. One command, then the socket closes. Never raises."""
    w = None
    try:
        if make:
            w = make()
        else:
            import socket
            m = link_module(cap)
            s = socket.create_connection((WS_URL_HOST, 80), timeout=20)
            key = m.ws_key()
            s.sendall(('GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: %s\r\n'
                       'Sec-WebSocket-Version: 13\r\nUser-Agent: %s\r\n\r\n' % (WS_PATH, WS_URL_HOST, key, UA)).encode('ascii'))
            head = b''
            while b'\r\n\r\n' not in head and len(head) < 16384:
                chunk = s.recv(4096)
                if not chunk:
                    break
                head += chunk
            top, _, rest = head.partition(b'\r\n\r\n')
            lines = top.decode('latin-1').split('\r\n')
            hdr = {k.strip().lower(): v.strip() for k, v in (x.split(':', 1) for x in lines[1:] if ':' in x)}
            if ' 101 ' not in lines[0] + ' ' or hdr.get('sec-websocket-accept') != m.ws_accept(key):
                s.close()
                return None
            w = m.WS(s)
            w.buf = rest
        for _ in range(12):   # auth_required, auth_ok, the result; anything else is passed over
            t = w.recv()
            if t is None:
                continue
            j = json.loads(t)
            kind = j.get('type') if isinstance(j, dict) else None
            if kind == 'auth_required':
                w.send_text(json.dumps({'type': 'auth', 'access_token': tok}))
            elif kind == 'auth_ok':
                w.send_text(json.dumps({'id': 1, 'type': kind_of}))
            elif kind == 'auth_invalid':
                return None
            elif kind == 'result' and j.get('id') == 1:
                return j.get('result') if j.get('success') is True and isinstance(j.get('result'), list) else None
        return None
    except Exception:   # a drop, a timeout, junk: the next run tries again, and nothing about it is worth a line with words in it
        return None
    finally:
        if w is not None:
            try:
                w.close()
            except Exception:
                pass


def run(cfg, now, http, read=read_ha):
    state = dict(cfg.get('state')) if isinstance(cfg.get('state'), dict) else {}
    word = cfg.get('halog')
    if not isinstance(word, dict):   # the site has not said since the add-on started: nothing is read or sent, what is kept waits
        return None
    if word.get('on') is not True:   # off: nothing is read, and what was kept goes
        return {} if state else None
    kept = state.get('groups') if isinstance(state.get('groups'), list) else []
    ask = str(word.get('ask') or '')
    ask = ask if ASK_RE.match(ask) and ask != state.get('done') and now >= float(state.get('wait') or 0) else ''
    if not ask and now - float(state.get('read_at') or 0) < READ_EVERY_S:
        return None   # nothing to do, nothing to save
    site, tok = site_base(cfg), token()
    if not site or not tok:
        return None
    entries = read(tok)
    if entries is None:
        cfg['failed'], cfg['outcome'] = True, 'Home Assistant did not give its log list'
        state['wait'] = now + 300
        state['read_at'] = now - READ_EVERY_S + 300   # tried again in 5 minutes
        return state
    fresh, dropped = groups_of(entries)
    kept = [g for g in merge(kept, fresh, now) if g['last'] >= now - SEND_EVERY_S - READ_EVERY_S]
    state.update(groups=kept, read_at=now, dropped=dropped)
    if not ask:
        return state
    send, cut = to_send(kept, now - SEND_EVERY_S)
    body = json.dumps({'v': 1, 'ask': ask, 'dropped': dropped, 'cut': cut, 'groups': send}, separators=(',', ':')).encode('utf-8')
    try:
        st, _ = http('POST', site + '/halog', {'Content-Type': 'application/json', 'User-Agent': UA}, body)
    except (OSError, ValueError):
        st = 0
    if st in (200, 409):   # taken, or this ask was already answered
        state['done'] = ask
        state.pop('wait', None)
        cfg['outcome'] = '%d groups sent, %d lines left out' % (len(send), dropped)
    elif st == 403:   # turned off meanwhile: quiet, and nothing is kept
        return {'wait': now + WAIT_S}
    else:
        state['wait'] = now + (WAIT_S if st in (400, 404) else 300)
        cfg['failed'], cfg['outcome'] = True, 'the site answered %d; trying again later' % st
    return state
