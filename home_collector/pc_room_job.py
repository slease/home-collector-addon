#!/usr/bin/env python3
"""The Home collector's PC room (roadmap R-0758 step 1.2, add-on 1.0.88): one room's lights, its PC's light zones, the PC's looks and
its idle dimming, for one page of the site. Off until the pc_room_* options are filled in.

THE ALLOWLIST is those options and nothing else (read_option). They are checked when the add-on starts: a light must be a light.*,
the look an input_select.*, the idle switch and the dimmed mark an input_boolean.*, the idle minutes an input_number.*, the last
active time a sensor.* and the script a script.*. One entry of any other type (a lock, a cover, an alarm, a switch), one listed
twice, or no script turns the whole room off with one Log line; nothing is read, sent or called for it.

READINGS (items): built from the states read collector.py already makes, as items of kind pc_room, id pc_room.<object id>, each with a
role. The same lights still go as ordinary light items, unchanged. A light Home Assistant cannot reach is unknown. `color` says
whether the light can take a color, even while it is off.

COMMANDS (run, every 5 seconds on the grow lights' cadence, and only while the room is on):
  GET  <site>/commands?device=pcroom   { ok, commands: [{ id, device, entity, kind, value, section }] }
  POST <site>/commands/done            { v: 1, results: [{ id, ok, why?, room? }] }
Every command is checked here again, whatever the site said. The kinds: power (on or off), brightness (a whole 1 to 100) and color
(three whole 0 to 255, only a light that takes color) on a listed light; look (a name on the look's own list right now); idle (on or
off); idle_minutes (a whole 1 to 29). A command with no entity is refused: the script would take that as every PC light. Anything
else is bad_command, an entity not in the options not_listed, and nothing is called. The one call is the listed script, with action,
value and, for a light, entity.

The work runs on its own thread, one batch at a time and one command at a time in the order the site gave them, so a look that takes
several seconds, a timeout or a bad answer never holds back or stops another job. Nothing is kept or tried again: the site hands a
command out once and only within 60 seconds of the tap, and one not started START_S after it was asked for is answered busy, not run.
After a batch the states are read once and go back as `room` with the last answer, so the page shows what Home Assistant reads.

What leaves this machine: the items above, a command's id, ok and a why code from WHY. Never the token or an address.
Python 3 standard library only.
"""
import json
import os
import re
import threading
import time
from datetime import datetime, timezone

VERSION = '1.0.88'
UA = 'lease-home-collector/pcroom-1'
CORE = 'http://supervisor/core/api'
KIND = 'pc_room'
DEVICE = 'pcroom'
TIMEOUT = 10
SCRIPT_TIMEOUT = 25     # a look takes about 8 seconds
MAX_COMMANDS = 10
START_S = 30            # a command not started this long after it was asked for is not run
READBACK_S = 1.5
QUIET_S = 60            # after the site refuses, wait this long before asking again
LIGHTS_MAX = 12
OPTIONS_MAX, OPTION_LEN = 60, 40
IDLE = (1, 29)
FIELDS = {'id', 'device', 'entity', 'kind', 'value', 'section'}
ID_RE = re.compile(r'^dc-\d{19}$')
WHY = ('bad_command', 'not_listed', 'no_script', 'ha_unreachable', 'ha_refused', 'not_changed', 'busy')   # the site's WHY (src/device-queue.js)
COLOR_MODES = ('hs', 'xy', 'rgb', 'rgbw', 'rgbww')
# option -> (role, the one entity type it may be)
ONE = {'pc_room_look': ('look', 'input_select'), 'pc_room_idle': ('idle_dim', 'input_boolean'), 'pc_room_idle_minutes': ('idle_minutes', 'input_number'),
       'pc_room_dimmed': ('dimmed', 'input_boolean'), 'pc_room_last_active': ('last_active', 'sensor')}
MANY = {'pc_room_pc_lights': 'pc_zone', 'pc_room_lights': 'room_light'}
SCRIPT_WORDS = ('turn_on', 'turn_off', 'toggle', 'reload')   # Home Assistant's own script services, never a script's name here
WORK = {'thread': None, 'quiet_until': 0.0, 'room': None}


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


def log(msg):
    print('[home-collector] ' + msg, flush=True)


# ---------------------------------------------------------------- the options

def read_option(opts):
    """(room, line). room: { roles: {entity: role}, script } or None when the room is off; line: what to say in the Log, or None when
    nothing is filled in. Pure."""
    roles, bad = {}, None

    def add(entity, role, kind):
        e = str(entity or '').strip().lower()
        if not re.match(r'^' + kind + r'\.[a-z0-9_]{1,80}$', e):
            return '%s is not %s %s.* entity' % (e[:90] or 'a blank line', 'an' if kind[0] == 'i' else 'a', kind)
        if e in roles:
            return e + ' is listed twice'
        roles[e] = role
        return None

    filled = False
    for key, role in MANY.items():
        got = opts.get(key) or []
        if not isinstance(got, list):
            filled, bad = True, bad or key + ' is not a list'
            continue
        if got:
            filled = True
        if len(got) > LIGHTS_MAX:
            bad = bad or '%s lists more than %d lights' % (key, LIGHTS_MAX)
        for e in got:
            bad = add(e, role, 'light') or bad
    for key, (role, kind) in ONE.items():
        v = str(opts.get(key) or '').strip()
        if v:
            filled = True
            bad = add(v, role, kind) or bad
    script = str(opts.get('pc_room_script') or '').strip().lower()
    if not filled and not script:
        return None, None
    m = re.match(r'^script\.([a-z0-9_]{1,80})$', script)
    if not m or m.group(1) in SCRIPT_WORDS:
        bad = bad or 'pc_room_script must name one script.* entity'
    if not any(r in ('pc_zone', 'room_light') for r in roles.values()):
        bad = bad or 'no light is listed'
    if bad:
        return None, 'pc room: off. %s. Fix the pc_room options and restart the add-on.' % bad
    n = sum(1 for r in roles.values() if r in ('pc_zone', 'room_light'))
    return {'roles': roles, 'script': m.group(1)}, 'pc room: on, %d lights and %d settings' % (n, len(roles) - n)


# ---------------------------------------------------------------- the readings

def _iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def _time(v):
    """An ISO time with a zone as unix seconds, or None. Pure."""
    try:
        d = datetime.fromisoformat(str(v).replace('Z', '+00:00'))
    except ValueError:
        return None
    return d.timestamp() if d.tzinfo else None


def takes_color(attrs):
    """True or false as Home Assistant lists the light's color modes, None when it does not say. Pure."""
    modes = attrs.get('supported_color_modes')
    return any(m in COLOR_MODES for m in modes) if isinstance(modes, (list, tuple)) and modes else None


def look_options(attrs):
    """The look's names the site can take, as Home Assistant lists them. Pure."""
    out = []
    for o in attrs.get('options') or []:
        if isinstance(o, str) and o == o.strip() and 0 < len(o) <= OPTION_LEN and not re.search(r'[<>{}\x00-\x1f]', o) and o not in out:
            out.append(o)
    return out[:OPTIONS_MAX]


def item(s, role, now):
    """One state as the site's pc_room item, or None when it has nothing to say. Pure."""
    ent, state, a = s['entity_id'], s.get('state'), s.get('attributes') or {}
    at = _time(s.get('last_changed'))
    it = {'kind': KIND, 'id': KIND + '.' + ent.split('.', 1)[1], 'role': role, 'at': _iso(min(at, now) if at else now)}
    name = str(a.get('friendly_name') or '').strip()[:60]
    if name:
        it['name'] = name
    if role in ('pc_zone', 'room_light'):
        it['state'] = state if state in ('on', 'off') else 'unknown'
        c = takes_color(a)
        if c is not None:
            it['color'] = c
        if state == 'on':
            b, rgb = a.get('brightness'), a.get('rgb_color')
            if isinstance(b, (int, float)) and not isinstance(b, bool) and 0 <= b <= 255:
                it['value'], it['unit'] = max(1, int(round(b * 100 / 255))), '%'
            if isinstance(rgb, (list, tuple)) and len(rgb) == 3 and all(isinstance(v, (int, float)) and not isinstance(v, bool) and 0 <= v <= 255 for v in rgb):
                it['rgb'] = [int(round(v)) for v in rgb]
        return it
    if role == 'look':
        opts = look_options(a)
        if not opts:
            return None
        it['options'], it['state'] = opts, state if state in opts else 'unknown'
        return it
    if role in ('idle_dim', 'dimmed'):
        it['state'] = state if state in ('on', 'off') else 'unknown'
        return it
    if role == 'idle_minutes':
        n = whole(state)
        if n is None or not IDLE[0] <= n <= IDLE[1]:
            return None
        it['value'] = n
        return it
    t = _time(state)   # last_active: its state is the time itself
    if t is None or t > now + 300:
        return None
    it['at'] = _iso(min(t, now))
    return it


def whole(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return int(f) if f == int(f) else None


def items(states, room, now):
    """The room's items, in the options' order. Pure."""
    if not room or not isinstance(states, list):
        return []
    by = {s.get('entity_id'): s for s in states if isinstance(s, dict)}
    out = [item(by[e], role, now) for e, role in room['roles'].items() if e in by]
    return [it for it in out if it]


# ---------------------------------------------------------------- the commands

def check_command(c, room):
    """One command from the site against the options. Returns (the script's variables, None) or (None, why). Pure."""
    if not isinstance(c, dict) or set(c.keys()) != FIELDS or c.get('device') != DEVICE or c.get('section') is not None:
        return None, 'bad_command'
    if not isinstance(c.get('id'), str) or not ID_RE.match(c['id']) or not isinstance(c.get('entity'), str):
        return None, 'bad_command'
    ent, kind, v = c['entity'], c.get('kind'), c.get('value')
    if ent not in room['roles']:
        return None, 'not_listed'
    role = room['roles'][ent]

    def num(x, lo, hi):
        return isinstance(x, int) and not isinstance(x, bool) and lo <= x <= hi

    if kind in ('power', 'brightness', 'color'):
        ok = role in ('pc_zone', 'room_light') and (
            (kind == 'power' and v in ('on', 'off')) or (kind == 'brightness' and num(v, 1, 100)) or
            (kind == 'color' and isinstance(v, list) and len(v) == 3 and all(num(x, 0, 255) for x in v)))
        return ({'action': kind, 'value': v, 'entity': ent}, None) if ok else (None, 'bad_command')
    ok = (kind == 'look' and role == 'look' and isinstance(v, str) and 0 < len(v) <= OPTION_LEN) or \
         (kind == 'idle' and role == 'idle_dim' and v in ('on', 'off')) or \
         (kind == 'idle_minutes' and role == 'idle_minutes' and num(v, IDLE[0], IDLE[1]))
    return ({'action': kind, 'value': v}, None) if ok else (None, 'bad_command')


def get_json(url, tok, http):
    status, data = http('GET', url, {'Authorization': 'Bearer ' + tok}, None, TIMEOUT)
    return json.loads(data.decode('utf-8')) if status == 200 else None


def now_ok(var, ent, tok, http):
    """Whether Home Assistant can do it right now: None, or a why code. The light is there, takes color when asked for one, and the look
    is on the list this moment."""
    try:
        s = get_json(CORE + '/states/' + ent, tok, http)
    except Exception:
        return 'busy'
    if not isinstance(s, dict) or s.get('state') in (None, 'unavailable'):
        return 'ha_unreachable'
    a = s.get('attributes') or {}
    if var['action'] == 'color' and takes_color(a) is False:
        return 'bad_command'
    if var['action'] == 'look' and var['value'] not in look_options(a):
        return 'bad_command'
    return None


def call_script(room, var, tok, http):
    """The one call this job can make. None, or a why code. Never tried again."""
    try:
        status, _ = http('POST', CORE + '/services/script/' + room['script'], {'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'},
                         json.dumps(var).encode('utf-8'), SCRIPT_TIMEOUT)
    except Exception:
        return 'busy'   # no answer in time: it may still finish, and the next reading shows it
    return None if 200 <= status < 300 else 'no_script' if status == 404 else 'ha_refused'


def settled(var, s):
    """Whether the state Home Assistant reads now fits what was asked: None, or a why code. Only what can be told for certain. Pure."""
    st = s.get('state') if isinstance(s, dict) else None
    if st in (None, 'unavailable'):
        return 'ha_unreachable'
    a, v = var['action'], var['value']
    if a in ('power', 'idle'):
        return None if st == v else 'not_changed'
    if a in ('brightness', 'color'):
        return None if st == 'on' else 'not_changed'
    if a == 'idle_minutes':
        return None if whole(st) == v else 'not_changed'
    return None


def carry(cmds, room, tok, http, asked, clock=time.time, sleep=time.sleep):
    """Carry the commands out in order, one at a time. Returns the results to post. asked: when the site was asked."""
    results, ran = [], []
    for c in cmds[:MAX_COMMANDS]:
        cid = c.get('id') if isinstance(c, dict) and isinstance(c.get('id'), str) and ID_RE.match(c['id']) else None
        if not cid:
            continue   # not answerable: the site closes it
        var, why = check_command(c, room)
        if not why and clock() - asked > START_S:
            why = 'busy'
        why = why or now_ok(var, c['entity'], tok, http) or call_script(room, var, tok, http)
        r = {'id': cid, 'ok': not why}
        if why:
            r['why'] = why
        else:
            ran.append((c['entity'], var, r))
        results.append(r)
    if not ran:
        return results
    sleep(READBACK_S)
    try:
        states = get_json(CORE + '/states', tok, http)
    except Exception:
        states = None
    if not isinstance(states, list):
        return results
    by = {s.get('entity_id'): s for s in states if isinstance(s, dict)}
    last = {ent: r['id'] for ent, _, r in ran}
    for ent, var, r in ran:
        why = settled(var, by.get(ent)) if last[ent] == r['id'] else None   # an earlier change to the same light was replaced, not lost
        if why:
            r['ok'], r['why'] = False, why
    back = [it for it in items(states, room, clock()) if it['role'] != 'last_active']
    if back:
        results[-1]['room'] = back
    return results


def batch(site, room, tok, http, clock=time.time, sleep=time.sleep):
    """Ask the site once and carry out what it hands over. Returns the Log line, or None. Never raises, never tries a command again."""
    hdr = {'User-Agent': UA, 'Accept': 'application/json'}
    asked = clock()
    try:
        status, data = http('GET', site + '/commands?device=' + DEVICE, hdr, None, TIMEOUT)
        ans = json.loads((data or b'null').decode('utf-8')) if 200 <= status < 300 else None
    except Exception:
        return None
    if not isinstance(ans, dict) or set(ans.keys()) != {'ok', 'commands'} or ans.get('ok') is not True or not isinstance(ans.get('commands'), list):
        WORK['quiet_until'] = asked + QUIET_S
        return None
    cmds = [c for c in ans['commands'] if isinstance(c, dict) and c.get('device') == DEVICE]
    if not cmds:
        return None
    try:
        results = carry(cmds, room, tok, http, asked, clock, sleep)
        if not results:
            return None

        def post(rs):
            return http('POST', site + '/commands/done', dict(hdr, **{'Content-Type': 'application/json'}), json.dumps({'v': 1, 'results': rs}, separators=(',', ':')).encode('utf-8'), TIMEOUT)[0]

        st = post(results)
        if st == 400 and any('room' in r for r in results):   # the reading was refused, not the answers: send those alone
            st = post([{k: v for k, v in r.items() if k != 'room'} for r in results])
        return 'pc room: %d commands, %d done, site answered %d' % (len(results), sum(1 for r in results if r['ok']), st)
    except Exception as e:
        return 'pc room: a change was not finished (%s)' % type(e).__name__


def run(cfg, now, http, start=None):
    """Every 5 seconds: start one batch on the job's own thread unless the last is still working. Returns at once."""
    if cfg.get('fresh') or WORK['room'] is None:
        WORK['room'] = read_option(cfg)[0] or False   # collector.py says the Log line once, at start
    room, site, tok = WORK['room'], site_base(cfg), token()
    t = WORK['thread']
    if not room or not site or not tok or now < WORK['quiet_until'] or (t is not None and t.is_alive()):
        return {}

    def work():
        line = batch(site, room, tok, http)
        if line:
            log(line)

    t = threading.Thread(target=work, name='pc-room', daemon=True)
    WORK['thread'] = t
    (start or threading.Thread.start)(t)
    return {}
