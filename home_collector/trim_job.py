#!/usr/bin/env python3
"""The Home collector's Trim Lights controls (roadmap R-0645 step 2.4, PR 2 of 2; add-on 1.0.65). collector.py's JOBS entry 'trim'
calls run() every 5 seconds on the fast path while push_url is set; it asks the site only when the entities option lists a
led_controller with a script, so a house without one makes no call at all.

The site keeps the command (src/device-queue.js) and this job carries it into the house, the Lidarr way:
  GET  <site>/commands       { ok, commands: [{ id, device, entity, kind, value, section }] }
  POST <site>/commands/done  { v: 1, results: [{ id, ok, why?, led? }] }

Every command is checked here again, whatever the site said, and refused (why bad_command) unless:
  - it is exactly those six fields, device 'trim', id 'dc-' and 19 digits;
  - entity is listed in the entities option with kind led_controller AND a script (why not_listed / no_script otherwise);
  - kind is on KINDS and its value is the shape that kind takes (on or off, a look the controller reports, 1 to its cap, an effect
    on EFFECTS, [r, g, b], a time HH:MM), and a section kind names a section the controller reports.
Then the one call is script.turn_on on that controller's own listed script, with variables { action, value, section } and nothing
else (04.30's script turns them into WLED and helper calls). Nothing from the site is ever a service name, an entity or a template.
After the call the job reads the controller's template sensor once more (READBACK_S later) and sends its state back as led, the
same fields the push sends (collector.led_of), so the page shows what Home Assistant reads, never the tap.

What leaves this machine: the command id, ok, a why code from WHY, and led. Never an entity id, a token or an address.
Python 3 standard library only.
"""
import json
import os
import re
import sys
import time

UA = 'lease-home-collector/trim-1'
CORE = 'http://supervisor/core/api'
TIMEOUT = 10
MAX_COMMANDS = 10
READBACK_S = 1.5
QUIET_S = 60            # after the site refuses or cannot be reached, wait this long before asking again
FIELDS = {'id', 'device', 'entity', 'kind', 'value', 'section'}
ID_RE = re.compile(r'^dc-\d{19}$')
ENTITY_RE = re.compile(r'^sensor\.[a-z0-9_]{1,80}$')
SCRIPT_RE = re.compile(r'^script\.[a-z0-9_]{1,80}$')
SECTION_RE = re.compile(r'^[a-z0-9_]{1,30}$')
HHMM_RE = re.compile(r'^([01][0-9]|2[0-3]):[0-5][0-9]$')
KINDS = ('power', 'look', 'back_to_schedule', 'brightness', 'effect', 'color', 'section', 'section_look', 'schedule', 'off_time', 'holidays')
EFFECTS = ('Solid', 'Breathe', 'Chase', 'Twinkle', 'Rainbow', 'Fireworks')   # the site's EFFECTS (src/trim-lights.js)
WHY = ('bad_command', 'not_listed', 'no_script', 'ha_unreachable', 'ha_refused', 'not_changed', 'busy', 'cannot_tell')   # the site's WHY (src/device-queue.js)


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


def controllers(opts):
    """{sensor entity: script entity or None} for every led_controller in the entities option. Pure."""
    out = {}
    for e in opts.get('entities') or []:
        if not isinstance(e, dict) or e.get('kind') != 'led_controller':
            continue
        eid = str(e.get('entity') or '').strip().lower()
        if not ENTITY_RE.match(eid):
            continue
        sc = str(e.get('script') or '').strip().lower()
        out[eid] = sc if SCRIPT_RE.match(sc) else None
    return out


def _int(v):
    return isinstance(v, int) and not isinstance(v, bool)


def check_command(c, ctl, led=None):
    """One command from the site, checked. ctl: controllers(). led: the controller's state now (its presets, sections and cap), or
    None when it could not be read (then a look or section is refused). Returns (call, None) with the script and its variables, or
    (None, why). Pure."""
    if not isinstance(c, dict) or set(c.keys()) != FIELDS:
        return None, 'bad_command'
    if not isinstance(c.get('id'), str) or not ID_RE.match(c['id']) or c.get('device') != 'trim' or c.get('kind') not in KINDS:
        return None, 'bad_command'
    ent = c.get('entity')
    if not isinstance(ent, str) or ent not in ctl:
        return None, 'not_listed'
    if not ctl[ent]:
        return None, 'no_script'
    kind, v, sec = c['kind'], c.get('value'), c.get('section')
    led = led if isinstance(led, dict) else {}
    looks = [p.get('name') for p in (led.get('presets') or []) if isinstance(p, dict) and isinstance(p.get('name'), str)]
    secs = [s.get('id') for s in (led.get('sections') or []) if isinstance(s, dict)]
    if kind in ('section', 'section_look'):
        if not isinstance(sec, str) or not SECTION_RE.match(sec) or sec not in secs:
            return None, 'bad_command'
    elif sec is not None:
        return None, 'bad_command'
    ok = False
    if kind in ('power', 'section', 'schedule', 'holidays'):
        ok = isinstance(v, bool)
    elif kind == 'back_to_schedule':
        ok = v is None
    elif kind == 'look':
        ok = isinstance(v, str) and v in looks
    elif kind == 'section_look':
        ok = v == '' or (isinstance(v, str) and v in looks)
    elif kind == 'brightness':
        cap = led.get('brightness_cap')
        cap = cap if _int(cap) and 1 <= cap <= 100 else 100
        ok = _int(v) and 1 <= v <= cap
    elif kind == 'effect':
        ok = v in EFFECTS
    elif kind == 'color':
        ok = isinstance(v, list) and len(v) == 3 and all(_int(x) and 0 <= x <= 255 for x in v)
    elif kind == 'off_time':
        ok = isinstance(v, str) and bool(HHMM_RE.match(v))
    if not ok:
        return None, 'bad_command'
    return {'script': ctl[ent], 'variables': {'action': kind, 'value': v, 'section': sec or ''}}, None


def read_led(tok, entity, http):
    """The controller sensor's attributes as the push sends them (collector.led_of), or None."""
    try:
        status, data = http('GET', CORE + '/states/' + entity, {'Authorization': 'Bearer ' + tok}, None, TIMEOUT)
        if status != 200:
            return None
        j = json.loads(data.decode('utf-8'))
    except Exception:
        return None
    attrs = j.get('attributes') if isinstance(j, dict) else None
    if not isinstance(attrs, dict):
        return None
    try:
        # led_of: the one reader, so the read-back is exactly what a push would send (collector.py is __main__ in the add-on)
        f = getattr(sys.modules.get('__main__'), 'led_of', None)
        if f is None:
            import collector
            f = collector.led_of
        return f(attrs)
    except Exception:
        return None


def call_script(tok, call, http):
    """script.turn_on on the listed script with its variables. None, or a why code."""
    body = json.dumps({'entity_id': call['script'], 'variables': call['variables']}).encode('utf-8')
    try:
        status, _ = http('POST', CORE + '/services/script/turn_on', {'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'}, body, TIMEOUT)
    except Exception:
        return 'ha_unreachable'
    return None if 200 <= status < 300 else 'ha_refused'


def carry(cmds, ctl, tok, http, sleep=time.sleep):
    """Carry each command out. Returns the results to post. Never raises."""
    results, leds = [], {}
    for c in cmds[:MAX_COMMANDS]:
        cid = c.get('id') if isinstance(c, dict) and isinstance(c.get('id'), str) and ID_RE.match(c.get('id')) else None
        if not cid:
            continue   # not answerable: the site expires it
        ent = c.get('entity') if isinstance(c.get('entity'), str) else ''
        if ent in ctl and ent not in leds:
            leds[ent] = read_led(tok, ent, http)
        call, why = check_command(c, ctl, leds.get(ent))
        if why:
            results.append({'id': cid, 'ok': False, 'why': why})
            continue
        why = call_script(tok, call, http)
        if why:
            results.append({'id': cid, 'ok': False, 'why': why})
            continue
        sleep(READBACK_S)
        led = read_led(tok, ent, http)
        leds[ent] = led
        r = {'id': cid, 'ok': True}
        if led is not None:
            r['led'] = led
        results.append(r)
    return results


def run(cfg, now, http, sleep=time.sleep):
    state = dict(cfg.get('state')) if isinstance(cfg.get('state'), dict) else {}
    ctl = controllers(cfg)
    sig = '%d,%d' % (len(ctl), sum(1 for s in ctl.values() if s))
    lines = []
    if sig != state.get('found'):
        state['found'] = sig
        lines.append('trim: %d light controllers, %d with a script' % (len(ctl), sum(1 for s in ctl.values() if s)))
    if not any(ctl.values()) or now < float(state.get('quiet_until') or 0):
        state['log'] = lines
        return state
    site, tok = site_base(cfg), token()
    if not site or not tok:
        state['log'] = lines + ['trim: the site link or the Supervisor token is missing']
        return state
    hdr = {'User-Agent': UA, 'Accept': 'application/json'}
    try:
        status, data = http('GET', site + '/commands', hdr, None, TIMEOUT)
        ans = json.loads((data or b'null').decode('utf-8')) if 200 <= status < 300 else None
    except (OSError, ValueError):
        status, ans = 0, None
    if not isinstance(ans, dict) or set(ans.keys()) != {'ok', 'commands'} or ans.get('ok') is not True or not isinstance(ans.get('commands'), list):
        if status != 0 and status != 200:
            state['quiet_until'] = now + QUIET_S   # an older site (404) or a refusal: ask again in a minute
        state['log'] = lines
        return state
    cmds = [c for c in ans['commands'] if isinstance(c, dict) and c.get('device') == 'trim']
    if cmds:
        results = carry(cmds, ctl, tok, http, sleep)
        if results:
            body = json.dumps({'v': 1, 'results': results}, separators=(',', ':')).encode('utf-8')
            try:
                st, _ = http('POST', site + '/commands/done', dict(hdr, **{'Content-Type': 'application/json'}), body, TIMEOUT)
            except (OSError, ValueError):
                st = 0
            lines.append('trim: %d commands, %d done, site answered %d' % (len(results), sum(1 for r in results if r['ok']), st))
    state['log'] = lines
    for line in lines:
        print('[home-collector] ' + line, flush=True)
    return state
