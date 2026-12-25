#!/usr/bin/env python3
"""The Home collector's grow-light switch (roadmap R-0633 step 2.5, add-on 1.0.73). collector.py's JOBS entry 'growlight' calls
run() every 5 seconds on the fast path while push_url is set; it asks the site only when the plant labels found a grow light, so a
house without one makes no call at all.

The site keeps the command (src/device-queue.js, device 'plants') and this job carries it into the house, as the trim job does:
  GET  <site>/commands?device=plants   { ok, commands: [{ id, device, entity, kind, value, section }] }
  POST <site>/commands/done            { v: 1, results: [{ id, ok, why?, light? }] }

THE ALLOWLIST is this job's own, never the site's: every ALLOW_EVERY_S it asks Home Assistant for the plant_ labels (collector.py's
PLANT_TEMPLATE and parse_plants, the same reading the push uses) and the states, and keeps only the entities with_plants picks as a
spot's light (a switch.* or light.*, the main one on a labeled device), less any entity the entities option lists under another
kind. So a reptile tank's heater and lamp, which are listed under their own kinds, are never on it, even if someone puts a plant label on
them, and no other switch in the house is either.

Every command is checked here again, whatever the site said, and refused (why bad_command) unless it is exactly those six fields,
device 'plants', id 'dc-' and 19 digits, kind 'power', value 'on' or 'off' and section null; an entity not on the allowlist is
refused with why not_listed. Then the one call is switch.turn_on or turn_off (light.* for a light) on that entity and nothing else.
After the call the job reads the entity's state back (READBACK_S later) and sends it as light ('on' or 'off'), so the page shows
what Home Assistant reads, never the tap; a light that did not change is ok false with why not_changed and its real state.

What leaves this machine: the command id, ok, a why code from WHY, and light. Never an entity id, a token or an address.
Python 3 standard library only.
"""
import json
import os
import re
import sys
import time

VERSION = '1.0.100'
UA = 'lease-home-collector/growlight-1'
CORE = 'http://supervisor/core/api'
TIMEOUT = 10
MAX_COMMANDS = 10
READBACK_S = 1.5
QUIET_S = 60            # after the site refuses or cannot be reached, wait this long before asking again
ALLOW_EVERY_S = 300     # how often the allowlist is read again from Home Assistant's labels
FIELDS = {'id', 'device', 'entity', 'kind', 'value', 'section'}
ID_RE = re.compile(r'^dc-\d{19}$')
LIGHT_RE = re.compile(r'^(switch|light)\.[a-z0-9_]{1,80}$')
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


def collector():
    """collector.py, which is __main__ in the add-on (or importable beside this file in a test)."""
    m = sys.modules.get('__main__')
    if m is not None and hasattr(m, 'with_plants') and hasattr(m, 'PLANT_TEMPLATE'):
        return m
    import collector as c
    return c


def listed_ids(cfg):
    """Every entity the entities option lists, under any kind. Pure."""
    out = set()
    for e in cfg.get('entities') or []:
        if isinstance(e, dict):
            eid = str(e.get('entity') or '').strip().lower()
            if eid:
                out.add(eid)
    return out


def allowlist_from(states, labeled, listed, c=None):
    """The grow lights this job may switch: entities with_plants picks with role light, a switch.* or light.*, not listed under
    another kind. Pure (c: the collector module, for with_plants)."""
    c = c or collector()
    _, meta, _ = c.with_plants(states, {}, listed, labeled)
    return sorted(e for e, m in meta.items() if m.get('role') == 'light' and LIGHT_RE.match(e) and e not in listed)


def read_allowlist(cfg, tok, http, c=None):
    """The allowlist read fresh from Home Assistant (the plant labels and the states), or None when Home Assistant did not answer."""
    c = c or collector()
    auth = {'Authorization': 'Bearer ' + tok}
    try:
        st, data = http('POST', CORE + '/template', dict(auth, **{'Content-Type': 'application/json'}), json.dumps({'template': c.PLANT_TEMPLATE}).encode('utf-8'), TIMEOUT)
        labeled = c.parse_plants(json.loads(data.decode('utf-8'))) if st == 200 else None
        if labeled is None:
            return None
        st, data = http('GET', CORE + '/states', auth, None, TIMEOUT)
        states = json.loads(data.decode('utf-8')) if st == 200 else None
        if not isinstance(states, list):
            return None
    except Exception:
        return None
    return allowlist_from(states, labeled, listed_ids(cfg), c)


def check_command(c, allow):
    """One command from the site, checked against the allowlist. Returns ((service, entity), None) or (None, why). Pure."""
    if not isinstance(c, dict) or set(c.keys()) != FIELDS:
        return None, 'bad_command'
    if not isinstance(c.get('id'), str) or not ID_RE.match(c['id']) or c.get('device') != 'plants' or c.get('kind') != 'power':
        return None, 'bad_command'
    if c.get('value') not in ('on', 'off') or c.get('section') is not None:
        return None, 'bad_command'
    ent = c.get('entity')
    if not isinstance(ent, str) or not LIGHT_RE.match(ent) or ent not in allow:
        return None, 'not_listed'
    return (ent.split('.')[0] + '/turn_' + c['value'], ent), None


def read_state(tok, entity, http):
    """'on' or 'off' as Home Assistant reads the entity, or None."""
    try:
        status, data = http('GET', CORE + '/states/' + entity, {'Authorization': 'Bearer ' + tok}, None, TIMEOUT)
        if status != 200:
            return None
        s = json.loads(data.decode('utf-8')).get('state')
    except Exception:
        return None
    return s if s in ('on', 'off') else None


def call_service(tok, service, entity, http):
    """The one call: <domain>/turn_on or turn_off on that entity only. None, or a why code."""
    body = json.dumps({'entity_id': entity}).encode('utf-8')
    try:
        status, _ = http('POST', CORE + '/services/' + service, {'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'}, body, TIMEOUT)
    except Exception:
        return 'ha_unreachable'
    return None if 200 <= status < 300 else 'ha_refused'


def carry(cmds, allow, tok, http, sleep=time.sleep):
    """Carry each command out. Returns the results to post. Never raises."""
    results = []
    for c in cmds[:MAX_COMMANDS]:
        cid = c.get('id') if isinstance(c, dict) and isinstance(c.get('id'), str) and ID_RE.match(c.get('id')) else None
        if not cid:
            continue   # not answerable: the site expires it
        call, why = check_command(c, allow)
        if why:
            results.append({'id': cid, 'ok': False, 'why': why})
            continue
        service, ent = call
        why = call_service(tok, service, ent, http)
        if why:
            results.append({'id': cid, 'ok': False, 'why': why})
            continue
        sleep(READBACK_S)
        got = read_state(tok, ent, http)
        r = {'id': cid, 'ok': got == c['value']}
        if got != c['value']:
            r['why'] = 'not_changed'
        if got is not None:
            r['light'] = got
        results.append(r)
    return results


def run(cfg, now, http, sleep=time.sleep):
    state = dict(cfg.get('state')) if isinstance(cfg.get('state'), dict) else {}
    lines = []
    tok = token()
    if not tok:
        state['log'] = lines
        return state
    if now >= float(state.get('allow_at') or 0):
        got = read_allowlist(cfg, tok, http)
        if got is not None:
            state['allow'] = got
            state['allow_at'] = now + ALLOW_EVERY_S
            sig = str(len(got))
            if sig != state.get('found'):
                state['found'] = sig
                lines.append('growlight: %d grow %s on the allowlist' % (len(got), 'light' if len(got) == 1 else 'lights'))
        else:
            state['allow_at'] = now + QUIET_S
    allow = [e for e in (state.get('allow') or []) if isinstance(e, str) and LIGHT_RE.match(e)]
    if not allow or now < float(state.get('quiet_until') or 0):
        state['log'] = lines
        for line in lines:
            print('[home-collector] ' + line, flush=True)
        return state
    site = site_base(cfg)
    if not site:
        state['log'] = lines + ['growlight: the site link is missing']
        return state
    hdr = {'User-Agent': UA, 'Accept': 'application/json'}
    try:
        status, data = http('GET', site + '/commands?device=plants', hdr, None, TIMEOUT)
        ans = json.loads((data or b'null').decode('utf-8')) if 200 <= status < 300 else None
    except (OSError, ValueError):
        status, ans = 0, None
    if not isinstance(ans, dict) or set(ans.keys()) != {'ok', 'commands'} or ans.get('ok') is not True or not isinstance(ans.get('commands'), list):
        if status != 0 and status != 200:
            state['quiet_until'] = now + QUIET_S   # an older site (404) or a refusal: ask again in a minute
        state['log'] = lines
        return state
    cmds = [c for c in ans['commands'] if isinstance(c, dict) and c.get('device') == 'plants']
    if cmds:
        results = carry(cmds, set(allow), tok, http, sleep)
        if results:
            body = json.dumps({'v': 1, 'results': results}, separators=(',', ':')).encode('utf-8')
            try:
                st, _ = http('POST', site + '/commands/done', dict(hdr, **{'Content-Type': 'application/json'}), body, TIMEOUT)
            except (OSError, ValueError):
                st = 0
            lines.append('growlight: %d commands, %d done, site answered %d' % (len(results), sum(1 for r in results if r['ok']), st))
    state['log'] = lines
    for line in lines:
        print('[home-collector] ' + line, flush=True)
    return state
