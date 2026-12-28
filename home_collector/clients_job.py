#!/usr/bin/env python3
"""The Home collector's router client job (roadmap R-0164 step 0.1, add-on 1.0.11). collector.py's JOBS entry 'clients' calls
run() every 15 minutes while push_url is set; the option all_router_clients (default true) false turns it off.

Read only. It reads Home Assistant's states (the same Supervisor proxy collector.py uses) and takes every device_tracker entity
whose source_type is router (the ASUSWRT integration's clients), and posts the router's client list to theleases.org:
  POST <site>/clients  { v: 1, clients: [{ mac, name, host, ip, conn, home }] }
    mac   the tracker's mac attribute, upper case with colons (AA:BB:CC:DD:EE:FF); a tracker with no valid MAC is skipped
    name  the friendly name, markup stripped, 200 characters at most, or null (also null when the name is only the MAC)
    host  the host_name attribute, the same way, or null
    ip    the ip attribute when it is on the house LAN, the option lan_prefix's /24 (its first three parts; .1 to .254), else
          null (a guest client, IPv6, blank, or lan_prefix blank, 1.0.30): the site refuses the whole post for any other address
    conn  null since 1.0.70: Home Assistant's ASUSWRT trackers carry no connection or band attribute (conn_of)
    home  the tracker's state is home (connected now)
    seen  (1.0.70) for a client not connected, the tracker's last_changed: when the router last had it
Turned-off trackers (1.0.106, bug b-affca093): Home Assistant adds every new router tracker turned off, so it has no state and the
states never show a new device. The job also asks Core's websocket for the entity registry (config/entity_registry/list, one read
command, the way halog_job.py reads the log; read in Home Assistant's source 12/28/26: it asks for no admin and gives unique_id,
which is an ASUSWRT tracker's MAC, original_name, disabled_by and created_at). Only the ASUSWRT trackers that are turned off are
kept (off_trackers); the rest of the answer, which covers the whole house, is dropped at once and never logged or sent. Each goes as
  { mac, name, host: null, ip: null, conn: null, home: false, off: true, added }
    off    it has no state here, so nobody can say whether it is connected
    added  when Home Assistant made it (ISO), which it does the first time the router lists the device; left out when it is not known
and the post says list: true when the registry was read, false when it could not be (no answer, or over LIST_CAP). A site from before
this answers 400: the old shape goes at once instead, and the new one is offered again after OLD_SITE_S. Nothing is turned on.
At most MAX_CLIENTS, by MAC, those with a state first. The site side is its own route (src/, R-0164); until it is deployed the site answers 404, which is
logged once an hour and is not an error. The log carries counts only, never a MAC, a name or an address, and so does this job's
state (/data/jobs/clients.json). The ASUSWRT attribute names are from Home Assistant's docs and memory, not checked against a
live Home Assistant; conn is null (1.0.70: checked against Home Assistant's source, which has no such attribute).

Python 3 standard library only.
"""
import importlib.util
import json
import os
import re
from datetime import datetime, timezone

CORE = 'http://supervisor/core/api'
MAX_CLIENTS = 500
UA = 'lease-home-collector/clients-1'
SAY_404_S = 3600
LIST_CAP = 12 * 1024 * 1024   # the registry's whole answer: a large house is 2 to 4 MB
OLD_SITE_S = 6 * 3600
MAC_RE = re.compile(r'^[0-9A-F]{2}([:-]?)[0-9A-F]{2}(\1[0-9A-F]{2}){4}$')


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


def norm_mac(v):
    """A MAC as AA:BB:CC:DD:EE:FF, else None. Colons, dashes or none at all are read. Pure."""
    if not isinstance(v, str):
        return None
    t = v.strip().upper()
    if not MAC_RE.match(t):
        return None
    h = re.sub(r'[:-]', '', t)
    return ':'.join(h[i:i + 2] for i in range(0, 12, 2))


def clean(v, n):
    """Short plain text, else None. A text that is only a MAC is None (an unnamed client is often named by its MAC). Pure."""
    if not isinstance(v, str):
        return None
    t = ' '.join(re.sub(r'[\x00-\x1f\x7f<>{}]', ' ', v).split())[:n]
    if not t or norm_mac(t) or norm_mac(t.replace('_', ':')):
        return None
    return t


PREFIX_RE = re.compile(r'^(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){2}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)$')


def lan_prefix(cfg):
    """The option lan_prefix (1.0.30), its first three parts such as 10.0.0, or None when blank, not that shape, or not a private
    range (1.0.31: 10.x, 172.16 to 172.31, 192.168). Pure."""
    v = str((cfg or {}).get('lan_prefix') or '').strip().rstrip('.')
    if not PREFIX_RE.match(v):
        return None
    a, b = (int(x) for x in v.split('.')[:2])
    return v if a == 10 or (a == 172 and 16 <= b <= 31) or (a == 192 and b == 168) else None


def clean_ip(v, prefix=None):
    """The house LAN's IPv4 address, <prefix>.1 to .254, else None: the site refuses the whole post for any other (a guest
    network client, IPv6, blank), so those go as null, and with no prefix every address does. Pure."""
    if not isinstance(v, str) or not prefix:
        return None
    m = re.match(r'^' + re.escape(prefix) + r'\.(\d{1,3})$', v.strip())
    return v.strip() if m and 1 <= int(m.group(1)) <= 254 and str(int(m.group(1))) == m.group(1) else None


def conn_of(a):
    """How the client is connected: always None since 1.0.70 (R-0164 6.3). Home Assistant's ASUSWRT trackers carry no connection,
    band or node attribute (read in its dev-branch source 12/12/26: the entity has only ip, mac and host_name, and the HTTP
    backend's node is dropped before it reaches the entity), so the guesses this read before never found anything. Pure."""
    return None


def seen_of(s):
    """For a tracker not home: when it last changed (its last_changed, ISO), the router's own last-seen time; else None. Pure."""
    if str(s.get('state') or '').lower() == 'home':
        return None
    v = s.get('last_changed')
    return v if isinstance(v, str) and re.match(r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}', v) and len(v) <= 40 else None


def clients(states, prefix=None):
    """Every router device_tracker with a valid MAC, as the post's clients, by MAC, at most MAX_CLIENTS. -> (clients, skipped
    for no MAC, left out over the cap). Pure."""
    out, seen, no_mac = [], set(), 0
    for s in states if isinstance(states, list) else []:
        if not isinstance(s, dict):
            continue
        eid = s.get('entity_id')
        a = s.get('attributes') if isinstance(s.get('attributes'), dict) else {}
        if not isinstance(eid, str) or not eid.startswith('device_tracker.') or a.get('source_type') != 'router':
            continue
        mac = norm_mac(a.get('mac'))
        if not mac:
            no_mac += 1
            continue
        if mac in seen:
            continue
        seen.add(mac)
        c = {'mac': mac, 'name': clean(a.get('friendly_name'), 200), 'host': clean(a.get('host_name'), 200),
             'ip': clean_ip(a.get('ip'), prefix), 'conn': conn_of(a), 'home': str(s.get('state') or '').lower() == 'home'}
        seen_at = seen_of(s)
        if seen_at:
            c['seen'] = seen_at   # 1.0.70: the router's last-seen time for a client not connected (the site's seen_at)
        out.append(c)
    out.sort(key=lambda c: c['mac'])
    return out[:MAX_CLIENTS], no_mac, max(0, len(out) - MAX_CLIENTS)


def added_of(v, now):
    """created_at (Unix seconds) as ISO, else None: Home Assistant gives 1970 to what it made before it kept the time. Pure."""
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not 1577836800 <= v <= now:   # 1/1/2020 to now
        return None
    return datetime.fromtimestamp(v, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def off_trackers(entries, have, now):
    """The registry's ASUSWRT trackers that are turned off, newest first, as the post's clients; have: MACs that go with a state. Pure."""
    out, seen = [], set(have)
    for e in entries if isinstance(entries, list) else []:
        if not isinstance(e, dict) or e.get('platform') != 'asuswrt' or e.get('disabled_by') not in ('integration', 'user'):
            continue
        mac = norm_mac(e.get('unique_id')) if str(e.get('entity_id') or '').startswith('device_tracker.') else None
        if not mac or mac in seen:
            continue
        seen.add(mac)
        c = {'mac': mac, 'name': clean(e.get('name'), 200) or clean(e.get('original_name'), 200), 'host': None, 'ip': None, 'conn': None, 'home': False, 'off': True}
        added = added_of(e.get('created_at'), now)
        if added:
            c['added'] = added
        out.append(c)
    out.sort(key=lambda c: (c.get('added') or '', c['mac']), reverse=True)
    return out


def read_registry(tok):
    """Home Assistant's entity registry over Core's websocket (halog_job.py's one-command read), or None. Never raises."""
    try:
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'halog_job.py')
        spec = importlib.util.spec_from_file_location('clients_ws', path)
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        return m.read_ha(tok, kind_of='config/entity_registry/list', cap=LIST_CAP)
    except Exception:
        return None


def run(cfg, now, http, registry=read_registry):
    state = dict(cfg.get('state')) if isinstance(cfg.get('state'), dict) else {}
    lines = []
    if cfg.get('all_router_clients') is False:
        if not state.get('off_said'):
            lines.append('clients: all_router_clients is off')
        state['off_said'] = True
        state['log'] = lines
        for line in lines:
            print('[home-collector] ' + line, flush=True)
        return state
    state.pop('off_said', None)
    site, tok = site_base(cfg), token()
    if not site or not tok:
        state['log'] = ['clients: the site link or the Supervisor token is missing']
        return state
    try:
        status, data = http('GET', CORE + '/states', {'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'})
        states = json.loads((data or b'null').decode('utf-8')) if 200 <= status < 300 else None
    except (OSError, ValueError):
        states = None
    if not isinstance(states, list):
        state['log'] = ['clients: Home Assistant did not answer']
        print('[home-collector] ' + state['log'][0], flush=True)
        return state
    cl, no_mac, cut = clients(states, lan_prefix(cfg))
    if not cl and not state.get('sent_any'):   # no router trackers yet: nothing to send, said once
        if not state.get('none_said'):
            lines.append('clients: no router device_tracker entities (ASUSWRT) found')
            state['none_said'] = True
        state['log'] = lines
        for line in lines:
            print('[home-collector] ' + line, flush=True)
        return state
    old = {'v': 1, 'clients': cl}
    body, off = old, None
    if now >= float(state.get('old_site') or 0):
        entries = registry(tok)
        off = off_trackers(entries, [c['mac'] for c in cl], now)[:MAX_CLIENTS - len(cl)] if isinstance(entries, list) else None
        entries = None   # the rest of the house goes no further
        body = {'v': 1, 'list': off is not None, 'clients': cl + (off or [])}
        word = 'read' if off is not None else 'could not be read'
        if word != state.get('list_said'):   # once, and again only when that changes
            lines.append("clients: Home Assistant's device list " + word + (': %d router trackers turned off' % len(off) if off is not None else ', so new devices may be missing'))
            state['list_said'] = word

    def send(b):
        try:
            return http('POST', site + '/clients', {'Content-Type': 'application/json', 'User-Agent': UA}, json.dumps(b, separators=(',', ':')).encode('utf-8'))[0]
        except (OSError, ValueError):
            return 0
    st = send(body)
    if st == 400 and body is not old:   # a site from before 1.0.106: what it knows, now
        state['old_site'], off = now + OLD_SITE_S, None
        state.pop('list_said', None)
        lines.append('clients: the site does not take turned-off trackers yet; sending the rest')
        st = send(old)
    home = sum(1 for c in cl if c['home'])
    extra = (', %d without a MAC skipped' % no_mac if no_mac else '') + (', %d left out over %d' % (cut, MAX_CLIENTS) if cut else '')
    if st == 404:   # the site's clients route is not deployed yet (R-0164): say so once an hour, not every run
        if now - float(state.get('said_404') or 0) >= SAY_404_S:
            lines.append('clients: the site has no clients route yet (404); %d clients kept on this machine' % len(cl))
            state['said_404'] = now
    else:
        state.pop('said_404', None)
        if st == 200:
            state['sent_any'] = True
        lines.append('clients: %d sent (%d home%s), site answered %d' % (len(cl), home, (', %d turned off' % len(off) if off else '') + extra, st))
    state['last'] = {'count': len(cl), 'home': home, 'code': st, 'at': now}
    state['log'] = lines
    for line in lines:
        print('[home-collector] ' + line, flush=True)
    return state
