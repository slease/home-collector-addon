#!/usr/bin/env python3
"""The Home collector's detection job (add-on 1.0.54, 1.0.67, roadmap R-0320 step 6.5, 11/28/26). collector.py's JOBS entry 'detect'
calls run() every 5 seconds on the fast path, like the motion job.

Read only. Each call reads Home Assistant's states (the same Supervisor proxy collector.py uses) and looks only at the sensors the
`detections` option lists, each with the words to send for it:
  detections: [{ entity, camera, label, zone, at_door }]
    entity   a binary_sensor that is on while the thing is seen: Frigate's per camera or per zone occupancy sensor
             (binary_sensor.front_porch_person_occupancy, binary_sensor.porch_package_occupancy) or the doorbell's visitor sensor
             (binary_sensor.doorbell_visitor)
    camera   the camera's name to show, typed in the options (Front Porch, Doorbell, Driveway, Street)
    label    person, car, package or doorbell
    zone     the zone's name to show, or blank
    at_door  true only for the porch cameras: those rows may make Today's At the door line. Leave it off for the street camera.
Nothing is read from Home Assistant but each listed sensor's state and last_changed. Its attributes are never read, so no
picture, snapshot, stream, camera address or face match can leave the house; the post has no field for one.

It posts to theleases.org (src/camera-events.js):
  POST <site>/detections  { v: 1, events: [{ key, camera, label, zone, door, start, end }] }
    key    the first 20 hex of sha256(entity and start), so a detection sent again updates its own row on the site
    start  when the sensor turned on (its last_changed), ISO in UTC to the second
    end    when it turned off, or null while it is still on. A sensor that turned on and off between two reads (a doorbell press
           is a few seconds) is seen by its last_changed moving while it reads off: it is sent with start and end both that time.
  Only a change to on starts a detection (1.0.67, bug b-baa4e17e): a sensor that goes unavailable or unknown and comes back (a
  doorbell rebooting for a firmware update went off, unavailable, off, and 1.0.66 counted that as a ring) starts nothing, whether
  it comes back off or on; a detection already open when it went away keeps going. A flap shorter than one read (5 seconds) that
  is never seen unavailable still reads as a press: the state and last_changed cannot tell the two apart.
  The site takes it only while the owner allows cameras on Site Status, and answers 403 otherwise; a refusal (403, 404, 400) is
  asked again after RETRY_FIRST_S, then twice as long each time, up to RETRY_MAX_S, as the motion job does. Closed detections wait
  in the job's state until the site takes them (at most MAX_QUEUE, the oldest dropped first, and none older than a day). Open ones
  go again at least every FLOOR_S, so the site can tell a package still on the porch from an add-on that stopped.
Option: detections (default empty: the job does nothing). Python 3 standard library only.
"""
import hashlib
import json
import os
import re
from datetime import datetime, timezone

CORE = 'http://supervisor/core/api'
UA = 'lease-home-collector/detect-1'
SENSOR_RE = re.compile(r'^binary_sensor\.[a-z0-9_]{1,80}$')
LABELS = ('person', 'car', 'package', 'doorbell')
NAME_RE = re.compile(r'^[A-Za-z][A-Za-z0-9 \'&-]{0,39}$')
STREET_RE = re.compile(r'\b(street|curb|road|sidewalk)\b', re.I)
MAX_SENSORS = 24
MAX_QUEUE = 200
MAX_POST = 100
FLOOR_S = 60
KEEP_S = 86400
RETRY_FIRST_S = 90
RETRY_MAX_S = 3600


def retry_after(n):
    """Seconds to wait after the n-th refusal in a row (0 for the first): 90, 180, 360 ... at most an hour. Pure."""
    return min(RETRY_MAX_S, RETRY_FIRST_S * (2 ** max(0, min(int(n), 12))))


def wait_words(s):
    s = int(s)
    if s >= 3600:
        return '1 hour'
    return '%d seconds' % s if s < 120 else '%d minutes' % round(s / 60)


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


def iso(v):
    """Home Assistant's ISO time as ISO in UTC to the second, else None. Pure."""
    if not isinstance(v, str) or not v.strip():
        return None
    try:
        d = datetime.fromisoformat(v.strip().replace('Z', '+00:00'))
    except ValueError:
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return d.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def secs(t):
    try:
        return datetime.strptime(t, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc).timestamp()
    except (TypeError, ValueError):
        return None


def name(v):
    """A short plain name from the options, else None. Pure."""
    if not isinstance(v, str):
        return None
    t = ' '.join(v.split())
    return t if NAME_RE.match(t) else None


def watch_list(opt):
    """The options' detections, checked: [{entity, camera, label, zone, door}], and how many entries were skipped. Pure."""
    out, skipped, seen = [], 0, set()
    for d in opt if isinstance(opt, list) else []:
        if not isinstance(d, dict):
            skipped += 1
            continue
        eid, cam, label = d.get('entity'), name(d.get('camera')), d.get('label')
        zone = name(d.get('zone')) if str(d.get('zone') or '').strip() else None
        bad_zone = str(d.get('zone') or '').strip() and not zone
        if not isinstance(eid, str) or not SENSOR_RE.match(eid) or eid in seen or not cam or label not in LABELS or bad_zone:
            skipped += 1
            continue
        seen.add(eid)
        door = d.get('at_door') is True and label != 'car' and not STREET_RE.search(cam) and not STREET_RE.search(zone or '')
        out.append({'entity': eid, 'camera': cam, 'label': label, 'zone': zone, 'door': door})
    return out[:MAX_SENSORS], skipped + max(0, len(out) - MAX_SENSORS)


def key_of(entity, start):
    return hashlib.sha256((entity + '|' + start).encode('utf-8')).hexdigest()[:20]


def event(w, start, end):
    return {'key': key_of(w['entity'], start), 'camera': w['camera'], 'label': w['label'], 'zone': w['zone'], 'door': w['door'], 'start': start, 'end': end}


def step(watch, states, prev, first):
    """One read: (closed events, open events, new per-sensor memory). prev: {entity: {'on', 'lc', 'start'}}. first: the job's first
    read since the add-on started (a sensor already off then sends nothing; one already on opens at its last_changed). Pure."""
    by = {}
    for s in states if isinstance(states, list) else []:
        if isinstance(s, dict) and isinstance(s.get('entity_id'), str):
            by[s['entity_id']] = s
    closed, opened, mem = [], [], {}
    for w in watch:
        eid, p = w['entity'], prev.get(w['entity']) if isinstance(prev.get(w['entity']), dict) else None
        s = by.get(eid)
        st = s.get('state') if s else None
        lc = iso(s.get('last_changed')) if s else None
        if st not in ('on', 'off') or not lc:   # unavailable or unknown: nothing starts or ends, the memory is kept, marked gone
            if p:
                mem[eid] = dict(p, gone=True)
                if p.get('start'):
                    opened.append(event(w, p['start'], None))
            continue
        gone = bool(p and p.get('gone'))   # 1.0.67: back from unavailable or unknown; that change is not a press or a start
        if st == 'on':
            if gone and p.get('start'):   # on before it went away and on again: the same detection goes on
                start = p['start']
            elif gone or (p and p.get('on') and not p.get('start') and p.get('lc') == lc):   # came back on: no start, wait for the next on
                mem[eid] = {'on': True, 'lc': lc, 'start': None}
                continue
            else:
                start = p.get('start') if p and p.get('start') and p.get('lc') == lc else lc
                if p and p.get('start') and p['start'] != start:   # it went off and on again between two reads: the old one ended
                    closed.append(event(w, p['start'], max(p['start'], lc)))
            mem[eid] = {'on': True, 'lc': lc, 'start': start}
            opened.append(event(w, start, None))
        else:
            if p and p.get('start'):
                closed.append(event(w, p['start'], max(p['start'], lc)))
            elif p and not first and not gone and not p.get('on') and p.get('lc') and p['lc'] != lc:   # off, on and off between two reads (a press)
                closed.append(event(w, lc, lc))
            mem[eid] = {'on': False, 'lc': lc}
    return closed, opened, mem


def run(cfg, now, http):
    state = dict(cfg.get('state')) if isinstance(cfg.get('state'), dict) else {}
    lines = []
    if cfg.get('fresh'):
        state.pop('off_until', None)
        state.pop('off_n', None)
    watch, skipped = watch_list(cfg.get('detections'))
    sig = '%d,%d' % (len(watch), skipped)
    if sig != state.get('found'):
        state['found'] = sig
        lines.append('detect: watching %d detection sensors' % len(watch) + (', %d entries skipped (check entity, camera, label and zone)' % skipped if skipped else ''))
    if not watch:
        state['log'] = lines
        for line in lines:
            print('[home-collector] ' + line, flush=True)
        return state
    site, tok = site_base(cfg), token()
    if not site or not tok:
        state['log'] = ['detect: the site link or the Supervisor token is missing']
        return state
    try:
        status, data = http('GET', CORE + '/states', {'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'})
        states = json.loads((data or b'null').decode('utf-8')) if 200 <= status < 300 else None
    except (OSError, ValueError):
        states = None
    if not isinstance(states, list):
        state['log'] = lines
        return state
    prev = state.get('mem') if isinstance(state.get('mem'), dict) else {}
    closed, opened, mem = step(watch, states, prev, bool(cfg.get('fresh')) or 'mem' not in state)
    state['mem'] = mem
    queue = [e for e in (state.get('queue') or []) if isinstance(e, dict)] + closed
    queue = [e for e in queue if (secs(e.get('end') or '') or 0) >= now - KEEP_S][-MAX_QUEUE:]
    state['queue'] = queue
    open_sig = json.dumps(sorted(e['key'] for e in opened))
    due = bool(queue) or (bool(opened) and (open_sig != state.get('open_sig') or now - float(state.get('sent_at') or 0) >= FLOOR_S))
    if due and now >= float(state.get('off_until') or 0):
        batch = queue[:MAX_POST]
        body = {'v': 1, 'events': batch + opened[:max(0, MAX_POST - len(batch))]}
        try:
            st, _ = http('POST', site + '/detections', {'Content-Type': 'application/json', 'User-Agent': UA}, json.dumps(body, separators=(',', ':')).encode('utf-8'), 10)
        except (OSError, ValueError):
            st = 0
        if st == 200:
            state['queue'] = queue[len(batch):]
            state['open_sig'], state['sent_at'] = open_sig, now
            if state.pop('said', None) or state.pop('off_n', None):
                lines.append('detect: posts are going again')
            cfg['outcome'] = 'sent %d' % len(body['events'])
        elif st in (400, 403, 404):
            n = int(state.get('off_n') or 0)
            wait = retry_after(n)
            state['off_until'], state['off_n'] = now + wait, n + 1
            why = 'does not take detections' if st == 404 else 'is not taking cameras (allow them on Site Status)' if st == 403 else 'refused the detections'
            lines.append('detect: the site %s (%d); trying again in %s' % (why, st, wait_words(wait)))
        elif not state.get('said'):
            state['said'] = True
            lines.append('detect: not taken (site answered %d); trying every 5 seconds' % st)
    state['log'] = lines
    for line in lines:
        print('[home-collector] ' + line, flush=True)
    return state
