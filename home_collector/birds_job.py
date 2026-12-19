#!/usr/bin/env python3
"""The Home collector's birds job (add-on 1.0.81, roadmap Birds, the feeder camera, step 1.1, 12/19/26).
collector.py's JOBS entry 'birds' calls run() every 30 seconds on the slow thread.

Read only on Home Assistant. Options:
  birds_event   the Birdfy integration's bird-visit event entity (event.backyard_garden_bird_visit). Blank: the job is off.
  birds_photo   its last-visit image entity (image.backyard_garden_last_visit_photo). Blank: no photos.
  birds_clips   false sends the photo and words without the clip (default true).
  birds_battery the camera's battery sensor (sensor.backyard_garden_battery, %; it updates only when the camera wakes). Its level
                and reading time go to <site>/birds/battery as { v: 1, level, at } when they change, and at most hourly otherwise.
                Blank: none. Needs birds_event set, like the rest of the job.
Each run reads the event entity's history since the last visit it saw (GET /history/period, so two visits inside one run are both
caught), and for each new visit:
  - its words from the event's attributes: species, species_en, confidence, candidates, bird_count, visit_time, each cleaned here
    (a short plain name or nothing; a confidence from 0 to 1, a percent turned into one);
  - its event id: the image entity's event_id when the image still shows this visit (same visit_time), else the last part of
    video_url, else a stand-in from the visit time;
  - its photo (GET /image_proxy/<birds_photo>), only while the image entity still shows this visit, a JPEG of at most PHOTO_MAX,
    kept in this add-on's own state folder until the site has it;
  - its clip (GET the event's video_url, which must be /api/birdfy_connect/video/<camera>/<event>), at most CLIP_MAX, redirects
    refused, fetched when it is sent.
It posts to theleases.org (src/birds.js), in order, each visit once:
  POST <site>/birds/visit           { v: 1, event_id, at, species, species_en, confidence, candidates, bird_count }
  POST <site>/birds/photo/<event>   the JPEG
  POST <site>/birds/clip/<event>    the MP4
The visit's answer says which files the site still needs. Never sent: an entity id, a Home Assistant address, the video_url, a
token. The site takes visits only while cameras are allowed on Site Status (403 otherwise): a 403 or 404 is asked again after
RETRY_FIRST_S, then twice as long each time, up to RETRY_MAX_S, as the detection job does. Visits wait in the job's state until the
site takes them (at most MAX_QUEUE, none older than KEEP_S); a visit the site refuses as malformed (400) is dropped with a log line.
Python 3 standard library only.
"""
import hashlib
import json
import os
import re
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

CORE = 'http://supervisor/core/api'
UA = 'lease-home-collector/birds-1'
EVENT_ENTITY_RE = re.compile(r'^event\.[a-z0-9_]{1,80}$')
SENSOR_ENTITY_RE = re.compile(r'^sensor\.[a-z0-9_]{1,80}$')
BATTERY_EVERY_S = 3600
IMAGE_ENTITY_RE = re.compile(r'^image\.[a-z0-9_]{1,80}$')
EVENT_ID_RE = re.compile(r'^[A-Za-z0-9_-]{1,80}$')
VIDEO_RE = re.compile(r'^/api/birdfy_connect/video/[A-Za-z0-9_.-]{1,80}/([A-Za-z0-9_-]{1,80})$')
NAME_EXTRA = set(" '.,()-")
PHOTO_MAX = 3 * 1024 * 1024
CLIP_MAX = 25 * 1024 * 1024
MAX_QUEUE = 50
MAX_NEW = 20          # visits taken from one history read
MAX_SEND = 5          # visits sent in one run
KEEP_S = 86400
FIRST_LOOK_S = 3600   # the first run looks back an hour
CLIP_TRIES = 3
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


def stamp(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def name(v):
    """A short plain species name (letters, spaces and ' . , ( ) -, starting with a letter, at most 60), else None. Pure."""
    if not isinstance(v, str):
        return None
    t = ' '.join(v.split())
    if not t or len(t) > 60 or not t[0].isalpha():
        return None
    for ch in t:
        if not (ch.isalpha() or ch in NAME_EXTRA or unicodedata.category(ch).startswith('M')):
            return None
    return t


def confidence(v):
    """A confidence from 0 to 1 (a percent from above 1 to 100 is divided by 100), else None. Pure."""
    if isinstance(v, bool):
        return None
    if not isinstance(v, (int, float)):
        try:
            v = float(v)
        except (TypeError, ValueError):
            return None
    if v != v or v < 0 or v > 100:
        return None
    return round(v / 100.0 if v > 1 else float(v), 3)


def candidates(v):
    """Birdfy's other guesses as [{name, confidence}], at most 5; anything unclear is skipped. Pure."""
    out = []
    for c in v if isinstance(v, list) else []:
        if isinstance(c, dict):
            n = name(c.get('species_en')) or name(c.get('name')) or name(c.get('species'))
            cc = confidence(c.get('confidence')) if c.get('confidence') is not None else None
        else:
            n, cc = name(c), None
        if n:
            out.append({'name': n, 'confidence': cc})
        if len(out) >= 5:
            break
    return out


def count(v):
    return v if isinstance(v, int) and not isinstance(v, bool) and 0 <= v <= 50 else None


def event_key(attrs, image, when):
    """The visit's event id. Pure."""
    a = image.get('attributes') if isinstance(image, dict) and isinstance(image.get('attributes'), dict) else {}
    eid = a.get('event_id')
    if isinstance(eid, (int, str)) and EVENT_ID_RE.match(str(eid)) and iso(a.get('visit_time')) == when:
        return str(eid)
    m = VIDEO_RE.match(str(attrs.get('video_url') or ''))
    if m:
        return m.group(1)
    return 'v' + hashlib.sha256(('birdfy|' + when).encode('utf-8')).hexdigest()[:24]


def visits_from(history, mark):
    """The new visits in a history answer, oldest first: [(when, attrs)] with when after mark. Pure."""
    rows = history[0] if isinstance(history, list) and history and isinstance(history[0], list) else []
    out, seen = [], set()
    for s in rows:
        if not isinstance(s, dict) or s.get('state') in (None, 'unavailable', 'unknown'):
            continue
        attrs = s.get('attributes') if isinstance(s.get('attributes'), dict) else {}
        when = iso(attrs.get('visit_time')) or iso(s.get('state')) or iso(s.get('last_changed'))
        changed = iso(s.get('state')) or iso(s.get('last_changed'))
        if not when or not changed or (mark and changed <= mark) or changed in seen:
            continue
        seen.add(changed)
        out.append((changed, when, attrs))
    out.sort(key=lambda x: x[0])
    return out[:MAX_NEW]


def body_of(key, when, attrs):
    """The visit post: nothing but the cleaned words. Pure."""
    return {'v': 1, 'event_id': key, 'at': when, 'species': name(attrs.get('species')), 'species_en': name(attrs.get('species_en')),
            'confidence': confidence(attrs.get('confidence')) if attrs.get('confidence') is not None else None,
            'candidates': candidates(attrs.get('candidates')), 'bird_count': count(attrs.get('bird_count'))}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


def fetch_capped(url, headers, cap, timeout=60):
    """GET url with no redirects; (status, bytes), bytes None when over cap. Never raises for HTTP errors."""
    opener = urllib.request.build_opener(NoRedirect)
    req = urllib.request.Request(url, method='GET', headers=headers)
    try:
        with opener.open(req, timeout=timeout) as r:
            data = r.read(cap + 1)
            return r.status, (data if len(data) <= cap else None)
    except urllib.error.HTTPError as e:
        return e.code, b''
    except (OSError, ValueError):
        return 0, b''


def files_dir(cfg):
    return os.path.join(cfg.get('state_dir') or '/data/jobs', 'birds')


def drop_files(cfg, item):
    p = item.get('photo')
    if p:
        try:
            os.remove(os.path.join(files_dir(cfg), p))
        except OSError:
            pass


def post_json(http, url, body):
    try:
        st, data = http('POST', url, {'Content-Type': 'application/json', 'User-Agent': UA}, json.dumps(body, separators=(',', ':')).encode('utf-8'), 20)
    except (OSError, ValueError):
        return 0, None
    try:
        return st, json.loads((data or b'null').decode('utf-8'))
    except ValueError:
        return st, None


def post_bytes(http, url, kind, data, timeout):
    try:
        st, _ = http('POST', url, {'Content-Type': kind, 'User-Agent': UA}, data, timeout)
        return st
    except (OSError, ValueError):
        return 0


def run(cfg, now, http, fetch=None):
    fetch = fetch or fetch_capped
    state = dict(cfg.get('state')) if isinstance(cfg.get('state'), dict) else {}
    lines = []
    if cfg.get('fresh'):
        state.pop('off_until', None)
        state.pop('off_n', None)
    ev, img = str(cfg.get('birds_event') or '').strip(), str(cfg.get('birds_photo') or '').strip()
    clips = cfg.get('birds_clips') is not False
    sig = '%s|%s|%s' % (bool(EVENT_ENTITY_RE.match(ev)), bool(IMAGE_ENTITY_RE.match(img)) if img else '-', clips)
    if sig != state.get('found'):
        state['found'] = sig
        if not EVENT_ENTITY_RE.match(ev):
            lines.append('birds: birds_event must be an event entity (event.something); nothing is read')
        else:
            lines.append('birds: watching the feeder' + ('' if img and IMAGE_ENTITY_RE.match(img) else ', no photos (birds_photo is blank or not an image entity)') + ('' if clips else ', no clips'))
    if img and not IMAGE_ENTITY_RE.match(img):
        img = ''
    site, tok = site_base(cfg), token()
    if not EVENT_ENTITY_RE.match(ev) or not site or not tok:
        if EVENT_ENTITY_RE.match(ev):
            lines = ['birds: the site link or the Supervisor token is missing']
        return finish(state, lines)
    ha = {'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'}
    queue = [q for q in (state.get('queue') or []) if isinstance(q, dict) and (secs(q.get('at') or '') or 0) >= now - KEEP_S]
    for q in (state.get('queue') or []):
        if isinstance(q, dict) and q not in queue:
            drop_files(cfg, q)

    # ---- read: the event's history since the mark, and the image entity
    mark = state.get('mark') or stamp(now - FIRST_LOOK_S)
    start = stamp((secs(mark) or now) + 1)
    url = CORE + '/history/period/' + urllib.parse.quote(start) + '?' + urllib.parse.urlencode({'filter_entity_id': ev}) + '&skip_initial_state'
    try:
        st, data = http('GET', url, ha)
        hist = json.loads((data or b'null').decode('utf-8')) if 200 <= st < 300 else None
    except (OSError, ValueError):
        hist = None
    new = visits_from(hist, state.get('mark')) if hist is not None else []
    if hist is not None and not state.get('mark'):
        state['mark'] = mark
    image = None
    if new and img:
        try:
            st, data = http('GET', CORE + '/states/' + img, ha)
            image = json.loads((data or b'null').decode('utf-8')) if 200 <= st < 300 else None
        except (OSError, ValueError):
            image = None
    have = set(q.get('key') for q in queue)
    for changed, when, attrs in new:
        state['mark'] = changed
        key = event_key(attrs, image, when)
        if key in have:
            continue
        have.add(key)
        item = {'key': key, 'at': when, 'body': body_of(key, when, attrs), 'stage': 'visit'}
        ia = image.get('attributes') if isinstance(image, dict) and isinstance(image.get('attributes'), dict) else {}
        if img and iso(ia.get('visit_time')) == when:
            st, pic = fetch(CORE + '/image_proxy/' + img, {'Authorization': 'Bearer ' + tok}, PHOTO_MAX)
            if st == 200 and pic and pic[:2] == b'\xff\xd8':
                os.makedirs(files_dir(cfg), exist_ok=True)
                fn = key + '.jpg'
                with open(os.path.join(files_dir(cfg), fn), 'wb') as f:
                    f.write(pic)
                item['photo'] = fn
        m = VIDEO_RE.match(str(attrs.get('video_url') or ''))
        if clips and m:
            item['clip'] = attrs['video_url'][len('/api'):]
        queue.append(item)
    while len(queue) > MAX_QUEUE:
        drop_files(cfg, queue.pop(0))

    # ---- the battery
    bat = str(cfg.get('birds_battery') or '').strip()
    if SENSOR_ENTITY_RE.match(bat) and now >= float(state.get('off_until') or 0):
        battery(http, ha, site, bat, state, lines, now)

    # ---- send
    sent = 0
    if queue and now >= float(state.get('off_until') or 0):
        keep = []
        for i, q in enumerate(queue):
            if sent >= MAX_SEND or state.get('stop'):
                keep.extend(queue[i:])
                break
            done = send_one(cfg, http, fetch, site, tok, q, lines, state, now)
            sent += 1
            if done:
                drop_files(cfg, q)
            else:
                keep.append(q)
        state.pop('stop', None)
        queue = keep
        cfg['outcome'] = 'sent %d, waiting %d' % (sent, len(queue))
    state['queue'] = queue
    return finish(state, lines)


def battery_reading(s):
    """(level, at) from the battery sensor's state, else None. Pure."""
    if not isinstance(s, dict):
        return None
    try:
        level = float(s.get('state'))
    except (TypeError, ValueError):
        return None
    at = iso(s.get('last_updated')) or iso(s.get('last_changed'))
    if level != level or level < 0 or level > 100 or not at:
        return None
    return round(level, 1), at


def battery(http, ha, site, sensor, state, lines, now):
    try:
        st, data = http('GET', CORE + '/states/' + sensor, ha)
        r = battery_reading(json.loads((data or b'null').decode('utf-8'))) if 200 <= st < 300 else None
    except (OSError, ValueError):
        r = None
    if not r:
        return
    sig = '%s|%s' % r
    if sig == state.get('bat_sig') and now - float(state.get('bat_at') or 0) < BATTERY_EVERY_S:
        return
    st, _ = post_json(http, site + '/birds/battery', {'v': 1, 'level': r[0], 'at': r[1]})
    if st == 200:
        state['bat_sig'], state['bat_at'] = sig, now
    elif st in (403, 404):
        refused(state, st, lines, now)


def refused(state, st, lines, now):
    n = int(state.get('off_n') or 0)
    wait = retry_after(n)
    state['off_until'], state['off_n'], state['stop'] = now + wait, n + 1, True
    why = 'is not taking cameras (allow them on Site Status)' if st == 403 else 'does not take feeder visits'
    lines.append('birds: the site %s (%d); trying again in %s' % (why, st, wait_words(wait)))


def send_one(cfg, http, fetch, site, tok, q, lines, state, now):
    """Move one visit along: visit, then photo, then clip. True when the site has all it will get."""
    key = q['key']
    if q.get('stage') == 'visit':
        st, ans = post_json(http, site + '/birds/visit', q['body'])
        if st in (403, 404):
            refused(state, st, lines, now)
            return False
        if st == 400:
            lines.append('birds: the site refused a visit as malformed (%s); it is dropped' % ((ans or {}).get('message') or '400')[:120])
            return True
        if st != 200 or not isinstance(ans, dict):
            return False
        if state.pop('off_n', None):
            lines.append('birds: visits are going again')
        need = ans.get('need') if isinstance(ans.get('need'), dict) else {}
        if not need.get('photo'):
            drop_files(cfg, q)
            q.pop('photo', None)
        if not need.get('clip'):
            q.pop('clip', None)
        q['stage'] = 'files'
    if q.get('photo'):
        try:
            with open(os.path.join(files_dir(cfg), q['photo']), 'rb') as f:
                pic = f.read(PHOTO_MAX + 1)
        except OSError:
            pic = None
        if pic and len(pic) <= PHOTO_MAX:
            st = post_bytes(http, site + '/birds/photo/' + key, 'image/jpeg', pic, 60)
            if st in (403, 404):
                refused(state, st, lines, now)
                return False
            if st not in (200, 400, 409, 413):
                return False
        drop_files(cfg, q)
        q.pop('photo', None)
    if q.get('clip'):
        st, clip = fetch(CORE + q['clip'], {'Authorization': 'Bearer ' + tok}, CLIP_MAX, 120)
        if st == 200 and clip:
            st = post_bytes(http, site + '/birds/clip/' + key, 'video/mp4', clip, 180)
            if st in (403, 404):
                refused(state, st, lines, now)
                return False
            if st in (200, 400, 409, 413):
                q.pop('clip', None)
                return True
        elif st == 200 and clip is None:
            lines.append('birds: a clip was over %d MB and is not sent' % (CLIP_MAX // (1024 * 1024)))
            q.pop('clip', None)
            return True
        q['clip_tries'] = int(q.get('clip_tries') or 0) + 1
        if q['clip_tries'] >= CLIP_TRIES:
            lines.append('birds: a clip could not be read from Home Assistant (%s); sent without it' % st)
            q.pop('clip', None)
            return True
        return False
    return True


def finish(state, lines):
    state['log'] = lines
    for line in lines:
        print('[home-collector] ' + line, flush=True)
    return state
