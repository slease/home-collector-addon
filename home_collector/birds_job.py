#!/usr/bin/env python3
"""The Home collector's birds job (add-on 1.0.81, roadmap Birds, the feeder camera, step 1.1, 12/19/26; clips fixed in 1.0.85).
collector.py's JOBS entry 'birds' calls run() every 30 seconds on the slow thread.

Read only on Home Assistant. Options:
  birds_event   the Birdfy integration's bird-visit event entity (event.example_feeder_bird_visit). Blank: the job is off.
  birds_photo   its last-visit image entity (image.example_feeder_last_visit_photo). Blank: no photos.
  birds_clips   false sends the photo and words without the clip (default true).
  birds_battery the camera's battery sensor (sensor.example_feeder_battery, %; it updates only when the camera wakes). Its level
                goes to <site>/birds/battery as { v: 1, level, at, checked, charging } when the level or the charging changes, and
                at most hourly otherwise: at is since when it has read that (last_changed), checked when Home Assistant last heard
                it (last_reported, 1.0.106; left out when Home Assistant does not give it). While the camera's link is down the
                sensor is unavailable and nothing is sent. Blank: none. Needs birds_event set, like the rest of the job.
  birds_charging (1.0.106) the camera's charging binary_sensor (binary_sensor.example_feeder_charging): on is charging, off is not,
                anything else is unknown and left out. A change goes at once. Blank: none.
Each run reads the event entity's history since the last visit it saw (GET /history/period, so two visits inside one run are both
caught). Home Assistant answers one day when no end is given, so every read says its end (1.0.101, bug b-6f11ffcc: after a day with
no visit the job read the same empty day for ever): the end is now, and a longer gap is read a day at a time, at most MAX_STEPS a
run, the mark moving past an empty day only after a good read of it (read_history). For each new visit:
  - its words from the event's attributes: species, species_en, confidence, candidates, bird_count, visit_time, each cleaned here
    (a short plain name or nothing; a confidence from 0 to 1, a percent turned into one);
  - its event id: the image entity's event_id when the image still shows this visit (same visit_time), else the last part of
    video_url, else a stand-in from the visit time;
  - its photo: the integration's own photo of this visit (1.0.101: media-source://birdfy_connect/<serial>/photo/<event>, named from
    the visit's `video` attribute, resolved and read as the clip is, below, with no token to the cloud host), so a visit found late
    or behind a newer one has its own. The fallback is GET /image_proxy/<birds_photo>, only while the image entity still shows this
    visit. A JPEG of at most PHOTO_MAX, kept in this add-on's own state folder until the site has it. With no fallback a failed read
    is tried again after each of PHOTO_WAIT; the log gives only its status;
  - its clip (1.0.85, bug b-be07d39b: no visit had one): the event's video_url, else the image entity's while it shows this visit,
    else the event entity's live state while it is this visit. Taken as a path, or a full URL to Core itself (its own names, the hosts of
    HA's internal_url and external_url from GET /config, a private address or an mDNS name; any other host is shape), with a query
    of at most QUERY_MAX, as long as its path is /api/birdfy_connect/video/<camera>/<event> (an .mp4 ending allowed); it is always
    read from Core (CORE + the path and query) with the Supervisor token, never from the address's own origin. When Core answers with a redirect to an https address on a public
    host (the integration hands the camera's signed clip address over), that one hop is followed with no token and no further
    redirects. At most CLIP_MAX, fetched when it is sent. When there is no clip, the visit says why in clip_why, one fixed word:
    none (no video_url anywhere), shape (one the add-on does not read), off (birds_clips false), read (Core would not hand it
    over after a try at each of CLIP_AT, 1, 3, 10 and 30 minutes after the visit, with the last status number as clip_status) or big (over CLIP_MAX) or refused (the site could not read it as an MP4); read, big and refused go by sending the visit again
    with the word. The clip is tried 1, 3, 10 and 30 minutes after the visit; when the last try through the Supervisor's proxy
    fails, it is tried once more the other way (08, 12/20/26: every read had failed with 502): the visit's media-source id (its
    `video` attribute, media-source://birdfy_connect/<serial>/<event>) is resolved with media_source/resolve_media over
    ws://supervisor/core/websocket with the add-on's own token, and the signed path it returns (a relative /api/ path with an
    authSig query) is read straight from Core at SIGNED_BASE with no token. The log says which way a clip came; the signed query is
    never logged or sent.
  - stills from its clip (1.0.105, R-0741 2.4), for the site's bird ID: when ffmpeg is on this machine and the clip is due inside the
    site's wait, the photo goes with ?frames=1. Only when the site answers that it is holding the ID for them, and the clip was then
    taken, are they made (Stills): one ffmpeg at a time, on its own thread so nothing waits for it, one processor thread, low
    priority, stopped after STILL_KILL_S, reading only the two files written for it, which are deleted after. STILL_AT says where in
    the clip; one that looks the same as the photo or another still is left out, and at most STILLS_MAX go, on the next run. With no
    ffmpeg, a clip it cannot read or an older site, the visit goes as before.
It posts to theleases.org (src/birds.js), in order, each visit once:
  POST <site>/birds/visit           { v: 1, event_id, at, species, species_en, confidence, candidates, bird_count, clip_why }
  POST <site>/birds/photo/<event>   the JPEG
  POST <site>/birds/clip/<event>    the MP4
  POST <site>/birds/frame/<event>/<n>?of=<how many>   a still from the clip, only when the site holds the ID for it
The visit's answer says which files the site still needs. Never sent: an entity id, a Home Assistant address, the video_url, a
token. The site takes visits only while cameras are allowed on Site Status (403 otherwise): a 403 or 404 is asked again after
RETRY_FIRST_S, then twice as long each time, up to RETRY_MAX_S, as the detection job does. Visits wait in the job's state until the
site takes them (at most MAX_QUEUE, none older than KEEP_S, just under the three days the site accepts); a visit the site refuses as malformed (400) is dropped with a log line.
The job says error, not ok, when it cannot see (1.0.101): the history read failed, or after BLIND_S with no visit the event entity is
missing, unavailable, or shows a visit the history did not give (asked at most hourly).
Python 3 standard library only.
"""
import base64
import hashlib
import ipaddress
import json
import os
import re
import shutil
import socket
import subprocess
import tempfile
import threading
import time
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
CHARGING_ENTITY_RE = re.compile(r'^binary_sensor\.[a-z0-9_]{1,80}$')
IMAGE_ENTITY_RE = re.compile(r'^image\.[a-z0-9_]{1,80}$')
EVENT_ID_RE = re.compile(r'^[A-Za-z0-9_-]{1,80}$')
VIDEO_RE = re.compile(r'^/api/birdfy_connect/video/[A-Za-z0-9_.-]{1,80}/([A-Za-z0-9_-]{1,80})(?:\.mp4)?$')
VIDEO_URL_MAX = 4096     # a video_url longer than this is not read
QUERY_MAX = 2048         # nor one whose query is longer than this
CORE_NAMES = ('supervisor', 'homeassistant', 'localhost', '127.0.0.1', '::1')   # Core's own names; with HA's internal_url and external_url hosts, private addresses and mDNS names
REDIRECTS = (301, 302, 303, 307, 308)
CLIP_WHY = ('none', 'shape', 'off', 'read', 'big', 'refused')
MEDIA_RE = re.compile(r'^media-source://birdfy_connect/([A-Za-z0-9_.-]{1,80})/([A-Za-z0-9_-]{1,80})$')
PHOTO_MEDIA_RE = re.compile(r'^media-source://birdfy_connect/[A-Za-z0-9_.-]{1,80}/photo/[A-Za-z0-9_-]{1,80}$')
WS_HOST, WS_PORT, WS_PATH = 'supervisor', 80, '/core/websocket'   # Core's websocket through the Supervisor, with the add-on's own token
SIGNED_BASE = 'http://homeassistant:8123'   # Core itself on the add-on network: the signed path is read here, with no token
WS_MAX = 65536
# RFC 6455 section 1.3's fixed GUID, the same in every websocket client: public, not a secret. Written in its groups so the public
# mirror's scan for long token-like runs (tools/addon-mirror.mjs) stays strict.
WS_GUID = '-'.join(('258EAFA5', 'E914', '47DA', '95CA', 'C5AB0DC85B11'))
SIGNED_RE = re.compile(r'^/api/[A-Za-z0-9_./-]{1,300}\?(?:[^#\s]*&)?authSig=[A-Za-z0-9_.-]{10,2000}(?:&[^#\s]*)?$')
ws_open = None   # tests put a fake websocket opener here
PRIVATE_TLDS = ('local', 'lan', 'internal', 'arpa', 'localhost', 'home', 'localdomain')   # a redirect to a name under these is not followed
NAME_EXTRA = set(" '.,()-")
PHOTO_MAX = 3 * 1024 * 1024
CLIP_MAX = 25 * 1024 * 1024
MAX_QUEUE = 50
MAX_NEW = 20          # visits taken in one run; also the unsent visits past which no more are read (the mark waits, so none is lost)
STEP_S = 86400        # a gap longer than a day (and SETTLE_S) is read this much at a time
SETTLE_S = 3600       # the mark never moves past an empty stretch that ended less than this long ago
MAX_STEPS = 7         # history reads in one run; the next run goes on from there
BLIND_S = 6 * 3600    # with no visit this long, the event entity itself is asked whether the history is missing one
BLIND_EVERY_S = 3600
PHOTO_WAIT = (60, 300, 1800)   # a visit's own photo that could not be read is tried again after each of these
MAX_SEND = 5          # visits sent in one run
KEEP_S = 71 * 3600    # the site takes a visit up to three days old (KEEP_BACK_MS in src/birds.js); an hour inside it
CAUGHT_S = 3600       # a visit found this long after it happened was caught up: its clip tries count from when it was found
FIRST_LOOK_S = 3600   # the first run looks back an hour
CLIP_AT = (60, 180, 600, 1800)   # the clip is tried this many seconds after the visit (1.0.85, 08: Birdfy's cloud clip may not be ready yet)
CLIP_TRIES = len(CLIP_AT)
# 1.0.89 (bug b-11375af9): a clip whose last early try was answered 404 is asked for again, this many seconds after the visit, while the
# visit is still kept (KEEP_S). The site has its reason by then and is not told again; a clip that comes late clears it.
CLIP_LATE = (2 * 3600, 4 * 3600, 8 * 3600, 16 * 3600, 23 * 3600)
MAX_LATE = 1          # late tries in one run, after the newer visits have gone
STILLS_MAX = 2        # stills sent for a visit (FRAMES_MAX in src/birds.js)
STILL_AT = (0.15, 0.45, 0.75)   # where in the clip they are taken, as parts of its length
STILL_W = 640
STILL_CAP = 300 * 1024   # LIMITS.frame in src/birds.js
STILL_KILL_S = 10
STILL_WAIT_S = 140    # the site holds the ID 150 s (HOLD_MS); after this the stills are not worth sending
STILL_LEAD_S = 110    # a clip due later than this would come too late for them
STILLS_WAITING = 3    # visits being made or waiting to be; each holds a clip on disk
GRAY = 32             # the small gray copy, GRAY by GRAY, that two pictures are compared by
GRAY_STEP = 16        # a cell differs when it is this much lighter or darker (of 255)
GRAY_CELLS = 8        # fewer differing cells than this is the same picture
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


def core_host(h, hosts=()):
    """True when a full video_url's host is Home Assistant's Core: its own names, the hosts of its internal_url and external_url
    (hosts), a private address or an mDNS name. Pure."""
    h = (h or '').lower().strip('[]')
    if not h:
        return False
    if h in CORE_NAMES or h in hosts or h.rsplit('.', 1)[-1] == 'local':
        return True
    try:
        a = ipaddress.ip_address(h)
    except ValueError:
        return False
    return a.is_private or a.is_loopback


def clip_source(v, hosts=()):
    """(Core path with any query, event id) from a video_url, else None. A path, or a full URL to Core itself (core_host), is taken;
    only its path and query are kept, so the clip is always read from Core with the token and never from the address's own origin.
    A full URL to any other host is not taken (08's condition a). Pure."""
    s = v.strip() if isinstance(v, str) else ''
    if not s or len(s) > VIDEO_URL_MAX or any(ord(c) < 33 for c in s):
        return None
    try:
        u = urllib.parse.urlsplit(s)
    except ValueError:
        return None
    if u.scheme or u.netloc:
        try:
            host = u.hostname
        except ValueError:
            return None
        if u.scheme not in ('http', 'https') or not core_host(host, hosts):
            return None
    m = VIDEO_RE.match(u.path)
    if not m or len(u.query) > QUERY_MAX:
        return None
    return u.path[len('/api'):] + ('?' + u.query if u.query else ''), m.group(1)


def clip_why_of(url, clips, hosts=()):
    """The visit's clip_why when no clip is queued, else None. Pure."""
    if not clips:
        return 'off'
    if not url:
        return 'none'
    return None if clip_source(url, hosts) else 'shape'


def public_https(loc):
    """True for an absolute https address on a named public host: never an IP address, a single name, a name under one of the
    private top-level names (PRIVATE_TLDS), or one with a user or a port. Pure."""
    try:
        u = urllib.parse.urlsplit(loc if isinstance(loc, str) else '')
    except ValueError:
        return False
    h = (u.hostname or '').lower()
    if u.scheme != 'https' or not h or u.username or u.password or u.port not in (None, 443) or len(loc) > VIDEO_URL_MAX:
        return False
    if '.' not in h or re.match(r'^[0-9.]+$', h) or ':' in h or h.rsplit('.', 1)[-1] in PRIVATE_TLDS:
        return False
    return re.match(r'^[a-z0-9.-]+$', h) is not None


def host_of(loc):
    """The host alone of an address, for the log: never its path, query or user. Pure."""
    try:
        h = urllib.parse.urlsplit(loc if isinstance(loc, str) else '').hostname or ''
    except ValueError:
        h = ''
    return re.sub(r'[^a-z0-9.-]', '', h.lower())[:80]


def clip_get(fetch, path, tok):
    """The clip from Core, following one redirect to a public https address with no token. (status, bytes or None over cap)."""
    st, data = fetch(CORE + path, {'Authorization': 'Bearer ' + tok}, CLIP_MAX, 120)
    loc = getattr(data, 'location', None)
    if st in REDIRECTS:
        if loc and public_https(loc):
            st2, data2 = fetch(loc, {}, CLIP_MAX, 120)
            if st2 != 200 and isinstance(data2, Failed):
                data2.said = ('after a hop to ' + host_of(loc) + ', ' + data2.said).strip(', ')
            return st2, data2
        f = Failed(b'')
        f.said = 'a redirect to ' + (host_of(loc) or 'nowhere') + ', not followed'
        return st, f
    return st, data


def ha_hosts(http, ha, cache):
    """The hosts of Home Assistant's own internal_url and external_url (GET /config), read at most once a run into cache."""
    if not cache:
        out = set()
        try:
            st, data = http('GET', CORE + '/config', ha)
            conf = json.loads((data or b'null').decode('utf-8')) if 200 <= st < 300 else None
        except (OSError, ValueError):
            conf = None
        for k in ('internal_url', 'external_url'):
            v = conf.get(k) if isinstance(conf, dict) else None
            try:
                h = urllib.parse.urlsplit(v).hostname if isinstance(v, str) else None
            except ValueError:
                h = None
            if h:
                out.add(h.lower())
        cache.append(out)
    return cache[0]


def event_key(attrs, image, when, hosts=()):
    """The visit's event id. Pure."""
    a = image.get('attributes') if isinstance(image, dict) and isinstance(image.get('attributes'), dict) else {}
    eid = a.get('event_id')
    if isinstance(eid, (int, str)) and EVENT_ID_RE.match(str(eid)) and iso(a.get('visit_time')) == when:
        return str(eid)
    src = clip_source(attrs.get('video_url'), hosts)
    if src:
        return src[1]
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


def read_history(http, ha, ev, mark, now):
    """The event's visits after mark, read to now: (visits oldest first, the new mark, None or why a read failed, True when more is
    left for the next run). Each read names its end. A gap over a day is read in STEP_S steps, at most MAX_STEPS, and the mark moves
    past a whole step only after a good read of it; the last, partial step moves it only to a visit found there."""
    out = []
    for _ in range(MAX_STEPS):
        a = (secs(mark) or now) + 1
        if a >= now:
            return out, mark, None, False
        whole = now - a > STEP_S + SETTLE_S
        b = a + STEP_S if whole else now
        url = CORE + '/history/period/' + urllib.parse.quote(stamp(a)) + '?' + urllib.parse.urlencode({'filter_entity_id': ev, 'end_time': stamp(b)}) + '&skip_initial_state'
        try:
            st, data = http('GET', url, ha)
        except (OSError, ValueError):
            st, data = 0, b''
        try:
            hist = json.loads((data or b'null').decode('utf-8')) if 200 <= st < 300 else None
        except ValueError:
            hist = None
        if not isinstance(hist, list):
            return out, mark, 'the history read failed (%s)' % st, True
        out += visits_from(hist, mark)
        if len(out) >= MAX_NEW:
            out = out[:MAX_NEW]
            return out, out[-1][0], None, True
        if out:
            mark = max(mark, out[-1][0])
        if not whole:
            return out, mark, None, False
        mark = max(mark, stamp(b - 1))   # the next read starts at b, so nothing between the two is missed
    return out, mark, None, True


def blind_words(http, ha, ev, last):
    """Why the job is blind, from the event entity's own state after a long quiet, else ''. last: the newest visit it has seen."""
    try:
        st, data = http('GET', CORE + '/states/' + ev, ha)
        s = json.loads((data or b'null').decode('utf-8')) if 200 <= st < 300 else None
    except (OSError, ValueError):
        return ''   # Home Assistant did not answer: the next history read says so
    if st == 404:
        return 'the feeder\'s event entity is not in Home Assistant'
    if not isinstance(s, dict):
        return ''
    if s.get('state') == 'unavailable':
        return 'the feeder\'s event entity is unavailable in Home Assistant'
    t = secs(iso(s.get('state')))
    return 'the feeder shows a visit that Home Assistant\'s history does not have' if t and t > (secs(last) or 0) + 60 else ''


def ago_words(s):
    return '%d hours ago' % (s // 3600) if s < 2 * 86400 else '%d days ago' % (s // 86400)


def body_of(key, when, attrs, clip_why=None):
    """The visit post: nothing but the cleaned words, and why there is no clip (a fixed word, or None). Pure."""
    return {'v': 1, 'event_id': key, 'at': when, 'species': name(attrs.get('species')), 'species_en': name(attrs.get('species_en')),
            'confidence': confidence(attrs.get('confidence')) if attrs.get('confidence') is not None else None,
            'candidates': candidates(attrs.get('candidates')), 'bird_count': count(attrs.get('bird_count')),
            'clip_why': clip_why if clip_why in CLIP_WHY else None}


class Moved(bytes):
    """An empty body that carries a redirect's Location (clip_get reads it)."""
    location = None


class Failed(bytes):
    """An empty body that carries a short, cleaned reading of an error answer (said_words), for the log only."""
    said = ''


def said_words(body, kind):
    """A failed read's content type and the start of its body, as at most 80 plain characters for the log: letters, digits,
    spaces and . , : ; ( ) _ - only, so no address, query or token-like run survives. Never sent to the site. Pure."""
    text = (body or b'').decode('utf-8', 'replace')
    text = re.sub(r'[^A-Za-z0-9 .,:;()_-]+', ' ', text)
    text = re.sub(r'[A-Za-z0-9_-]{25,}', '...', text)
    text = re.sub(r'\s+', ' ', text).strip()[:80]
    kind = re.sub(r'[^a-z0-9/.+-]', '', str(kind or '').split(';')[0].strip().lower())[:40]
    return (kind + (': ' if kind and text else '') + text) if (kind or text) else ''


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
        if e.code in REDIRECTS:
            m = Moved(b'')
            m.location = (e.headers or {}).get('Location')
            return e.code, m
        try:
            said = e.read(300)
        except (OSError, ValueError):
            said = b''
        f = Failed(b'')
        f.said = said_words(said, (e.headers or {}).get('Content-Type'))
        return e.code, f
    except (OSError, ValueError):
        return 0, b''


def files_dir(cfg):
    return os.path.join(cfg.get('state_dir') or '/data/jobs', 'birds')


def drop_files(cfg, item):
    STILLS.forget(item.get('key'))
    for p in [x for x in (item.get('photo'), item.get('still_photo')) if x]:
        try:
            os.remove(os.path.join(files_dir(cfg), p))
        except OSError:
            pass


def save_photo(cfg, key, pic):
    """Keep a JPEG until the site has it; its file name."""
    os.makedirs(files_dir(cfg), exist_ok=True)
    with open(os.path.join(files_dir(cfg), key + '.jpg'), 'wb') as f:
        f.write(pic)
    return key + '.jpg'


def photo_media(video):
    """The media-source id of a visit's own photo, from its clip's (the `video` attribute), else None. Pure."""
    m = MEDIA_RE.match(video) if isinstance(video, str) else None
    return 'media-source://birdfy_connect/%s/photo/%s' % m.groups() if m else None


def photo_get(fetch, media_id, tok):
    """(the visit's own photo, '') or (None, why): resolve_media's link read as the clip's is, no token to the cloud host. why is a few
    plain words: never the link, the id or an address."""
    kind, val = resolve_clip(media_id, tok)
    if not kind:
        return None, val
    st, pic = (cloud_get if kind == 'cloud' else signed_get)(fetch, val, PHOTO_MAX)
    if st != 200:
        return None, 'it answered %s' % st
    if pic is None:
        return None, 'it is over %d MB' % (PHOTO_MAX // (1024 * 1024))
    return (pic, '') if pic[:2] == b'\xff\xd8' else (None, 'it is not a JPEG')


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


def ws_frame(data, opcode=1, mask=True):
    """One websocket frame (RFC 6455); a client's frames are masked."""
    out = bytearray([0x80 | opcode])
    n = len(data)
    bit = 0x80 if mask else 0
    if n < 126:
        out.append(bit | n)
    elif n < 65536:
        out.append(bit | 126)
        out += n.to_bytes(2, 'big')
    else:
        out.append(bit | 127)
        out += n.to_bytes(8, 'big')
    if mask:
        key = os.urandom(4)
        out += key
        out += bytes(c ^ key[i % 4] for i, c in enumerate(data))
    else:
        out += data
    return bytes(out)


class WS:
    """A small websocket client over a connected socket: JSON text messages, pings answered, at most WS_MAX a message."""
    def __init__(self, sock, rest=b''):
        self.s, self.buf = sock, rest

    def _read(self, n):
        while len(self.buf) < n:
            chunk = self.s.recv(65536)
            if not chunk:
                raise OSError('closed')
            self.buf += chunk
            if len(self.buf) > 2 * WS_MAX + 16:
                raise OSError('too big')
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def send(self, obj):
        self.s.sendall(ws_frame(json.dumps(obj, separators=(',', ':')).encode('utf-8')))

    def recv(self):
        msg = b''
        while True:
            h = self._read(2)
            fin, op, n = h[0] & 0x80, h[0] & 0x0f, h[1] & 0x7f
            if n == 126:
                n = int.from_bytes(self._read(2), 'big')
            elif n == 127:
                n = int.from_bytes(self._read(8), 'big')
            if n > WS_MAX:
                raise OSError('too big')
            key = self._read(4) if h[1] & 0x80 else None
            data = self._read(n)
            if key:
                data = bytes(c ^ key[i % 4] for i, c in enumerate(data))
            if op == 9:
                self.s.sendall(ws_frame(data, 10))
                continue
            if op == 10:
                continue
            if op == 8:
                raise OSError('closed')
            msg += data
            if len(msg) > WS_MAX:
                raise OSError('too big')
            if fin:
                return json.loads(msg.decode('utf-8'))

    def close(self):
        try:
            self.s.sendall(ws_frame(b'', 8))
            self.s.close()
        except OSError:
            pass


def ws_connect(timeout=20):
    """Open Core's websocket through the Supervisor (WS_HOST, WS_PATH): the upgrade, checked, and the client on it."""
    s = socket.create_connection((WS_HOST, WS_PORT), timeout)
    key = base64.b64encode(os.urandom(16)).decode('ascii')
    s.sendall(('GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: %s\r\n'
               'Sec-WebSocket-Version: 13\r\nUser-Agent: %s\r\n\r\n' % (WS_PATH, WS_HOST, key, UA)).encode('ascii'))
    head = b''
    while b'\r\n\r\n' not in head:
        chunk = s.recv(4096)
        if not chunk or len(head) > 16384:
            s.close()
            raise OSError('no upgrade')
        head += chunk
    top, rest = head.split(b'\r\n\r\n', 1)
    lines = top.decode('latin-1').split('\r\n')
    want = base64.b64encode(hashlib.sha1((key + WS_GUID).encode('ascii')).digest()).decode('ascii')
    got = dict((l.split(':', 1)[0].strip().lower(), l.split(':', 1)[1].strip()) for l in lines[1:] if ':' in l)
    if ' 101 ' not in lines[0] + ' ' or got.get('sec-websocket-accept') != want:
        s.close()
        raise OSError('upgrade refused')
    return WS(s, rest)


def cloud_link(url):
    """The direct cloud address resolve_media can hand back (1.0.87, bug b-be07d39b, 04.30's finding: a signed https link to the mp4 on
    the camera maker's cloud): an absolute https address on a named public host (public_https), no control characters or spaces,
    at most VIDEO_URL_MAX, its query kept whole; else None. Pure. Never logged or sent."""
    if not isinstance(url, str) or any(ord(c) < 33 or ord(c) == 127 for c in url) or '#' in url:
        return None
    return url if public_https(url) else None


def signed_path(url):
    """The signed path from resolve_media's answer: a relative /api/ path with an authSig query, else None. Pure."""
    if not isinstance(url, str) or len(url) > VIDEO_URL_MAX or '..' in url or any(ord(c) < 33 for c in url):
        return None
    return url if SIGNED_RE.match(url) else None


def resolve_signed(media_id, tok):
    """(signed path, '') for a media-source id, resolved over Core's websocket with the add-on's own token, else (None, why).
    why is a few plain words for the log: never the path or its query."""
    kind, val = resolve_clip(media_id, tok)
    if kind == 'signed':
        return val, ''
    return None, ('resolve_media gave no signed /api/ path' if kind == 'cloud' else val)


def resolve_clip(media_id, tok):
    """What resolve_media gives for a media-source id over Core's websocket with the add-on's own token: ('cloud', a direct https
    address, cloud_link), ('signed', a relative signed /api/ path, signed_path), or (None, why). why is a few plain words for the
    log: never the address, the path or a query."""
    if not (MEDIA_RE.match(media_id or '') or PHOTO_MEDIA_RE.match(media_id or '')):
        return None, 'no media-source id'
    try:
        ws = (ws_open or ws_connect)(20)
    except (OSError, ValueError):
        return None, 'the websocket did not open'
    try:
        m = ws.recv()
        if not isinstance(m, dict) or m.get('type') != 'auth_required':
            return None, 'the websocket did not ask for a sign-in'
        ws.send({'type': 'auth', 'access_token': tok})
        m = ws.recv()
        if not isinstance(m, dict) or m.get('type') != 'auth_ok':
            return None, 'the websocket refused the sign-in'
        ws.send({'id': 1, 'type': 'media_source/resolve_media', 'media_content_id': media_id, 'expires': 300})
        for _ in range(20):
            m = ws.recv()
            if isinstance(m, dict) and m.get('id') == 1 and m.get('type') == 'result':
                break
        else:
            return None, 'no answer to resolve_media'
        if not m.get('success'):
            code = (m.get('error') or {}).get('code') if isinstance(m.get('error'), dict) else None
            return None, 'resolve_media failed' + ((' (' + re.sub(r'[^a-z_]', '', str(code))[:40] + ')') if code else '')
        u = (m.get('result') or {}).get('url') if isinstance(m.get('result'), dict) else None
        c = cloud_link(u)
        if c:
            return 'cloud', c
        p = signed_path(u)
        return ('signed', p) if p else (None, 'resolve_media gave no cloud link or signed /api/ path')
    except (OSError, ValueError):
        return None, 'the websocket broke off'
    finally:
        ws.close()


def cloud_get(fetch, url, cap=CLIP_MAX):
    """The clip read straight from the cloud link with no Home Assistant token (it is not Home Assistant's), at most cap, one hop
    to another public https host and no further. (status, bytes or None over cap)."""
    st, data = fetch(url, {}, cap, 120)
    loc = getattr(data, 'location', None)
    if st in REDIRECTS:
        if loc and public_https(loc):
            return fetch(loc, {}, cap, 120)
        f = Failed(b'')
        f.said = 'a redirect to ' + (host_of(loc) or 'nowhere') + ', not followed'
        return st, f
    return st, data


def signed_get(fetch, path, cap=CLIP_MAX):
    """The clip read straight from Core at SIGNED_BASE + the signed path, with no token; one hop to a public https host."""
    st, data = fetch(SIGNED_BASE + path, {}, cap, 120)
    loc = getattr(data, 'location', None)
    if st in REDIRECTS:
        if loc and public_https(loc):
            return fetch(loc, {}, cap, 120)
        f = Failed(b'')
        f.said = 'a redirect to ' + (host_of(loc) or 'nowhere') + ', not followed'
        return st, f
    return st, data


def with_video(attrs, image, when, live, http, ha, ev):
    """attrs with a video_url: its own, else the image entity's while it shows this visit, else the event entity's live state's while
    it is this visit (read once a run, into live). The history's attributes can lack it while the live state has it."""
    if isinstance(attrs.get('video_url'), str) and attrs.get('video_url').strip():
        return attrs
    ia = image.get('attributes') if isinstance(image, dict) and isinstance(image.get('attributes'), dict) else {}
    if isinstance(ia.get('video_url'), str) and iso(ia.get('visit_time')) == when:
        return dict(attrs, video_url=ia['video_url'], video=attrs.get('video') or ia.get('video'))
    if not live:
        try:
            st, data = http('GET', CORE + '/states/' + ev, ha)
            live.append(json.loads((data or b'null').decode('utf-8')) if 200 <= st < 300 else None)
        except (OSError, ValueError):
            live.append(None)
    la = live[0].get('attributes') if isinstance(live[0], dict) and isinstance(live[0].get('attributes'), dict) else {}
    if isinstance(la.get('video_url'), str) and iso(la.get('visit_time')) == when:
        return dict(attrs, video_url=la['video_url'], video=attrs.get('video') or la.get('video'))
    return attrs


def mp4_seconds(b):
    """How long an MP4 plays, from its movie header (moov/mvhd), or None. Pure."""
    def boxes(at, end):
        while at + 8 <= end:
            n, kind, head = int.from_bytes(b[at:at + 4], 'big'), b[at + 4:at + 8], 8
            if n == 1:
                n, head = int.from_bytes(b[at + 8:at + 16], 'big'), 16
            elif n == 0:
                n = end - at
            if n < head or at + n > end:
                return
            yield kind, at + head, at + n
            at += n
    for kind, at, end in boxes(0, len(b)):
        if kind != b'moov':
            continue
        for k, a, e in boxes(at, end):
            if k != b'mvhd' or e - a < 20:
                continue
            wide = b[a] == 1
            if wide and e - a < 32:
                return None
            scale = int.from_bytes(b[a + 20:a + 24] if wide else b[a + 12:a + 16], 'big')
            length = int.from_bytes(b[a + 24:a + 32] if wide else b[a + 16:a + 20], 'big')
            secs_ = length / scale if scale else 0
            return secs_ if 0 < secs_ <= 600 else None
    return None


def still_args(folder, length, photo):
    """The one ffmpeg command: a JPEG and a small gray copy at each of STILL_AT, and the photo's gray copy. It may open files only. Pure."""
    here = lambda n: os.path.join(folder, n)
    safe = ['-threads', '1', '-protocol_whitelist', 'file']
    a = ['nice', '-n', '15', 'ffmpeg', '-nostdin', '-hide_banner', '-loglevel', 'quiet', '-y', '-filter_threads', '1']
    for part in STILL_AT:
        a += safe + ['-ss', '%.2f' % (length * part), '-f', 'mp4', '-i', here('clip.mp4')]
    if photo:
        a += safe + ['-f', 'jpeg_pipe', '-i', here('photo.jpg')]
    small = ['-frames:v', '1', '-vf', 'scale=%d:%d:flags=area,format=gray' % (GRAY, GRAY), '-threads', '1', '-f', 'rawvideo']
    for i in range(len(STILL_AT)):
        a += ['-map', '%d:v:0' % i, '-frames:v', '1', '-vf', "scale='min(%d,iw)':-2" % STILL_W, '-threads', '1', '-c:v', 'mjpeg', '-q:v', '4', '-f', 'image2', '-update', '1', here('%d.jpg' % i)]
        a += ['-map', '%d:v:0' % i] + small + [here('%d.gray' % i)]
    if photo:
        a += ['-map', '%d:v:0' % len(STILL_AT)] + small + [here('photo.gray')]
    return a


def same_picture(a, b):
    """True when two gray copies show the same picture. Pure."""
    return sum(1 for x, y in zip(a, b) if abs(x - y) >= GRAY_STEP) < GRAY_CELLS


def pick_stills(made, photo):
    """made: [(jpeg, gray)] in clip order. The ones to send: not the same as the photo or one already picked, at most STILLS_MAX. Pure."""
    picked, seen = [], [photo] if photo and len(photo) == GRAY * GRAY else []
    for jpeg, gray in made:
        if len(picked) < STILLS_MAX and jpeg[:2] == b'\xff\xd8' and len(jpeg) <= STILL_CAP and len(gray) == GRAY * GRAY and not any(same_picture(gray, g) for g in seen):
            picked.append(jpeg)
            seen.append(gray)
    return picked


class Stills:
    """Makes a clip's stills beside the job, never in it: start() returns at once, take() asks whether they are ready. A restart of the
    add-on forgets them, and the site then goes on without."""

    def __init__(self, run=subprocess.run, folder=None):
        self.run, self.folder = run, folder or os.path.join(tempfile.gettempdir(), 'birds-stills')
        self.one, self.guard, self.jobs, self.has = threading.Lock(), threading.Lock(), {}, None

    def works(self):
        """Is there an ffmpeg that runs? Asked once, when the first photo goes; whatever an earlier run left behind is cleared then."""
        if self.has is None:
            self.has = False
            try:
                shutil.rmtree(self.folder, ignore_errors=True)
                self.has = self.run(['nice', '-n', '15', 'ffmpeg', '-version'], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5).returncode == 0
            except (OSError, ValueError, subprocess.SubprocessError):
                pass
        return self.has

    def start(self, key, clip, photo):
        """True when the stills for this visit are being made."""
        length = mp4_seconds(clip)
        with self.guard:
            if not length or key in self.jobs or len(self.jobs) >= STILLS_WAITING:
                return False
            self.jobs[key] = None
        folder = None
        try:
            os.makedirs(self.folder, exist_ok=True)
            folder = tempfile.mkdtemp(dir=self.folder)
            for name_, data in (('clip.mp4', clip), ('photo.jpg', photo)):
                if data:
                    with open(os.path.join(folder, name_), 'wb') as f:
                        f.write(data)
            threading.Thread(target=self.make, args=(key, folder, length, bool(photo)), name='birds-stills', daemon=True).start()
            return True
        except (OSError, RuntimeError):
            if folder:
                shutil.rmtree(folder, ignore_errors=True)
            self.forget(key)
            return False

    def make(self, key, folder, length, photo):
        out = {'stills': [], 'why': 'the clip could not be read', 'took': 0.0}
        try:
            with self.one:   # one ffmpeg at a time
                t = time.monotonic()
                try:
                    self.run(still_args(folder, length, photo), stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=STILL_KILL_S)
                    made = []
                    for i in range(len(STILL_AT)):
                        pair = [self.read(folder, '%d.%s' % (i, end)) for end in ('jpg', 'gray')]
                        if all(pair):
                            made.append(pair)
                    out['stills'] = pick_stills(made, self.read(folder, 'photo.gray'))
                    if made and not out['stills']:
                        out['why'] = 'they look the same as the photo'
                except subprocess.TimeoutExpired:   # run() has killed it
                    out['why'] = 'it took over %d seconds and was stopped' % STILL_KILL_S
                except (OSError, ValueError):
                    pass
                out['took'] = time.monotonic() - t
        finally:
            shutil.rmtree(folder, ignore_errors=True)
            with self.guard:
                if key in self.jobs:
                    self.jobs[key] = out

    @staticmethod
    def read(folder, name_):
        try:
            with open(os.path.join(folder, name_), 'rb') as f:
                return f.read(STILL_CAP + 1)
        except OSError:
            return b''

    def making(self, key):
        with self.guard:
            return key in self.jobs and self.jobs[key] is None

    def take(self, key):
        with self.guard:
            return self.jobs.get(key)

    def forget(self, key):
        with self.guard:
            self.jobs.pop(key, None)


STILLS = Stills()


def post_photo(http, url, pic):
    """(status, held): held only when the site says it keeps the ID back for the clip's stills. A site from before them never does."""
    try:
        st, data = http('POST', url, {'Content-Type': 'image/jpeg', 'User-Agent': UA}, pic, 60)
    except (OSError, ValueError):
        return 0, False
    try:
        ans = json.loads((data or b'null').decode('utf-8'))
    except ValueError:
        ans = None
    return st, st == 200 and isinstance(ans, dict) and ans.get('held') is True


def send_stills(http, site, q, lines, now):
    """Send what was made for this visit, in order. True when there is nothing more to do; False asks again next run, until the site
    has stopped waiting. A refusal is let go: the visit is whole without them."""
    key, got = q['key'], STILLS.take(q['key'])
    if got is None and STILLS.making(key) and now < q['stills_until']:
        return False
    if got is None:
        lines.append('birds: no stills from a clip: they were not ready in time')
    elif not got['stills']:
        lines.append('birds: no stills from a clip: %s (%.1f s)' % (got['why'], got['took']))
    elif now >= q['stills_until']:
        lines.append('birds: no stills from a clip: the site was not reached in time')
    else:
        n, of = int(q.get('stills_sent') or 0), len(got['stills'])
        while n < of:
            st = post_bytes(http, '%s/birds/frame/%s/%d?of=%d' % (site, key, n + 1, of), 'image/jpeg', got['stills'][n], 20)
            if st == 0 or st >= 500:
                return False
            if st != 200:
                lines.append('birds: the site did not take a still (%d)' % st)
                break
            n += 1
            q['stills_sent'] = n
        if n == of:
            lines.append('birds: sent %d still%s from a clip, made in %.1f s' % (of, '' if of == 1 else 's', got['took']))
    STILLS.forget(key)
    q.pop('stills_until', None)
    return True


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
    state.setdefault('last', mark)   # the newest visit seen, or where the job began; the mark itself moves past empty days too
    new, why_not, behind = [], None, True   # behind too while the visits already read wait for the site
    if sum(1 for q in queue if q.get('stage') == 'visit') < MAX_NEW:
        new, read_to, why_not, behind = read_history(http, ha, ev, mark, now)
        if state.get('mark') or not why_not:
            state['mark'] = read_to
    image = None
    if new and img:
        try:
            st, data = http('GET', CORE + '/states/' + img, ha)
            image = json.loads((data or b'null').decode('utf-8')) if 200 <= st < 300 else None
        except (OSError, ValueError):
            image = None
    have = set(q.get('key') for q in queue)
    live = []   # the event entity's live state, read at most once a run and only when a visit's history has no video_url
    host_cache = []   # Home Assistant's own URL hosts, read at most once a run and only for a full video_url
    too_old = 0
    for changed, when, attrs in new:
        state['last'] = max(state['last'], changed)
        if (secs(when) or 0) < now - KEEP_S:
            too_old += 1
            continue
        attrs = with_video(attrs, image, when, live, http, ha, ev)
        vu = attrs.get('video_url')
        hosts = ha_hosts(http, ha, host_cache) if isinstance(vu, str) and '://' in vu else ()
        key = event_key(attrs, image, when, hosts)
        if key in have:
            continue
        have.add(key)
        why = clip_why_of(attrs.get('video_url'), clips, hosts)
        item = {'key': key, 'at': when, 'body': body_of(key, when, attrs, why), 'stage': 'visit'}
        if why in ('none', 'shape') and state.get('clip_why_said') != why:
            state['clip_why_said'] = why
            lines.append('birds: a visit came with no clip: ' + ('the event has no video_url' if why == 'none' else 'its video_url is not a birdfy_connect video path'))
        ia = image.get('attributes') if isinstance(image, dict) and isinstance(image.get('attributes'), dict) else {}
        if img and iso(ia.get('visit_time')) == when:
            st, pic = fetch(CORE + '/image_proxy/' + img, {'Authorization': 'Bearer ' + tok}, PHOTO_MAX)
            if st == 200 and pic and pic[:2] == b'\xff\xd8':
                item['photo'] = save_photo(cfg, key, pic)
        pm = photo_media(attrs.get('video')) if img else None
        if pm:
            item['photo_media'] = pm   # its own photo, read as it is sent; the one saved above is the fallback
        if now - (secs(when) or now) > CAUGHT_S:
            item['found'] = now
        src = clip_source(attrs.get('video_url'), hosts)
        if clips and src:
            item['clip'] = src[0]
            if isinstance(attrs.get('video'), str) and MEDIA_RE.match(attrs['video']):
                item['media'] = attrs['video']
        queue.append(item)
    if too_old:
        lines.append('birds: %d visit%s over three days old, too old for the site, left out' % (too_old, '' if too_old == 1 else 's'))
    while len(queue) > MAX_QUEUE:
        drop_files(cfg, queue.pop(0))

    # ---- a long quiet: is it blind?
    if why_not or behind or new:
        state.pop('blind', None)
    elif now - (secs(state['last']) or now) > BLIND_S and now - float(state.get('blind_at') or 0) >= BLIND_EVERY_S:
        state['blind_at'] = now
        state['blind'] = blind_words(http, ha, ev, state['last'])

    # ---- the battery
    bat = str(cfg.get('birds_battery') or '').strip()
    if SENSOR_ENTITY_RE.match(bat) and now >= float(state.get('off_until') or 0):
        battery(http, ha, site, bat, state, lines, now, str(cfg.get('birds_charging') or '').strip())

    # ---- send
    sent = 0
    if queue and now >= float(state.get('off_until') or 0):
        gone, late = [], 0
        for q in sorted(queue, key=is_late):   # late clips after every newer visit, one a run
            if sent >= MAX_SEND or state.get('stop') or clip_waits(q, now) or (is_late(q) and late >= MAX_LATE):
                continue
            late += is_late(q)
            done = send_one(cfg, http, fetch, site, tok, q, lines, state, now)
            sent += 1
            if done:
                drop_files(cfg, q)
                gone.append(id(q))
        state.pop('stop', None)
        queue = [q for q in queue if id(q) not in gone]
        cfg['outcome'] = 'sent %d, waiting %d' % (sent, len(queue))
    state['queue'] = queue
    quiet = now - (secs(state['last']) or now)
    if why_not or state.get('blind'):
        cfg['failed'], cfg['outcome'] = True, why_not or state['blind']
    elif behind:
        cfg['outcome'] = '; '.join(x for x in (cfg.get('outcome'), 'still reading older history') if x)
    elif quiet > STEP_S:
        cfg['outcome'] = '; '.join(x for x in (cfg.get('outcome'), 'last visit %s' % ago_words(quiet)) if x)
    return finish(state, lines)


def battery_reading(s):
    """(level, since when, last heard or None) from the battery sensor's state, else None. Pure."""
    if not isinstance(s, dict):
        return None
    try:
        level = float(s.get('state'))
    except (TypeError, ValueError):
        return None
    at = iso(s.get('last_changed')) or iso(s.get('last_updated'))
    if level != level or level < 0 or level > 100 or not at:
        return None
    return round(level, 1), at, iso(s.get('last_reported'))


def charging_of(http, ha, entity):
    """True, False, or None when it is blank, not a binary_sensor, not answering or says anything but on or off."""
    if not CHARGING_ENTITY_RE.match(entity):
        return None
    try:
        st, data = http('GET', CORE + '/states/' + entity, ha)
        s = json.loads((data or b'null').decode('utf-8')) if 200 <= st < 300 else None
    except (OSError, ValueError):
        s = None
    return {'on': True, 'off': False}.get(s.get('state')) if isinstance(s, dict) else None


def battery(http, ha, site, sensor, state, lines, now, charger=''):
    try:
        st, data = http('GET', CORE + '/states/' + sensor, ha)
        r = battery_reading(json.loads((data or b'null').decode('utf-8'))) if 200 <= st < 300 else None
    except (OSError, ValueError):
        r = None
    if not r:
        return
    charging = charging_of(http, ha, charger)
    sig = '%s|%s|%s' % (r[0], r[1], charging)
    if sig == state.get('bat_sig') and now - float(state.get('bat_at') or 0) < BATTERY_EVERY_S:
        return
    body = {'v': 1, 'level': r[0], 'at': r[1]}
    if r[2]:
        body['checked'] = r[2]
    if charging is not None:
        body['charging'] = charging
    st, _ = post_json(http, site + '/birds/battery', body)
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
    """Move one visit along. True when the site has all it will get: a photo still to be tried again keeps it."""
    return move_along(cfg, http, fetch, site, tok, q, lines, state, now) and not q.get('photo_media')


def own_photo(cfg, fetch, tok, q, lines, now):
    """Read the visit's own photo; the saved one stands when it fails, and with none it is tried again after PHOTO_WAIT."""
    pic, why = photo_get(fetch, q['photo_media'], tok)
    n = int(q.get('photo_tries') or 0)
    if pic:
        q['photo'] = save_photo(cfg, q['key'], pic)
    elif not q.get('photo') and n < len(PHOTO_WAIT):
        q['photo_tries'], q['photo_next'] = n + 1, now + PHOTO_WAIT[n]
        lines.append('birds: photo try %d of %d: %s' % (n + 1, len(PHOTO_WAIT) + 1, why))
        return
    else:
        lines.append('birds: a visit\'s own photo could not be read: %s; %s' % (why, 'sent the last-visit photo' if q.get('photo') else 'sent without it'))
    q.pop('photo_media', None)


def still_photo(cfg, q):
    """The visit's photo as it was sent, for the stills to be compared with, or None."""
    try:
        with open(os.path.join(files_dir(cfg), q.get('still_photo') or ''), 'rb') as f:
            return f.read(PHOTO_MAX)
    except OSError:
        return None


def move_along(cfg, http, fetch, site, tok, q, lines, state, now):
    """Visit, then photo, then clip, then the clip's stills. True when nothing but a photo try can be left."""
    key = q['key']
    if q.get('stage') == 'files' and q.get('stills_until') and not q.get('clip'):
        return send_stills(http, site, q, lines, now)
    if q.get('stage') == 'visit':
        st, ans = post_json(http, site + '/birds/visit', q['body'])
        if st in (403, 404):
            refused(state, st, lines, now)
            return False
        if st == 400:
            lines.append('birds: the site refused a visit as malformed (%s); it is dropped' % ((ans or {}).get('message') or '400')[:120])
            q.pop('photo_media', None)
            return True
        if st != 200 or not isinstance(ans, dict):
            return False
        if state.pop('off_n', None):
            lines.append('birds: visits are going again')
        need = ans.get('need') if isinstance(ans.get('need'), dict) else {}
        if not need.get('photo'):
            drop_files(cfg, q)
            q.pop('photo', None)
            q.pop('photo_media', None)
        if not need.get('clip'):
            q.pop('clip', None)
        q['stage'] = 'files'
    if q.get('photo_media') and now >= float(q.get('photo_next') or 0):
        own_photo(cfg, fetch, tok, q, lines, now)
    if q.get('photo'):
        try:
            with open(os.path.join(files_dir(cfg), q['photo']), 'rb') as f:
                pic = f.read(PHOTO_MAX + 1)
        except OSError:
            pic = None
        if pic and len(pic) <= PHOTO_MAX:
            ask = bool(q.get('clip')) and not q.get('clip_tries') and clip_due(q) - now <= STILL_LEAD_S and STILLS.works()
            st, held = post_photo(http, site + '/birds/photo/' + key + ('?frames=1' if ask else ''), pic)
            if st in (403, 404):
                refused(state, st, lines, now)
                return False
            if st not in (200, 400, 409, 413):
                return False
            if ask and held:   # kept until the clip comes, to compare its stills with
                q['stills_until'], q['still_photo'] = now + STILL_WAIT_S, q.pop('photo')
        if q.get('photo'):
            drop_files(cfg, q)
            q.pop('photo', None)
    if q.get('clip'):
        if now < clip_due(q):
            return False
        # 1.0.87 (bug b-be07d39b): first the cloud link resolve_media hands back, read straight with no token (Home Assistant's own
        # video view answers 502); then the Supervisor's proxy; on the last try the signed path straight from Core.
        st, clip, way, kind, val = 0, None, None, None, None
        if q.get('media'):
            kind, val = resolve_clip(q['media'], tok)
            if kind == 'cloud':
                st, clip = cloud_get(fetch, val)
                way = 'the cloud link'
                if st != 200:
                    lines.append('birds: the cloud link answered %s%s; trying the proxy' % (st, (' (' + getattr(clip, 'said', '') + ')') if getattr(clip, 'said', '') else ''))
            elif kind is None and state.get('clip_resolve_said') != val:
                state['clip_resolve_said'] = val
                lines.append('birds: no cloud link for a clip: ' + val)
        if st != 200:
            st, clip = clip_get(fetch, q['clip'], tok)
            way = 'the proxy'
            last = int(q.get('clip_tries') or 0) + 1 >= CLIP_TRIES   # every late try too
            if last and not (st == 200 and clip is not None) and q.get('media'):
                # the last try failed through the Supervisor's proxy: once more the other way, the signed path straight from Core
                lines.append('birds: clip %s: %s%s; trying the signed path' % (try_words(int(q.get('clip_tries') or 0) + 1), st, (' (' + getattr(clip, 'said', '') + ')') if getattr(clip, 'said', '') else ''))
                if kind == 'signed':
                    path, why = val, ''
                else:
                    path, why = (None, 'resolve_media gave a cloud link, not a signed path') if kind == 'cloud' else resolve_signed(q['media'], tok)
                if path:
                    st, clip = signed_get(fetch, path)
                    way = 'the signed path'
                else:
                    lines.append('birds: the signed path was not found: ' + why)
        if st == 200 and clip:
            st = post_bytes(http, site + '/birds/clip/' + key, 'video/mp4', clip, 180)
            if st in (403, 404):
                refused(state, st, lines, now)
                return False
            if st in (200, 409):
                lines.append('birds: a clip came by ' + way)
                q.pop('clip', None)
                if now < float(q.get('stills_until') or 0):
                    if STILLS.start(key, clip, still_photo(cfg, q)):
                        return False   # sent next run
                    lines.append('birds: no stills from a clip: its length could not be read, or others are being made')
                q.pop('stills_until', None)
                return True
            if st in (400, 413):
                lines.append('birds: the site refused a clip that came by %s (%s); sent without it' % (way, 'not an MP4' if st == 400 else 'too big'))
                q.pop('clip', None)
                say_why(http, site, q, 'refused' if st == 400 else 'big')
                return True
        elif st == 200 and clip is None:
            lines.append('birds: a clip was over %d MB and is not sent' % (CLIP_MAX // (1024 * 1024)))
            q.pop('clip', None)
            say_why(http, site, q, 'big')
            return True
        q['clip_tries'] = int(q.get('clip_tries') or 0) + 1
        said = getattr(clip, 'said', '')
        lines.append('birds: clip %s by %s: %s%s' % (try_words(q['clip_tries']), way, st, (' (' + said + ')') if said else ''))
        if q['clip_tries'] >= CLIP_TRIES:
            late = q['clip_tries'] - CLIP_TRIES
            if st == 404 and late < len(CLIP_LATE):
                if not late:
                    lines.append('birds: a clip was not there yet (404); trying again %d times over the visit\'s first day' % len(CLIP_LATE))
                    say_why(http, site, q, 'read', 404)
                return False
            if late:   # the site already has the reason
                lines.append('birds: a clip never came after %d late tries; sent without it' % late)
                q.pop('clip', None)
                return True
            lines.append('birds: a clip could not be read from Home Assistant either way (%s%s); sent without it' % (st, (', ' + said) if said else '') if way != 'the proxy' else
                         'birds: a clip could not be read from Home Assistant (%s%s); sent without it' % (st, (', ' + said) if said else ''))
            q.pop('clip', None)
            say_why(http, site, q, 'read', st if isinstance(st, int) else None)
            return True
        return False
    return True


def clip_due(q):
    """When the visit's next clip try is due (epoch seconds): CLIP_AT, then CLIP_LATE, after the visit, by tries made. A visit
    caught up late counts from when it was found, its first try at once. Pure."""
    at = CLIP_AT + CLIP_LATE
    return max(secs(q.get('at') or '') or 0, float(q.get('found') or 0) - CLIP_AT[0]) + at[min(int(q.get('clip_tries') or 0), len(at) - 1)]


def is_late(q):
    """True for a visit whose early clip tries are used up. Pure."""
    return int(q.get('clip_tries') or 0) >= CLIP_TRIES


def try_words(n):
    """"try 2 of 4", then "late try 1 of 5". Pure."""
    return 'try %d of %d' % (n, CLIP_TRIES) if n <= CLIP_TRIES else 'late try %d of %d' % (n - CLIP_TRIES, len(CLIP_LATE))


def clip_waits(q, now):
    """True while a visit has only its clip, its own photo or its stills left and none is due or ready yet."""
    clip, pic = bool(q.get('clip')), bool(q.get('photo_media'))
    if q.get('stage') == 'files' and q.get('stills_until') and not clip:
        return STILLS.making(q['key']) and now < q['stills_until']
    if q.get('stage') != 'files' or q.get('photo') or not (clip or pic):
        return False
    return not (clip and now >= clip_due(q)) and not (pic and now >= float(q.get('photo_next') or 0))


def say_why(http, site, q, why, status=None):
    """Send the visit again with why its clip is not coming; the site keeps only the word (bug b-be07d39b). Best effort."""
    body = dict(q.get('body') or {}, clip_why=why)
    if isinstance(status, int) and 0 <= status <= 599:
        body['clip_status'] = status
    if body.get('event_id'):
        post_json(http, site + '/birds/visit', body)


def finish(state, lines):
    state['log'] = lines
    for line in lines:
        print('[home-collector] ' + line, flush=True)
    return state
