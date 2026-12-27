"""
Home collector add-on (roadmap R-0003; src/home-collector.js is the site side). Python standard library only.

Reads Home Assistant only, through the Supervisor's proxy to Core's REST API (http://supervisor/core/api/states with the
SUPERVISOR_TOKEN the Supervisor gives an add-on that sets homeassistant_api: true), keeps the entities its options list, turns each
into one of the site's fixed kinds and posts them to theleases.org: the changed ones when something changes, and all of them every
HEARTBEAT_S as a heartbeat. Nothing goes anywhere else: the push address must be https://theleases.org/collector/<token>/push.
Entities not in the options never leave this machine, and neither does any attribute but the friendly name and the unit.
"""
import json
import os
import re
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
import urllib.error
import urllib.request

OPTIONS = '/data/options.json'
CORE = 'http://supervisor/core/api'
HEARTBEAT_S = 300
PUSH_RE = re.compile(r'^https://theleases\.org/collector/[A-Za-z0-9_-]{20,64}/push$')
KINDS = ('door', 'sensor', 'presence', 'battery', 'device_online', 'media', 'nas', 'ups', 'router_client',
         'light', 'printer', 'lock', 'camera', 'alarm', 'garage', 'appliance',
         # 1.0.36 (R-0008 2.8): a smoke or CO alarm (ok, alarm, offline), a thermostat zone (heating, cooling, idle, off; its
         # temperature and setpoint), a water heater temperature (outlet or incoming, told apart by the site from its id and name)
         'smoke', 'climate', 'water_heater',
         # 1.0.46 (R-0320 6.2): Frigate's own load, a number: a detector's inference speed (ms) or a Frigate process's CPU (%)
         'frigate',
         # 1.0.49 (R-0010 3.1): the Rachio sprinkler controller's zones, standby, rain delay and rain sensor, on or off, with a role
         'irrigation',
         # 1.0.57 (R-0631 3.2): a trash cart at the street, found by its Home Assistant label, curb, not_out or unknown, with a role
         'bins',
         # 1.0.63 (R-0645 2.4): a Trim Lights controller, Home Assistant's template sensor for one WLED controller (online or
         # offline) with the agreed attributes sent as `led` (led_of below); for the site's Trim Lights page
         'led_controller',
         # 1.0.73 (R-0633 2.5): the growlight job (growlight_job.py): the Plants page's On/Off switch for each grow light, through the
         # site's device queue (device plants), checked against the job's own allowlist of plant-labelled lights; never any other switch.
         # 1.0.68 (R-0320 6.6): Home Assistant's package-on-porch switch (input_boolean.package_on_porch), on, off or unknown and
         # when it changed, nothing else; the site takes it only while cameras are allowed on Site Status
         'porch_package',
         # 1.0.93 (R-0320 6.10): a camera's description, the one sentence Home Assistant wrote into a text helper, for the site's
         # Camera Log. camera_text.py cleans it first and holds back a line with a name, a number or a plate; only the entities the
         # options list with this kind, and the site takes it only from the helpers it knows, while cameras are allowed there
         'camera_text',
         # 1.0.104 (R-0086 3.1): a leak sensor on a floor, wet, dry or unknown, listed by hand, with its room and when it was last seen
         'leak')
NUMERIC = ('sensor', 'battery', 'router_client', 'printer', 'water_heater', 'frigate')
FRIGATE_UNITS = ('ms', '%')   # 1.0.46: a frigate reading in any other unit is not sent (the site refuses the whole push for one)   # printer: a toner or drum level, percent
MAX_ITEMS = 400   # 1.0.86 (b-3cb6f405): was 200; the site takes 400 a push, and 4 lights were cut at 200


VERSION = '1.0.104'   # sent on every push as `addon` (1.0.29, bug b-4c9bf392); the site's ADDON_VERSION (src/home-collector.js) must match


def log(msg):
    print('[home-collector] ' + msg, flush=True)


def _nth_sunday(y, m, n):
    """The day of the month of the n-th Sunday of month m (1.0.20). Pure."""
    first = datetime(y, m, 1).weekday()          # Monday 0 ... Sunday 6
    return 1 + (6 - first) % 7 + 7 * (n - 1)


def central(ts):
    """Unix seconds as Central (US) wall-clock time, a naive datetime: CDT from 2 AM on the second Sunday of March to 2 AM on the
    first Sunday of November, CST otherwise. Worked out here (1.0.20) because the add-on's base image may have no time zone data. Pure."""
    u = datetime.fromtimestamp(ts, timezone.utc).replace(tzinfo=None)
    y = u.year
    start = datetime(y, 3, _nth_sunday(y, 3, 2), 8)    # 2 AM CST is 08:00 UTC
    end = datetime(y, 11, _nth_sunday(y, 11, 1), 7)    # 2 AM CDT is 07:00 UTC
    return u + timedelta(hours=-5 if start <= u < end else -6)


def stamp(ts=None):
    """The Central time a log line starts with, like '11:42:05 PM' (11/5/26: "the collector log should have timestamps
    also"; R-0451 1.3). Pure when ts is given."""
    t = central(time.time() if ts is None else ts)
    return '%d:%02d:%02d %s' % ((t.hour % 12) or 12, t.minute, t.second, 'AM' if t.hour < 12 else 'PM')


class Stamped:
    """stdout with each line started by stamp(): every job prints its own lines, so the stamp goes on at the one place they all
    reach. Installed by the entry point only, never on import, so a test's captured output stays as the job wrote it."""
    def __init__(self, raw, clock=None):
        self.raw, self.clock, self.buf = raw, clock or time.time, ''

    def write(self, s):
        self.buf += str(s)
        while '\n' in self.buf:
            line, self.buf = self.buf.split('\n', 1)
            self.raw.write(stamp(self.clock()) + ' ' + line + '\n')
        return len(s)

    def flush(self):
        if self.buf:
            self.raw.write(stamp(self.clock()) + ' ' + self.buf + '\n')
            self.buf = ''
        self.raw.flush()

    def __getattr__(self, k):
        return getattr(self.raw, k)


def token():
    t = os.environ.get('SUPERVISOR_TOKEN')
    if t:
        return t
    try:
        with open('/run/s6/container_environment/SUPERVISOR_TOKEN') as f:
            return f.read().strip()
    except OSError:
        return None


def load_options(path=None):
    """The add-on's options, checked. Returns (push_url, poll_seconds, {entity_id: kind}) or raises ValueError."""
    with open(path or OPTIONS) as f:
        o = json.load(f)
    url = str(o.get('push_url') or '').strip()
    if not PUSH_RE.match(url):
        raise ValueError('push_url must be the link from Site Status: https://theleases.org/collector/<token>/push')
    poll = int(o.get('poll_seconds') or 15)
    poll = max(5, min(300, poll))
    allow = {}
    for e in o.get('entities') or []:
        eid, kind = str(e.get('entity') or '').strip().lower(), e.get('kind')
        if not re.match(r'^[a-z_]+\.[a-z0-9_]+$', eid) or kind not in KINDS:
            raise ValueError('entities: "%s" needs an entity id and one of the kinds' % eid[:60])
        allow[eid] = kind
    if len(allow) > MAX_ITEMS:
        raise ValueError('At most %d entities.' % MAX_ITEMS)
    return url, poll, allow


def number(s):
    try:
        v = float(s)
    except (TypeError, ValueError):
        return None
    if v != v or v in (float('inf'), float('-inf')):
        return None
    return int(v) if v == int(v) and abs(v) < 1e9 else round(v, 3)


def unix_minutes(s):
    """A Home Assistant timestamp state (ISO 8601) as whole Unix minutes, or None. Minutes, so the value only changes when the time
    does (a backup finishing), never on each poll."""
    try:
        d = datetime.fromisoformat(str(s).strip().replace('Z', '+00:00'))
    except (TypeError, ValueError):
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return int(d.timestamp() // 60)


def to_state(kind, state, attrs):
    """Home Assistant's state (a string) as the site's (state, value). Anything it cannot read is ('unknown', None)."""
    s = str(state or '').lower()
    if kind == 'smoke':   # 1.0.36: an X-Sense smoke or CO alarm; unavailable means the alarm (or its base station) is offline
        if s == 'unavailable':
            return 'offline', None
        if s in ('on', 'detected', 'alarm', 'triggered', 'smoke', 'co', 'emergency', 'test'):
            return 'alarm', None
        if s in ('off', 'clear', 'ok', 'normal', 'idle', 'safe', 'standby'):
            return 'ok', None
        return 'unknown', None
    if kind == 'led_controller':   # 1.0.63: Home Assistant's template sensor says online or offline; unavailable is offline
        if s in ('online', 'on', 'connected'):
            return 'online', None
        if s in ('offline', 'off', 'unavailable', 'disconnected'):
            return 'offline', None
        return 'unknown', None
    if kind == 'camera':   # 1.0.46 (R-0320 6.2): unavailable means Frigate (or the camera) lost it: offline, as camera health counts it
        if s == 'unavailable':
            return 'offline', None
        if s in ('unknown', 'none', ''):
            return 'unknown', None
        if s == 'off':   # a connectivity binary_sensor listed as the camera
            return 'offline', None
        v = number(s)
        if v is not None:   # a camera_fps sensor listed as the camera: no frames is offline
            return ('online' if v > 0 else 'offline'), None
        return 'online', None
    if kind == 'leak':   # 1.0.104: only a plain on or off counts; anything else is unknown, never dry
        return {'on': 'wet', 'off': 'dry'}.get(s, 'unknown'), None
    if s in ('unavailable', 'unknown', 'none', ''):
        return 'unknown', None
    if kind == 'door':
        return {'on': 'open', 'off': 'closed', 'open': 'open', 'closed': 'closed'}.get(s, 'unknown'), None
    if kind == 'light':   # on or off, and while on its brightness as a whole percent (10/30/26: dim levels on the floor plan); color never leaves
        st = {'on': 'on', 'off': 'off'}.get(s, 'unknown')
        b = attrs.get('brightness') if isinstance(attrs, dict) else None
        if st == 'on' and isinstance(b, (int, float)) and not isinstance(b, bool) and b == b and 0 <= b <= 255:
            return st, int(round(b / 2.55))
        return st, None
    if kind == 'presence':
        return ('home', None) if s in ('home', 'on') else ('away', None)   # person.*: home or a zone; binary_sensor.*_present: on or off
    if kind == 'device_online':
        return {'on': 'online', 'off': 'offline', 'home': 'online', 'not_home': 'offline', 'connected': 'online',
                'disconnected': 'offline', 'online': 'online', 'offline': 'offline'}.get(s, 'unknown'), None
    if kind == 'media':
        return {'playing': 'playing', 'paused': 'paused', 'idle': 'idle', 'standby': 'idle', 'buffering': 'playing',
                'on': 'idle', 'off': 'off'}.get(s, 'unknown'), None
    if kind == 'nas':
        if attrs.get('device_class') == 'timestamp':   # a last good backup time (R-0017): Unix minutes, unit unix_min
            return None, unix_minutes(state)
        v = number(s)
        if v is not None:
            return None, v
        # 'attention': Synology DSM's word for a volume or drive that needs a look (R-0017 2.3, add-on 1.0.8); it read as unknown before
        return {'ok': 'ok', 'normal': 'ok', 'good': 'ok', 'on': 'ok', 'warning': 'warn', 'degraded': 'warn', 'attention': 'warn',
                'crashed': 'problem', 'failed': 'problem', 'failing': 'problem', 'abnormal': 'problem',
                'off': 'problem'}.get(s, 'unknown'), None
    if kind == 'ups':
        v = number(s)
        if v is not None:
            return None, v
        flags = s.replace(',', ' ').split()
        if 'lb' in flags or 'low battery' in s:
            return 'low_battery', None
        if 'ob' in flags or 'on battery' in s:
            return 'on_battery', None
        if 'ol' in flags or s in ('online', 'on line'):
            return 'online', None
        return 'unknown', None
    if kind in NUMERIC:
        v = number(s)
        if v is None:
            return 'unknown', None
        if kind == 'battery':
            v = max(0, min(100, v))
        if kind == 'router_client':
            v = int(max(0, v))
        return None, v
    if kind == 'lock':
        return {'locked': 'locked', 'unlocked': 'unlocked', 'jammed': 'jammed', 'open': 'unlocked'}.get(s, 'unknown'), None
    if kind == 'alarm':
        return {'disarmed': 'disarmed', 'armed_home': 'armed_home', 'armed_away': 'armed_away', 'armed_night': 'armed_night',
                'armed_vacation': 'armed_away', 'armed_custom_bypass': 'armed_home', 'pending': 'pending', 'arming': 'pending',
                'triggered': 'triggered'}.get(s, 'unknown'), None
    if kind == 'garage':
        return {'open': 'open', 'closed': 'closed', 'opening': 'opening', 'closing': 'closing'}.get(s, 'unknown'), None
    if kind == 'appliance':
        return appliance_state(s), None
    if kind == 'irrigation':   # 1.0.49: a zone watering, standby, rain delay on, the rain sensor seeing rain
        return {'on': 'on', 'off': 'off'}.get(s, 'unknown'), None
    if kind == 'bins':   # 1.0.57: a cart at the curb or not (a binary sensor's on or off, or a sensor's own words)
        return bin_state(s), None
    if kind == 'porch_package':   # 1.0.68 (R-0320 6.6): the switch's on or off; unavailable or anything else is unknown
        return {'on': 'on', 'off': 'off'}.get(s, 'unknown'), None
    if kind == 'climate':   # 1.0.36: what the zone is doing (hvac_action), not its mode; its current temperature as value
        act = str(attrs.get('hvac_action') or '').lower() if isinstance(attrs, dict) else ''
        st = {'heating': 'heating', 'preheating': 'heating', 'defrosting': 'heating', 'cooling': 'cooling', 'idle': 'idle',
              'fan': 'idle', 'drying': 'idle', 'off': 'off'}.get(act) or ('off' if s == 'off' else 'unknown')
        return st, number(attrs.get('current_temperature')) if isinstance(attrs, dict) else None
    return 'unknown', None


def climate_setpoint(state, attrs):
    """A thermostat zone's setpoint (1.0.36): its one target, or in heat and cool the side it is working toward (the low side
    while heating, the high side while cooling), else None. A number only."""
    if not isinstance(attrs, dict):
        return None
    one = number(attrs.get('temperature'))
    if one is not None:
        return one
    if state == 'heating':
        return number(attrs.get('target_temp_low'))
    if state == 'cooling':
        return number(attrs.get('target_temp_high'))
    return None


def is_degrees(unit):
    """A temperature unit (°F, °C)."""
    return isinstance(unit, str) and unit.startswith('°')


# ---- Appliances (add-on 1.0.7; 10/30/26: show appliance status and energy where Home Assistant knows it).
# LG ThinQ's current status values (10/30/26: the appliances are LG) are in here: power_off, initial, running, pause,
# end, detecting, rinsing, spinning, drying, cooling, washing, preheating, cooking, dispensing.
APPLIANCE_STATES = {
    'running': ('run', 'running', 'on', 'wash', 'washing', 'rinse', 'rinsing', 'spin', 'spinning', 'dry', 'drying', 'heat', 'heating',
                'cleaning', 'clean', 'cooking', 'preheat', 'preheating', 'returning', 'cooling', 'detecting', 'dispensing'),
    'idle': ('idle', 'standby', 'ready', 'docked', 'initial', 'sleep', 'eco', 'electric', 'heat_pump', 'high_demand', 'performance', 'gas'),
    'off': ('off', 'power_off'),
    'paused': ('pause', 'paused'),
    'done': ('end', 'finished', 'complete', 'completed', 'done'),
}
STATUS_IDS = ('current_status', 'run_state', 'operation')   # the run-state sensor, preferred over the device's other sensors, in this order
APPLIANCE_WORDS = ('washer', 'dryer', 'dishwasher', 'oven', 'range', 'microwave', 'refrigerator', 'fridge', 'freezer')
# Parts of an appliance that are not its running state: a door, a light, a filter, a fault, a timer, a reading.
APPLIANCE_SKIP = ('door', 'lock', 'light', 'filter', 'error', 'fault', 'problem', 'child', 'remote', 'wifi', 'connect', 'connectivity',
                  'temperature', 'temp', 'power', 'energy', 'remaining', 'time', 'left', 'battery', 'signal', 'rssi', 'update', 'detergent',
                  'rinse_aid', 'softener', 'humidity', 'water_level', 'ice', 'count', 'cycles',
                  # a radio's own readings, not the appliance (1.0.9; 10/31/26: a fridge's Node status showed on Energy)
                  'node_status', 'last_seen', 'linkquality', 'lqi', 'firmware', 'identify', 'ping')
APPLIANCE_NOT_CLASSES = ('door', 'opening', 'lock', 'problem', 'connectivity', 'power', 'energy', 'temperature', 'humidity', 'battery',
                         'timestamp', 'duration', 'current', 'voltage', 'signal_strength', 'update', 'safety', 'light')
MAX_APPLIANCES = 30


def appliance_state(s):
    """Home Assistant's state as one of running, idle, off, paused, done, unknown. Pure."""
    t = str(s or '').strip().lower().replace(' ', '_').replace('-', '_')
    for st, words in APPLIANCE_STATES.items():
        if t in words:
            return st
    return 'unknown'


def is_appliance(s):
    """An entity that reads an appliance's running state: a water heater or a vacuum, or a sensor, binary_sensor or select whose id
    (as whole words) or device class names a washer, dryer, dishwasher, oven, range, microwave, fridge or freezer, and is not one of
    its parts or readings (a door, a temperature, a timer). Conservative on purpose. Pure."""
    eid = s.get('entity_id') if isinstance(s, dict) else None
    if not isinstance(eid, str) or not re.match(r'^[a-z_]+\.[a-z0-9_]+$', eid):
        return False
    a = s.get('attributes') if isinstance(s.get('attributes'), dict) else {}
    dom, obj = eid.split('.', 1)
    if 'entity_id' in a:
        return False
    if dom in ('water_heater', 'vacuum'):
        return True
    if dom not in ('sensor', 'binary_sensor', 'select'):
        return False
    dc = str(a.get('device_class') or '').lower()
    if dc in APPLIANCE_NOT_CLASSES or a.get('unit_of_measurement') or any(w in obj for w in APPLIANCE_SKIP):
        return False
    words = obj.split('_')
    if dom == 'select' and not any(k in obj for k in STATUS_IDS):   # a select is usually a setting (express mode), not a state
        return False
    if dom == 'sensor' and any(k in obj for k in STATUS_IDS[:2]):   # an LG ThinQ "current status" or a run state, whatever the device is named
        return True
    return any(w in words for w in APPLIANCE_WORDS) or any(w in dc.split('_') for w in APPLIANCE_WORDS)


def appliance_candidates(states, allow):
    """Every entity is_appliance() finds that is not already listed, by entity id. Pure."""
    return sorted(s['entity_id'] for s in (states if isinstance(states, list) else []) if is_appliance(s) and s['entity_id'] not in allow)


def status_rank(eid):
    obj = eid.split('.', 1)[1]
    for i, k in enumerate(STATUS_IDS):
        if k in obj:
            return i
    return len(STATUS_IDS)


def one_per_device(ids, devices=None):
    """One appliance a Home Assistant device: its run-state sensor (current_status, then run_state, then operation), else the
    first by id. An entity with no device stands alone. devices: {entity id: device id}. Pure."""
    best = {}
    for eid in sorted(ids):
        dev = (devices or {}).get(eid) or eid
        if dev not in best or (status_rank(eid), eid) < (status_rank(best[dev]), best[dev]):
            best[dev] = eid
    return sorted(best.values())


def with_appliances(states, allow, on=True, devices=None):
    """The watch list plus one appliance a device (one_per_device of appliance_candidates), as kind appliance, when
    all_appliances is on, at most MAX_APPLIANCES by entity id and within MAX_ITEMS. Returns (allow, picked ids, left out). Pure."""
    out = dict(allow)
    if not on:
        return out, [], 0
    found = one_per_device(appliance_candidates(states, out), devices)
    room = max(0, min(MAX_APPLIANCES, MAX_ITEMS - len(out)))
    for eid in found[:room]:
        out[eid] = 'appliance'
    return out, found[:room], max(0, len(found) - room)


def device_ids(tok, ids):
    """{entity id: its Home Assistant device id} through Core's template API (one call), or {} when it fails."""
    ok = [i for i in ids if re.match(r'^[a-z_]+\.[a-z0-9_]+$', i)]
    if not ok:
        return {}
    body = json.dumps({'template': '{{ [' + ', '.join("device_id('%s')" % i for i in ok) + '] | tojson }}'}).encode('utf-8')
    req = urllib.request.Request(CORE + '/template', data=body, method='POST', headers={'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            got = json.loads(r.read().decode('utf-8'))
    except Exception:
        return {}
    return {i: d for i, d in zip(ok, got if isinstance(got, list) else []) if isinstance(d, str) and d}


def sibling_template(ids):
    """One template: for each appliance, the ids on its Home Assistant device that read a time remaining, as a JSON list."""
    parts = []
    for i in ids:
        if re.match(r'^[a-z_]+\.[a-z0-9_]+$', i):
            parts.append("((device_entities(device_id('%s')) | select('search', '(remaining|time_left|time_to_end|finish_time|end_time)') | list) if device_id('%s') else [])" % (i, i))
    return '{{ [' + ', '.join(parts) + '] | tojson }}'


def get_siblings(tok, ids):
    """{appliance id: the sensor id reading its time remaining} through Core's template API (one call), or {} when it fails."""
    if not ids:
        return {}
    body = json.dumps({'template': sibling_template(ids)}).encode('utf-8')
    req = urllib.request.Request(CORE + '/template', data=body, method='POST', headers={'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            got = json.loads(r.read().decode('utf-8'))
    except Exception:
        return {}
    out = {}
    for i, g in zip(ids, got if isinstance(got, list) else []):
        c = sorted((x for x in (g if isinstance(g, list) else []) if isinstance(x, str) and re.match(r'^sensor\.[a-z0-9_]+$', x)),
                   key=lambda x: (0 if 'remaining' in x or 'time_left' in x else 1, x))   # a time remaining before a finish time
        if c:
            out[i] = c[0]
    return out


def remaining_minutes(s, now=None):
    """Minutes left from a time-remaining sensor: a number in min, h or s, a duration as H:MM or H:MM:SS, or a timestamp (the
    finish time). Whole minutes, 0 to 1440, else None. Pure."""
    if not isinstance(s, dict):
        return None
    a = s.get('attributes') if isinstance(s.get('attributes'), dict) else {}
    st = s.get('state')
    if a.get('device_class') == 'timestamp':
        m = unix_minutes(st)
        if m is None:
            return None
        v = m - int((now if now is not None else time.time()) // 60)
    elif isinstance(st, str) and re.match(r'^\d{1,2}:\d{2}(:\d{2})?$', st.strip()):
        p = [int(x) for x in st.strip().split(':')]
        v = p[0] * 60 + p[1] + (p[2] / 60 if len(p) == 3 else 0)
    else:
        n = number(st)
        if n is None:
            return None
        unit = str(a.get('unit_of_measurement') or 'min').strip().lower()
        mult = {'min': 1, 'mins': 1, 'minutes': 1, 'm': 1, 'h': 60, 'hr': 60, 'hours': 60, 's': 1 / 60, 'sec': 1 / 60, 'seconds': 1 / 60}.get(unit)
        if mult is None:
            return None
        v = n * mult
    v = int(round(v))
    return v if 0 <= v <= 1440 else (0 if -5 <= v < 0 else None)


AREA_EVERY_S = 3600   # each light's Home Assistant area (its room) is asked at most hourly, or when the set of lights changes


def with_lights(states, allow, on=True):
    """The allowlist plus every light.* entity Home Assistant has, as kind light, when the all_lights option is on
    (10/29/26: no hand-listed lights; roadmap R-0413 step 1.3). A light group (its attributes carry entity_id, such as a Hue room
    group) is skipped so nothing counts twice. Listed entities come first; lights fill the rest up to MAX_ITEMS by entity id.
    Returns (allow, lights cut off). Pure."""
    out = dict(allow)
    if not on:
        return out, 0
    lights = []
    for s in states if isinstance(states, list) else []:
        eid = s.get('entity_id') if isinstance(s, dict) else None
        attrs = s.get('attributes') if isinstance(s, dict) and isinstance(s.get('attributes'), dict) else {}
        if isinstance(eid, str) and eid.startswith('light.') and re.match(r'^[a-z_]+\.[a-z0-9_]+$', eid) and eid not in out and 'entity_id' not in attrs:
            lights.append(eid)
    lights.sort()
    room = max(0, MAX_ITEMS - len(out))
    for eid in lights[:room]:
        out[eid] = 'light'
    return out, max(0, len(lights) - room)


def area_template(ids):
    """One Home Assistant template giving each light's area name, in order, as a JSON list (ids are checked entity ids)."""
    return '{{ [' + ', '.join("area_name('%s')" % i for i in ids if re.match(r'^[a-z_]+\.[a-z0-9_]+$', i)) + '] | tojson }}'


def clean_area(v):
    """An area name as short plain text (40 characters), else None."""
    if not isinstance(v, str):
        return None
    t = ' '.join(re.sub(r'[\x00-\x1f\x7f<>{}]', ' ', v).split())[:40]
    return t or None


def get_areas(tok, ids):
    """{light id: area name} through Core's template API (one call), or {} when it fails."""
    if not ids:
        return {}
    body = json.dumps({'template': area_template(ids)}).encode('utf-8')
    req = urllib.request.Request(CORE + '/template', data=body, method='POST', headers={'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            got = json.loads(r.read().decode('utf-8'))
    except Exception:   # never let the room names stop a push
        return {}
    return {i: clean_area(a) for i, a in zip(ids, got) if clean_area(a)} if isinstance(got, list) else {}


# ---- Plants (1.0.45, roadmap R-0633 step 1.3: the Plants page). No sensor is named in the options or in code: a spot is a Home
# Assistant label whose id starts with plant_ (make one label per spot, named for it, such as "Plant garage greenhouse"; Home
# Assistant gives it the id plant_garage_greenhouse), put on the spot's temperature and humidity sensor and on its grow-light plug,
# the entity or its device. A plug that lights two spots (the garage greenhouse and the succulent shelf share one) carries both
# labels and is sent once with both spots. Hourly (AREA_EVERY_S), or when the add-on starts, one template call asks Home Assistant
# for every plant_ label's entities and devices; only label ids that start with plant_ ever leave Home Assistant's template.
# Each entity is sent as kind plant with its spots (the label ids without plant_), a role and nothing else new:
#   temperature, humidity, battery   a sensor.* by its device_class (temperature also by a degree unit), its value and unit
#   light                            a switch.* or light.* (the grow-light plug), on or off only
# From a labeled device only those roles are taken, and of its switches and lights only the main one (the shortest entity id),
# so a plug's child lock or LED switch is never read as the light. An entity listed in the entities option keeps its listed kind
# (the options win) and the Log says so; a light all_lights picked becomes a plant light instead, so nothing is sent twice.
PLANT_LABEL_RE = re.compile(r'^plant_([a-z0-9_]{1,40})$')
PLANT_ROLES = ('temperature', 'humidity', 'battery', 'light')
MAX_PLANT_SPOTS = 20
MAX_PLANT_ITEMS = 60
PLANT_TEMPLATE = ("{%- set ns = namespace(o=[]) -%}"
                  "{%- for l in labels() | select('match', 'plant_[a-z0-9_]+$') -%}"
                  "{%- set e = namespace(dev=[]) -%}"
                  "{%- for d in label_devices(l) -%}{%- set e.dev = e.dev + [device_entities(d) | list] -%}{%- endfor -%}"
                  "{%- set ns.o = ns.o + [[l, label_entities(l) | list, e.dev]] -%}"
                  "{%- endfor -%}"
                  "{{ ns.o | tojson }}")
EID_RE = re.compile(r'^[a-z_]+\.[a-z0-9_]+$')


def parse_plants(got):
    """The template's answer, checked: [[label id, [entity ids], [[a device's entity ids], ...]], ...] ->
    {spot: {'direct': [ids], 'devices': [[ids], ...]}}, or None when the answer is not that shape. Pure."""
    if not isinstance(got, list):
        return None
    out = {}
    for row in got:
        if not (isinstance(row, list) and len(row) == 3 and isinstance(row[0], str)):
            return None
        m = PLANT_LABEL_RE.match(row[0])
        if not m or len(out) >= MAX_PLANT_SPOTS:
            continue
        ids = lambda xs: [x for x in xs if isinstance(x, str) and EID_RE.match(x)] if isinstance(xs, list) else []
        out[m.group(1)] = {'direct': ids(row[1]), 'devices': [ids(d) for d in row[2] if isinstance(d, list)] if isinstance(row[2], list) else []}
    return out


def get_plants(tok):
    """{spot: {'direct', 'devices'}} through Core's template API (one call), or None when it fails (an older Home Assistant with no
    labels(), an error): then no plant items go, and the Log says so once."""
    body = json.dumps({'template': PLANT_TEMPLATE}).encode('utf-8')
    req = urllib.request.Request(CORE + '/template', data=body, method='POST', headers={'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return parse_plants(json.loads(r.read().decode('utf-8')))
    except Exception:
        return None


def plant_role(eid, attrs):
    """What a plant entity reads: temperature, humidity, battery or light, else None (a power sensor, a signal reading ...). Pure."""
    attrs = attrs if isinstance(attrs, dict) else {}
    dom = eid.split('.')[0]
    if dom in ('switch', 'light'):
        return 'light'
    if dom != 'sensor':
        return None
    dc = attrs.get('device_class')
    if dc == 'humidity':
        return 'humidity'
    if dc == 'battery':
        return 'battery'
    if dc == 'temperature' or (dc is None and is_degrees(attrs.get('unit_of_measurement'))):
        return 'temperature'
    return None


def with_plants(states, watch, listed, labeled):
    """The watch list plus every plant entity as kind plant, and {entity id: {'spots': [...], 'role': ...}}, and the entity ids
    left out because the entities option lists them under another kind. labeled: get_plants()'s answer (None or {}: nothing).
    Pure."""
    out, meta, kept_listed = dict(watch), {}, []
    if not labeled:
        return out, meta, kept_listed
    attrs = {}
    for s in states if isinstance(states, list) else []:
        if isinstance(s, dict) and isinstance(s.get('entity_id'), str):
            attrs[s['entity_id']] = s.get('attributes') if isinstance(s.get('attributes'), dict) else {}
    for spot in sorted(labeled):
        got = labeled[spot]
        picked = [e for e in got.get('direct', []) if e in attrs and plant_role(e, attrs[e])]
        for dev in got.get('devices', []):
            here = [e for e in dev if e in attrs]
            picked += [e for e in here if plant_role(e, attrs[e]) in ('temperature', 'humidity', 'battery')]
            lights = sorted((e for e in here if plant_role(e, attrs[e]) == 'light'), key=lambda e: (len(e), e))
            picked += lights[:1]
        for e in picked:
            if e in listed:
                if e not in kept_listed:
                    kept_listed.append(e)
                continue
            m = meta.setdefault(e, {'spots': [], 'role': plant_role(e, attrs[e])})
            if spot not in m['spots']:
                m['spots'].append(spot)
    for e in sorted(meta)[MAX_PLANT_ITEMS:]:
        del meta[e]
    for e in meta:
        out[e] = 'plant'   # an all_lights pick becomes a plant light; the options list never changes
    return out, meta, sorted(kept_listed)


def plant_line(meta, kept_listed):
    """The one Log line for what the plant labels found (said when it changes). Pure."""
    spots = sorted({sp for m in meta.values() for sp in m['spots']})
    roles = {}
    for m in meta.values():
        roles[m['role']] = roles.get(m['role'], 0) + 1
    line = 'plants: %d %s, %d entities (%s)' % (len(spots), 'spot' if len(spots) == 1 else 'spots', len(meta),
                                                ', '.join('%s %d' % (r, roles[r]) for r in PLANT_ROLES if r in roles) or 'none')
    if kept_listed:
        line += '; %d listed in entities under another kind, sent as that kind (take them out of entities for the Plants page): %s' % (len(kept_listed), ', '.join(kept_listed)[:300])
    return line


# ---- Sprinklers (1.0.49, roadmap R-0010 step 3.1: Water's Sprinklers tab). Nothing is listed by hand: with all_irrigation on (the
# default) every switch.* and binary_sensor.* whose entity id starts with rachio (Home Assistant's Rachio integration, renamed
# rachio_* in this house), and any switch carrying a Rachio zone's zone_number, is sent as kind irrigation, on or off, with a role:
#   zone          a zone's switch (on while it waters)
#   standby       the controller's standby switch (on: no watering at all)
#   rain_delay    the controller's rain delay switch
#   rain_sensor   the rain sensor binary_sensor (on: it sees rain)
# The controller's online sensor (device_class connectivity) is left out: it already goes as device_online when listed. Schedule
# switches (schedule_summary or schedule_type) and anything else are left out, so a schedule's settings never leave the house.
# An entity listed in the entities option keeps its listed kind (the options win); listed as irrigation, its role is worked out
# the same way, and a listed one with no role read is a zone (a switch) or the rain sensor (a binary_sensor).
MAX_IRRIGATION = 40
IRRIGATION_ROLES = ('zone', 'standby', 'rain_delay', 'rain_sensor')


def irrigation_role(eid, attrs, listed=False):
    """What a Rachio entity is: zone, standby, rain_delay or rain_sensor, else None (its online sensor, a schedule, a sensor). Pure."""
    attrs = attrs if isinstance(attrs, dict) else {}
    dom, obj = eid.split('.', 1) if '.' in eid else ('', eid)
    if dom not in ('switch', 'binary_sensor'):
        return None
    if dom == 'binary_sensor':
        if attrs.get('device_class') == 'connectivity' or obj.endswith('_online') or obj.endswith('_connectivity'):
            return None
        if attrs.get('device_class') == 'moisture' or 'rain' in obj:
            return 'rain_sensor'
        return 'rain_sensor' if listed else None
    if 'schedule_summary' in attrs or 'schedule_type' in attrs or 'schedule' in obj:
        return None
    if obj.endswith('rain_delay'):
        return 'rain_delay'
    if obj.endswith('standby'):
        return 'standby'
    if 'zone_number' in attrs or 'zone_summary' in attrs or obj.startswith('rachio') or listed:
        return 'zone'
    return None


def with_irrigation(states, watch, listed, on=True):
    """The watch list plus every Rachio entity as kind irrigation, and {entity id: role} for every irrigation item (found or listed
    as irrigation). listed: the entities option ({id: kind}); a listed entity keeps its kind. Pure."""
    out, roles = dict(watch), {}
    attrs = {}
    for s in states if isinstance(states, list) else []:
        if isinstance(s, dict) and isinstance(s.get('entity_id'), str) and EID_RE.match(s['entity_id']):
            attrs[s['entity_id']] = s.get('attributes') if isinstance(s.get('attributes'), dict) else {}
    for e, k in listed.items():
        if k == 'irrigation' and e in attrs:
            r = irrigation_role(e, attrs[e], True)
            if r:
                roles[e] = r
    if on:
        found = []
        for e in sorted(attrs):
            if e in listed or e in roles:
                continue
            obj = e.split('.', 1)[1]
            if not (obj.startswith('rachio') or (e.startswith('switch.') and 'zone_number' in attrs[e])):
                continue
            r = irrigation_role(e, attrs[e])
            if r:
                found.append((e, r))
        room = max(0, min(MAX_IRRIGATION, MAX_ITEMS - len(out)))
        for e, r in found[:room]:
            roles[e] = r
            out[e] = 'irrigation'
    return out, roles


def irrigation_line(roles):
    """The one Log line for what all_irrigation found (said when it changes). Pure."""
    n = {}
    for r in roles.values():
        n[r] = n.get(r, 0) + 1
    return 'irrigation: %d entities (%s)' % (len(roles), ', '.join('%s %d' % (r, n[r]) for r in IRRIGATION_ROLES if r in n) or 'none')


# ---- Trash carts at the curb (1.0.57, roadmap R-0631 step 3.2). No sensor is named in the options or in code: put the
# Home Assistant label `trash_cart` on the sensor that says whether the trash cart is at the street, and `recycling_cart` on the
# recycling cart's (the entity, or its device: then its first binary_sensor, else its first sensor). Hourly (AREA_EVERY_S), or when
# the add-on starts, one template call asks for those two labels' entities and devices; only those two label ids are asked about.
# Each cart goes as kind bins with role trash or recycling and a state: curb (a binary sensor on, or a sensor reading curb, out,
# at_curb, present or detected), not_out (off, or not_out, in, clear, not_detected, absent) or unknown (anything else). A state
# and a time only: never a picture, a camera's address or any other attribute. An entity listed in the entities option keeps its
# listed kind (the options win). One entity per label; a second one is left out and the Log says so.
# A third label, `trash_check`, goes on the helper holding the last check's time (an input_datetime, or a timestamp sensor): its
# time rides each cart item as `reported`, so the site can tell a cart checked at 8 PM from one last checked at 1 PM, and reads
# a cart with no check for 13 hours as unknown. The helper itself is not sent.
BIN_LABELS = {'trash_cart': 'trash', 'recycling_cart': 'recycling', 'trash_check': 'check'}
BIN_ROLES = ('trash', 'recycling')
BINS_TEMPLATE = ("{%- set ns = namespace(o=[]) -%}"
                 "{%- for l in labels() | select('in', ['trash_cart', 'recycling_cart', 'trash_check']) -%}"
                 "{%- set e = namespace(dev=[]) -%}"
                 "{%- for d in label_devices(l) -%}{%- set e.dev = e.dev + [device_entities(d) | list] -%}{%- endfor -%}"
                 "{%- set ns.o = ns.o + [[l, label_entities(l) | list, e.dev]] -%}"
                 "{%- endfor -%}"
                 "{{ ns.o | tojson }}")
BIN_CURB = ('on', 'true', 'curb', 'at_curb', 'at the curb', 'out', 'present', 'detected')
BIN_NOT_OUT = ('off', 'false', 'not_out', 'not out', 'in', 'clear', 'not_detected', 'absent')


def bin_state(s):
    """A cart sensor's state as curb, not_out or unknown. Pure."""
    s = str(s or '').strip().lower()
    return 'curb' if s in BIN_CURB else 'not_out' if s in BIN_NOT_OUT else 'unknown'


def parse_bins(got):
    """The template's answer, checked: [[label id, [entity ids], [[a device's entity ids], ...]], ...] ->
    {role: {'direct': [ids], 'devices': [[ids], ...]}}, or None when the answer is not that shape. Pure."""
    if not isinstance(got, list):
        return None
    out = {}
    for row in got:
        if not (isinstance(row, list) and len(row) == 3 and isinstance(row[0], str)):
            return None
        role = BIN_LABELS.get(row[0])
        if not role:
            continue
        ids = lambda xs: [x for x in xs if isinstance(x, str) and EID_RE.match(x)] if isinstance(xs, list) else []
        out[role] = {'direct': ids(row[1]), 'devices': [ids(d) for d in row[2] if isinstance(d, list)] if isinstance(row[2], list) else []}
    return out


def get_bins(tok):
    """{role: {'direct', 'devices'}} through Core's template API (one call), or None when it fails: then no cart items go."""
    body = json.dumps({'template': BINS_TEMPLATE}).encode('utf-8')
    req = urllib.request.Request(CORE + '/template', data=body, method='POST', headers={'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return parse_bins(json.loads(r.read().decode('utf-8')))
    except Exception:
        return None


BIN_DOMAINS = ('binary_sensor', 'sensor', 'input_boolean', 'input_select')


def check_time(states, labeled):
    """The last cart check's time as UTC ISO, from the trash_check label's entity (its first input_datetime or sensor), or None.
    An input_datetime gives its timestamp attribute (Unix seconds); a timestamp sensor its state, an ISO time with its offset. Pure."""
    got = (labeled or {}).get('check')
    if not got:
        return None
    ids = list(got.get('direct', [])) + [e for dev in got.get('devices', []) for e in dev]
    by = {x['entity_id']: x for x in states if isinstance(x, dict) and isinstance(x.get('entity_id'), str)} if isinstance(states, list) else {}
    for e in ids:
        if e.split('.')[0] not in ('input_datetime', 'sensor') or e not in by:
            continue
        st = by[e]
        attrs = st.get('attributes') if isinstance(st.get('attributes'), dict) else {}
        ts = number(attrs.get('timestamp')) if e.startswith('input_datetime.') else None
        if ts is not None and attrs.get('has_date') is not False and 1e9 < ts < 1e10:
            return datetime.fromtimestamp(ts, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        v = str(st.get('state') or '')
        if re.match(r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d+)?)?([+-]\d{2}:\d{2}|Z)$', v):
            try:
                return datetime.fromisoformat(v.replace('Z', '+00:00')).astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
            except ValueError:
                pass
    return None


def with_bins(states, watch, listed, labeled):
    """The watch list plus each labeled cart sensor as kind bins, {entity id: role}, and the entity ids left out (a second one on a
    label, or one the entities option lists under another kind). labeled: get_bins()'s answer (None or {}: nothing). Pure."""
    out, roles, left = dict(watch), {}, []
    if not labeled:
        return out, roles, left
    have = {x['entity_id'] for x in states if isinstance(x, dict) and isinstance(x.get('entity_id'), str)} if isinstance(states, list) else set()
    for role in BIN_ROLES:
        got = labeled.get(role)
        if not got:
            continue
        picked = [e for e in got.get('direct', []) if e in have and e.split('.')[0] in BIN_DOMAINS]
        for dev in got.get('devices', []):
            here = sorted((e for e in dev if e in have), key=lambda e: (len(e), e))
            picked += [e for e in here if e.startswith('binary_sensor.')][:1] or [e for e in here if e.startswith('sensor.')][:1]
        for e in dict.fromkeys(picked):
            if e in listed or e in roles or role in roles.values():
                left.append(e)
                continue
            roles[e] = role
            out[e] = 'bins'
    return out, roles, sorted(set(left))


# ---- Room thermometers (1.0.79, roadmap R-0008, b-3f115101, 12/16/26). No sensor is named in the options or in code:
# put the Home Assistant label `room_temp` on each room's thermometer (the entity, or its device: then its first sensor with a degree
# unit, the shortest entity id first). The thermostat zones need none: they are kind climate and always count. Hourly (AREA_EVERY_S),
# or when the add-on starts, one template call asks for that one label's entities and devices; no other label id is asked about.
# Each thermometer goes as kind sensor with role room_temp, so the site's Comfort counts only these as rooms once any carries it.
# An entity the entities option lists as a sensor keeps its listing and gains the role; one listed under another kind, and a labeled
# entity that is not a sensor with a degree unit, are left out, and the Log says so. A reading, its unit, its time and its room only.
ROOM_LABEL = 'room_temp'
ROOMS_TEMPLATE = ("{%- set e = namespace(dev=[]) -%}"
                  "{%- if 'room_temp' in labels() -%}"
                  "{%- for d in label_devices('room_temp') -%}{%- set e.dev = e.dev + [device_entities(d) | list] -%}{%- endfor -%}"
                  "{{ [label_entities('room_temp') | list, e.dev] | tojson }}"
                  "{%- else -%}{{ [[], []] | tojson }}{%- endif -%}")


def parse_rooms(got):
    """The template's answer, checked: [[entity ids], [[a device's entity ids], ...]] -> {'direct': [ids], 'devices': [[ids], ...]},
    or None when the answer is not that shape. Pure."""
    if not (isinstance(got, list) and len(got) == 2 and isinstance(got[0], list) and isinstance(got[1], list)):
        return None
    ids = lambda xs: [x for x in xs if isinstance(x, str) and EID_RE.match(x)] if isinstance(xs, list) else []
    return {'direct': ids(got[0]), 'devices': [ids(d) for d in got[1] if isinstance(d, list)]}


def get_rooms(tok):
    """{'direct', 'devices'} through Core's template API (one call), or None when it fails: then no thermometer carries the role, and
    the site's Comfort keeps its own rules."""
    body = json.dumps({'template': ROOMS_TEMPLATE}).encode('utf-8')
    req = urllib.request.Request(CORE + '/template', data=body, method='POST', headers={'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return parse_rooms(json.loads(r.read().decode('utf-8')))
    except Exception:
        return None


def with_rooms(states, watch, listed, labeled):
    """The watch list plus each labeled room thermometer as kind sensor, the set of their ids (each one carries role room_temp), and
    the entity ids left out (not a sensor with a degree unit, or listed in the entities option under another kind).
    labeled: get_rooms()'s answer (None or {}: nothing). Pure."""
    out, rooms, left = dict(watch), set(), []
    if not labeled:
        return out, rooms, left
    deg = {x['entity_id'] for x in states if isinstance(x, dict) and isinstance(x.get('entity_id'), str) and x['entity_id'].startswith('sensor.')
           and is_degrees((x.get('attributes') or {}).get('unit_of_measurement'))} if isinstance(states, list) else set()
    picked = []
    for e in labeled.get('direct', []):
        (picked if e in deg else left).append(e)
    for dev in labeled.get('devices', []):
        picked += sorted((e for e in dev if e in deg), key=lambda e: (len(e), e))[:1]
    for e in dict.fromkeys(picked):
        if e in listed and listed[e] != 'sensor':
            left.append(e)
            continue
        rooms.add(e)
        out[e] = 'sensor'
    return out, rooms, sorted(set(left))


def rooms_line(rooms, left):
    """The one Log line for what the room_temp label found (said when it changes). Pure."""
    line = 'room temps: %d labeled' % len(rooms)
    if left:
        line += '; left out (not a temperature sensor, or listed in entities under another kind): %s' % ', '.join(left)[:300]
    return line


def refuses_rooms(code, ans):
    """True when the site answered 400 about a sensor's role (1.0.79): a site from before it. Pure."""
    m = str(ans.get('message', '')) if isinstance(ans, dict) else ''
    return code == 400 and ('room_temp' in m or 'carries a role' in m)


def bins_line(roles, left):
    """The one Log line for what the cart labels found (said when it changes). Pure."""
    found = ', '.join('%s %s' % (r, e) for e, r in sorted(roles.items(), key=lambda x: BIN_ROLES.index(x[1])))
    line = 'carts: %s' % (found or 'none labeled')
    if left:
        line += '; left out (a second sensor on a label, or listed in entities under another kind): %s' % ', '.join(left)[:300]
    return line


# 1.0.63 (R-0645 2.4): a Trim Lights controller's state. Home Assistant's template sensor (04.30's side) carries these attributes;
# only these leave the house, each checked the way the site checks it (checkLed in src/trim-lights.js), so one bad field is sent as
# null (or one bad list entry left out) instead of the site refusing the whole push.
LED_BOOLS = ('on', 'schedule_enabled', 'holidays_enabled')
LED_NAMES = ('look', 'schedule_look', 'look_override', 'effect', 'running_preset', 'running_playlist', 'palette')   # 1.0.66: what is playing now
LED_MAX = {'presets': 60, 'sections': 8, 'holidays': 20, 'colors': 5}
HEX6 = re.compile(r'^#[0-9a-f]{6}$')
MMDD = re.compile(r'^(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])$')


def led_name(v):
    """A short name, or None. Pure."""
    if not isinstance(v, str):
        return None
    v = ' '.join(v.split())
    return v[:60] if v and not re.search(r'[<>{}]', v) else None


def led_bool(v):
    if isinstance(v, bool):
        return v
    s = str(v).lower() if isinstance(v, str) else ''
    return True if s in ('on', 'true') else False if s in ('off', 'false') else None


def led_num(v, lo, hi):
    v = number(v) if not isinstance(v, bool) else None
    return v if v is not None and lo <= v <= hi else None


def led_of(attrs):
    """The `led` object from the controller sensor's attributes. Pure."""
    a = attrs if isinstance(attrs, dict) else {}
    out = {}
    for k in LED_BOOLS:
        out[k] = led_bool(a.get(k))
    for k in LED_NAMES:
        out[k] = led_name(a.get(k))
    b = led_num(a.get('brightness_pct'), 0, 100)
    out['brightness_pct'] = int(round(b)) if b is not None else None
    c = led_num(a.get('brightness_cap'), 1, 100)
    out['brightness_cap'] = int(round(c)) if c is not None else None
    rgb = a.get('rgb')
    out['rgb'] = [int(x) for x in rgb] if isinstance(rgb, (list, tuple)) and len(rgb) == 3 and all(isinstance(x, (int, float)) and not isinstance(x, bool) and 0 <= x <= 255 and x == int(x) for x in rgb) else None
    src = str(a.get('look_source') or '').strip().lower()
    out['look_source'] = src if src in ('hand', 'schedule') else None
    sp = led_num(a.get('speed'), 0, 255)   # 1.0.72 (R-0645 2.6): the effect's speed as WLED keeps it, for the pace of Today's drawing
    out['speed'] = int(sp) if sp is not None and sp == int(sp) else None
    hx = str(a.get('rgb_hex') or '').strip().lower()
    out['rgb_hex'] = hx if HEX6.match(hx) else None
    t = str(a.get('off_time') or '')[:5]
    out['off_time'] = t if re.match(r'^([01][0-9]|2[0-3]):[0-5][0-9]$', t) else None
    for k in ('watts_estimated', 'watts_measured'):
        w = led_num(a.get(k), 0, 2000)
        out[k] = round(w, 1) if w is not None else None
    presets = []
    for p in (a.get('presets') if isinstance(a.get('presets'), list) else [])[:LED_MAX['presets']]:
        p = p if isinstance(p, dict) else {'name': p}
        n = led_name(p.get('name'))
        if not n:
            continue
        cols = [str(x).lower() for x in (p.get('colors') if isinstance(p.get('colors'), list) else []) if isinstance(x, str) and HEX6.match(str(x).lower())][:LED_MAX['colors']]
        presets.append({'name': n, 'colors': cols, 'effect': led_name(p.get('effect'))})
    out['presets'] = presets
    sections, ids = [], set()
    for x in (a.get('sections') if isinstance(a.get('sections'), list) else [])[:LED_MAX['sections']]:
        if not isinstance(x, dict) or not led_name(x.get('name')):
            continue
        i = x.get('id')
        i = str(int(i)) if isinstance(i, (int, float)) and not isinstance(i, bool) and i == int(i) and 0 <= i <= 31 else str(i or '').lower()
        if not re.match(r'^[a-z0-9_]{1,30}$', i) or i in ids:
            continue
        ids.add(i)
        sections.append({'id': i, 'name': led_name(x.get('name')), 'on': led_bool(x.get('on')), 'look': led_name(x.get('look')), 'follows': led_bool(x.get('follows'))})
    out['sections'] = sections
    hols = []
    for h in (a.get('holidays') if isinstance(a.get('holidays'), list) else [])[:LED_MAX['holidays']]:
        if not isinstance(h, dict) or not led_name(h.get('name')) or not MMDD.match(str(h.get('start') or '')):
            continue
        end = str(h.get('end') or h.get('start'))
        hols.append({'name': led_name(h.get('name')), 'start': str(h['start']), 'end': end if MMDD.match(end) else str(h['start'])})
    out['holidays'] = hols
    return out



# 1.0.76 (R-0645 step 2.10, bug b-d9669dfb): the looks' real colors. Home Assistant's controller sensor lists every look with no
# colors and no effect, so Today's drawing fell back to the one rgb (amber) while a multicolor look played. The add-on reads the WLED
# controller itself on the house network (GET only, short timeout, size cap, hourly, the last good read kept on a failure) and fills
# only what the sensor left empty. Its address: the led_controller entry's wled option, else Home Assistant's own configuration_url
# for the entry's light (or its own entity), by template. Only http to a private IPv4 address, no name, path, query or
# credentials; the address never leaves the house.
WLED_EVERY_S = 3600
WLED_TIMEOUT_S = 3
WLED_CAP = 256 * 1024
WLED_PALX_PAGES = 10
WLED_URL = re.compile(r'^http://((?:10\.\d{1,3}|172\.(?:1[6-9]|2\d|3[01])|192\.168)\.\d{1,3}\.\d{1,3})(?::(\d{1,5}))?/?$')
_wled = {}   # {base: {'at': monotonic, 'looks': {name lower: {'colors', 'effect'}}}}


def wled_base(v):
    """The controller's base address if it is http to a private IPv4 address with no path, query or credentials, else None. Pure."""
    v = str(v or '').strip().lower()
    m = WLED_URL.match(v)
    if not m:
        return None
    if not all(0 <= int(x) <= 255 for x in m.group(1).split('.')):
        return None
    if m.group(2) and not 0 < int(m.group(2)) < 65536:
        return None
    return 'http://' + m.group(1) + (':' + m.group(2) if m.group(2) else '')


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """1.0.77 (08's note on #1518): a redirect is refused, so a device on the house network cannot send the read elsewhere."""
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


WLED_OPENER = urllib.request.build_opener(_NoRedirect)


def wled_get(url):
    """One GET on the house network: JSON, or None on any failure, a redirect, a non-200 or an answer over WLED_CAP."""
    try:
        req = urllib.request.Request(url, method='GET', headers={'User-Agent': 'lease-home-collector/wled-1'})
        with WLED_OPENER.open(req, timeout=WLED_TIMEOUT_S) as r:
            if r.status != 200:
                return None
            raw = r.read(WLED_CAP + 1)
        return None if len(raw) > WLED_CAP else json.loads(raw.decode('utf-8'))
    except Exception:
        return None


def _hexes(cols, most):
    """[r, g, b(, w)] triples to distinct #rrggbb, black dropped, at most `most`. Pure."""
    out = []
    for c in cols if isinstance(cols, list) else []:
        if isinstance(c, (list, tuple)) and len(c) >= 3 and all(isinstance(x, int) and not isinstance(x, bool) and 0 <= x <= 255 for x in c[:3]):
            h = '#%02x%02x%02x' % tuple(c[:3])
            if h != '#000000' and h not in out:
                out.append(h)
    return out[:most]


def _seg(p):
    seg = p.get('seg') if isinstance(p, dict) else None
    if isinstance(seg, dict):
        return seg
    return next((x for x in seg if isinstance(x, dict)), {}) if isinstance(seg, list) else {}


def _own_palette(name):
    """WLED's palettes that draw the segment's own color slots: Default and the '* Color...' ones (not '* Random Cycle'). Pure."""
    n = str(name or '').strip().lower()
    return n in ('', 'default') or (n.startswith('*') and 'random' not in n)


def wled_looks(presets, effects, palettes, palx):
    """{look name lower: {'colors': [#rrggbb up to 5], 'effect': name or None}} from WLED's /presets.json, /json/effects, /json/palettes
    and palette stops {palette id: [[pos, r, g, b], ...]}. A look on a color-slot palette takes its own colors (up to 3); any other
    palette its stops' distinct colors (up to 5); a playlist the union of its looks' colors in order (up to 5) and its first look's
    effect. Pure."""
    effects = effects if isinstance(effects, list) else []
    palettes = palettes if isinstance(palettes, list) else []
    by_id, out = {}, {}
    for k, p in (presets.items() if isinstance(presets, dict) else []):
        if not isinstance(p, dict) or not str(k).isdigit():
            continue
        by_id[int(k)] = p
    def plain(p):
        sg = _seg(p)
        fx, pal = sg.get('fx'), sg.get('pal')
        eff = led_name(effects[fx]) if isinstance(fx, int) and not isinstance(fx, bool) and 0 <= fx < len(effects) else None
        pname = palettes[pal] if isinstance(pal, int) and not isinstance(pal, bool) and 0 <= pal < len(palettes) else ''
        cols = _hexes(sg.get('col'), 3) if _own_palette(pname) else _hexes([x[1:4] for x in (palx or {}).get(pal, []) if isinstance(x, list) and len(x) >= 4], LED_MAX['colors'])
        return {'colors': cols, 'effect': eff}
    for i, p in sorted(by_id.items()):
        n = led_name(p.get('n'))
        if not n:
            continue
        pl = p.get('playlist')
        if isinstance(pl, dict) and isinstance(pl.get('ps'), list):
            cols, eff = [], None
            for j in pl['ps'][:50]:
                q = by_id.get(j) if isinstance(j, int) and not isinstance(j, bool) else None
                if not q or isinstance(q.get('playlist'), dict):
                    continue
                look = plain(q)
                eff = eff or look['effect']
                cols += [c for c in look['colors'] if c not in cols]
            out[n.lower()] = {'colors': cols[:LED_MAX['colors']], 'effect': eff}
        else:
            out[n.lower()] = plain(p)
    return out


def wled_palx_ids(presets, palettes):
    """The palette ids the looks use that are not color-slot palettes: only these need stops. Pure."""
    palettes = palettes if isinstance(palettes, list) else []
    ids = set()
    for p in (presets.values() if isinstance(presets, dict) else []):
        pal = _seg(p).get('pal') if isinstance(p, dict) else None
        if isinstance(pal, int) and not isinstance(pal, bool) and 0 <= pal < len(palettes) and not _own_palette(palettes[pal]):
            ids.add(pal)
    return ids


def wled_read(base, get=wled_get):
    """The controller's looks, read now (GET only), or None when any of the three lists cannot be read."""
    presets, effects, palettes = get(base + '/presets.json'), get(base + '/json/effects'), get(base + '/json/palettes')
    if not isinstance(presets, dict) or not isinstance(effects, list) or not isinstance(palettes, list):
        return None
    want, stops = wled_palx_ids(presets, palettes), {}
    page = 0
    while want - set(stops) and page < WLED_PALX_PAGES:
        got = get(base + '/json/palx?page=%d' % page)
        if not isinstance(got, dict):
            break
        for k, v in (got.get('p') or {}).items() if isinstance(got.get('p'), dict) else []:
            if str(k).isdigit() and int(k) in want and isinstance(v, list):
                stops[int(k)] = v
        m = got.get('m')
        page += 1
        if isinstance(m, int) and page > m:
            break
    return wled_looks(presets, effects, palettes, stops)


def wled_looks_for(base, now, get=wled_get):
    """The cached looks for a controller, read again at most hourly; a failed read keeps the last good one (or {} before any)."""
    c = _wled.get(base)
    if c is None or now - c['at'] >= WLED_EVERY_S:
        looks = wled_read(base, get)
        if looks is not None:
            c = {'at': now, 'looks': looks}
        else:
            c = {'at': now, 'looks': (c or {}).get('looks', {})}   # try again in an hour, keep the last good
        _wled[base] = c
    return c['looks']


def led_fill(led, looks):
    """The led object with each look's empty colors and effect filled from the controller's own looks, matched by name. What Home
    Assistant already sends is kept. Every value goes through the same checks as led_of. Pure."""
    if not isinstance(led, dict) or not looks:
        return led
    out = dict(led)
    ps = []
    for p in led.get('presets') or []:
        w = looks.get(str(p.get('name') or '').lower()) or {}
        q = dict(p)
        if not q.get('colors'):
            q['colors'] = [c for c in (w.get('colors') or []) if isinstance(c, str) and HEX6.match(c)][:LED_MAX['colors']]
        if not q.get('effect'):
            q['effect'] = led_name(w.get('effect'))
        ps.append(q)
    out['presets'] = ps
    return out


def wled_host_template(ids):
    """One template: each entity's device configuration_url, as a JSON list (ids are checked entity ids). Pure."""
    return '{{ [' + ', '.join("(device_attr(device_id('%s'), 'configuration_url') if device_id('%s') else none)" % (i, i) for i in ids if re.match(r'^[a-z_]+\.[a-z0-9_]+$', i)) + '] | tojson }}'


def wled_hosts(tok, entries):
    """{controller entity: base address} for each led_controller entry: its wled option when set and valid, else Home Assistant's
    configuration_url for its light option (or the entry itself), checked the same way. One template call; {} on a failure."""
    out, ask = {}, []
    for e in entries:
        ent = e.get('entity')
        if e.get('wled'):
            b = wled_base(e.get('wled'))
            if b:
                out[ent] = b
            continue
        src = e.get('light') if isinstance(e.get('light'), str) and re.match(r'^light\.[a-z0-9_]+$', e.get('light')) else ent
        ask.append((ent, src))
    if ask:
        body = json.dumps({'template': wled_host_template([s for _, s in ask])}).encode('utf-8')
        req = urllib.request.Request(CORE + '/template', data=body, method='POST', headers={'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'})
        try:
            with urllib.request.urlopen(req, timeout=20) as r:
                got = json.loads(r.read().decode('utf-8'))
        except Exception:
            got = []
        for (ent, _), u in zip(ask, got if isinstance(got, list) else []):
            b = wled_base(u)
            if b:
                out[ent] = b
    return out


# b-ce837a13 (1.0.76): the push holds MAX_ITEMS. The all_lights filler took every free place, and the plants, sprinklers and carts
# added after it fell off the end (the recycling cart never reached the site). Now the filler gives way: lights that came only
# through all_lights leave first, the last by entity id first; every listed or labeled item always goes.
def cut_counts(before, kept):
    """1.0.80 (bug b-8004a702): what this push left out to fit, {'lights': n, 'other': m}, from the items it meant to send and the
    ones it kept, so Site Status counts only real cuts (never an entity only a job reads). Pure."""
    have = {id(it) for it in kept}
    gone = [it for it in before if id(it) not in have]
    lights = sum(1 for it in gone if it.get('kind') == 'light')
    return {'lights': lights, 'other': len(gone) - lights}


def refuses_cut(code, ans):
    """True when the site answered 400 naming the cut field (1.0.80): a site from before it. Pure."""
    return code == 400 and isinstance(ans, dict) and '"cut"' in str(ans.get('message', ''))


def fit_items(items, allow):
    """(items within MAX_ITEMS, how many filler lights were left out). allow: the options list (entity id: kind). Pure.
    1.0.79 (b-3f115101, 08's check against b-8004a702): a room thermometer (role room_temp) is never the one cut. The room_temp
    label adds its sensors at the end of the watch list, so a list still over the limit after the filler lights give way would cut
    them first; they keep their places, and the last other items give way instead, in the same order as before."""
    over = len(items) - MAX_ITEMS
    if over <= 0:
        return items, 0
    filler = sorted((it.get('id') for it in items if it.get('kind') == 'light' and it.get('id') not in allow), reverse=True)
    drop = set(filler[:over])
    kept = [it for it in items if it.get('id') not in drop]
    if len(kept) > MAX_ITEMS:
        rooms = [it for it in kept if it.get('role') == 'room_temp'][:MAX_ITEMS]
        room_ids = {id(it) for it in rooms}
        rest = [it for it in kept if id(it) not in room_ids][:MAX_ITEMS - len(rooms)]
        keep = room_ids | {id(it) for it in rest}
        kept = [it for it in kept if id(it) in keep]
    return kept[:MAX_ITEMS], len(drop)


# 1.0.77 (R-0631): each cart's next pickup into Home Assistant's two date helpers (04.30 made them), so its own cards and
# automations read the same day the site does (the weekly map with the one-day moves applied). The site sends the two dates on a
# heartbeat answer; the add-on writes a helper only when Home Assistant's date differs, through input_datetime.set_datetime with
# the date alone. A helper that does not exist is skipped. Nothing else is read or written.
PICKUP_HELPERS = {'trash': 'input_datetime.next_trash_pickup', 'recycling': 'input_datetime.next_recycling_pickup'}
DAY_RE = re.compile(r'^\d{4}-(0[1-9]|1[0-2])-(0[1-9]|[12]\d|3[01])$')


def pickup_writes(pickups, states):
    """[(helper entity, YYYY-MM-DD)] for each cart whose date from the site is a real date, whose helper exists in Home Assistant,
    and whose helper does not already hold it. Pure."""
    if not isinstance(pickups, dict):
        return []
    have = {x.get('entity_id'): str(x.get('state') or '') for x in (states if isinstance(states, list) else []) if isinstance(x, dict)}
    out = []
    for role, ent in PICKUP_HELPERS.items():
        d = pickups.get(role)
        if isinstance(d, str) and DAY_RE.match(d) and ent in have and have[ent][:10] != d:
            out.append((ent, d))
    return out


def set_pickup(tok, ent, day):
    """input_datetime.set_datetime with the date alone. True on a 200."""
    body = json.dumps({'entity_id': ent, 'date': day}).encode('utf-8')
    req = urllib.request.Request(CORE + '/services/input_datetime/set_datetime', data=body, method='POST', headers={'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status == 200
    except Exception:
        return False


# 1.0.80 (b-88d3bf73): the student's school days into two Home Assistant helpers, named in the options school_today and
# school_tomorrow (input_booleans; blank is off), so no person's name is in this file: on means school. The site sends
# school { today, tomorrow } on a heartbeat answer, each true, false or null from its school calendar; the add-on turns a helper on
# or off only when Home Assistant's state differs, and leaves it alone on null (a school year the site has not loaded yet; a
# possible weather make-up day is off). A helper that does not exist is skipped. Nothing else is read or written.
SCHOOL_KEYS = ('today', 'tomorrow')


def school_helpers(opts):
    """{'today': entity id, 'tomorrow': entity id} from the options, each a valid input_boolean id or left out. Pure."""
    out = {}
    for k in SCHOOL_KEYS:
        v = str((opts or {}).get('school_' + k) or '').strip().lower()
        if EID_RE.match(v) and v.split('.')[0] == 'input_boolean':
            out[k] = v
    return out


def school_writes(school, states, helpers):
    """[(helper entity, 'on' or 'off')] for each day the site gave as true or false, whose helper is named in the options, exists in
    Home Assistant and does not already hold that state. Pure."""
    if not isinstance(school, dict) or not helpers:
        return []
    have = {x.get('entity_id'): str(x.get('state') or '') for x in (states if isinstance(states, list) else []) if isinstance(x, dict)}
    out = []
    for key, ent in helpers.items():
        v = school.get(key)
        if v is True or v is False:
            want = 'on' if v else 'off'
            if ent in have and have[ent] != want:
                out.append((ent, want))
    return out


def set_school(tok, ent, want):
    """input_boolean.turn_on or turn_off for one helper. True on a 200."""
    body = json.dumps({'entity_id': ent}).encode('utf-8')
    svc = 'turn_on' if want == 'on' else 'turn_off'
    req = urllib.request.Request(CORE + '/services/input_boolean/' + svc, data=body, method='POST', headers={'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status == 200
    except Exception:
        return False


def led_sig(led):
    """What counts as a change for a controller: everything but small swings in watts (rounded to 10 W), which ride the heartbeat."""
    if not isinstance(led, dict):
        return None
    d = dict(led)
    for k in ('watts_estimated', 'watts_measured'):
        if isinstance(d.get(k), (int, float)):
            d[k] = int(round(d[k] / 10.0)) * 10
    return json.dumps(d, sort_keys=True, separators=(',', ':'))


LEAK_TAIL = re.compile(r'_(water_leak|moisture|leak|wet|water)$')
TIME_RE = re.compile(r'^\d{4}-\d{2}-\d{2}T[0-9:.]+([+-]\d{2}:\d{2}|Z)?$')


def last_seen_ids(eid):
    """1.0.104: where Zigbee2MQTT's own last seen time for a leak sensor would be, its whole name first. Pure."""
    name = eid.split('.', 1)[1] if '.' in eid else eid
    return ['sensor.%s_last_seen' % n for n in dict.fromkeys((name, LEAK_TAIL.sub('', name)))]


def last_seen(states, eid):
    """1.0.104 (R-0086 3.1): when a leak sensor last sent anything, from its last seen entity, or None. Home Assistant's own
    last_reported is not used: it stands still while a battery sensor repeats the same value. Pure."""
    by = {s.get('entity_id'): s.get('state') for s in states if isinstance(s, dict)} if isinstance(states, list) else {}
    return next((by[i] for i in last_seen_ids(eid) if isinstance(by.get(i), str) and TIME_RE.match(by[i])), None)


def items_from_states(states, allow, areas=None, siblings=None, now=None, plants=None, irrigation=None, bins=None, bins_checked=None, rooms=None):
    """Home Assistant's /api/states answer filtered to the allowlist and turned into the site's items, in allowlist order.
    areas: {light or appliance id: area name}; a light or appliance carries its area (its room) as `area`, nothing else does.
    siblings: {appliance id: the sensor id reading its time remaining}; an appliance carries that as `value`, unit min."""
    by_id, every = {}, {}
    for s in states if isinstance(states, list) else []:
        if isinstance(s, dict) and s.get('entity_id') in allow:
            by_id[s['entity_id']] = s
        if isinstance(s, dict) and siblings and s.get('entity_id') in siblings.values():
            every[s['entity_id']] = s
    out = []
    for eid, kind in allow.items():
        s = by_id.get(eid)
        if s is None:
            continue
        if kind == 'camera_text':   # 1.0.93: the cleaned line (or its held or failed mark) and when it changed; no name, nothing else
            line, at = camera_line(s.get('state')), str(s.get('last_changed') or '')
            if line and at:
                out.append({'kind': kind, 'id': eid, 'at': at, 'state': line})
            continue
        attrs = s.get('attributes') if isinstance(s.get('attributes'), dict) else {}
        pm = (plants or {}).get(eid) if kind == 'plant' else None
        if kind == 'plant' and not pm:
            continue
        role = (irrigation or {}).get(eid) if kind == 'irrigation' else None
        if kind == 'irrigation' and role not in IRRIGATION_ROLES:
            continue   # 1.0.49: an irrigation item always carries its role (the site refuses one without)
        if kind == 'bins':
            role = (bins or {}).get(eid)
            if role not in BIN_ROLES:
                continue   # 1.0.57: a cart always carries its role; one listed by hand with no label is not sent
        if pm:   # 1.0.45 (R-0633): a reading as a sensor or battery reads, a grow light on or off only (never its brightness)
            state, value = to_state('light' if pm['role'] == 'light' else 'battery' if pm['role'] == 'battery' else 'sensor', s.get('state'), {})
            if pm['role'] == 'light':
                value = None
        else:
            state, value = to_state(kind, s.get('state'), attrs)
        # 1.0.37 (11/20/26): a water_heater entity (the Rinnai) keeps its operation mode in its state and the water's temperature in
        # current_temperature, so that attribute is its value; a plain temperature sensor listed as water_heater reads as before.
        heater_set = None
        if kind == 'water_heater' and eid.startswith('water_heater.'):
            t = number(attrs.get('current_temperature'))
            state, value = (None, t) if t is not None else ('unknown', None)
            # its target (attributes.temperature) rides as setpoint, never as the reading: the page says "set to" under it
            heater_set = number(attrs.get('temperature'))
        if kind == 'nas' and attrs.get('device_class') == 'timestamp' and value is None:
            state = 'unknown'
        item = {'kind': kind, 'id': eid, 'at': str(s.get('last_changed') or s.get('last_updated') or '')}
        # 1.0.34 (R-0490 2.2): a sensor's or battery's last_reported, when the device last spoke even with the same value, so the
        # site can tell a sensor gone quiet from a steady reading (last_changed stays put while the value holds). A time only.
        rep = s.get('last_reported')
        if (kind in ('sensor', 'battery') or (pm and pm['role'] != 'light')) and isinstance(rep, str) and re.match(r'^\d{4}-\d{2}-\d{2}T[0-9:.]+([+-]\d{2}:\d{2}|Z)?$', rep):
            item['reported'] = rep
        if kind == 'leak':   # 1.0.104: left off when Zigbee2MQTT gives no time, so the site never calls it quiet
            seen = last_seen(states, eid)
            if seen:
                item['reported'] = seen
        name = attrs.get('friendly_name')
        if isinstance(name, str) and name.strip():
            item['name'] = ' '.join(name.split())[:60]
        if state is not None:
            item['state'] = state
        if value is not None:
            item['value'] = value
            unit = 'unix_min' if kind == 'nas' and attrs.get('device_class') == 'timestamp' else '%' if kind == 'light' else attrs.get('unit_of_measurement')
            if isinstance(unit, str) and 0 < len(unit) <= 12:
                item['unit'] = unit
        if heater_set is not None and -50 <= heater_set <= 150:   # the site's setpoint range (checkPush); a target past it is left off
            item['setpoint'] = heater_set
        if kind == 'climate':
            sp = climate_setpoint(item.get('state'), attrs)
            if sp is not None and -50 <= sp <= 150:
                item['setpoint'] = sp
            if 'value' in item and 'unit' not in item:
                item['unit'] = '°F'   # Home Assistant gives a zone's temperatures in the house's own unit and does not say it on the entity
        # a room's area (1.0.5 lights, 1.0.7 appliances; 1.0.36 thermostat zones and room temperature sensors, for Comfort by floor)
        if areas and areas.get(eid) and (kind in ('light', 'appliance', 'climate', 'leak') or (kind == 'sensor' and is_degrees(item.get('unit')))):
            item['area'] = areas[eid]
        if kind == 'appliance' and siblings and siblings.get(eid) and item.get('state') in ('running', 'paused'):
            left = remaining_minutes(every.get(siblings[eid]), now)
            if left is not None:
                item['value'], item['unit'] = left, 'min'
        if pm:
            item['spots'], item['role'] = list(pm['spots']), pm['role']
        if role:
            item['role'] = role
        if rooms and eid in rooms and kind == 'sensor' and is_degrees(item.get('unit')):
            item['role'] = 'room_temp'   # 1.0.79: a room's thermometer (the room_temp label), for Comfort
        if kind == 'bins' and bins_checked:
            item['reported'] = bins_checked   # 1.0.57: the last cart check's time (the trash_check label)
        if kind == 'led_controller':
            item['led'] = led_of(attrs)   # 1.0.63: the agreed attributes only, checked here as the site checks them
        if not item['at']:
            continue
        if kind == 'frigate' and 'value' in item and item.get('unit') not in FRIGATE_UNITS:
            continue   # 1.0.46: only a speed in ms or a CPU in %
        out.append(item)
    return out


def refuses_reported(code, ans):
    """True when the site answered 400 naming the `reported` field (1.0.34): a site from before it, after a rollback or a failed
    deploy. Pure."""
    return code == 400 and isinstance(ans, dict) and 'reported' in str(ans.get('message', ''))


def refuses_plant(code, ans):
    """True when the site answered 400 naming the plant kind (1.0.45): a site from before it. Pure."""
    return code == 400 and isinstance(ans, dict) and 'plant' in str(ans.get('message', ''))


def refuses_irrigation(code, ans):
    """True when the site answered 400 naming the irrigation kind (1.0.49): a site from before it. Pure."""
    return code == 400 and isinstance(ans, dict) and 'irrigation' in str(ans.get('message', ''))


def refuses_leds(code, ans):
    """True when the site answered 400 naming the led_controller kind (1.0.63): a site from before it. Pure."""
    return code == 400 and isinstance(ans, dict) and 'led_controller' in str(ans.get('message', ''))


def refuses_leak(code, ans):
    """True when the site answered 400 naming the leak kind (1.0.104): a site from before it. Pure."""
    return code == 400 and isinstance(ans, dict) and 'kind "leak"' in str(ans.get('message', ''))


def refuses_porch(code, ans):
    """True when the site answered 400 naming the porch_package kind (1.0.68): a site from before it, or cameras not allowed on
    Site Status. Pure."""
    return code == 400 and isinstance(ans, dict) and 'porch_package' in str(ans.get('message', ''))


_CAMERA_TEXT = []   # camera_text.py once loaded; [None] when it is not there


def camera_line(state):
    """A camera helper's state cleaned by camera_text.py (1.0.93), or None for nothing to send. With that file missing or failing the
    text stays in the house. The text is never logged."""
    if not _CAMERA_TEXT:
        try:
            import importlib.util
            spec = importlib.util.spec_from_file_location('camera_text', os.path.join(os.path.dirname(os.path.abspath(__file__)), 'camera_text.py'))
            m = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(m)
            _CAMERA_TEXT.append(m)
        except Exception as e:
            log('camera descriptions: camera_text.py did not load (%s); none are sent' % type(e).__name__)
            _CAMERA_TEXT.append(None)
    try:
        return _CAMERA_TEXT[0].clean(state) if _CAMERA_TEXT[0] else None
    except Exception:
        return None


def refuses_camera_text(code, ans):
    """True when the site answered 400 naming the camera_text kind (1.0.93): a site from before it, cameras not allowed on Site
    Status, or a helper the site does not know. Pure."""
    return code == 400 and isinstance(ans, dict) and 'camera_text' in str(ans.get('message', ''))


def refuses_bins(code, ans):
    """True when the site answered 400 naming the bins kind (1.0.57): a site from before it. Pure."""
    return code == 400 and isinstance(ans, dict) and 'bins' in str(ans.get('message', ''))


def payload(items, reason, watching=None, version=True, reported=True, plants=True, irrigation=True, bins=True, cut=None):
    """The push body. watching (a heartbeat only, at most hourly): the entity ids this add-on watches, for Site Status.
    addon (1.0.29): this add-on's VERSION, on every push, so Site Status can say when the house runs an older one; version=False
    leaves it out, for a site from before 1.0.29 that refuses the field."""
    if not plants:   # 1.0.45: a site that refuses the plant kind gets every other item
        items = [it for it in items if it.get('kind') != 'plant']
    if not irrigation:   # 1.0.49: a site that refuses the irrigation kind gets every other item
        items = [it for it in items if it.get('kind') != 'irrigation']
    if not bins:   # 1.0.57: a site that refuses the bins kind gets every other item
        items = [it for it in items if it.get('kind') != 'bins']
    if not reported:   # 1.0.34: a site that refuses `reported` gets the items without it
        items = [{k: v for k, v in it.items() if k != 'reported'} for it in items]
    b = {'v': 1, 'reason': reason, 'items': items[:MAX_ITEMS]}
    if cut is not None and reason == 'heartbeat':   # 1.0.80 (bug b-8004a702): what this push left out to fit, on a heartbeat only
        b['cut'] = {'lights': int(cut.get('lights', 0)), 'other': int(cut.get('other', 0))}
    if version:
        b['addon'] = VERSION
    if watching is not None and reason == 'heartbeat':
        b['watching'] = list(watching)[:MAX_WATCHING]
    return b


WATCH_EVERY_S = 3600   # the watch list rides a heartbeat at most hourly (1.0.11, R-0416 step 3.8)
MAX_WATCHING = 1000


def watch_list(watch, states, opts, power_mod=None):
    """Every entity id the add-on watches, sorted: the options list plus what all_lights and all_appliances picked (watch), plus
    every sensor all_power's job reads (power_job.select with power_exclude) while all_power is on. Entity ids only: never the
    push link or an option's value. Pure."""
    ids = set(e for e in watch if isinstance(e, str) and re.match(r'^[a-z_]+\.[a-z0-9_]+$', e))
    if power_mod is not None and opts.get('all_power', True) is not False and callable(getattr(power_mod, 'select', None)):
        extra = [str(w).strip() for w in (opts.get('power_exclude') or []) if isinstance(w, str) and str(w).strip()][:50]
        try:
            ids.update(power_mod.select(states, extra))
        except Exception:
            pass
    return sorted(ids)[:MAX_WATCHING]


def with_room(items, states, mod, room, now):
    """The items with the pc room's after them (1.0.88, R-0758 1.2), or as they were when it is off or cannot be read. Never raises."""
    if mod is None or not room:
        return items
    try:
        return items + mod.items(states, room, now)
    except Exception:
        return items


def refuses_room(code, ans):
    """True when the site answered 400 naming the pc_room kind (1.0.88): a site from before it, or a reading it does not take. Pure."""
    msg = str(ans.get('message', '')) if isinstance(ans, dict) else ''
    return code == 400 and ('pc_room' in msg or 'unknown field "color"' in msg)   # 1.0.89 (b-78be2991): only this kind sends color, and a site from before it names the field


LEAK_RETRY_S = 600   # 1.0.104: after an older site refuses a leak sensor, it is offered again this soon, never dropped until a restart
ROOM_RETRY_S = 3600   # after the site refuses a pc room reading, the pushes go without the room this long


def sig(it):
    """What was sent for one item: its state and value, and a light controller's state (1.0.63). Pure."""
    if it.get('kind') == 'pc_room':   # 1.0.88: its color and looks too; the last active time alone is no change, it rides the heartbeat
        return (it.get('state'), it.get('value'), it.get('rgb'), it.get('color'), it.get('options'), it.get('name'))
    return (it.get('state'), it.get('value'), led_sig(it.get('led')))


def changed(items, last):
    """The items whose state or value differs from what was last sent (last: {id: sig(item)})."""
    return [it for it in items if last.get(it['id']) != sig(it)]


def get_states(tok):
    req = urllib.request.Request(CORE + '/states', headers={'Authorization': 'Bearer ' + tok, 'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read().decode('utf-8'))


def behind_line(ans, said):
    """The one Log line when the site expects a newer add-on (1.0.29): the site's push answer carries `expected` and `behind`.
    Returns (line or None, what to remember), so it is said once per expected version, never on every push. Pure."""
    exp = ans.get('expected') if isinstance(ans, dict) else None
    if not isinstance(exp, str) or not re.match(r'^\d{1,3}\.\d{1,3}\.\d{1,4}$', exp):
        return None, said
    if ans.get('behind') is not True or exp == said:
        return None, (exp if ans.get('behind') is True else None)
    return ('the site expects add-on %s and this is %s: copy the new folder over /addons/home-collector and press Update '
            '(or Rebuild) in Home Assistant' % (exp, VERSION)), exp


def push(url, body):
    if not PUSH_RE.match(url):
        raise ValueError('refusing to send anywhere but theleases.org')
    data = json.dumps(body, separators=(',', ':')).encode('utf-8')
    req = urllib.request.Request(url, data=data, method='POST', headers={'Content-Type': 'application/json', 'User-Agent': 'lease-home-collector/1'})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status, json.loads(r.read().decode('utf-8') or '{}')
    except urllib.error.HTTPError as e:
        try:
            msg = json.loads(e.read().decode('utf-8') or '{}')
        except ValueError:
            msg = {}
        return e.code, msg


# ---- Extra jobs (R-0378 and later): optional modules beside this file, each with run(cfg, now, http).
# A job runs only when every option it needs is set (blank options skip it), at most every `every` seconds, in the same loop.
# cfg is the add-on's options plus cfg['state'], the job's own state from STATE_DIR/<name>.json; when run returns a dict it is saved
# as the new state. A job's options (Radarr, Plex) stay on this machine: nothing here sends them, and push() only ever sends items.
# http(method, url, headers=None, body=None, timeout=20) -> (status, bytes) is plain urllib; each job decides where it may call.
STATE_DIR = '/data/jobs'
JOBS = [
    {'name': 'readnow', 'module': 'readnow_job', 'needs': ('push_url',), 'every': 300},   # Read Plex now (1.0.75, R-0479 3.1): Lidarr, Radarr and Sonarr imports (GETs only) and the site's open asks, first in the batch so the library, movies and TV jobs after it see them
    {'name': 'movies', 'module': 'movies_job', 'needs': ('radarr_url', 'radarr_key', 'plex_url', 'plex_token'), 'every': 300},   # actions and (1.0.13) TV plays every 5 minutes; movies_job.py sends the library at most hourly itself (R-0378)
    {'name': 'streams', 'module': 'streams_job', 'needs': ('plex_url', 'plex_token'), 'every': 15, 'tick': True},   # read only: what Plex is streaming, sampled every 15 s on the fast path (1.0.27, R-0484 3.6; each minute on the slow thread before), posted on any change and every minute while one plays, else every 5 (R-0407)
    {'name': 'tv', 'module': 'tv_job', 'needs': ('sonarr_url', 'sonarr_key'), 'every': 300},   # read only: Sonarr's shows, first-time imports and calendar, posted at most hourly by tv_job.py itself (R-0412)
    {'name': 'shows', 'module': 'show_add', 'needs': ('push_url', 'sonarr_url', 'sonarr_key'), 'every': 300},   # the household's show asks go to Sonarr (R-0717 2.1): a read-only check first, then the asked seasons on, read back; never a delete, never anything off
    {'name': 'power', 'module': 'power_job', 'needs': ('push_url',), 'every': 5, 'tick': True},   # read only: every power and energy sensor, sampled each minute, posted as 5-minute buckets (R-0416), and live watts with the Powerwall gateway's readings every 5 s (1.0.14; 10 s in 1.0.12; only when changed, at least every 60 s); all_power: false turns it off
    {'name': 'motion', 'module': 'motion_job', 'needs': ('push_url',), 'every': 5, 'tick': True},   # read only: the motion sensors and each motion automation's timer (timer.*_motion_off), every 5 s when changed, at least every 60 s (1.0.19, R-0448); all_motion: false turns it off
    {'name': 'detect', 'module': 'detect_job', 'needs': ('push_url',), 'every': 5, 'tick': True},   # read only: the detection sensors the detections option lists, state and last_changed only, every 5 s when changed, open ones at least every 60 s (1.0.50, R-0320 6.5); an empty list sends nothing
    {'name': 'birds', 'module': 'birds_job', 'needs': ('push_url', 'birds_event'), 'every': 30},   # the bird feeder camera (1.0.81, Birds 1.1): the bird-visit event's history every 30 s, each visit's photo and clip from Core's API, posted once to the site's birds routes; blank birds_event is off
    {'name': 'nowplaying', 'module': 'nowplaying_job', 'needs': ('push_url', 'poster_player'), 'every': 5, 'tick': True},   # read only: what the home theater's player plays, each poll, for the poster screen (R-0018 3.4)
    {'name': 'clients', 'module': 'clients_job', 'needs': ('push_url',), 'every': 900},   # read only: the router's client list (ASUSWRT device_trackers), every 15 minutes (R-0164 0.1); all_router_clients: false turns it off
    {'name': 'plays', 'module': 'plays_job', 'needs': ('push_url', 'plex_url', 'plex_token', 'plex_account_id'), 'every': 300},   # read only: the owner's Plex music plays for the Listening log, every 5 minutes (R-0018 3.5; every 15 before 1.0.13)
    {'name': 'covers', 'module': 'covers_job', 'needs': ('push_url', 'plex_url', 'plex_token', 'plex_account_id'), 'every': 300},   # read only: each played album's cover from Plex, once per album, at most 12 a run (1.0.18, R-0447; the album id from parentThumb since 1.0.20)
    {'name': 'library', 'module': 'library_job', 'needs': ('push_url', 'plex_url', 'plex_token'), 'every': 300},   # read only: the Plex music library (artists, albums, tracks), daily and when a section changes, a few pages a run (1.0.20, R-0451); music_library: false turns it off
    {'name': 'wake', 'module': 'wake_job', 'needs': ('push_url',), 'every': 15},   # read only: the wake-up routine's three helpers, posted when one changes (1.0.20, R-0453); wake_up: false turns it off
    {'name': 'books', 'module': 'books_job', 'needs': ('push_url', 'bookshelf_url', 'bookshelf_key'), 'every': 300},   # Bookshelf (1.0.41, R-0568 0.2): its books, authors, queue, wanted, calendar and history hourly, read only; the owner's adds every 5 minutes; never a delete
    {'name': 'grabs', 'module': 'books_grab', 'needs': ('push_url',), 'every': 60},   # the site's own book downloads (1.0.97, R-0568 5.10): its download files to SABnzbd and the finished EPUB back, every 5 minutes, or each minute while one is open; blank options do nothing and say "not set up"
    {'name': 'lidarr', 'module': 'lidarr_job', 'needs': ('push_url', 'lidarr_url', 'lidarr_key'), 'every': 300},   # read only: Lidarr's artists, wanted albums and queue, posted at most hourly by lidarr_job.py itself (1.0.51, R-0479 1.1); every call a GET
    {'name': 'plexcheck', 'module': 'plexcheck_job', 'needs': ('plex_url', 'plex_token'), 'every': 3600},   # once (1.0.62, R-0015 2.2): Plex Home users and PINs from plex.tv, one rate and clear on the owner's own account, to the Log tab only; plex_check: false turns it off
    {'name': 'rating', 'module': 'rating_job', 'needs': ('push_url', 'plex_url', 'plex_token'), 'every': 60},   # 1.0.69 (R-0015 2.3): each person's stars from the Movie Log to their own Plex rating, one way, through the owner's Plex Home switch (a person's token used once, never kept); plex_ratings: false turns it off
    {'name': 'musicstars', 'module': 'music_stars_job', 'needs': ('push_url', 'plex_url', 'plex_token'), 'every': 60},   # 1.0.98 (R-0738 1.2): hearts and album stars, both ways with each person's own Plex; only item numbers, stars and set times leave the house; music_stars: false turns it off
    {'name': 'trim', 'module': 'trim_job', 'needs': ('push_url',), 'every': 5, 'tick': True},   # Trim Lights' controls (1.0.65, R-0645 2.4): the site's command queue every 5 s, only when a led_controller entity has a script; each command checked again, one script.turn_on on that controller's own script, its state read back
    {'name': 'growlight', 'module': 'growlight_job', 'needs': ('push_url',), 'every': 5, 'tick': True},   # the Plants page's grow-light switch (1.0.73, R-0633 2.5): the site's command queue (device plants) every 5 s, only when the plant labels found a grow light; each command checked against this job's own allowlist of plant lights, one switch or light turn_on or turn_off, its state read back
    {'name': 'pcroom', 'module': 'pc_room_job', 'needs': ('push_url', 'pc_room_script'), 'every': 5, 'tick': True},   # one room's lights and PC lights (1.0.88, R-0758 1.2): the site's command queue every 5 s, on the job's own thread; each command checked against the pc_room options, one call to the one listed script
    {'name': 'halog', 'module': 'halog_job', 'needs': ('push_url',), 'every': 60},   # Home Assistant's own list of warnings and errors, cleaned here (1.0.95, R-0624 1.1): does and reads nothing until the owner allows it on the site (HALOG below), then hourly, posted only when the site asks
    {'name': 'queue', 'module': 'queue_job', 'needs': ('push_url',), 'every': 60},   # read only: the Sonarr and Radarr download queues, a row per title with percent done, posted when it changes (1.0.25, R-0484 3.1); skips an app whose options are blank
]
# Every job's run ends in one outcome line (1.0.20, R-0451 1.3): "job <name>: ok ..." with the counts the job put in
# cfg['outcome'], or "job <name>: error ..." when it threw or set cfg['failed'] (a Plex or site refusal it will retry), so a job that does nothing, or fails, still shows in the Log tab. A job that runs
# more often than OUTCOME_EVERY_S (the 5-second power, motion and Now showing jobs, the minute streams job, the wake job) would
# bury the log, so its line comes on its first run, whenever it turns from ok to failing or back (or its error changes), and
# otherwise as one summary every OUTCOME_EVERY_S: "job power: ok, 180 runs since 11:30:05 PM".
OUTCOME_EVERY_S = 300
OUTCOMES = {}   # name -> {'said': last line's kind and error, 'since': unix, 'runs': n, 'errors': n, 'last': text}
OUTCOME_LOCK = threading.Lock()   # the fast jobs and the slow jobs' thread both write outcome lines (1.0.26)
# The fast path (1.0.26, bug b-9b7cba8e): the jobs marked 'tick' (power, motion, Now showing, every 5 s) run on the main loop, and
# every other job runs on one worker thread (SLOW), started after a poll only when the last batch has finished, so a slow minute
# job (a Sonarr read that hangs, a Plex library walk) can never hold back the 5-second posts. Each job is run by one thread only
# and keeps its own state file; `ran` and `mods` are shared, but each job's keys are written only by the thread that runs it.
SLOW = {'thread': None}


def http(method, url, headers=None, body=None, timeout=20):
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def raw_options(path=None):
    try:
        with open(path or OPTIONS) as f:
            o = json.load(f)
        return o if isinstance(o, dict) else {}
    except (OSError, ValueError):
        return {}


def due_jobs(opts, ran, now, jobs=None):
    """The jobs whose options are all set and whose interval has passed. ran: {name: last run, monotonic seconds}. Pure."""
    out = []
    for j in jobs if jobs is not None else JOBS:
        if any(not str(opts.get(k) or '').strip() for k in j['needs']):
            continue
        if j['name'] in ran and now - ran[j['name']] < j.get('every', 3600):
            continue
        out.append(j)
    return out


def load_job(j):
    """The job's module from beside this file, or None when it is not installed."""
    import importlib.util
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), j['module'] + '.py')
    if not os.path.exists(path):
        return None
    spec = importlib.util.spec_from_file_location(j['module'], path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m if callable(getattr(m, 'run', None)) else None


def outcome(j, ok, text, now=None):
    """The job's outcome line (see OUTCOMES above), printed or counted toward the next summary. Returns the line printed, or None."""
    with OUTCOME_LOCK:
        return _outcome(j, ok, text, now)


def _outcome(j, ok, text, now=None):
    now = time.time() if now is None else now
    name, every = j['name'], j.get('every', 3600)
    line = 'job %s: %s' % (name, ('ok' + (', ' + text if text else '')) if ok else ('error: ' + text))
    if every >= OUTCOME_EVERY_S:
        log(line)
        return line
    o = OUTCOMES.setdefault(name, {'said': None, 'since': now, 'runs': 0, 'errors': 0})
    kind = 'ok' if ok else 'error: ' + text
    o['runs'] += 1
    o['errors'] += 0 if ok else 1
    o['last'] = text
    if kind != o['said']:
        o.update(said=kind, since=now, runs=0, errors=0)
        log(line)
        return line
    if now - o['since'] >= OUTCOME_EVERY_S:
        n, e = o['runs'], o['errors']
        msg = 'job %s: %s, %d runs since %s%s' % (name, 'ok' if not e else '%d of %d runs failed' % (e, n), n, stamp(o['since']),
                                                   (' (last: %s)' % o['last'][:120]) if o.get('last') else '')
        o.update(since=now, runs=0, errors=0)
        log(msg)
        return msg
    return None


# What the site last said about the Home Assistant log (1.0.95, R-0624 1.1): None until its heartbeat answer says, which reads and
# sends nothing. Replaced whole, never changed in place: the job reads it on another thread.
HALOG = [None]


def hear_halog(ans):
    """Keep the site's word from a push's answer: { halog: { on, ask? } }. An answer without it changes nothing."""
    h = ans.get('halog') if isinstance(ans, dict) else None
    if not isinstance(h, dict) or not isinstance(h.get('on'), bool):
        return
    ask = h.get('ask')
    HALOG[0] = dict({'on': h['on']}, **({'ask': ask} if h['on'] and isinstance(ask, str) and re.match(r'^[0-9]{10,16}$', ask) else {}))


def run_jobs(opts, ran, mods, now_mono, state_dir=None, only_tick=False, only_slow=False):
    """Run each due job once; a failing job is logged and tried again at its next interval. only_tick: only the jobs marked
    'tick' (the power job's live watts, 1.0.12), run between polls so they keep their own pace whatever poll_seconds is.
    only_slow: only the others (1.0.26: the worker thread's batch, see SLOW).
    Never raises (1.0.20): a job that cannot load, has unreadable state, throws, or cannot save its state says so in its outcome
    line instead of stopping the add-on or going quiet."""
    d = state_dir or STATE_DIR
    pick = [x for x in JOBS if x.get('tick')] if only_tick else [x for x in JOBS if not x.get('tick')] if only_slow else None
    for j in due_jobs(opts, ran, now_mono, pick):
        fresh = j['name'] not in ran   # the job's first run since the add-on started (1.0.26: a held retry wait is dropped then)
        ran[j['name']] = now_mono
        if j['name'] not in mods:
            try:
                mods[j['name']] = load_job(j)
            except Exception as e:   # a module that does not import (1.0.20: this stopped the whole add-on before)
                mods[j['name']] = None
                outcome(j, False, 'could not load %s.py: %s: %s' % (j['module'], type(e).__name__, str(e)[:160]))
                continue
            if mods[j['name']] is None:
                outcome(j, False, '%s.py is not installed; copy the whole add-on folder again' % j['module'])
        m = mods[j['name']]
        if m is None:
            continue
        sp = os.path.join(d, j['name'] + '.json')
        note = ''
        try:
            with open(sp) as f:
                st = json.load(f)
            if not isinstance(st, dict):
                st, note = {}, 'its saved state was not readable, so it started fresh'
        except OSError:
            st = {}
        except ValueError:
            st, note = {}, 'its saved state was not readable, so it started fresh'
        cfg = dict(opts, state=st, fresh=fresh, state_dir=d, halog=HALOG[0])   # state_dir (1.0.75): where readnow.json is, for the jobs that read Read Plex now's asks
        try:
            new = m.run(cfg, time.time(), http)
            if isinstance(new, dict):
                os.makedirs(d, exist_ok=True)
                with open(sp + '.tmp', 'w') as f:
                    json.dump(new, f)
                os.replace(sp + '.tmp', sp)
            said = str(cfg.get('outcome') or '').strip()[:300]
            outcome(j, not cfg.get('failed'), '; '.join(x for x in (said, note) if x) or ('' if not cfg.get('failed') else 'it did not finish'))
        except Exception as e:
            outcome(j, False, '%s: %s' % (type(e).__name__, str(e)[:200]))


def main():
    try:
        url, poll, allow = load_options()
    except (OSError, ValueError) as e:
        log('options: %s' % e)
        return 1
    tok = token()
    if not tok:
        log('no SUPERVISOR_TOKEN: homeassistant_api must be true and run.sh must use with-contenv')
        return 1
    log('version %s: watching %d entities, polling every %ds, heartbeat every %ds' % (VERSION, len(allow), poll, HEARTBEAT_S))
    last, beat = {}, None  # None: the first push is a heartbeat, however long the machine has been up
    opts, ran, mods = raw_options(), {}, {}
    all_lights = opts.get('all_lights', True) is not False
    all_appliances = opts.get('all_appliances', True) is not False
    all_plants = opts.get('all_plants', True) is not False   # 1.0.45 (R-0633): the plant_ labels
    labeled, plants_at, plant_said, plant_fail_said = None, None, None, False
    send_plants = True   # 1.0.45: plant items ride every push unless an older site refused the kind (until restart)
    all_irrigation = opts.get('all_irrigation', True) is not False   # 1.0.49 (R-0010 3.1): the Rachio entities
    send_irrigation, irrigation_said = True, None   # 1.0.49: irrigation items ride every push unless an older site refused the kind
    blabeled, bins_at, bins_said, send_bins = None, None, None, True   # 1.0.57 (R-0631 3.2): the trash_cart and recycling_cart labels
    send_cut = True   # 1.0.80 (bug b-8004a702): the cut count rides each heartbeat unless an older site refused it (until restart)
    rlabeled, rooms_at, rooms_said, send_rooms = None, None, None, True   # 1.0.79: the room_temp label (room thermometers, for Comfort)
    send_porch = True   # 1.0.68 (R-0320 6.6): the package-on-porch switch rides every push unless the site refused it (until restart)
    send_ctext = True   # 1.0.93 (R-0320 6.10): the cameras' descriptions ride every push unless the site refused them (until restart)
    leak_off_until = 0.0   # 1.0.104: leak sensors ride every push; after an older site refuses the kind they wait LEAK_RETRY_S
    send_leds = True   # 1.0.63 (R-0645 2.4): light controllers ride every push unless an older site refused the kind (until restart)
    led_entries = [e for e in (opts.get('entities') or []) if isinstance(e, dict) and e.get('kind') == 'led_controller' and isinstance(e.get('entity'), str)]
    wled_at, wled_said, fit_said = None, None, 0   # 1.0.76: each controller's WLED address (hourly) and the filler lights left out
    whosts = {}
    areas, areas_at, areas_for, cut_said = {}, None, (), None
    sibs, picked_said, acut_said = {}, None, None
    adev, adev_at, adev_for = {}, None, ()
    watch_at = None   # when the watch list last went (monotonic); None sends it with the first heartbeat
    send_version, behind_said = True, None   # 1.0.29: the version rides every push unless an older site refused it
    send_reported = True   # 1.0.34: last_reported rides sensor and battery items unless the site refused it (until restart)
    power_mod = load_job({'module': 'power_job'})
    room_mod, room, room_off_until = load_job({'module': 'pc_room_job'}), None, 0.0   # 1.0.88 (R-0758 1.2): the pc_room_* options, checked once here
    if room_mod is not None:
        room, room_line = room_mod.read_option(opts)
        if room_line:
            log(room_line)
    start_house_link(opts, tok)
    while True:
        try:
            states = get_states(tok)
            watch, cut = with_lights(states, allow, all_lights)
            if cut and cut != cut_said:
                log('all_lights: %d lights left out, over the %d-item limit (the first by entity id are sent)' % (cut, MAX_ITEMS))
            cut_said = cut
            cands = tuple(appliance_candidates(states, watch)) if all_appliances else ()
            if cands != adev_for or adev_at is None or time.monotonic() - adev_at >= AREA_EVERY_S:
                adev, adev_at, adev_for = device_ids(tok, list(cands)), time.monotonic(), cands
            watch, picked, acut = with_appliances(states, watch, all_appliances, adev)
            if tuple(picked) != picked_said:
                log('all_appliances: %d picked%s' % (len(picked), (': ' + ', '.join(picked))[:600] if picked else ''))
            if acut and acut != acut_said:
                log('all_appliances: %d left out, over the %d-appliance limit' % (acut, MAX_APPLIANCES))
            picked_said, acut_said = tuple(picked), acut
            if all_plants and (plants_at is None or time.monotonic() - plants_at >= AREA_EVERY_S):
                labeled, plants_at = get_plants(tok), time.monotonic()
                if labeled is None and not plant_fail_said:
                    log('plants: could not read the plant_ labels from Home Assistant; no plant readings sent, trying again in %d minutes' % (AREA_EVERY_S // 60))
                plant_fail_said = labeled is None
            watch, pmeta, plisted = with_plants(states, watch, allow, labeled if all_plants else None)
            pline = plant_line(pmeta, plisted) if (pmeta or plisted) else None
            if pline != plant_said and pline:
                log(pline)
            plant_said = pline
            watch, iroles = with_irrigation(states, watch, allow, all_irrigation)
            iline = irrigation_line(iroles) if iroles else None
            if iline != irrigation_said and iline:
                log(iline)
            irrigation_said = iline
            if bins_at is None or time.monotonic() - bins_at >= AREA_EVERY_S:
                blabeled, bins_at = get_bins(tok), time.monotonic()
            watch, broles, bleft = with_bins(states, watch, allow, blabeled)
            bchecked = check_time(states, blabeled) if broles else None
            bline = bins_line(broles, bleft) if (broles or bleft) else None
            if bline != bins_said and bline:
                log(bline)
            bins_said = bline
            if rooms_at is None or time.monotonic() - rooms_at >= AREA_EVERY_S:
                rlabeled, rooms_at = get_rooms(tok), time.monotonic()
            watch, rids, rleft = with_rooms(states, watch, allow, rlabeled)
            rline = rooms_line(rids, rleft) if (rids or rleft) else None
            if rline != rooms_said and rline:
                log(rline)
            rooms_said = rline
            degree = {x.get('entity_id') for x in states if isinstance(x, dict) and is_degrees((x.get('attributes') or {}).get('unit_of_measurement'))} if isinstance(states, list) else set()
            lights = tuple(sorted(e for e, k in watch.items() if k in ('light', 'appliance', 'climate', 'leak') or (k == 'sensor' and e in degree)))   # each one's room (1.0.36: zones and temperature sensors too)
            if lights != areas_for or areas_at is None or time.monotonic() - areas_at >= AREA_EVERY_S:
                areas, areas_at, areas_for = get_areas(tok, list(lights)), time.monotonic(), lights
                sibs = get_siblings(tok, [e for e in lights if watch.get(e) == 'appliance'])
            items = items_from_states(states, watch, areas, sibs, time.time(), pmeta, iroles, broles, bchecked, rids if send_rooms else None)
            if not send_leds:
                items = [it for it in items if it.get('kind') != 'led_controller']
            if not send_porch:
                items = [it for it in items if it.get('kind') != 'porch_package']
            if not send_ctext:
                items = [it for it in items if it.get('kind') != 'camera_text']
            if time.monotonic() < leak_off_until:
                items = [it for it in items if it.get('kind') != 'leak']
            if led_entries and send_leds:   # 1.0.76 (R-0645 2.10): each look's real colors and effect from the controller itself
                if wled_at is None or time.monotonic() - wled_at >= WLED_EVERY_S:
                    whosts, wled_at = wled_hosts(tok, led_entries), time.monotonic()
                    wline = 'light controllers: %d of %d found on the house network' % (len(whosts), len(led_entries))
                    if wline != wled_said:
                        log(wline)
                    wled_said = wline
                for it in items:
                    if it.get('kind') == 'led_controller' and whosts.get(it.get('id')):
                        it['led'] = led_fill(it.get('led'), wled_looks_for(whosts[it['id']], time.monotonic()))
            if time.monotonic() >= room_off_until:
                items = with_room(items, states, room_mod, room, time.time())
            pre = items
            items, fcut = fit_items(items, allow)   # b-ce837a13: the filler lights give way, never a listed or labeled item
            if fcut != fit_said and fcut:
                log('all_lights: %d lights left out so every listed and labeled item fits the %d-item limit' % (fcut, MAX_ITEMS))
            fit_said = fcut
            cut_now = cut_counts(pre, items)   # 1.0.80: what this push left out, for Site Status's line (bug b-8004a702)
            due = beat is None or time.monotonic() - beat >= HEARTBEAT_S
            send = items if due else changed(items, last)
            wl = watch_list(watch, states, opts, power_mod) if due and (watch_at is None or time.monotonic() - watch_at >= WATCH_EVERY_S) else None
            if send or due:
                code, ans = push(url, payload(send, 'heartbeat' if due else 'change', wl, send_version, send_reported, send_plants, send_irrigation, send_bins, cut_now if send_cut else None))
                if send_cut and due and refuses_cut(code, ans):   # a site from before 1.0.80
                    log('the site does not take the cut count yet; heartbeats go without it until the add-on restarts')
                    send_cut = False
                    code, ans = push(url, payload(send, 'heartbeat' if due else 'change', wl, send_version, send_reported, send_plants, send_irrigation, send_bins))
                if send_plants and refuses_plant(code, ans):   # a site from before 1.0.45 (a rollback): every push would be refused
                    log('the site does not take plant readings yet; pushes go without them until the add-on restarts')
                    send_plants = False
                    code, ans = push(url, payload(send, 'heartbeat' if due else 'change', wl, send_version, send_reported, False, send_irrigation, send_bins))
                if send_irrigation and refuses_irrigation(code, ans):   # a site from before 1.0.49 (a rollback)
                    log('the site does not take sprinkler readings yet; pushes go without them until the add-on restarts')
                    send_irrigation = False
                    code, ans = push(url, payload(send, 'heartbeat' if due else 'change', wl, send_version, send_reported, send_plants, False, send_bins))
                if send_bins and refuses_bins(code, ans):   # a site from before 1.0.57 (a rollback)
                    log('the site does not take cart readings yet; pushes go without them until the add-on restarts')
                    send_bins = False
                    code, ans = push(url, payload(send, 'heartbeat' if due else 'change', wl, send_version, send_reported, send_plants, send_irrigation, False))
                if send_rooms and any(it.get('role') == 'room_temp' for it in send) and refuses_rooms(code, ans):   # a site from before 1.0.79
                    log('the site does not take room thermometers yet; pushes go without the room_temp mark until the add-on restarts')
                    send_rooms = False
                    send = [{k: v for k, v in it.items() if not (k == 'role' and v == 'room_temp')} for it in send]
                    code, ans = push(url, payload(send, 'heartbeat' if due else 'change', wl, send_version, send_reported, send_plants, send_irrigation, send_bins))
                if any(it.get('kind') == 'pc_room' for it in send) and refuses_room(code, ans):   # only this room's readings wait; every other item goes
                    log('the site did not take the pc room (%s); pushes go without it for an hour' % str(ans.get('message', ''))[:120])
                    room_off_until = time.monotonic() + ROOM_RETRY_S
                    send = [it for it in send if it.get('kind') != 'pc_room']
                    code, ans = push(url, payload(send, 'heartbeat' if due else 'change', wl, send_version, send_reported, send_plants, send_irrigation, send_bins))
                if send_leds and refuses_leds(code, ans):   # a site from before 1.0.63 (a rollback)
                    log('the site does not take light controllers yet; pushes go without them until the add-on restarts')
                    send_leds = False
                    send = [it for it in send if it.get('kind') != 'led_controller']
                    code, ans = push(url, payload(send, 'heartbeat' if due else 'change', wl, send_version, send_reported, send_plants, send_irrigation, send_bins))
                if any(it.get('kind') == 'leak' for it in send) and refuses_leak(code, ans):   # a site from before 1.0.104 (a rollback)
                    log('the site does not take leak sensors yet; pushes go without them, trying again in %d minutes' % (LEAK_RETRY_S // 60))
                    leak_off_until = time.monotonic() + LEAK_RETRY_S
                    send = [it for it in send if it.get('kind') != 'leak']
                    code, ans = push(url, payload(send, 'heartbeat' if due else 'change', wl, send_version, send_reported, send_plants, send_irrigation, send_bins))
                if send_porch and refuses_porch(code, ans):   # a site from before 1.0.68, or cameras not allowed on Site Status
                    log('the site does not take the package-on-porch switch; pushes go without it until the add-on restarts')
                    send_porch = False
                    send = [it for it in send if it.get('kind') != 'porch_package']
                    code, ans = push(url, payload(send, 'heartbeat' if due else 'change', wl, send_version, send_reported, send_plants, send_irrigation, send_bins))
                if send_ctext and refuses_camera_text(code, ans):   # a site from before 1.0.93, cameras off, or a helper it does not know
                    log('the site does not take the camera descriptions; pushes go without them until the add-on restarts')
                    send_ctext = False
                    send = [it for it in send if it.get('kind') != 'camera_text']
                    code, ans = push(url, payload(send, 'heartbeat' if due else 'change', wl, send_version, send_reported, send_plants, send_irrigation, send_bins))
                if send_reported and refuses_reported(code, ans):   # a site from before 1.0.34 (a rollback): every push would be refused
                    log('the site does not take last_reported yet; pushes go without it until the add-on restarts')
                    send_reported = False
                    code, ans = push(url, payload(send, 'heartbeat' if due else 'change', wl, send_version, False, send_plants, send_irrigation, send_bins))
                if send_version and code == 400 and 'addon' in str(ans.get('message', '')):   # a site before 1.0.29: send without the version
                    log('the site does not take the add-on version yet; pushes go without it until the add-on restarts')
                    send_version = False
                    code, ans = push(url, payload(send, 'heartbeat' if due else 'change', wl, False, send_reported, send_plants, send_irrigation, send_bins))
                if wl is not None and code == 400:   # a site before 1.0.11 refuses the list: send the heartbeat without it, try the list in an hour
                    log('the site refused the watch list (%s); sent the heartbeat without it' % str(ans.get('message', ''))[:120])
                    watch_at, wl = time.monotonic(), None
                    code, ans = push(url, payload(send, 'heartbeat', None, send_version, send_reported, send_plants, send_irrigation, send_bins))
                if code == 200:
                    line, behind_said = behind_line(ans, behind_said)
                    if line:
                        log(line)
                    hear_halog(ans)   # 1.0.95 (R-0624)
                    for ent, day in pickup_writes(ans.get('pickups') if isinstance(ans, dict) else None, states):   # 1.0.77 (R-0631)
                        log('next pickup: %s set to %s' % (ent, day) if set_pickup(tok, ent, day) else 'next pickup: could not set %s' % ent)
                    for ent, want in school_writes(ans.get('school') if isinstance(ans, dict) else None, states, school_helpers(opts)):   # 1.0.80 (b-88d3bf73)
                        log('school: %s turned %s' % (ent, want) if set_school(tok, ent, want) else 'school: could not set %s' % ent)
                    for it in send:
                        last[it['id']] = sig(it)
                    if due:
                        beat = time.monotonic()
                    if wl is not None:
                        watch_at = time.monotonic()
                        log('watch list sent: %d entity ids' % len(wl))
                elif code == 404:
                    log('the site did not know the link (404); make a new one on Site Status and paste it in the options')
                else:
                    log('push refused (%s): %s' % (code, str(ans.get('message', ''))[:200]))
        except Exception as e:  # keep running; the next poll tries again
            log('error: %s' % str(e)[:200])
        run_jobs(opts, ran, mods, time.monotonic(), only_tick=True)
        start_slow(opts, ran, mods)
        nap(poll, opts, ran, mods)


def start_house_link(opts, tok):
    """The house link (1.0.32, R-0517): one outbound WebSocket for the owner's Play on Sonos, on its own thread (house_link.py).
    Only when sonos_speakers names a speaker. Never raises: a missing or broken module is one Log line and the pushes go on."""
    if not (opts.get('sonos_speakers') or []) and not (opts.get('guest_scenes') or []) and not (opts.get('family_scenes') or []) and not (str(opts.get('bookshelf_url') or '').strip() and str(opts.get('bookshelf_key') or '').strip()):   # 1.0.39 (R-0035): guest light scenes ride it too; 1.0.41 (R-0568): Bookshelf's search too
        return None
    try:
        import importlib.util
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'house_link.py')
        spec = importlib.util.spec_from_file_location('house_link', path)
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        return m.start(opts, tok, http, log, VERSION)
    except Exception as e:
        log('house link: could not start: %s: %s' % (type(e).__name__, str(e)[:160]))
        return None


def start_slow(opts, ran, mods, runner=None):
    """Start the slow jobs' batch on the worker thread, unless the last batch is still running (1.0.26). Returns the thread
    started, or None. runner is for the test."""
    t = SLOW.get('thread')
    if t is not None and t.is_alive():
        return None
    t = threading.Thread(target=runner or run_jobs, args=(opts, ran, mods, time.monotonic()), kwargs={'only_slow': True}, name='slow-jobs', daemon=True)
    SLOW['thread'] = t
    t.start()
    return t


def next_nap(poll_end, ran, now_mono, jobs=None):
    """Seconds to sleep before the next wake: the poll's end, or a 'tick' job's next turn when that comes first. Pure."""
    t = poll_end
    for j in jobs if jobs is not None else JOBS:
        if j.get('tick') and j['name'] in ran:
            t = min(t, ran[j['name']] + j.get('every', 3600))
    return max(0.5, t - now_mono)


def nap(poll, opts, ran, mods):
    """Sleep out the poll, waking for the 'tick' jobs (the power job's 5-second live watts, 1.0.14; 10 s in 1.0.12) on their own pace."""
    end = time.monotonic() + poll
    while True:
        now = time.monotonic()
        if now >= end:
            return
        time.sleep(min(next_nap(end, ran, now), end - now))
        if time.monotonic() < end:
            run_jobs(opts, ran, mods, time.monotonic(), only_tick=True)


if __name__ == '__main__':
    sys.stdout = Stamped(sys.stdout)   # every line starts with the Central time (1.0.20)
    sys.exit(main())
