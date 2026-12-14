#!/usr/bin/env python3
"""The Home collector's Read Plex now job (add-on 1.0.75; roadmap R-0479 step 3.1, the owner's ask 12/5/26 after an album waited for the
night read; the site's side is src/plex-read-now.js). collector.py's JOBS entry 'readnow' calls run() every 5 minutes, first in the
batch, while push_url is set.

Each run:
  1. For each of Lidarr, Radarr and Sonarr whose options are set, asks on the house network for its history since the last run
     (GET <url>/api/v1/history/since for Lidarr, /api/v3/history/since for Radarr and Sonarr, ?date=<last run>), every call a GET with
     a short timeout, and notes whether any record is an import (IMPORT_EVENTS). The first run only sets the mark: nothing before it
     counts. Lidarr imports ask for a music read, Radarr's for movies and Sonarr's for TV.
  2. Posts what it saw and reads the site's open asks in one call:
       POST <site>/readnow  { v: 1, imports: [kind] }   (or GET <site>/readnow when nothing was imported)
     The answer { asks: [{ kind, id }] } is kept in this job's state ('asks'), which collector.py saves as readnow.json in the jobs
     folder; the library, movies and TV jobs read it there (asked() below, through cfg['state_dir']) and start that library's read on
     their own run in the same batch, then say started and finished with report().
Sent: only the kinds (music, movies, tv) and, from the other jobs, the ask's id and started or finished. NEVER an address, a key,
a path, a title or any field of a history record. An older site (404) waits BACKOFF_S.
The history shape (records with eventType downloadFolderImported, trackFileImported or downloadImported) is from memory of the
Lidarr v1 and Radarr and Sonarr v3 APIs, NOT checked against a live server; every field is read as optional. Python 3 standard
library only.
"""
import json
import os
import re
import urllib.parse
from datetime import datetime, timezone

UA = 'lease-home-collector/readnow-1'
READ_TIMEOUT_S = 5
BACKOFF_S = 3600
KINDS = ('music', 'movies', 'tv')
ID_RE = re.compile(r'^[0-9]{10,16}$')
# app, its options, its history path, the kind an import asks for
APPS = (('lidarr', 'lidarr_url', 'lidarr_key', '/api/v1/history/since', 'music'),
        ('radarr', 'radarr_url', 'radarr_key', '/api/v3/history/since', 'movies'),
        ('sonarr', 'sonarr_url', 'sonarr_key', '/api/v3/history/since', 'tv'))
IMPORT_EVENTS = {'downloadfolderimported', 'trackfileimported', 'downloadimported'}


def site_base(cfg):
    s = str(cfg.get('push_url') or '').rstrip('/')
    if s.endswith('/push'):
        s = s[:-5]
    return s if re.match(r'^https://theleases\.org/collector/[A-Za-z0-9_-]{20,64}$', s) else ''


def _stamp(t):
    return datetime.fromtimestamp(t, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def _json(status, data):
    if status < 200 or status >= 300:
        return None
    try:
        return json.loads((data or b'').decode('utf-8'))
    except (ValueError, UnicodeDecodeError):
        return None


def imported(records):
    """True when any history record is an import. Pure."""
    rows = records.get('records') if isinstance(records, dict) else records
    for r in rows if isinstance(rows, list) else []:
        if isinstance(r, dict) and str(r.get('eventType') or '').lower() in IMPORT_EVENTS:
            return True
    return False


def clean_asks(ans):
    """The site's open asks, kept to known kinds and digit ids. Pure."""
    out = {}
    for a in (ans.get('asks') if isinstance(ans, dict) else None) or []:
        if isinstance(a, dict) and a.get('kind') in KINDS and isinstance(a.get('id'), str) and ID_RE.match(a['id']):
            out[a['kind']] = a['id']
    return out


def run(cfg, now, http):
    state = dict(cfg.get('state')) if isinstance(cfg.get('state'), dict) else {}
    site = site_base(cfg)
    if not site:
        cfg['outcome'] = 'nothing sent: push_url is not the site\'s collector link'
        return state
    if now < float(state.get('off_until') or 0):
        cfg['outcome'] = 'waiting until the site takes Read now'
        return state
    marks = dict(state.get('since')) if isinstance(state.get('since'), dict) else {}
    seen, notes = [], []
    for app, url_opt, key_opt, path, kind in APPS:
        base, key = str(cfg.get(url_opt) or '').strip().rstrip('/'), str(cfg.get(key_opt) or '').strip()
        if not (base and key and (base.startswith('http://') or base.startswith('https://'))):
            marks.pop(app, None)
            continue
        if app not in marks:   # the first run only sets the mark
            marks[app] = now
            continue
        q = urllib.parse.urlencode({'date': _stamp(float(marks[app]))})
        try:
            status, data = http('GET', base + path + '?' + q, {'X-Api-Key': key, 'Accept': 'application/json', 'User-Agent': UA}, None, READ_TIMEOUT_S)
        except Exception as e:   # one app that does not answer leaves its mark, so the next run reads the same span
            notes.append('%s not read (%s)' % (app, type(e).__name__))
            continue
        got = _json(status, data)
        if got is None:
            notes.append('%s answered HTTP %d' % (app, status))
            continue
        marks[app] = now
        if imported(got) and kind not in seen:
            seen.append(kind)
    state['since'] = marks
    hdr = {'Content-Type': 'application/json', 'Accept': 'application/json', 'User-Agent': UA}
    try:
        if seen:
            status, data = http('POST', site + '/readnow', hdr, json.dumps({'v': 1, 'imports': seen}, separators=(',', ':')).encode('utf-8'), 20)
        else:
            status, data = http('GET', site + '/readnow', {'Accept': 'application/json', 'User-Agent': UA}, None, 20)
    except Exception as e:
        cfg['failed'], cfg['outcome'] = True, 'the site did not answer (%s); asks kept from the last run' % type(e).__name__
        return state
    if status == 404:
        state['off_until'] = now + BACKOFF_S
        state['asks'] = {}
        cfg['failed'], cfg['outcome'] = True, 'the site does not take Read now yet (404); trying again in an hour'
        return state
    ans = _json(status, data)
    if ans is None:
        cfg['failed'], cfg['outcome'] = True, 'the site answered HTTP %d; asks kept from the last run' % status
        return state
    state['asks'] = clean_asks(ans)
    said = ['imports seen: ' + ', '.join(seen)] if seen else []
    said.append(('asks open: ' + ', '.join(sorted(state['asks']))) if state['asks'] else 'no asks open')
    cfg['outcome'] = '; '.join(said + notes)
    return state


# ---- for the library, movies and TV jobs (loaded by path, as lidarr_job loads lidarr_add)

def asked(cfg, kind):
    """The open ask's id for this kind from readnow.json in the jobs folder (cfg['state_dir'], set by collector.py), else None."""
    d = cfg.get('state_dir')
    if not d or kind not in KINDS:
        return None
    try:
        with open(os.path.join(d, 'readnow.json')) as f:
            st = json.load(f)
    except (OSError, ValueError):
        return None
    a = st.get('asks') if isinstance(st, dict) else None
    v = a.get(kind) if isinstance(a, dict) else None
    return v if isinstance(v, str) and ID_RE.match(v) else None


def report(post, kind, ask_id, phase):
    """Tell the site a read for this ask started or finished. post(path, body_bytes) -> status. Never raises; returns the status or 0."""
    if kind not in KINDS or phase not in ('started', 'finished') or not isinstance(ask_id, str) or not ID_RE.match(ask_id):
        return 0
    try:
        return post('/readnow', json.dumps({'v': 1, 'jobs': [{'kind': kind, 'id': ask_id, 'phase': phase}]}, separators=(',', ':')).encode('utf-8'))
    except Exception:
        return 0


def load():
    """This file as a module, for the other jobs (loaded by path; no sys.path needed). None when it cannot load."""
    try:
        import importlib.util
        spec = importlib.util.spec_from_file_location('readnow_job', os.path.join(os.path.dirname(os.path.abspath(__file__)), 'readnow_job.py'))
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        return m
    except Exception:
        return None
