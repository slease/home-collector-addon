#!/usr/bin/env python3
"""The Home collector's music stars, both ways (add-on 1.0.98; roadmap R-0738 step 1.2 and R-0715 step 2.2, approved 12/22/26).
collector.py's JOBS entry 'musicstars' calls run() every minute while push_url, plex_url and plex_token are set. The site's side is
src/plex-music.js. Movie Log stars stay with rating_job.py, one way; this file borrows its Plex Home switch.

  GET  <site>/plex/music        { ok, sends: [{ id, account_id, owner, kind, items: [[key, title]], rating }], read: null |
                                { id, account_id, owner, known: [key] } }        one person at a time; sends or a read, never both
  POST <site>/plex/music/done   { v: 1, results: [{ id, ok, error? }] }
  POST <site>/plex/music/stars  { v: 1, id, ok: true, seen: { albums, tracks }, albums: [[key, stars, when]], tracks: [...], cleared: [key] }
                                or { v: 1, id, ok: false, error }

An answer off its shape is refused whole and nothing is asked of Plex. For either piece of work the person's token comes first: the
owner's own (the plex_token option) when owner is true, else that Home user's, by the same switch rating_job.py uses. One switch a run.
The token is used for this run only: never kept in the state, logged, or sent anywhere but the house's own Plex in its header.

Sends: the items are read first (GET /library/metadata/<keys>), and each must be the song or album the site means, by its type and its
title, or that send fails and nothing is set. Then PUT /:/rate for each copy, 1 to 10, or -1 to clear.

A read: every album (type 9) and track (type 10) of the music libraries that person can open, PAGE rows a request, all in one run. It is
sent only when every page arrived and the rows add up to the total Plex gave; otherwise the site is told it failed and changes nothing.
`cleared` holds the site's own known keys that ARE in Plex with no stars; a known key that is not in Plex is simply not sent, so a
deleted or rebuilt item is never taken for a cleared star.

What leaves this machine: Plex item numbers, stars and the time each was set (lastRatedAt, when Plex gives it), counts, and on a failure
a short reason in plain words. Never a title, a name, a play, an address or a token. Option: music_stars (default true; false turns it
off). lastRatedAt and userRating are as public Plex clients read them, NOT checked against a live server; both are read as optional.
Python 3 standard library only.
"""
import json
import re
import time
import urllib.parse

UA = 'lease-home-collector/music-stars-1'
PAGE = 500
MAX_ROWS = 100000        # one kind, one person; past this the read fails plainly
READ_BUDGET_S = 240
PLEX_GAP_S = 0.2
MAX_SENDS = 20
MAX_ITEMS = 10
MAX_KNOWN = 20000
QUIET_S = 600            # an older site (no such route) is asked again after this long
KEY = re.compile(r'^\d{1,12}$')
SEND_ID = re.compile(r'^pm-\d{1,12}-\d{1,9}$')
READ_ID = re.compile(r'^ps-\d{10,16}-\d{1,15}$')
TYPES = {'album': (9, 'album'), 'song': (10, 'track')}


def _rating():
    """rating_job.py beside this file, for its Home switch and small helpers."""
    import importlib.util
    import os
    spec = importlib.util.spec_from_file_location('rating_job', os.path.join(os.path.dirname(os.path.abspath(__file__)), 'rating_job.py'))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def _whole(v):
    return isinstance(v, int) and not isinstance(v, bool)


def _norm(t):
    return ' '.join(str(t or '').lower().split())


def _who(a):
    return _whole(a.get('account_id')) and a['account_id'] >= 0 and isinstance(a.get('owner'), bool)


def check_send(a):
    """One send from the site, checked, or None. Pure."""
    if not isinstance(a, dict) or set(a.keys()) != {'id', 'account_id', 'owner', 'kind', 'items', 'rating'} or not _who(a):
        return None
    if not isinstance(a['id'], str) or not SEND_ID.match(a['id']) or a['kind'] not in TYPES:
        return None
    if not _whole(a['rating']) or not (a['rating'] == -1 or 1 <= a['rating'] <= 10):
        return None
    items = a['items']
    if not isinstance(items, list) or not 1 <= len(items) <= MAX_ITEMS:
        return None
    for x in items:
        if not isinstance(x, list) or len(x) != 2 or not isinstance(x[0], str) or not KEY.match(x[0]) or not isinstance(x[1], str) or not 0 < len(x[1]) <= 400:
            return None
    return a


def check_answer(ans):
    """(sends, read) from the site's answer, or None when any part is off its shape. All of it is for one person. Pure."""
    if not isinstance(ans, dict) or set(ans.keys()) != {'ok', 'sends', 'read'} or ans['ok'] is not True or not isinstance(ans['sends'], list) or len(ans['sends']) > MAX_SENDS:
        return None
    sends, rd = [check_send(a) for a in ans['sends']], ans['read']
    if None in sends or len({a['account_id'] for a in sends}) > 1 or (sends and rd is not None):
        return None
    if rd is not None:
        if not isinstance(rd, dict) or set(rd.keys()) != {'id', 'account_id', 'owner', 'known'} or not _who(rd) or not isinstance(rd['id'], str) or not READ_ID.match(rd['id']):
            return None
        if not isinstance(rd['known'], list) or len(rd['known']) > MAX_KNOWN or not all(isinstance(k, str) and KEY.match(k) for k in rd['known']):
            return None
    return sends, rd


def star(m):
    """(key, stars 1 to 10 or 0, when or None) of one Plex row, or None with no usable key. Pure."""
    k = str(m.get('ratingKey') or '') if isinstance(m, dict) else ''
    if not KEY.match(k):
        return None
    try:
        r = int(round(float(m.get('userRating') or 0)))
    except (TypeError, ValueError):
        r = 0
    try:
        w = int(m.get('lastRatedAt') or 0)
    except (TypeError, ValueError):
        w = 0
    return k, r if 1 <= r <= 10 else 0, w if 0 < w < 4102444800 else None


def token_for(R, http, tok, who, hdr):
    """(token, None) for that person, or (None, why)."""
    if who['owner']:
        return tok, None
    st, dt = R._call(http, 'GET', R.HOME_USERS, hdr)
    if st != 200:
        return None, 'plex.tv did not list the Plex Home (%s)' % R._why(st)
    u = R.home_users(R._json(dt)).get(who['account_id'])
    if not u:
        return None, 'that Plex account is not in the owner\'s Plex Home'
    if u['pin']:
        return None, 'has a Plex PIN, so the site cannot reach their stars'
    st, dt = R._call(http, 'POST', R.SWITCH % urllib.parse.quote(u['uuid'], safe=''), hdr)
    t = R.switch_token(R._json(dt)) if st in (200, 201) else None
    return (t, None) if t else (None, 'plex.tv did not switch to that Home user (%s)' % R._why(st))


def _box(R, http, url, hdr):
    """(MediaContainer, None) or (None, why)."""
    st, dt = R._call(http, 'GET', url, hdr)
    mc = R._d(R._json(dt)).get('MediaContainer') if st == 200 else None
    return (mc, None) if isinstance(mc, dict) else (None, 'the house\'s Plex did not answer (%s)' % R._why(st))


def do_send(R, http, base, hdr, s):
    """None when every copy was set, else why not."""
    mc, why = _box(R, http, base + '/library/metadata/' + ','.join(k for k, _ in s['items']), hdr)
    if why:
        return why
    have = {str(m.get('ratingKey')): m for m in mc.get('Metadata') or [] if isinstance(m, dict)}
    for k, title in s['items']:
        m = have.get(k)
        if not m or m.get('type') != TYPES[s['kind']][1] or _norm(m.get('title')) != _norm(title):
            return 'it is not in Plex as the site knows it'
    for k, _ in s['items']:
        st, _d = R._call(http, 'PUT', R.rate_url(base, k, s['rating']), hdr)
        if not 200 <= st < 300:
            return 'Plex did not take the stars (%s)' % R._why(st)
    return None


def do_read(R, http, base, hdr, known, clock, sleep):
    """The read's body without v and id, or a short reason as a string."""
    mc, why = _box(R, http, base + '/library/sections', hdr)
    if why:
        return why
    secs = [str(d.get('key')) for d in mc.get('Directory') or [] if isinstance(d, dict) and d.get('type') == 'artist' and KEY.match(str(d.get('key') or ''))]
    out, seen, bare, t0 = {'album': [], 'song': []}, {'album': 0, 'song': 0}, set(), clock()
    for kind in ('album', 'song'):
        got = set()
        for sec in secs:
            start, total = 0, None
            while True:
                if clock() - t0 > READ_BUDGET_S:
                    return 'the read took too long'
                mc, why = _box(R, http, base + '/library/sections/%s/all?type=%d&X-Plex-Container-Start=%d&X-Plex-Container-Size=%d' % (sec, TYPES[kind][0], start, PAGE), hdr)
                if why:
                    return why
                rows, n = mc.get('Metadata') if isinstance(mc.get('Metadata'), list) else [], mc.get('totalSize')
                if not _whole(n) or n > MAX_ROWS or (total is not None and n != total):
                    return 'Plex changed while it was read' if total is not None else 'Plex did not say how many there are'
                total = n
                for m in rows:
                    x = star(m)
                    if not x or x[0] in got:
                        continue
                    got.add(x[0])
                    if x[1]:
                        out[kind].append([x[0], x[1], x[2]])
                    else:
                        bare.add(x[0])
                start += len(rows)
                if start >= total:
                    break
                if not rows:
                    return 'Plex stopped part way'
                sleep(PLEX_GAP_S)
        seen[kind] = len(got)
    return {'ok': True, 'seen': {'albums': seen['album'], 'tracks': seen['song']}, 'albums': out['album'], 'tracks': out['song'], 'cleared': [k for k in known if k in bare]}


def run(cfg, now, http, clock=time.monotonic, sleep=time.sleep):
    state = dict(cfg.get('state')) if isinstance(cfg.get('state'), dict) else {}
    if cfg.get('music_stars') is False:
        cfg['outcome'] = 'off (music_stars is false)'
        return state
    if now < float(state.get('quiet_until') or 0):
        cfg['outcome'] = 'quiet until the site answers'
        return state
    R = _rating()
    site, base, tok = R.site_base(cfg), str(cfg.get('plex_url') or '').rstrip('/'), str(cfg.get('plex_token') or '')
    if not site or not re.match(r'^https?://[^/\s?#]+$', base) or not tok:
        cfg['outcome'] = 'off: push_url, plex_url or plex_token is not usable'
        return state
    sh = {'User-Agent': UA, 'Accept': 'application/json'}
    st, data = R._call(http, 'GET', site + '/plex/music', sh)
    if st != 200:
        if st in (404, 405):
            state['quiet_until'] = now + QUIET_S
        cfg['outcome'] = 'the site did not hand out music stars (%s)' % R._why(st)
        return state
    got = check_answer(R._json(data))
    if got is None:
        cfg['failed'], cfg['outcome'] = True, 'refused the site\'s answer: not the shape the add-on takes'
        return state
    sends, rd = got
    if not sends and rd is None:
        cfg['outcome'] = 'nothing to do'
        return state
    hdr = {'X-Plex-Token': tok, 'Accept': 'application/json', 'User-Agent': UA, 'X-Plex-Client-Identifier': R.CLIENT_ID, 'X-Plex-Product': 'Lease home collector'}
    ptok, why = token_for(R, http, tok, sends[0] if sends else rd, hdr)
    ph = {'X-Plex-Token': ptok, 'Accept': 'application/json', 'User-Agent': UA}

    def post(path, body):
        return R._call_post(http, site + path, dict(sh, **{'Content-Type': 'application/json'}), json.dumps(body, separators=(',', ':')).encode('utf-8'))[0]
    if sends:
        results = []
        for s in sends:
            bad = why or do_send(R, http, base, ph, s)
            results.append({'id': s['id'], 'ok': False, 'error': bad} if bad else {'id': s['id'], 'ok': True})
        ok = sum(1 for r in results if r['ok'])
        st = post('/plex/music/done', {'v': 1, 'results': results})
        cfg['outcome'] = '%d stars, %d set on Plex, %d failed, site answered %s' % (len(results), ok, len(results) - ok, st)
    else:
        body = why or do_read(R, http, base, ph, rd['known'], clock, sleep)
        good = isinstance(body, dict)
        st = post('/plex/music/stars', dict({'v': 1, 'id': rd['id']}, **(body if good else {'ok': False, 'error': body})))
        cfg['outcome'] = ('read %d albums and %d tracks, %d with stars, site answered %s' % (body['seen']['albums'], body['seen']['tracks'], len(body['albums']) + len(body['tracks']), st)
                          if good else 'the read did not finish: %s; site answered %s' % (body, st))
    if st != 200:
        cfg['failed'] = True
    return state
