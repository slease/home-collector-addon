#!/usr/bin/env python3
"""The Home collector's Plex ratings (add-on 1.0.69; roadmap R-0015 "Family movie log", step 2.3; the owner 11/28/26: one way only,
the site to Plex, never reading Plex's ratings back; 12/2/26: the Plex Home switch for the other household members, no sign-in page and
no stored token). collector.py's JOBS entry 'rating' calls run() every minute while push_url, plex_url and plex_token are set.

  GET  <site>/plex/ratings        { ok, sends: [{ id, account_id, owner, tmdb_id, title, rating }] }   at most 20 at a time
  POST <site>/plex/ratings/done   { v: 1, results: [{ id, ok, error? }] }

A send is refused whole, and nothing is asked of Plex for it, unless it is exactly those six fields: id ("pr-<digits>-<digits>"),
account_id (a whole number), owner (true or false), tmdb_id (a whole number or null), title (short text) and rating (1 to 10, half a star to five, or
-1 to clear). An answer from the site with any other top-level field is refused whole too.

For each send:
  1. Whose token: the owner's own (the plex_token option) when owner is true. Otherwise the person's, from the owner's Plex Home:
     GET https://plex.tv/api/v2/home/users finds the Home user whose id is account_id (read once a run), and POST
     https://plex.tv/api/v2/home/users/<uuid>/switch answers that user's token. That token is used for this one send and dropped:
     it is never kept, logged or sent anywhere but the house's own Plex in the X-Plex-Token header. A Home user with a PIN fails
     plainly ("has a Plex PIN, so the site cannot rate for them"), and so does an account not in the Home.
  2. Which movie: the house's own Plex, every movie library (/library/sections, then each one's /all?type=1&includeGuids=1),
     the movie whose Guid is tmdb://<tmdb_id>, else the one movie whose title matches exactly. The map is kept in this job's
     state for MAP_S (ids and titles only) so a busy evening reads the library once.
  3. The rate: PUT <plex_url>/:/rate?key=<ratingKey>&identifier=com.plexapp.plugins.library&rating=<rating> with that token.
     Nothing is read back: the owner's rule is one way.

What leaves this machine: each send's id, whether it worked, and on a failure a short reason in plain words (never an address, a
token or a query string). The plex.tv shapes (v2 home users with id, uuid and protected; the switch answering authToken) are from
Plex's API as plexcheck_job.py read it (add-on 1.0.62, the owner's live check found the Home members and their PINs) and every field
is read as optional. Python 3 standard library only.
"""
import json
import re
import urllib.parse

UA = 'lease-home-collector/rating-1'
CLIENT_ID = 'lease-home-collector-rating'   # plex.tv asks every client to name itself; a fixed, generic name
HOME_USERS = 'https://plex.tv/api/v2/home/users'
SWITCH = 'https://plex.tv/api/v2/home/users/%s/switch'
TIMEOUT = 20
MAX_SENDS = 20
MAP_S = 6 * 3600
QUIET_S = 600          # an older site (no such route) is asked again after this long
FIELDS = {'id', 'account_id', 'owner', 'tmdb_id', 'title', 'rating'}
SEND_ID = re.compile(r'^pr-\d{1,12}-\d{1,9}$')
UUID = re.compile(r'^[A-Za-z0-9-]{6,64}$')
TEXT_BAD = re.compile(r'[<>{}\x00-\x1f]')


def _d(v):
    return v if isinstance(v, dict) else {}


def _int(v):
    return v if isinstance(v, int) and not isinstance(v, bool) else None


def _json(data):
    try:
        return json.loads((data or b'').decode('utf-8') or 'null')
    except (ValueError, UnicodeDecodeError):
        return None


def site_base(cfg):
    s = str(cfg.get('push_url') or '').rstrip('/')
    if s.endswith('/push'):
        s = s[:-5]
    return s if re.match(r'^https://theleases\.org/collector/[A-Za-z0-9_-]{20,64}$', s) else ''


def check_send(a):
    """One send from the site, checked, or None. Pure."""
    if not isinstance(a, dict) or set(a.keys()) != FIELDS:
        return None
    if not isinstance(a['id'], str) or not SEND_ID.match(a['id']):
        return None
    acc, rating, tmdb = _int(a['account_id']), _int(a['rating']), a['tmdb_id']
    if acc is None or acc < 0 or not isinstance(a['owner'], bool):
        return None
    if rating is None or not (rating == -1 or 1 <= rating <= 10):
        return None
    if tmdb is not None and (_int(tmdb) is None or tmdb <= 0):
        return None
    title = a['title']
    if not isinstance(title, str) or not title.strip() or len(title) > 200 or TEXT_BAD.search(title):
        return None
    return {'id': a['id'], 'account_id': acc, 'owner': a['owner'], 'tmdb_id': tmdb, 'title': title.strip(), 'rating': rating}


def check_answer(ans):
    """(sends, refused) from the site's answer, or None when the answer is off its shape. Pure."""
    if not isinstance(ans, dict) or set(ans.keys()) != {'ok', 'sends'} or ans['ok'] is not True or not isinstance(ans['sends'], list):
        return None
    good = [check_send(a) for a in ans['sends'][:MAX_SENDS]]
    return [g for g in good if g], sum(1 for g in good if not g)


def home_users(payload):
    """{account id: {uuid, pin}} from plex.tv's Home users answer. Pure; anything else in it is dropped."""
    users = payload.get('users') if isinstance(payload, dict) else payload
    out = {}
    for u in users if isinstance(users, list) else []:
        u = _d(u)
        uid, uuid = _int(u.get('id')), u.get('uuid')
        if uid is None or not isinstance(uuid, str) or not UUID.match(uuid):
            continue
        p = u.get('protected')
        out[uid] = {'uuid': uuid, 'pin': p is True or p == 1 or p == '1' or p == 'true'}
    return out


def switch_token(payload):
    """The switched user's token from plex.tv's answer, or None. Pure."""
    p = _d(payload)
    t = p.get('authToken') or p.get('authenticationToken') or _d(p.get('user')).get('authToken')
    return t if isinstance(t, str) and re.match(r'^[A-Za-z0-9_-]{8,200}$', t) else None


def movie_map(items):
    """[(ratingKey, tmdb id or None, lowercased title)] from a movie library page. Pure."""
    out = []
    for m in items if isinstance(items, list) else []:
        m = _d(m)
        rk = str(m.get('ratingKey') or '')
        if not re.match(r'^\d{1,12}$', rk):
            continue
        tmdb = None
        for g in m.get('Guid') or []:
            gid = str(_d(g).get('id') or '')
            if gid.startswith('tmdb://') and gid[7:].isdigit():
                tmdb = int(gid[7:])
        title = m.get('title') if isinstance(m.get('title'), str) else ''
        out.append([rk, tmdb, title.strip().lower()])
    return out


def find_key(movies, tmdb_id, title):
    """The ratingKey for a send: its TMDb id first, else the one movie with exactly its title; None when not found or ambiguous. Pure."""
    if tmdb_id is not None:
        for rk, t, _ in movies:
            if t == tmdb_id:
                return rk
    hits = [rk for rk, _, name in movies if name and name == title.strip().lower()]
    return hits[0] if len(hits) == 1 else None


def rate_url(base, key, rating):
    return base + '/:/rate?' + urllib.parse.urlencode({'key': key, 'identifier': 'com.plexapp.plugins.library', 'rating': rating})


def _why(status):
    return 'HTTP %d' % status if status else 'no connection'


def _call(http, method, url, headers):
    try:
        return http(method, url, headers, None, TIMEOUT)
    except (OSError, ValueError):
        return 0, b''


def read_movies(http, base, hdr):
    """Every movie library's movies as movie_map rows, or None when Plex did not answer."""
    status, data = _call(http, 'GET', base + '/library/sections', hdr)
    if status != 200:
        return None
    keys = [str(_d(d).get('key')) for d in _d(_d(_json(data)).get('MediaContainer')).get('Directory') or []
            if _d(d).get('type') == 'movie' and re.match(r'^\d{1,9}$', str(_d(d).get('key') or ''))]
    out = []
    for k in keys:
        status, data = _call(http, 'GET', base + '/library/sections/' + k + '/all?' + urllib.parse.urlencode({'type': 1, 'includeGuids': 1}), hdr)
        if status != 200:
            return None
        out += movie_map(_d(_d(_json(data)).get('MediaContainer')).get('Metadata'))
    return out


def run(cfg, now, http):
    state = dict(cfg.get('state')) if isinstance(cfg.get('state'), dict) else {}
    if cfg.get('plex_ratings') is False:
        cfg['outcome'] = 'off (plex_ratings is false)'
        return state
    if now < float(state.get('quiet_until') or 0):
        cfg['outcome'] = 'quiet until the site answers'
        return state
    site = site_base(cfg)
    base, tok = str(cfg.get('plex_url') or '').rstrip('/'), str(cfg.get('plex_token') or '')
    if not site or not re.match(r'^https?://[^/\s?#]+$', base) or not tok:
        cfg['outcome'] = 'off: push_url, plex_url or plex_token is not usable'
        return state
    sh = {'User-Agent': UA, 'Accept': 'application/json'}
    status, data = _call(http, 'GET', site + '/plex/ratings', sh)
    if status != 200:
        if status in (404, 405):
            state['quiet_until'] = now + QUIET_S   # a site from before 1.0.69
        cfg['outcome'] = 'the site did not hand out ratings (%s)' % _why(status)
        return state
    got = check_answer(_json(data))
    if got is None:
        cfg['failed'], cfg['outcome'] = True, 'refused the site\'s answer: not the shape the add-on takes'
        return state
    sends, refused = got
    if not sends:
        cfg['outcome'] = 'nothing to send' + (', %d refused off their shape' % refused if refused else '')
        return state

    owner_hdr = {'X-Plex-Token': tok, 'Accept': 'application/json', 'User-Agent': UA,
                 'X-Plex-Client-Identifier': CLIENT_ID, 'X-Plex-Product': 'Lease home collector'}
    # the movie map, kept a few hours (ids and titles only)
    movies = state.get('movies') if isinstance(state.get('movies'), list) and now - float(state.get('movies_at') or 0) < MAP_S else None
    if movies is None:
        movies = read_movies(http, base, owner_hdr)
        if movies is not None:
            state['movies'], state['movies_at'] = movies, now
    users = None
    results = []
    for s in sends:
        def fail(why):
            results.append({'id': s['id'], 'ok': False, 'error': why})
        if movies is None:
            fail('the house\'s Plex did not answer')
            continue
        key = find_key(movies, s['tmdb_id'], s['title'])
        if not key:
            fail('the movie is not in the house\'s Plex library')
            continue
        if s['owner']:
            ptok = tok
        else:
            if users is None:
                st, dt = _call(http, 'GET', HOME_USERS, owner_hdr)
                users = home_users(_json(dt)) if st == 200 else {'_err': _why(st)}
            if '_err' in users:
                fail('plex.tv did not list the Plex Home (%s)' % users['_err'])
                continue
            u = users.get(s['account_id'])
            if not u:
                fail('that Plex account is not in the owner\'s Plex Home')
                continue
            if u['pin']:
                fail('has a Plex PIN, so the site cannot rate for them')
                continue
            st, dt = _call(http, 'POST', SWITCH % urllib.parse.quote(u['uuid'], safe=''), owner_hdr)
            ptok = switch_token(_json(dt)) if st in (200, 201) else None
            if not ptok:
                fail('plex.tv did not switch to that Home user (%s)' % _why(st))
                continue
        st, _ = _call(http, 'PUT', rate_url(base, key, s['rating']), {'X-Plex-Token': ptok, 'Accept': 'application/json', 'User-Agent': UA})
        ptok = None
        if 200 <= st < 300:
            results.append({'id': s['id'], 'ok': True})
        else:
            fail('Plex did not take the rating (%s)' % _why(st))
    body = json.dumps({'v': 1, 'results': results}, separators=(',', ':')).encode('utf-8')
    st, _ = _call_post(http, site + '/plex/ratings/done', dict(sh, **{'Content-Type': 'application/json'}), body)
    ok = sum(1 for r in results if r['ok'])
    cfg['outcome'] = '%d ratings, %d set on Plex, %d failed, site answered %s' % (len(results), ok, len(results) - ok, st)
    if st != 200:
        cfg['failed'] = True
    return state


def _call_post(http, url, headers, body):
    try:
        return http('POST', url, headers, body, TIMEOUT)
    except (OSError, ValueError):
        return 0, b''
