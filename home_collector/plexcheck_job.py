#!/usr/bin/env python3
"""The Home collector's Plex ratings live check (add-on 1.0.62; roadmap R-0015 "Family movie log", step 2.2, the owner 11/28/26:
"Build starts with the add-on's read-only live check: list Home users, PINs, and one rate and un-rate on the owner's own account").
collector.py's JOBS entry 'plexcheck' calls run() hourly while plex_url and plex_token are set; the check itself runs once for
CHECK_ID and then only says it is done: it cannot run again without a new add-on version that changes CHECK_ID (turning
plex_check off and on does not rerun it). Option: plex_check (default true; false turns it off).

It answers three questions before the site sends anyone's stars to Plex, and prints the answers in the add-on's Log tab only.
Nothing is posted to the site, and nothing here is kept but the check's own state (done, and the count of writes).
  1. Who is in the Plex Home: GET https://plex.tv/api/v2/home/users with the owner's token (the plex_token option), read only.
     For each user the Log shows only the display name and four marks: owner (admin), managed (restricted), PIN (protected),
     guest. Never a Plex id, a PIN, an email, a picture address, a uuid or a token.
  2. Whether a rating can be written: on this machine's own Plex, one movie the owner has not rated (ratings are per account, so
     no one else's rating is touched) is rated 4 stars (Plex's 8)
     with PUT <plex_url>/:/rate?key=<id>&identifier=com.plexapp.plugins.library&rating=8, read back, then cleared with rating=-1
     and read back again. That is the owner's own rating on his own account, the one write the owner allowed.
  3. Whether the clear worked, so the site's "a cleared rating clears Plex's" can rely on it.
The two writes are the whole budget: MAX_WRITES per CHECK_ID, counted in the state before each is sent, so a crash between them
can never send a third. Any read-back that does not match stops the check there, with no second try: a rate that does not read
back as 8 sends no clear, and the Log names the movie so the owner can look at it (and clear it by hand if a rating stuck); a
clear that does not read back as unrated says the same. Nothing is ever retried.

The plex.tv and /:/rate shapes are from memory of Plex's API, NOT checked against a live server; finding out is this job's point,
so every field is read as optional and every answer is reported as it came. The token goes only in the X-Plex-Token header, never
in an address. Python 3 standard library only.
"""
import json
import re
import urllib.parse

CHECK_ID = '2.2-1'        # a new id runs the check again (a later add-on that needs to ask again changes it)
MAX_WRITES = 2            # one rate and one clear, the owner's 11/28/26 allowance
TEST_RATING = 8           # 4 stars, Plex's 0 to 10 scale
UA = 'lease-home-collector/plexcheck-1'
CLIENT_ID = 'lease-home-collector-plexcheck'   # plex.tv asks every client to name itself; a fixed, generic name
HOME_USERS = 'https://plex.tv/api/v2/home/users'
TRIES = 3                 # a Plex that does not answer is asked again next hour, at most this many runs, before any write
TEXT_BAD = re.compile(r'[<>{}\x00-\x1f]')


def _d(v):
    return v if isinstance(v, dict) else {}


def _text(v, n=60):
    if not isinstance(v, str):
        return None
    t = ' '.join(TEXT_BAD.sub(' ', v).split())[:n]
    return t or None


def _flag(v):
    return v is True or v == 1 or v == '1' or v == 'true'


def _json(data):
    try:
        return json.loads((data or b'').decode('utf-8') or 'null')
    except (ValueError, UnicodeDecodeError):
        return None


def home_users(payload):
    """The Home users as [{id, name, admin, managed, pin, guest}], from plex.tv's answer. Pure; anything else in it is dropped."""
    users = payload.get('users') if isinstance(payload, dict) else payload
    out = []
    for u in users if isinstance(users, list) else []:
        u = _d(u)
        uid = u.get('id')
        if not isinstance(uid, int) or isinstance(uid, bool):
            continue
        out.append({'id': uid, 'name': _text(u.get('title')) or _text(u.get('username')) or 'no name',
                    'admin': _flag(u.get('admin')), 'managed': _flag(u.get('restricted')),
                    'pin': _flag(u.get('protected')), 'guest': _flag(u.get('guest'))})
    return out


def user_line(u):
    """One Log line for a Home user. Pure."""
    marks = [m for m, on in (('owner', u['admin']), ('managed', u['managed']), ('PIN', u['pin']), ('guest', u['guest'])) if on]
    return 'plexcheck: Home user "%s": %s' % (u['name'], ', '.join(marks) if marks else 'member, no PIN')


def movie_section(payload):
    """The first movie library's key, or None. Pure."""
    for d in _d(_d(payload).get('MediaContainer')).get('Directory') or []:
        d = _d(d)
        if d.get('type') == 'movie' and re.match(r'^\d{1,9}$', str(d.get('key') or '')):
            return str(d['key'])
    return None


def unrated_movie(payload):
    """(ratingKey, title) of the first movie in the page with no userRating, or (None, None). Pure."""
    for m in _d(_d(payload).get('MediaContainer')).get('Metadata') or []:
        m = _d(m)
        rk = str(m.get('ratingKey') or '')
        if re.match(r'^\d{1,12}$', rk) and m.get('userRating') in (None, 0, 0.0, -1):
            return rk, _text(m.get('title'), 120) or 'a movie'
    return None, None


def user_rating(payload):
    """The item's userRating as a number, or None when it has none. Pure."""
    md = _d(payload).get('MediaContainer')
    items = _d(md).get('Metadata') or []
    v = _d(items[0]).get('userRating') if items else None
    if not isinstance(v, (int, float)) or isinstance(v, bool) or v < 0:
        return None
    return int(v) if float(v).is_integer() else v


def rate_url(base, key, rating):
    return base + '/:/rate?' + urllib.parse.urlencode({'key': key, 'identifier': 'com.plexapp.plugins.library', 'rating': rating})


def _call(http, method, url, headers):
    try:
        return http(method, url, headers, None, 20)
    except (OSError, ValueError):
        return 0, b''


def run(cfg, now, http):
    state = dict(cfg.get('state')) if isinstance(cfg.get('state'), dict) else {}
    if cfg.get('plex_check') is False:
        cfg['outcome'] = 'off (plex_check is false)'
        return state
    if state.get('done') == CHECK_ID:
        cfg['outcome'] = 'done (%s): %s' % (CHECK_ID, state.get('result') or 'see the Log lines from when it ran')
        return state
    base, tok = str(cfg.get('plex_url') or '').rstrip('/'), str(cfg.get('plex_token') or '')
    if not re.match(r'^https?://[^/\s?#]+$', base) or not tok:
        cfg['outcome'] = 'off: plex_url or plex_token is not usable'
        return state
    if state.get('id') != CHECK_ID:
        state = {'id': CHECK_ID, 'writes': 0, 'tries': 0}
    state['tries'] = int(state.get('tries') or 0) + 1
    hdr = {'X-Plex-Token': tok, 'Accept': 'application/json', 'User-Agent': UA,
           'X-Plex-Client-Identifier': CLIENT_ID, 'X-Plex-Product': 'Lease home collector'}
    lines, result = [], []

    # 1. The Plex Home (plex.tv, read only).
    status, data = _call(http, 'GET', HOME_USERS, hdr)
    users = home_users(_json(data)) if status == 200 else []
    if status == 200:
        lines.append('plexcheck: Plex Home has %d user%s' % (len(users), '' if len(users) == 1 else 's'))
        lines += [user_line(u) for u in users]
        result.append('Home %d users, %d with a PIN' % (len(users), sum(1 for u in users if u['pin'])))
    else:
        why = 'HTTP %d' % status if status else 'no connection'
        if state['tries'] < TRIES and int(state.get('writes') or 0) == 0:
            print('plexcheck: plex.tv Home users did not answer (%s)' % why, flush=True)
            cfg['failed'], cfg['outcome'] = True, 'plex.tv did not answer (%s); asking again in an hour (try %d of %d)' % (why, state['tries'], TRIES)
            return state
        lines.append('plexcheck: plex.tv Home users did not answer (%s)' % why)
        result.append('Home users unread (%s)' % why)

    # 2 and 3. One rate and one clear on the owner's own account, on this machine's Plex.
    status, data = _call(http, 'GET', base + '/library/sections', hdr)
    sec = movie_section(_json(data)) if status == 200 else None
    rk = title = None
    if sec:
        status, data = _call(http, 'GET', base + '/library/sections/' + sec + '/all?' + urllib.parse.urlencode(
            {'type': 1, 'X-Plex-Container-Start': 0, 'X-Plex-Container-Size': 50}), hdr)
        rk, title = unrated_movie(_json(data)) if status == 200 else (None, None)
    if not rk:
        why = 'no movie library' if status == 200 and not sec else 'no unrated movie in the first 50' if status == 200 else ('HTTP %d' % status if status else 'no connection')
        lines.append('plexcheck: the rate test did not run: %s' % why)
        if status != 200 and state['tries'] < TRIES and state.get('writes', 0) == 0:
            for ln in lines:
                print(ln, flush=True)
            cfg['failed'], cfg['outcome'] = True, 'Plex did not answer (%s); asking again in an hour (try %d of %d)' % (why, state['tries'], TRIES)
            return state
        result.append('rate test not run (%s)' % why)
    else:
        def write(rating):
            if int(state.get('writes') or 0) >= MAX_WRITES:
                return None
            state['writes'] = int(state.get('writes') or 0) + 1   # counted before it is sent
            st, _ = _call(http, 'PUT', rate_url(base, rk, rating), hdr)
            return st

        def read_back():
            st, d = _call(http, 'GET', base + '/library/metadata/' + rk, hdr)
            return (user_rating(_json(d)), st)

        st_set = write(TEST_RATING)
        got_set, rs1 = read_back()
        set_ok = st_set in (200, 204) and got_set == TEST_RATING
        lines.append('plexcheck: rate "%s" (%s) to %d: PUT answered %s, read back %s, %s' % (
            title, rk, TEST_RATING, st_set, got_set if rs1 == 200 else 'unread (HTTP %s)' % rs1, 'ok' if set_ok else 'NOT as expected'))
        if not set_ok:
            lines.append('plexcheck: stopped with no second try; please look at the owner\'s rating on "%s" in Plex and clear it by hand if one is there' % title)
            result.append('rate failed, stopped before the clear')
        else:
            st_clr = write(-1)
            got_clr, rs2 = read_back()
            clr_ok = st_clr in (200, 204) and rs2 == 200 and got_clr is None
            lines.append('plexcheck: clear "%s" (%s): PUT answered %s, read back %s, %s' % (
                title, rk, st_clr, 'no rating' if rs2 == 200 and got_clr is None else got_clr if rs2 == 200 else 'unread (HTTP %s)' % rs2, 'ok' if clr_ok else 'NOT cleared'))
            if not clr_ok:
                lines.append('plexcheck: stopped with no second try; please clear the owner\'s rating on "%s" in Plex by hand' % title)
            result.append('rate ok, clear %s' % ('ok' if clr_ok else 'failed'))
    lines.append('plexcheck: %d of %d writes used; this check will not run again' % (int(state.get('writes') or 0), MAX_WRITES))
    for ln in lines:
        print(ln, flush=True)
    state['done'], state['result'] = CHECK_ID, '; '.join(result)
    cfg['outcome'] = 'checked: ' + state['result']
    return state
