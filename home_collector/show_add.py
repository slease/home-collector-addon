#!/usr/bin/env python3
"""The Home collector's show asks (roadmap R-0717 step 2.1): a show the household asked for on the site goes to Sonarr.
collector.py's JOBS entry 'shows' calls run() every 5 minutes on the slow jobs' thread, only while sonarr_url and sonarr_key are set.

  GET  <site>/shows/actions  { ok, actions: [{ id, kind: 'show-add', tvdb_id, title, seasons, new_episodes }] }
  POST <site>/shows/done     { v: 1, results: [{ id, ok, message?, missing?, unfinished? }] }

THE CHECK COMES FIRST, reads only (check(), at start, then daily; hourly while it fails): Sonarr's version, its shows, quality profiles, root
folders, one show's own record and episodes, and one lookup by its TVDB id. The Log gets the version, the profiles' names, how many root folders there
are and the name of any field that is missing. Until it passes nothing is ever written: an ask is answered not ok, in plain words. While
Sonarr cannot be reached at all the asks are left at the site for the next pass.

Sonarr is matched by TVDB id only, never by title.
  Not there: GET /api/v3/series/lookup?term=tvdb:<id>, the one result with that id, then one POST /api/v3/series with only the asked seasons
             on (addOptions monitor 'skip' keeps those picks), the specials off, and a search for what is missing.
  There:     its record read fresh, and one PUT /api/v3/series/<id> of that same record with the asked seasons on, the show itself on and, for
             new episodes, monitorNewItems 'all'. No other field is touched. Then a SeasonSearch for each asked season.
  New episodes: monitorNewItems covers only seasons Sonarr has not listed yet, so the listed episodes that have not aired are turned on one by one
             (PUT /api/v3/episode/monitor). A show just added has no episodes until Sonarr has read it, so this is tried on the next passes, for at
             most FINISH_S; past that the answer says unfinished. A listed season in which nothing has aired yet (above every season with an
             aired episode or a file, never the specials) is turned on whole, as Sonarr does itself for one it lists later; this never holds up the
             answer. A show with no air date at all is left alone, and the answer says so. An episode Sonarr lists later in a season that has
             begun and is off is not seen.
An ask is ok only when the record, read back, shows the asked seasons on. A write that got no answer is settled by reading, never by sending
it again. A season Sonarr does not have is named in missing. An ask handed out twice finds its work done and changes nothing.

This module never deletes, never turns anything off and never moves a file. The quality profile and root folder are sonarr_profile and sonarr_root, or,
when blank, the one most of the house's shows use, always one Sonarr itself lists; a tie, or a name it does not list, writes nothing.

What leaves this machine: an ask's id, ok, season numbers and a fixed sentence. Never the key, an address or a folder.
The shapes are from Sonarr's published v3 API and its source, read 12/23/26, not tried against the house's own Sonarr.
Python 3 standard library only.
"""
import collections
import json
import re
from datetime import datetime, timezone

UA = 'lease-home-collector/shows-1'
TIMEOUT = 30
WRITE_TIMEOUT = 90       # an add makes Sonarr ask TheTVDB first
MAX_ACTIONS = 10
MAX_WAITING = 50
CHECK_S = 24 * 3600
CHECK_AGAIN_S = 3600
FINISH_S = 3600
FIELDS = {'id', 'kind', 'tvdb_id', 'title', 'seasons', 'new_episodes'}
ID_RE = re.compile(r'^sr-\d{1,12}$')
SERIES_FIELDS = ('id', 'tvdbId', 'title', 'path', 'qualityProfileId', 'monitored', 'monitorNewItems', 'seasons')
LOOKUP_FIELDS = ('tvdbId', 'title', 'seasons')
EPISODE_FIELDS = ('id', 'seasonNumber', 'episodeNumber', 'monitored', 'hasFile')
ODD = 'Sonarr\'s answers were not what we expected, so nothing was added'
UNDATED = 'Sonarr has no air dates for it yet'
QUIET = 'Sonarr did not answer, so it is not known to be added'


class Down(Exception):
    """Sonarr did not answer at all, or answered with an error to a read."""


def _int(v, lo=1, hi=10 ** 10):
    return isinstance(v, int) and not isinstance(v, bool) and lo <= v <= hi


def _norm(p):
    return str(p or '').replace('\\', '/').rstrip('/').lower()


def _secs(v):
    try:
        d = datetime.fromisoformat(str(v).replace('Z', '+00:00'))
    except ValueError:
        return None
    return (d if d.tzinfo else d.replace(tzinfo=timezone.utc)).timestamp()


def site_base(cfg):
    s = str(cfg.get('push_url') or '').rstrip('/')
    if s.endswith('/push'):
        s = s[:-5]
    return s if re.match(r'^https://theleases\.org/collector/[A-Za-z0-9_-]{20,64}$', s) else ''


# ---------------------------------------------------------------- pure parts

def check_action(a):
    """One ask from the site, or None (refused whole). Pure."""
    if not isinstance(a, dict) or set(a) != FIELDS or a['kind'] != 'show-add' or not isinstance(a['id'], str) or not ID_RE.match(a['id']):
        return None
    if not _int(a['tvdb_id']) or not isinstance(a['new_episodes'], bool) or not isinstance(a['title'], str) or len(a['title']) > 300:
        return None
    s = a['seasons']
    if not isinstance(s, list) or len(s) > 60 or not all(_int(n, 1, 999) for n in s) or len(set(s)) != len(s) or not (s or a['new_episodes']):
        return None
    return a


def lacks(x, fields):
    """The fields a Sonarr record does not carry, a season's own two included. Pure."""
    if not isinstance(x, dict):
        return list(fields)
    out = [f for f in fields if x.get(f) is None]
    if 'seasons' in fields and 'seasons' not in out:
        if not isinstance(x['seasons'], list) or not all(isinstance(s, dict) and _int(s.get('seasonNumber'), 0) and isinstance(s.get('monitored'), bool) for s in x['seasons']):
            out.append('seasons')
    return out


def most_common(values):
    """The value most of them have, or None for a tie or none. Pure."""
    top = collections.Counter(values).most_common(2)
    return top[0][0] if top and (len(top) == 1 or top[0][1] > top[1][1]) else None


def pick_profile(want, profiles, shows):
    """(the quality profile's id, None) or (None, why). Pure."""
    ids = {p['id']: str(p['name']) for p in profiles if isinstance(p, dict) and _int(p.get('id')) and p.get('name')}
    if want:
        hit = [i for i, n in ids.items() if n.strip().lower() == want.lower()]
        return (hit[0], None) if len(hit) == 1 else (None, 'Sonarr has no quality profile with the name in sonarr_profile')
    got = most_common([s.get('qualityProfileId') for s in shows if s.get('qualityProfileId') in ids])
    return (got, None) if got else (None, 'no one quality profile is used by most shows; name one in sonarr_profile')


def pick_root(want, roots, shows):
    """(the root folder's path as Sonarr has it, None) or (None, why). Pure."""
    paths = {_norm(r['path']): r['path'] for r in roots if isinstance(r, dict) and isinstance(r.get('path'), str) and _norm(r['path'])}
    if want:
        return (paths[_norm(want)], None) if _norm(want) in paths else (None, 'Sonarr has no root folder matching sonarr_root')
    homes = []
    for s in shows:
        p = _norm(s.get('path'))
        hit = [r for r in paths if p.startswith(r + '/')]
        if hit:
            homes.append(max(hit, key=len))
    got = most_common(homes)
    return (paths[got], None) if got else (None, 'no one root folder holds most shows; name one in sonarr_root')


def seasons_on(rec, want):
    """Whether each of these seasons is on in the record. Pure."""
    on = {s.get('seasonNumber') for s in rec.get('seasons') or [] if s.get('monitored') is True}
    return all(n in on for n in want)


def changed_record(rec, want, new_eps):
    """The same record with only the asked seasons and the show on and, for new episodes, monitorNewItems 'all'. Pure."""
    out = dict(rec, monitored=True, seasons=[dict(s, monitored=True) if s.get('seasonNumber') in want else s for s in rec['seasons']])
    if new_eps:
        out['monitorNewItems'] = 'all'
    return out


def new_record(found, want, new_eps, profile, root, season_folder):
    """The body that adds a show: Sonarr's own lookup answer, only the asked seasons on. Pure."""
    out = {k: v for k, v in found.items() if k not in ('id', 'path', 'folder', 'statistics', 'added')}
    out.update(monitored=True, qualityProfileId=profile, rootFolderPath=root, seasonFolder=season_folder, monitorNewItems='all' if new_eps else 'none',
               seasons=[dict(s, monitored=s.get('seasonNumber') in want) for s in found['seasons']],
               addOptions={'monitor': 'skip', 'searchForMissingEpisodes': True, 'searchForCutoffUnmetEpisodes': False})
    return out


def _regular(episodes):
    return [(e['seasonNumber'], e['episodeNumber'], _secs(e.get('airDateUtc')), e) for e in episodes if e['seasonNumber'] > 0]


def unaired(episodes, now):
    """The listed episodes that have not aired: a time to come, or no date and later than the last one that aired or is here. Never a
    special. Pure."""
    eps = _regular(episodes)
    last = max([(s, n) for s, n, at, e in eps if (at is not None and at <= now) or e['hasFile']] or [(0, 0)])
    return [e for s, n, at, e in eps if not e['hasFile'] and (at > now if at is not None else (s, n) > last)]


def not_begun(rec, episodes, now):
    """The seasons that are off and in which nothing has aired: above every season with an aired episode or a file. Pure."""
    newest = max([s for s, n, at, e in _regular(episodes) if (at is not None and at <= now) or e['hasFile']] or [0])
    return [x['seasonNumber'] for x in rec['seasons'] if x['seasonNumber'] > newest and not x['monitored']]


# ---------------------------------------------------------------- Sonarr

class Sonarr:
    def __init__(self, cfg, http):
        self.base, self.key, self.http = str(cfg.get('sonarr_url') or '').strip().rstrip('/'), str(cfg.get('sonarr_key') or '').strip(), http

    def call(self, method, path, body=None):
        hdr = {'X-Api-Key': self.key, 'User-Agent': UA, 'Accept': 'application/json'}
        if body is not None:
            hdr['Content-Type'] = 'application/json'
        return self.http(method, self.base + path, hdr, None if body is None else json.dumps(body).encode('utf-8'), timeout=TIMEOUT if body is None else WRITE_TIMEOUT)

    def get(self, path):
        try:
            status, data = self.call('GET', path)
            if 200 <= status < 300:
                return json.loads((data or b'null').decode('utf-8'))
        except (OSError, ValueError):
            pass
        raise Down()

    def write(self, method, path, body):
        """The status of one write, or 0 when no answer came. Never sent twice."""
        try:
            return self.call(method, path, body)[0]
        except (OSError, ValueError):
            return 0

    def by_tvdb(self, tvdb):
        got = self.get('/api/v3/series?tvdbId=%d' % tvdb)
        hit = [s for s in got if isinstance(s, dict) and s.get('tvdbId') == tvdb and _int(s.get('id'))] if isinstance(got, list) else []
        return self.get('/api/v3/series/%d' % hit[0]['id']) if hit else None

    def lookup(self, tvdb):
        got = self.get('/api/v3/series/lookup?term=tvdb%%3A%d' % tvdb)
        return next((s for s in got if isinstance(s, dict) and s.get('tvdbId') == tvdb), None) if isinstance(got, list) else None

    def episodes(self, sid):
        """The show's episodes, or None when one lacks a field this job needs."""
        got = self.get('/api/v3/episode?seriesId=%d' % sid)
        return got if isinstance(got, list) and not any(lacks(e, EPISODE_FIELDS) for e in got) else None


def check(son, cfg):
    """The read-only look at Sonarr. Returns { ok, why, profile, root, season_folder, said }; raises Down when it cannot be reached."""
    status = son.get('/api/v3/system/status')
    shows = son.get('/api/v3/series')
    profiles, roots = son.get('/api/v3/qualityprofile'), son.get('/api/v3/rootfolder')
    ver = re.sub(r'[^0-9.]', '', str((status or {}).get('version') or '') if isinstance(status, dict) else '')[:20] or 'unknown'
    shows = [s for s in shows if isinstance(s, dict)] if isinstance(shows, list) else []
    profiles, roots = profiles if isinstance(profiles, list) else [], roots if isinstance(roots, list) else []
    names = ', '.join(re.sub(r'[^\w .+-]', '', str(p.get('name') or ''))[:40] for p in profiles[:12] if isinstance(p, dict))
    said = 'shows: Sonarr %s, %d quality profiles (%s), %d root folders' % (ver, len(profiles), names, len(roots))
    bad = []
    if not shows:
        bad.append('a show to check against')
    else:
        one = son.get('/api/v3/series/%d' % shows[0]['id']) if _int(shows[0].get('id')) else None
        bad += ['series.' + f for f in lacks(one, SERIES_FIELDS)]
        if not bad:
            bad += ['lookup.' + f for f in lacks(son.lookup(one['tvdbId']), LOOKUP_FIELDS)]
            if son.episodes(one['id']) is None:
                bad.append('an episode\'s own fields')
    if bad:
        return {'ok': False, 'said': said + '. Missing: ' + ', '.join(bad) + '. Nothing will be added.', 'why': ODD}
    profile, w1 = pick_profile(str(cfg.get('sonarr_profile') or '').strip(), profiles, shows)
    root, w2 = pick_root(str(cfg.get('sonarr_root') or '').strip(), roots, shows)
    if w1 or w2:
        return {'ok': False, 'said': said + '. ' + '; '.join(w for w in (w1, w2) if w) + '. Nothing will be added.',
                'why': 'The house has to be told which Sonarr ' + ('quality profile' if w1 else 'folder') + ' to use, so nothing was added'}
    folder = most_common([s['seasonFolder'] for s in shows if isinstance(s.get('seasonFolder'), bool)])
    return {'ok': True, 'said': said + '. Ready.', 'why': None, 'profile': profile, 'root': root, 'season_folder': folder is not False}


def no(why):
    return {'ok': False, 'message': why}


def finish(son, sid, now):
    """The episodes to come: a season not begun goes on whole, then each listed episode that has not aired. '' when every one reads on, None
    when it is not finished yet, or the reason it is left alone."""
    eps = son.episodes(sid)
    if not eps:
        return None   # a show just added: Sonarr has not read its episodes yet
    if not any(at is not None for _, _, at, _ in _regular(eps)):
        return UNDATED
    rec = son.get('/api/v3/series/%d' % sid)
    begin = not_begun(rec, eps, now) if not lacks(rec, SERIES_FIELDS) else []
    if begin:
        son.write('PUT', '/api/v3/series/%d?moveFiles=false' % sid, changed_record(rec, begin, True))
        eps = son.episodes(sid) or eps
    off = [e['id'] for e in unaired(eps, now) if not e['monitored']]
    if off:
        son.write('PUT', '/api/v3/episode/monitor', {'episodeIds': off, 'monitored': True})
        eps = son.episodes(sid)
    return '' if eps and all(e['monitored'] for e in unaired(eps, now)) else None


def with_rest(r, rest):
    """The answer once the episodes to come are settled (''), or are not: unfinished, with the reason when there is one. Pure."""
    return r if rest == '' else dict(r, unfinished=True, **({'message': rest} if rest else {}))


def add(son, a, ready, now):
    """One ask. Returns (result, None), or (None, the show's Sonarr id) when only its episodes to come are left to turn on."""
    want, new_eps = list(a['seasons']), a['new_episodes']
    rec = son.by_tvdb(a['tvdb_id'])
    here = rec is not None
    src = rec if here else son.lookup(a['tvdb_id'])
    if src is None:
        return no('Sonarr could not find that show'), None
    if lacks(src, SERIES_FIELDS if here else LOOKUP_FIELDS):
        return no(ODD), None
    known = {s['seasonNumber'] for s in src['seasons']}
    missing, want = sorted(n for n in want if n not in known), [n for n in want if n in known]
    if not want and not new_eps:
        return no('Sonarr does not list ' + ('that season' if len(missing) == 1 else 'those seasons') + ' yet'), None
    if here:
        body = changed_record(rec, want, new_eps)
        code = son.write('PUT', '/api/v3/series/%d?moveFiles=false' % rec['id'], body) if body != rec else 200
    else:
        code = son.write('POST', '/api/v3/series', new_record(src, want, new_eps, ready['profile'], ready['root'], ready['season_folder']))
    # whatever the write answered, only the record read back decides
    back = son.by_tvdb(a['tvdb_id'])
    if back is None or lacks(back, SERIES_FIELDS):
        return no(QUIET if not code else 'Sonarr did not take it (error %d)' % code if code >= 300 else 'Sonarr said yes, but the show is not there'), None
    if back['monitored'] is not True or not seasons_on(back, want) or (new_eps and back['monitorNewItems'] != 'all'):
        return no(QUIET if not code else 'Sonarr did not take it (error %d)' % code if code >= 300 else 'Sonarr said yes, but the seasons are still off'), None
    if here:
        for n in want:
            son.write('POST', '/api/v3/command', {'name': 'SeasonSearch', 'seriesId': back['id'], 'seasonNumber': n})
    r = {'ok': True}
    if missing:
        r['missing'] = missing
    if new_eps:
        try:
            rest = finish(son, back['id'], now)
            return (r, back['id']) if rest is None else (with_rest(r, rest), None)
        except Down:
            return r, back['id']
    return r, None


def run(cfg, now, http):
    """One pass. Returns the state collector.py keeps: the check's outcome and the asks waiting on their episodes to come."""
    state = dict(cfg.get('state')) if isinstance(cfg.get('state'), dict) else {}
    site, son, lines, results = site_base(cfg), Sonarr(cfg, http), [], []
    if not site or not son.base or not son.key:
        return state
    hdr = {'User-Agent': UA, 'Accept': 'application/json'}
    ready = state.get('ready') if isinstance(state.get('ready'), dict) else None
    if cfg.get('fresh') or not ready or now >= float(state.get('check_at') or 0):
        try:
            ready = check(son, cfg)
        except Down:
            cfg['outcome'] = 'Sonarr did not answer; the asks wait'
            return state
        if ready['said'] != state.get('said') or cfg.get('fresh'):
            lines.append(ready['said'])
        state.update(ready={k: v for k, v in ready.items() if k != 'said'}, said=ready['said'], check_at=now + (CHECK_S if ready['ok'] else CHECK_AGAIN_S))

    waiting = {k: w for k, w in (state.get('waiting') or {}).items() if isinstance(w, dict)}
    for k, w in list(waiting.items()):
        try:
            rest = finish(son, w['sid'], now)
        except Down:
            rest = None
        except Exception as e:   # one odd record never stops the passes after it: said to be unfinished, and let go
            lines.append('shows: turning on new episodes failed (%s)' % type(e).__name__)
            results.append(dict({'id': k}, **with_rest(w.get('r') if isinstance(w.get('r'), dict) else {'ok': True}, None)))
            del waiting[k]
            continue
        if rest is not None or now >= w['until']:
            results.append(dict({'id': k}, **with_rest(w['r'], rest)))
            del waiting[k]

    try:
        status, data = http('GET', site + '/shows/actions', hdr, None, timeout=TIMEOUT)
        ans = json.loads((data or b'null').decode('utf-8')) if 200 <= status < 300 else None
    except (OSError, ValueError):
        ans = None
    acts = ans['actions'] if isinstance(ans, dict) and set(ans) == {'ok', 'actions'} and ans['ok'] is True and isinstance(ans['actions'], list) else []
    for raw in acts[:MAX_ACTIONS]:
        a = check_action(raw)
        if not a:
            lines.append('shows: refused an ask off its shape')
            if isinstance(raw, dict) and isinstance(raw.get('id'), str) and ID_RE.match(raw['id']):
                results.append(dict({'id': raw['id']}, **no('The house did not understand the ask, so nothing was added')))
            continue
        if a['id'] in waiting or any(r['id'] == a['id'] for r in results):
            continue
        if not ready['ok']:
            results.append(dict({'id': a['id']}, **no(ready['why'])))
            continue
        try:
            r, sid = add(son, a, ready, now)
        except Down:
            r, sid = no(QUIET), None
        except Exception as e:   # one ask never stops the rest, and never reads as done
            lines.append('shows: an ask failed (%s)' % type(e).__name__)
            r, sid = no(ODD), None
        if sid and len(waiting) < MAX_WAITING:
            waiting[a['id']] = {'sid': sid, 'until': now + FINISH_S, 'r': r}
        else:
            results.append(dict({'id': a['id']}, **(with_rest(r, None) if sid else r)))
    unsent = [r for r in (state.get('unsent') or []) if isinstance(r, dict) and not any(x['id'] == r.get('id') for x in results)]
    results = (unsent + results)[-50:]
    state['unsent'] = []
    if results:
        send, rest = results[:20], results[20:]
        body = json.dumps({'v': 1, 'results': send}, separators=(',', ':')).encode('utf-8')
        try:
            status, _ = http('POST', site + '/shows/done', dict(hdr, **{'Content-Type': 'application/json'}), body, timeout=TIMEOUT)
        except (OSError, ValueError):
            status = 0
        state['unsent'] = rest if 200 <= status < 300 or status == 400 else send + rest   # an answer the site did not get is sent again; the ask is not done again
        lines.append('shows: %d asks answered, %d added, site answered %d' % (len(send), sum(1 for r in send if r['ok']), status))
    state['waiting'] = waiting
    for line in lines:
        print('[home-collector] ' + line, flush=True)
    return state
