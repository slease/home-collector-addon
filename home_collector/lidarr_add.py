#!/usr/bin/env python3
"""The Home collector's Lidarr adds (roadmap R-0479 "Lidarr for music", steps 0.4, 2.1 and 2.2, add-on 1.0.56).
lidarr_job.py calls actions() on every pass (every 5 minutes); the hourly report stays read only in lidarr_job.py.

The owner, 11/20/26: Claude may add and remove in Lidarr, with Radarr's and Sonarr's rules (dry run first, unmonitor before delete).
This module only adds. Nothing here, or anywhere in the add-on, deletes or unmonitors anything in Lidarr.

  GET  <site>/music/lidarr/actions  { ok, actions: [{ id, kind, mbid, term, dry }] }   the owner's asks not yet answered
  POST <site>/music/lidarr/done     { v: 1, results: [{ id, ok, dry, message, lidarr_id? }] }

An action is refused whole, and nothing is asked of Lidarr for it, unless it is exactly these five fields: id ("la-" and digits),
kind ("artist" or "album"), mbid (a MusicBrainz id), term (short text, may be empty) and dry (true or false). An answer from the
site with any other top-level field is refused whole too.

  metadata profile (1.0.82, R-0684 1.1): GET /api/v1/metadataprofile, the one whose name is lidarr_metadata_name (default
                 META_NAME, 04.40's read: profile 4 on ours), so EP, live, soundtrack and compilation asks are kept; with no profile
                 of that name, the lidarr_metadata_profile number, and the dry run says so. An artist already in Lidarr keeps its own.
  artist {mbid}  GET /api/v1/artist/lookup?term=lidarr:<mbid>, the one result whose foreignArtistId is that id (else nothing is
                 added). Already in Lidarr (an id): "already in Lidarr". Else POST /api/v1/artist with the options' quality profile
                 (lidarr_profile, 4: the owner's lossless pick 11/20/26), metadata profile (lidarr_metadata_profile, 1) and root
                 folder (lidarr_root: a path, or a root folder's name; blank is the root folder named Music, else the first),
                 monitored, monitor "none" and monitorNewItems "none", no search: the artist is there, no album is wanted yet.
  artist_latest {mbid}  a household request (R-0479 2.3, the owner's pick 11/28/26: its newest album): the same add, with monitor
                 "latest" and searchForMissingAlbums true, so Lidarr watches the newest album and searches for it once the artist's
                 albums are read (the album's own id is not known until then, so the search rides the add).
  album {mbid}   (a MusicBrainz release-group id) GET /api/v1/album/lookup?term=lidarr:<mbid>, the one result whose
                 foreignAlbumId is that id. Already in Lidarr (GET /api/v1/album?foreignAlbumId=<mbid>, since the
                 lookup carries no id): PUT /api/v1/album/monitor for it, then search. Else POST
                 /api/v1/album with its artist added the same way, but addOptions albumsToMonitor [this album] so only this one
                 album is wanted (the artist's other albums unmonitored), searchForNewAlbum false; then POST /api/v1/command
                 AlbumSearch for the new album id.
  dry true       the same lookups, the root folder list and the quality profile's name, and nothing written: the answer says what
                 would be added, with the profile's and root folder's names ("dry run: would add ...").

What leaves this machine: the artist's or album's name, the quality profile's and the root folder's names, Lidarr's id for what was
added, and a fixed sentence. Never a path, the Lidarr key or its address.

Python 3 standard library only. The Lidarr v1 shapes (artist and album lookup by "lidarr:<mbid>", the add bodies with
qualityProfileId, metadataProfileId, rootFolderPath, monitorNewItems and addOptions { monitor, albumsToMonitor,
searchForMissingAlbums } / { searchForNewAlbum }, /api/v1/album/monitor, the AlbumSearch command, /api/v1/rootfolder with id, name
and path, /api/v1/qualityprofile/<id> with name) are from Lidarr's API as documented. 04.30's read-only check of the house's Lidarr (11/28/26, R-0479 step 0.4) confirmed the
lookup keys (foreignArtistId, artistName and id on an artist; foreignAlbumId, title and artist on an album, with no id), one root
folder read from /api/v1/rootfolder, quality profile 4 "Lossless only" and metadata profile 1 "Standard". The writes themselves
are not yet tried against it: adds stay dry runs until the owner turns them on. Every field is read as optional.
"""
import json
import re
import urllib.parse

UA = 'lease-home-collector/lidarr-add-1'
TIMEOUT = 30
MAX_ACTIONS = 10
FIELDS = ('id', 'kind', 'mbid', 'term', 'dry')
KINDS = ('artist', 'album', 'artist_latest')   # artist_latest: a household request, the artist with its newest album (the owner, 11/28/26)
MBID = re.compile(r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')
ACTION_ID = re.compile(r'^la-\d{1,20}$')
META_NAME = 'Albums, EPs, singles, live, soundtrack, compilation'   # 04.40's read 12/19/26: profile 4 on our Lidarr, 237 of 311 artists


def _json(status, data):
    if not isinstance(status, int) or status < 200 or status >= 300:
        return None
    try:
        return json.loads((data or b'null').decode('utf-8'))
    except ValueError:
        return None


def _int(v, lo=1, hi=10 ** 12):
    return v if isinstance(v, int) and not isinstance(v, bool) and lo <= v <= hi else None


def _opt_int(v, default):
    try:
        n = int(v)
    except (TypeError, ValueError):
        return default
    return n if n >= 1 else default


def _text(v, n=120):
    return ' '.join(str(v).split())[:n] if isinstance(v, str) else ''


def check_action(a):
    """One action from the site, or None (refused whole): exactly the five fields, each its own shape. Pure."""
    if not isinstance(a, dict) or sorted(a) != sorted(FIELDS):
        return None
    if not isinstance(a['id'], str) or not ACTION_ID.match(a['id']) or a['kind'] not in KINDS:
        return None
    if not isinstance(a['mbid'], str) or not MBID.match(a['mbid']) or not isinstance(a['dry'], bool):
        return None
    if not isinstance(a['term'], str) or len(a['term']) > 200:
        return None
    return {'id': a['id'], 'kind': a['kind'], 'mbid': a['mbid'], 'term': _text(a['term'], 200), 'dry': a['dry']}


def check_answer(ans):
    """The site's actions answer: (actions, refused count), or None when the answer itself is off its shape. Pure."""
    if not isinstance(ans, dict) or not set(ans) <= {'ok', 'actions'} or ans.get('ok') is not True or not isinstance(ans.get('actions'), list):
        return None
    good, bad = [], 0
    for raw in ans['actions'][:MAX_ACTIONS]:
        a = check_action(raw)
        if a:
            good.append(a)
        else:
            bad += 1
    return good, bad + max(0, len(ans['actions']) - MAX_ACTIONS)


class Lidarr:
    def __init__(self, cfg, http):
        self.base, self.key, self.http = str(cfg.get('lidarr_url') or '').strip().rstrip('/'), str(cfg.get('lidarr_key') or '').strip(), http
        self.profile = _opt_int(cfg.get('lidarr_profile'), 4)
        self.meta = _opt_int(cfg.get('lidarr_metadata_profile'), 1)
        # 1.0.82 (R-0684 1.1): the metadata profile is picked by its name, so an EP, live album, soundtrack or one-artist
        # compilation asked for from the site is one Lidarr keeps. The number above is only the fallback when no profile has that name.
        self.meta_name = str(cfg.get('lidarr_metadata_name') if cfg.get('lidarr_metadata_name') is not None else META_NAME).strip()
        self._meta = None
        self.root_opt = str(cfg.get('lidarr_root') or '').strip()

    def call(self, method, path, body=None):
        hdr = {'X-Api-Key': self.key, 'User-Agent': UA, 'Accept': 'application/json'}
        if body is not None:
            hdr['Content-Type'] = 'application/json'
        data = None if body is None else json.dumps(body).encode('utf-8')
        return self.http(method, self.base + path, hdr, data, timeout=TIMEOUT)

    def get(self, path):
        return _json(*self.call('GET', path))

    def lookup(self, kind, mbid):
        """Lidarr's own lookup by MusicBrainz id: the one result carrying that id, or None."""
        got = self.get('/api/v1/%s/lookup?%s' % (kind, urllib.parse.urlencode({'term': 'lidarr:' + mbid})))
        key = 'foreignArtistId' if kind == 'artist' else 'foreignAlbumId'
        for x in got if isinstance(got, list) else []:
            if isinstance(x, dict) and str(x.get(key) or '').lower() == mbid:
                return x
        return None

    def have_album(self, mbid):
        """Lidarr's id for an album it already has, by MusicBrainz release-group id, or None. The album lookup carries no id
        (04.30's check, 11/28/26), so this asks Lidarr's own album list for that one foreignAlbumId."""
        got = self.get('/api/v1/album?' + urllib.parse.urlencode({'foreignAlbumId': mbid}))
        for x in got if isinstance(got, list) else []:
            if isinstance(x, dict) and str(x.get('foreignAlbumId') or '').lower() == mbid and _int(x.get('id')):
                return x['id']
        return None

    def root(self):
        """(path, name) of the root folder adds go to, or (None, None). The path stays on this machine."""
        got = self.get('/api/v1/rootfolder')
        roots = [r for r in got if isinstance(r, dict) and isinstance(r.get('path'), str) and r['path']] if isinstance(got, list) else []
        if self.root_opt:
            pick = next((r for r in roots if r['path'].rstrip('/') == self.root_opt.rstrip('/') or _text(r.get('name')).lower() == self.root_opt.lower()), None)
        else:
            pick = next((r for r in roots if _text(r.get('name')).lower() == 'music'), None) or (roots[0] if roots else None)
        if not pick:
            return None, None
        return pick['path'], _text(pick.get('name'), 60) or 'the root folder'

    def metadata(self):
        """(id, name, by_name) of the metadata profile adds use: the one named meta_name (GET /api/v1/metadataprofile, read once a
        pass), else the lidarr_metadata_profile number. by_name False says the fallback was used."""
        if self._meta is None:
            got = self.get('/api/v1/metadataprofile') if self.meta_name else None
            want = self.meta_name.lower()
            hit = next((p for p in got if isinstance(p, dict) and _int(p.get('id')) and _text(p.get('name'), 200).lower() == want), None) if isinstance(got, list) else None
            self._meta = (hit['id'], 'metadata profile %d' % hit['id'], True) if hit else (self.meta, 'metadata profile %d' % self.meta, False)
        return self._meta

    def profile_name(self):
        p = self.get('/api/v1/qualityprofile/%d' % self.profile)
        return _text(p.get('name'), 60) if isinstance(p, dict) and p.get('name') else 'profile %d' % self.profile

    def artist_fields(self, artist, path, albums=None, latest=False):
        """An artist block for an add: Lidarr's lookup answer plus the options' profiles and root folder, nothing else monitored;
        latest (a household request): Lidarr watches the newest album only and searches for it once the artist is in."""
        a = dict(artist) if isinstance(artist, dict) else {}
        opts = {'monitor': 'latest', 'searchForMissingAlbums': True} if latest else {'monitor': 'none', 'searchForMissingAlbums': False}
        if albums:
            opts['albumsToMonitor'] = list(albums)
        a.update(qualityProfileId=self.profile, metadataProfileId=self.metadata()[0], rootFolderPath=path, monitored=True,
                 monitorNewItems='none', addOptions=opts)
        return a

    def search(self, album_id):
        s, _ = self.call('POST', '/api/v1/command', {'name': 'AlbumSearch', 'albumIds': [album_id]})
        return 200 <= s < 300

    def do(self, a):
        """One action. Returns { ok, dry, message, lidarr_id? }."""
        kind, mbid, dry = a['kind'], a['mbid'], a['dry']
        latest = kind == 'artist_latest'
        if latest:
            kind = 'artist'
        found = self.lookup(kind, mbid)
        if not found:
            return {'ok': False, 'dry': dry, 'message': 'Lidarr did not find that %s by its MusicBrainz id' % kind}
        if kind == 'artist':
            name = _text(found.get('artistName')) or 'the artist'
            if _int(found.get('id')):
                return {'ok': True, 'dry': dry, 'message': name + ' is already in Lidarr', 'lidarr_id': found['id']}
        else:
            art = found.get('artist') if isinstance(found.get('artist'), dict) else {}
            name = (_text(found.get('title')) or 'the album') + (' by ' + _text(art.get('artistName')) if _text(art.get('artistName')) else '')
            old = self.have_album(mbid)
            if old:
                if dry:
                    return {'ok': True, 'dry': True, 'message': 'dry run: %s is already in Lidarr; it would be watched and searched for' % name, 'lidarr_id': old}
                s, _ = self.call('PUT', '/api/v1/album/monitor', {'albumIds': [old], 'monitored': True})
                if not 200 <= s < 300:
                    return {'ok': False, 'dry': False, 'message': 'Lidarr would not watch %s: HTTP %d' % (name, s)}
                ok = self.search(old)
                return {'ok': True, 'dry': False, 'lidarr_id': old,
                        'message': name + ' was already in Lidarr; now watched' + (' and searched for' if ok else '; the search did not start')}
        path, root_name = self.root()
        if not path:
            return {'ok': False, 'dry': dry, 'message': 'Lidarr has no root folder to add to' + (' named in lidarr_root' if self.root_opt else '')}
        if dry:
            mid, mname, by_name = self.metadata()
            return {'ok': True, 'dry': True, 'message': 'dry run: would add %s (%s, %s, root folder %s)%s' % (
                name, self.profile_name(), mname if by_name else mname + ', none has the set name', root_name,
                ', then search for it' if kind == 'album' else ', with its newest album, then search for it' if latest else ', with no album wanted yet')}
        if kind == 'artist':
            body = self.artist_fields(found, path, latest=latest)
            status, data = self.call('POST', '/api/v1/artist', body)
        else:
            body = dict(found, monitored=True, addOptions={'searchForNewAlbum': False},
                        artist=self.artist_fields(found.get('artist'), path, albums=[mbid]))
            status, data = self.call('POST', '/api/v1/album', body)
        ans = _json(status, data)
        if not (isinstance(ans, dict) and _int(ans.get('id'))):
            if status == 400 and b'already' in (data or b'').lower():
                return {'ok': True, 'dry': False, 'message': name + ' is already in Lidarr'}
            return {'ok': False, 'dry': False, 'message': 'Lidarr refused the add of %s: HTTP %d' % (name, status)}
        if kind == 'artist':
            return {'ok': True, 'dry': False, 'lidarr_id': ans['id'], 'message': 'added ' + name + ('; its newest album is wanted and searched for' if latest else '')}
        ok = self.search(ans['id'])
        return {'ok': True, 'dry': False, 'lidarr_id': ans['id'], 'message': 'added ' + name + ('; searching' if ok else '; the search did not start')}


def actions(cfg, site, http):
    """One look at the site's asks. Returns (lines, added): the Log's lines and whether anything was written to Lidarr."""
    lid = Lidarr(cfg, http)
    hdr = {'User-Agent': UA, 'Accept': 'application/json'}
    try:
        ans = _json(*http('GET', site + '/music/lidarr/actions', hdr, None, timeout=TIMEOUT))
    except (OSError, ValueError):
        return [], False   # the site not reached: quiet, like the books job; the report's own line says when the site is down
    if ans is None:
        return [], False
    got = check_answer(ans)
    if got is None:
        return ['lidarr: refused the asks answer: not the shape the add-on takes'], False
    todo, refused = got
    lines = ['lidarr: refused %d ask%s off its shape' % (refused, '' if refused == 1 else 's')] if refused else []
    results, added = [], False
    for a in todo:
        try:
            r = lid.do(a)
        except (OSError, ValueError) as e:
            r = {'ok': False, 'dry': a['dry'], 'message': 'Lidarr not reached: %s' % type(e).__name__}
        added = added or (r['ok'] and not r['dry'] and 'lidarr_id' in r)
        results.append(dict({'id': a['id']}, **{k: v for k, v in r.items() if k in ('ok', 'dry', 'message', 'lidarr_id')}))
    if results:
        body = json.dumps({'v': 1, 'results': results}, separators=(',', ':')).encode('utf-8')
        try:
            status, _ = http('POST', site + '/music/lidarr/done', dict(hdr, **{'Content-Type': 'application/json'}), body, timeout=TIMEOUT)
        except (OSError, ValueError):
            status = 0
        lines.append('lidarr: %d asks answered, %d ok, %d dry runs, site answered %d' % (
            len(results), sum(1 for r in results if r['ok']), sum(1 for r in results if r['dry']), status))
    return lines, added
