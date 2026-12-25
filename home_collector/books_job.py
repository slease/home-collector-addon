#!/usr/bin/env python3
"""The Home collector's books job (1.0.41, roadmap R-0568 step 0.2, 11/17/26 "Entertainment a Books section"; the spec
from Home Assistant's own test of Bookshelf, 11/17/26). collector.py's JOBS entry 'books' calls run() every 5 minutes.

Bookshelf is a Readarr fork on the media miner, on the Readarr v1 API. This job, on the Home Assistant box, talks to Bookshelf on
the house network and to theleases.org only (src/bookshelf.js):
  every hour      POST <site>/books/report  { v: 1, books?, authors?, queue?, wanted?, calendar?, history? }
                  read only, from GET /api/v1/book, /author, /queue, /wanted/missing, /calendar and /history. A part Bookshelf
                  did not answer is left out (the site keeps what it had for it); a failed book read sends nothing at all.
                  The whole book list waits BOOK_LIST_TIMEOUT (1.0.53); the report is slimmed to REPORT_BUDGET first (fit_report).
  every 5 minutes GET  <site>/books/actions, do each add, POST <site>/books/done with the results
The only write is an add, and only for the owner (the site hands one out only for a book the owner's own search found):
  add {foreign_id, term}  Bookshelf's lookup finds the book again by its id (the same foreignBookId, or nothing is added), then
                          POST /api/v1/book, monitored, with the quality profile, metadata profile and root folder from the
                          options (bookshelf_profile, bookshelf_metadata_profile, bookshelf_root), then POST /api/v1/command
                          BookSearch for it. A book Bookshelf already has is answered "already in Bookshelf". Nothing ever deletes.
Search (lookup(), called by house_link.py when the site asks over the house link): GET /api/v1/book/lookup?term=... with a short
timeout (LOOKUP_TIMEOUT), at most LOOKUP_MAX books. A slow, failed or empty answer is not_answering, which the site words plainly.

Send to Kobo (1.0.48, R-0568 step 2.3, the owner picked option A 11/28/26): the add-on maps Home Assistant's media folder READ ONLY
(config.yaml map: media:ro), and the NAS books share is mounted there by Home Assistant (Network Storage, Media, named books).
  kobo {book_id}  the owner's ask from the Library. Bookshelf's GET /api/v1/bookfile?bookId=<id> gives the file's path as Bookshelf
                  sees it; a path under bookshelf_root is read at the same place under kobo_books_dir instead, and refused unless,
                  after resolving every link, it is a plain file inside that folder, an EPUB, KEPUB or PDF, and at most
                  KOBO_MAX_BYTES. The bytes go to POST <site>/books/kobo/<action id> (the site files them in the Kobo's Dropbox
                  folder and answers the ask itself); a refusal goes back on /books/done with a fixed sentence. Nothing is written,
                  listed or deleted in the share, and no path, folder name or file name leaves this machine.
  The hourly report says only whether kobo_books_dir is there and readable ({kobo: {share: true|false}}), so the site can tell
  the owner the folder is not set up.

What leaves this machine: names, titles, series, years, page counts, ratings, genres, https cover addresses, whether a file is
there and its size, the queue's percent done and status word, and the history's event kind and time. Never a file path, a
release name, a download client, an indexer name, the Bookshelf key or its address: none of those are read into a row.

Python 3 standard library only. The Readarr v1 shapes (book: id, title, foreignBookId, authorId, author.authorName, seriesTitle,
releaseDate, pageCount, ratings.value, genres, images[].coverType/remoteUrl, monitored, statistics.bookFileCount/sizeOnDisk,
added; author: id, authorName, sortName, foreignAuthorId, status, monitored, statistics.bookCount/bookFileCount; queue and history
as paged { records }; lookup terms "readarr:<foreignBookId>"; the add's author block with qualityProfileId, metadataProfileId,
rootFolderPath and addOptions; the BookSearch command) are from memory of Readarr's API, NOT checked against a live Bookshelf.
Every field is read as optional.

Entry point: run(cfg, now, http=None) -> the new state dict (collector.py saves it to /data/jobs/books.json).
"""
import json
import os
import re
import socket
import stat
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

REPORT_EVERY_S = 60 * 60
ACTIONS_EVERY_S = 5 * 60 - 10
TIMEOUT = 30
# 1.0.53 (bug b-93f966b6, 11/28/26): Bookshelf's whole book list took 30.5 s for 4,160 books (5.8 MB), past TIMEOUT, so no report
# went out. The book list alone waits BOOK_LIST_TIMEOUT. Readarr v1's /api/v1/book has no paging this job can count on, so it is
# still read whole, once an hour.
BOOK_LIST_TIMEOUT = 120
# The site refuses a report over 4 MB (src/bookshelf.js LIMITS.body). The report is slimmed to REPORT_BUDGET before it is sent:
# genres first, then covers on books with no file, then every cover, and only then the oldest-added books (fit_report).
REPORT_BUDGET = 3500 * 1024
LOOKUP_TIMEOUT = 10      # seconds: Home Assistant's test of Bookshelf's search came back empty after 30 s (11/17/26)
LOOKUP_MAX = 20
MAX_BOOKS = 10000
MAX_AUTHORS = 4000
MAX_LIST = 300
CALENDAR_DAYS = 90
HISTORY_DAYS = 30
UA = 'lease-home-collector/books-1'
QUEUE_STATES = ('downloading', 'queued', 'paused', 'importing', 'completed', 'warning', 'failed', 'delay')
HISTORY_KINDS = {'grabbed': 'grabbed', 'bookfileimported': 'imported', 'downloadimported': 'imported', 'trackfileimported': 'imported',
                 'downloadfailed': 'failed', 'bookimportincomplete': 'failed', 'bookfiledeleted': 'deleted',
                 'bookfilerenamed': 'renamed', 'bookfileretagged': 'retagged', 'downloadignored': 'ignored'}
TEXT_MAX = 200
KOBO_MAX_BYTES = 50 * 1024 * 1024    # 50 MB, the owner's cap (08's spec 11/28/26); the site checks it again
KOBO_KINDS = (('.kepub.epub', 'kepub'), ('.kepub', 'kepub'), ('.epub', 'epub'), ('.pdf', 'pdf'))   # longest ending first
KOBO_PREFER = ('kepub', 'epub', 'pdf')
KOBO_NO_SHARE = 'the books folder is not set up in Home Assistant'
PRIVATE_TLDS = ('local', 'lan', 'home', 'internal', 'arpa')   # a name only the house network knows
TAG_RE = re.compile(r'<[^<>]{0,200}>')
FOREIGN_OK = set('ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._:-')
GENRE_OK = set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 &'.,-")


def default_http(method, url, headers=None, body=None, timeout=TIMEOUT):
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read(32 * 1024 * 1024)
    except urllib.error.HTTPError as e:
        return e.code, e.read(4096)


def _json(status, data):
    if status < 200 or status >= 300:
        return None
    try:
        return json.loads((data or b'null').decode('utf-8'))
    except ValueError:
        return None


def site_base(cfg):
    s = str(cfg.get('push_url') or '').rstrip('/')
    if s.endswith('/push'):
        s = s[:-5]
    return s if s.startswith('https://') and '/collector/' in s else ''


def _int(v, lo=1, hi=10 ** 12):
    return v if isinstance(v, int) and not isinstance(v, bool) and lo <= v <= hi else None


def _opt_int(v, default):
    try:
        n = int(str(v).strip()) if str(v or '').strip() else default
    except ValueError:
        return default
    return n if n > 0 else default


def _text(v, n=TEXT_MAX):
    """Plain text: control characters and markup out, one space between words, cut. Pure."""
    if not isinstance(v, str):
        return ''
    v = TAG_RE.sub(' ', v)
    t = ''.join(' ' if (ord(c) < 32 or 127 <= ord(c) < 160 or c in '<>\u2028\u2029' or 0x202a <= ord(c) <= 0x202e or 0x2066 <= ord(c) <= 0x2069) else c for c in v)
    return ' '.join(t.split())[:n]


def _foreign(v):
    s = str(v) if isinstance(v, (str, int)) and not isinstance(v, bool) else ''
    return s if 1 <= len(s) <= 64 and all(c in FOREIGN_OK for c in s) else None


def _iso(v):
    if not isinstance(v, str) or len(v) < 10:
        return None
    try:
        d = datetime.fromisoformat(v.strip().replace('Z', '+00:00'))
    except ValueError:
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    if d.year < 1000 or d.year > 2199:
        return None
    return d.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def _day(v):
    t = _iso(v)
    return t[:10] if t else None


def _rating(r):
    v = r.get('value') if isinstance(r, dict) else None
    if not isinstance(v, (int, float)) or isinstance(v, bool) or v <= 0:
        return None
    v = v / 2.0 if v > 5 else float(v)   # a 10-point rating halved
    return round(v, 2) if v <= 5 else None


def _https(u):
    """An https address on a public name, with no user, port or key-like query, else None (never Bookshelf's own /MediaCover copy)."""
    if not isinstance(u, str) or len(u) > 400 or not u.startswith('https://'):
        return None
    p = urllib.parse.urlsplit(u)
    h = (p.hostname or '').lower()
    if p.username or p.password or p.port or not h or '.' not in h or h.replace('.', '').isdigit():
        return None
    if h.rsplit('.', 1)[-1] in PRIVATE_TLDS or any(w in p.query.lower() for w in ('key', 'token', 'auth', 'sig')):
        return None
    return u


def _cover(b):
    for im in b.get('images') or [] if isinstance(b.get('images'), list) else []:
        if isinstance(im, dict) and im.get('coverType') in ('cover', 'poster'):
            u = _https(im.get('remoteUrl'))
            if u:
                return u
    return _https(b.get('remoteCover'))


def _genres(v):
    out = []
    for g in v if isinstance(v, list) else []:
        t = _text(g, 40)
        if t and all(c in GENRE_OK for c in t) and t not in out:
            out.append(t)
        if len(out) >= 12:
            break
    return out


def _author_of(b, names):
    a = b.get('author') if isinstance(b.get('author'), dict) else {}
    return _text(a.get('authorName')) or names.get(_int(b.get('authorId'))) or _text(b.get('authorTitle')) or ''


def book_rows(items, names):
    """Bookshelf /api/v1/book to the site's rows (the sixteen fields only). A book with no id or title is left out. Pure."""
    out, seen = [], set()
    for b in items if isinstance(items, list) else []:
        if not isinstance(b, dict):
            continue
        bid, title = _int(b.get('id')), _text(b.get('title'))
        if not bid or not title or bid in seen:
            continue
        seen.add(bid)
        st = b.get('statistics') if isinstance(b.get('statistics'), dict) else {}
        rel = _day(b.get('releaseDate'))
        r = {'book_id': bid, 'title': title}
        fid = _foreign(b.get('foreignBookId'))
        if fid:
            r['foreign_id'] = fid
        if _int(b.get('authorId')):
            r['author_id'] = b['authorId']
        a = _author_of(b, names)
        if a:
            r['author'] = a
        s = _text(b.get('seriesTitle'))
        if s:
            r['series'] = s
        if rel:
            r['release'] = rel
            r['year'] = int(rel[:4])
        if _int(b.get('pageCount'), 0, 99999) is not None:
            r['pages'] = b['pageCount']
        rt = _rating(b.get('ratings'))
        if rt is not None:
            r['rating'] = rt
        c = _cover(b)
        if c:
            r['cover'] = c
        g = _genres(b.get('genres'))
        if g:
            r['genres'] = g
        r['monitored'] = b.get('monitored') is True
        r['has_file'] = (_int(st.get('bookFileCount'), 0) or 0) > 0
        if _int(st.get('sizeOnDisk'), 0, 10 ** 13) is not None:
            r['size_bytes'] = st['sizeOnDisk']
        ad = _iso(b.get('added'))
        if ad:
            r['added'] = ad
        out.append(r)
        if len(out) >= MAX_BOOKS:
            break
    return out


def author_rows(items):
    """Bookshelf /api/v1/author to the site's rows. Pure."""
    out, seen = [], set()
    for a in items if isinstance(items, list) else []:
        if not isinstance(a, dict):
            continue
        aid, name = _int(a.get('id')), _text(a.get('authorName'))
        if not aid or not name or aid in seen:
            continue
        seen.add(aid)
        st = a.get('statistics') if isinstance(a.get('statistics'), dict) else {}
        r = {'author_id': aid, 'name': name, 'monitored': a.get('monitored') is True}
        fid = _foreign(a.get('foreignAuthorId'))
        if fid:
            r['foreign_id'] = fid
        sn = _text(a.get('sortName'))
        if sn:
            r['sort_name'] = sn
        if a.get('status') in ('continuing', 'ended'):
            r['status'] = a['status']
        for k, src in (('books', 'bookCount'), ('books_have', 'bookFileCount')):
            if _int(st.get(src), 0, 99999) is not None:
                r[k] = st[src]
        im = next((_https(i.get('remoteUrl')) for i in (a.get('images') or []) if isinstance(i, dict) and i.get('coverType') in ('poster', 'headshot') and _https(i.get('remoteUrl'))), None) if isinstance(a.get('images'), list) else None
        if im:
            r['image'] = im
        out.append(r)
        if len(out) >= MAX_AUTHORS:
            break
    return out


def _records(ans):
    if isinstance(ans, dict) and isinstance(ans.get('records'), list):
        return ans['records']
    return ans if isinstance(ans, list) else None


def _title_of(r, books):
    b = r.get('book') if isinstance(r.get('book'), dict) else {}
    bid = _int(r.get('bookId')) or _int(b.get('id'))
    have = books.get(bid) or {}
    return bid, have.get('title') or _text(b.get('title')), have.get('author') or _text(((b.get('author') or {}) if isinstance(b.get('author'), dict) else {}).get('authorName'))


def queue_rows(ans, books):
    """The download queue: the book (never the release's name), its status word and percent done, the expected finish. Pure."""
    recs = _records(ans)
    if recs is None:
        return None
    out = []
    for r in recs:
        if not isinstance(r, dict):
            continue
        bid, title, author = _title_of(r, books)
        if not title:
            continue
        row = {'title': title}
        if bid:
            row['book_id'] = bid
        if author:
            row['author'] = author
        st = str(r.get('status') or '').lower()
        tds = str(r.get('trackedDownloadState') or '').lower()
        if tds in ('importpending', 'importing'):
            st = 'importing'
        elif str(r.get('trackedDownloadStatus') or '').lower() == 'warning':
            st = 'warning'
        if st in QUEUE_STATES:
            row['state'] = st
        size, left = r.get('size'), r.get('sizeleft')
        if isinstance(size, (int, float)) and not isinstance(size, bool) and size > 0 and isinstance(left, (int, float)) and not isinstance(left, bool):
            row['percent'] = max(0, min(100, int(round(100 * (size - left) / size))))
        eta = _iso(r.get('estimatedCompletionTime'))
        if eta:
            row['day'] = eta
        out.append(row)
        if len(out) >= MAX_LIST:
            break
    return out


def book_list(ans, books):
    """wanted/missing or the calendar: the book, its author and release day. Pure."""
    recs = _records(ans)
    if recs is None:
        return None
    out = []
    for b in recs:
        if not isinstance(b, dict):
            continue
        bid = _int(b.get('id'))
        have = books.get(bid) or {}
        title = have.get('title') or _text(b.get('title'))
        if not title:
            continue
        row = {'title': title}
        if bid:
            row['book_id'] = bid
        a = have.get('author') or _author_of(b, {})
        if a:
            row['author'] = a
        d = _day(b.get('releaseDate'))
        if d:
            row['day'] = d
        out.append(row)
        if len(out) >= MAX_LIST:
            break
    return out


def history_rows(ans, books, since_iso):
    """History since since_iso: the book, the event's kind (a fixed word) and time; never the release, indexer or client. Pure."""
    recs = _records(ans)
    if recs is None:
        return None
    out = []
    for r in recs:
        if not isinstance(r, dict):
            continue
        at = _iso(r.get('date'))
        if not at or at < since_iso:
            continue
        bid, title, author = _title_of(r, books)
        if not title:
            continue
        row = {'title': title, 'day': at, 'state': HISTORY_KINDS.get(str(r.get('eventType') or '').lower(), 'other')}
        if bid:
            row['book_id'] = bid
        if author:
            row['author'] = author
        out.append(row)
        if len(out) >= MAX_LIST:
            break
    return out


class Bookshelf:
    def __init__(self, cfg, http):
        self.base, self.key, self.http = str(cfg.get('bookshelf_url') or '').strip().rstrip('/'), str(cfg.get('bookshelf_key') or '').strip(), http
        self.profile = _opt_int(cfg.get('bookshelf_profile'), 1)
        self.meta = _opt_int(cfg.get('bookshelf_metadata_profile'), 1)
        self.root = str(cfg.get('bookshelf_root') or '').strip() or '/books'

    def ok(self):
        return bool(self.base and self.key)

    def call(self, method, path, body=None, timeout=TIMEOUT):
        hdr = {'X-Api-Key': self.key, 'User-Agent': UA, 'Accept': 'application/json'}
        if body is not None:
            hdr['Content-Type'] = 'application/json'
        data = None if body is None else json.dumps(body).encode('utf-8')
        return self.http(method, self.base + path, hdr, data, timeout=timeout)

    def get(self, path, timeout=TIMEOUT):
        return _json(*self.call('GET', path, timeout=timeout))

    def lookup_raw(self, term, timeout=LOOKUP_TIMEOUT):
        return self.get('/api/v1/book/lookup?' + urllib.parse.urlencode({'term': term}), timeout=timeout)

    def add(self, foreign_id, term):
        """The one write: find the book again by its id, add it with the options' profiles and root, then search for it."""
        found = None
        for t in ('readarr:' + foreign_id, term):
            if not t:
                continue
            got = self.lookup_raw(t, timeout=TIMEOUT)
            for b in got if isinstance(got, list) else []:
                if isinstance(b, dict) and _foreign(b.get('foreignBookId')) == foreign_id:
                    found = b
                    break
            if found:
                break
        if not found:
            return {'ok': False, 'message': 'Bookshelf did not find that book again'}
        if _int(found.get('id')):
            return {'ok': True, 'message': 'already in Bookshelf', 'book_id': found['id']}
        author = dict(found.get('author')) if isinstance(found.get('author'), dict) else {}
        author.update(qualityProfileId=self.profile, metadataProfileId=self.meta, rootFolderPath=self.root, monitored=True,
                      monitorNewItems='none', addOptions={'monitor': 'none', 'searchForMissingBooks': False})
        body = dict(found, author=author, monitored=True, addOptions={'addType': 'manual', 'searchForNewBook': False})
        eds = body.get('editions')
        if isinstance(eds, list) and eds and not any(isinstance(e, dict) and e.get('monitored') for e in eds):
            body['editions'] = [dict(e, monitored=(i == 0)) if isinstance(e, dict) else e for i, e in enumerate(eds)]
        status, data = self.call('POST', '/api/v1/book', body)
        ans = _json(status, data)
        if not (isinstance(ans, dict) and _int(ans.get('id'))):
            if status == 400 and b'already' in (data or b'').lower():
                return {'ok': True, 'message': 'already in Bookshelf'}
            return {'ok': False, 'message': 'Bookshelf refused the add: HTTP %d' % status}
        bid = ans['id']
        s2, _ = self.call('POST', '/api/v1/command', {'name': 'BookSearch', 'bookIds': [bid]})
        if 200 <= s2 < 300:
            return {'ok': True, 'book_id': bid}
        return {'ok': True, 'book_id': bid, 'message': 'added; the search did not start (HTTP %d)' % s2}


def kobo_send(bs, cfg, a, site, http):
    """One Send to Kobo: the file found through Bookshelf, read from the share, posted to the site. Returns a result for
    /books/done when the add-on refused it or the site was not reached, else None (the site answered the ask itself)."""
    base = kobo_dir(cfg)
    if not base or not kobo_share(cfg):
        return {'id': a['id'], 'ok': False, 'message': KOBO_NO_SHARE}
    try:
        files = bs.get('/api/v1/bookfile?' + urllib.parse.urlencode({'bookId': a['book_id']}))
    except (OSError, ValueError):
        files = None
    if not isinstance(files, list):
        return {'id': a['id'], 'ok': False, 'message': 'Bookshelf did not answer for the file'}
    path = kobo_pick(files, a['book_id'])
    if not path:
        return {'id': a['id'], 'ok': False, 'message': 'Bookshelf has no EPUB, KEPUB or PDF for this book'}
    kind, data = kobo_read(path, bs.root, base)
    if not kind:
        return {'id': a['id'], 'ok': False, 'message': data}
    hdr = {'Content-Type': 'application/octet-stream', 'User-Agent': UA, 'Accept': 'application/json', 'X-Book-Format': kind}
    try:
        status, _ = http('POST', site + '/books/kobo/' + a['id'], hdr, data, timeout=120)
    except (OSError, ValueError) as e:
        return {'id': a['id'], 'ok': False, 'message': 'the site was not reached (%s)' % type(e).__name__}
    if 200 <= status < 300:
        return None
    return {'id': a['id'], 'ok': False, 'message': 'the site did not take the file (HTTP %d)' % status}


# Why a book has no copy on the site (1.0.100, R-0568): one fixed word a book, and nothing else. A file's ending is looked up in this list
# and never sent as it is written, so no path, file name or title can leave in it.
WHY_ENDINGS = ('mobi', 'azw', 'azw3', 'fb2', 'lit', 'rtf', 'doc', 'docx')
WHY_READ = {'the file is outside the books folder': 'outside', 'the file could not be read': 'unread', 'the file is empty': 'empty', 'not an EPUB, KEPUB or PDF': 'other'}


def why_word(files, book_id):
    """The one word for a book Bookshelf has no EPUB, KEPUB or PDF of: its file's ending from WHY_ENDINGS, 'other', or 'nofile'. Pure."""
    words = []
    for f in files if isinstance(files, list) else []:
        if not isinstance(f, dict) or not isinstance(f.get('path'), str) or (_int(f.get('bookId')) is not None and f.get('bookId') != book_id):
            continue
        _, dot, end = f['path'].rsplit('/', 1)[-1].lower().rpartition('.')
        words.append(end if dot and end in WHY_ENDINGS else 'other')
    known = [w for w in WHY_ENDINGS if w in words]
    return known[0] if known else 'other' if words else 'nofile'


COPIES_PER_PASS = 5   # the site's copy (1.0.59, R-0568 4.6): at most this many files a 5-minute pass, so the first 149 take about 2.5 hours


def copy_pass(bs, cfg, site, http):
    """Upload the files the site has no copy of yet: the site names the books (GET /books/copies), each is found through Bookshelf
    and read read only from the books share exactly as Send to Kobo reads it, then posted to /books/copy/<id>. Returns log lines
    (counts and reasons only: never a path, a file name or a title). A book whose file can't go is told to the site as one fixed
    word (POST /books/copies); one that may go next time (Bookshelf or the site not answering) is not."""
    base = kobo_dir(cfg)
    if not base or not kobo_share(cfg):
        return []
    try:
        ans = _json(*http('GET', site + '/books/copies', {'User-Agent': UA, 'Accept': 'application/json'}, None)) or {}
    except (OSError, ValueError):
        return ['books: site copies: the site was not reached']
    ids = [i for i in (ans.get('books') or [] if isinstance(ans, dict) else []) if _int(i) is not None][:COPIES_PER_PASS]
    if not ids:
        return []
    kept, refused, whys = 0, [], []
    for bid in ids:
        try:
            files = bs.get('/api/v1/bookfile?' + urllib.parse.urlencode({'bookId': bid}))
        except (OSError, ValueError):
            files = None
        path = kobo_pick(files, bid) if isinstance(files, list) else None
        if not path:
            refused.append('no EPUB, KEPUB or PDF')
            if isinstance(files, list):
                whys.append((bid, why_word(files, bid)))
            continue
        kind, data = kobo_read(path, bs.root, base)
        if not kind:
            refused.append(data)
            whys.append((bid, WHY_READ.get(data) or ('big' if data.startswith('the file is over') else 'unread')))
            continue
        hdr = {'Content-Type': 'application/octet-stream', 'User-Agent': UA, 'Accept': 'application/json', 'X-Book-Format': kind}
        try:
            status, _ = http('POST', site + '/books/copy/%d' % bid, hdr, data, timeout=120)
        except (OSError, ValueError) as e:
            refused.append('the site was not reached (%s)' % type(e).__name__)
            continue
        if 200 <= status < 300:
            kept += 1
        else:
            refused.append('the site answered HTTP %d' % status)
            if status in (400, 413):
                whys.append((bid, 'bad' if status == 400 else 'big'))
    if whys:
        try:
            http('POST', site + '/books/copies', {'Content-Type': 'application/json', 'User-Agent': UA, 'Accept': 'application/json'},
                 json.dumps({'v': 1, 'why': [{'book_id': b, 'word': w} for b, w in whys]}, separators=(',', ':')).encode('utf-8'))
        except (OSError, ValueError):
            pass   # said again the next time the site asks for the book
    line = 'books: site copies: %d of %d uploaded' % (kept, len(ids))
    if refused:
        line += '; not sent: ' + ', '.join(sorted(set(refused)))
    return [line]


def lookup_rows(items):
    """Bookshelf's lookup to the house link's rows (src/house-link.js checkBooks): at most LOOKUP_MAX. Pure."""
    out, seen = [], set()
    for b in items if isinstance(items, list) else []:
        if not isinstance(b, dict):
            continue
        fid, title = _foreign(b.get('foreignBookId')), _text(b.get('title'), 120)
        if not fid or not title or fid in seen:
            continue
        seen.add(fid)
        r = {'foreign_id': fid, 'title': title}
        a = _author_of(b, {})
        if a:
            r['author'] = a[:120]
        d = _day(b.get('releaseDate'))
        if d:
            r['year'] = int(d[:4])
        s = _text(b.get('seriesTitle'), 120)
        if s:
            r['series'] = s
        if _int(b.get('pageCount'), 0, 99999) is not None:
            r['pages'] = b['pageCount']
        rt = _rating(b.get('ratings'))
        if rt is not None:
            r['rating'] = rt
        c = _cover(b)
        if c:
            r['cover'] = c
        if _int(b.get('id')):
            r['in_library'] = True
        out.append(r)
        if len(out) >= LOOKUP_MAX:
            break
    return out


def lookup(cfg, term, http=None):
    """Bookshelf's search for the house link: ('ok', rows) or ('no_bookshelf' | 'not_answering', None). Never raises."""
    bs = Bookshelf(cfg, http or default_http)
    if not bs.ok():
        return 'no_bookshelf', None
    try:
        rows = lookup_rows(bs.lookup_raw(term))
    except Exception:   # a timeout, a refused connection: the same plain answer
        return 'not_answering', None
    return ('ok', rows) if rows else ('not_answering', None)


def check_action(a):
    if not isinstance(a, dict) or a.get('kind') not in ('add', 'kobo') or not isinstance(a.get('id'), str):
        return None
    if not a['id'].startswith('ba-') or not a['id'][3:].isdigit() or len(a['id']) > 23:
        return None
    if a['kind'] == 'kobo':
        bid = _int(a.get('book_id'))
        return {'id': a['id'], 'kind': 'kobo', 'book_id': bid} if bid else None
    fid = _foreign(a.get('foreign_id'))
    if not fid:
        return None
    term = _text(a.get('term'), 100)
    return {'id': a['id'], 'kind': 'add', 'foreign_id': fid, 'term': term}


def kobo_dir(cfg):
    """The books share inside the add-on, or '' when the option is blank or not an absolute folder name. Pure."""
    d = str(cfg.get('kobo_books_dir') or '').strip()
    if not d.startswith('/') or '\x00' in d or len(d) > 200:
        return ''
    return d.rstrip('/') or ''


def kobo_share(cfg):
    """True when kobo_books_dir is a folder this add-on can read. Never lists it."""
    d = kobo_dir(cfg)
    try:
        return bool(d) and os.path.isdir(d) and os.access(d, os.R_OK | os.X_OK)
    except (OSError, ValueError):
        return False


def kobo_kind(name):
    """'kepub', 'epub' or 'pdf' by the file's ending, else None. Pure."""
    low = str(name or '').lower()
    for end, kind in KOBO_KINDS:
        if low.endswith(end) and len(low) > len(end):
            return kind
    return None


def kobo_local(path, root, base):
    """Bookshelf's path for a file (under its root) to the same place under the books share, or None. Pure: no file is touched."""
    if not isinstance(path, str) or not path or '\x00' in path or len(path) > 1000:
        return None
    root = (root or '').rstrip('/')
    if not root.startswith('/') or not path.startswith(root + '/'):
        return None
    rel = path[len(root) + 1:]
    parts = rel.split('/')
    if not rel or any(x in ('', '.', '..') for x in parts):
        return None
    return os.path.join(base, *parts)


def kobo_read(path, root, base, cap=KOBO_MAX_BYTES):
    """One book file read from the share: (kind, bytes) or (None, the reason). Refused unless, after every link is resolved, it is
    a plain file inside base, with an EPUB, KEPUB or PDF ending, of at most cap bytes. Read only; never logs the path."""
    local = kobo_local(path, root, base)
    if not local:
        return None, 'the file is outside the books folder'
    try:
        real, top = os.path.realpath(local), os.path.realpath(base)
    except (OSError, ValueError):
        return None, 'the file could not be read'
    if not real.startswith(top.rstrip(os.sep) + os.sep):
        return None, 'the file is outside the books folder'
    kind = kobo_kind(real)
    if not kind:
        return None, 'not an EPUB, KEPUB or PDF'
    try:
        fd = os.open(real, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
    except OSError:
        return None, 'the file could not be read'
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            return None, 'the file could not be read'
        if st.st_size > cap:
            return None, 'the file is over %d MB' % (cap // (1024 * 1024))
        chunks, n = [], 0
        while True:
            b = os.read(fd, 1024 * 1024)
            if not b:
                break
            n += len(b)
            if n > cap:
                return None, 'the file is over %d MB' % (cap // (1024 * 1024))
            chunks.append(b)
    finally:
        os.close(fd)
    data = b''.join(chunks)
    if not data:
        return None, 'the file is empty'
    return kind, data


def kobo_pick(files, book_id):
    """Bookshelf's bookfile list to one path: this book's own file, KEPUB before EPUB before PDF. Pure."""
    best = None
    for f in files if isinstance(files, list) else []:
        if not isinstance(f, dict) or not isinstance(f.get('path'), str):
            continue
        if _int(f.get('bookId')) is not None and f.get('bookId') != book_id:
            continue
        k = kobo_kind(f['path'])
        if k and (best is None or KOBO_PREFER.index(k) < KOBO_PREFER.index(best[0])):
            best = (k, f['path'])
    return best[1] if best else None


def _due(state, key, every, now):
    return now - float(state.get(key) or 0) >= every


def run(cfg, now, http=None):
    """One pass from the add-on's loop. Returns the new state; its 'log' holds this pass's lines (no secret in any of them)."""
    state = dict(cfg.get('state')) if isinstance(cfg.get('state'), dict) else {}
    state['log'] = _pass(cfg, now, http or default_http, state)
    for line in state['log']:
        print('[home-collector] ' + line, flush=True)
    return state


def _pass(cfg, now, http, state):
    site, bs = site_base(cfg), Bookshelf(cfg, http)
    if not site:
        return ['books: no site link in the options']
    if not bs.ok():
        return ['books: Bookshelf not set in the options']
    site_hdr = {'Content-Type': 'application/json', 'User-Agent': UA, 'Accept': 'application/json'}
    post = lambda path, body: http('POST', site + path, site_hdr, json.dumps(body, separators=(',', ':')).encode('utf-8'))
    lines, added = [], False
    if _due(state, 'books_actions_at', ACTIONS_EVERY_S, now):
        state['books_actions_at'] = now
        ans = _json(*http('GET', site + '/books/actions', {'User-Agent': UA, 'Accept': 'application/json'}, None)) or {}
        results = []
        for raw in ans.get('actions') or [] if isinstance(ans, dict) else []:
            a = check_action(raw)
            if not a:
                lines.append('books: refused an action that is not an add or a Send to Kobo')
                continue
            if a['kind'] == 'kobo':
                r = kobo_send(bs, cfg, a, site, http)
                lines.append('books: Send to Kobo ' + ('handed to the site' if r is None else 'refused: ' + r['message']))
                if r is not None:
                    results.append(r)
                continue
            try:
                r = bs.add(a['foreign_id'], a['term'])
            except (OSError, ValueError) as e:
                r = {'ok': False, 'message': 'Bookshelf not reached: %s' % type(e).__name__}
            added = added or (r.get('ok') and 'book_id' in r)
            results.append(dict({'id': a['id']}, **{k: v for k, v in r.items() if k in ('ok', 'message', 'book_id')}))
        if results:
            status, _ = post('/books/done', {'v': 1, 'results': results})
            lines.append('books: %d actions answered, %d ok, site answered %d' % (len(results), sum(1 for r in results if r['ok']), status))
        lines += copy_pass(bs, cfg, site, http)
    if added or _due(state, 'books_report_at', REPORT_EVERY_S, now):
        state['books_report_at'] = now   # stamped before the work, so a failing run also waits
        lines += report_pass(bs, now, post, cfg)
    return lines


_clock = time.monotonic   # the tests replace it


def timed_out(e):
    """Whether a failed call was the wait running out (a socket timeout, alone or inside urllib's URLError). Pure."""
    if isinstance(e, (socket.timeout, TimeoutError)):
        return True
    return isinstance(e, urllib.error.URLError) and isinstance(getattr(e, 'reason', None), (socket.timeout, TimeoutError))


def read_book_list(bs):
    """Bookshelf's whole book list with its own long wait: (books or None, the Log's reason when None). Never raises."""
    t0 = _clock()
    try:
        status, data = bs.call('GET', '/api/v1/book', timeout=BOOK_LIST_TIMEOUT)
    except (OSError, ValueError) as e:
        took = _clock() - t0
        if timed_out(e):
            return None, 'timed out after %.1f s (the wait is %d s)' % (took, BOOK_LIST_TIMEOUT)
        return None, 'the call failed after %.1f s (%s)' % (took, type(e).__name__)
    took = _clock() - t0
    books = _json(status, data)
    if isinstance(books, list):
        return books, None
    if not 200 <= status < 300:
        return None, 'answered %d after %.1f s' % (status, took)
    return None, 'answered something that is not a book list after %.1f s' % took


def _size(body):
    return len(json.dumps(body, separators=(',', ':')).encode('utf-8'))


def fit_report(body, budget=REPORT_BUDGET):
    """The report slimmed to fit the budget, in place, and what was left out as short phrases (empty when it already fit).
    Order: every book's genres; covers on books with no file; every cover; then the oldest-added books (the newest stay). Each
    part the site gets replaces its copy whole, so leaving fields out comes before leaving books out. Pure."""
    said = []
    if _size(body) <= budget:
        return said
    books = body.get('books') or []
    steps = (('genres', lambda b: True, 'genres'), ('cover', lambda b: not b.get('has_file'), 'covers of books with no file'), ('cover', lambda b: True, 'every cover'))
    for field, which, words in steps:
        n = 0
        for b in books:
            if field in b and which(b):
                del b[field]
                n += 1
        if n:
            said.append(words)
        if _size(body) <= budget:
            return said
    keep = sorted(books, key=lambda b: (b.get('added') or '', b['book_id']), reverse=True)
    total = len(keep)
    lo, hi = 0, total   # the most books that fit, newest added first
    while lo < hi:
        mid = (lo + hi + 1) // 2
        body['books'] = keep[:mid]
        if _size(body) <= budget:
            lo = mid
        else:
            hi = mid - 1
    body['books'] = keep[:lo]
    said.append('%d oldest-added books' % (total - lo))
    return said


def report_pass(bs, now, post, cfg=None):
    raw_books, why = read_book_list(bs)
    if not isinstance(raw_books, list):
        if cfg is not None:
            cfg['failed'] = True
        return ['books: Bookshelf did not answer the book list: %s; nothing sent' % why]
    body, missed = {'v': 1}, []
    if cfg is not None and kobo_dir(cfg):
        body['kobo'] = {'share': kobo_share(cfg)}   # 1.0.48: whether the books share is there for Send to Kobo; never its name

    def safe(path):
        try:
            return bs.get(path)
        except (OSError, ValueError):
            return None
    raw_authors = safe('/api/v1/author')
    names = {}
    if isinstance(raw_authors, list):
        body['authors'] = author_rows(raw_authors)
        names = {a['author_id']: a['name'] for a in body['authors']}
    else:
        missed.append('authors')
    body['books'] = book_rows(raw_books, names)
    books = {b['book_id']: b for b in body['books']}
    stamp = lambda t: datetime.fromtimestamp(t, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    parts = (
        ('queue', lambda: queue_rows(safe('/api/v1/queue?' + urllib.parse.urlencode({'page': 1, 'pageSize': MAX_LIST, 'includeBook': 'true'})), books)),
        ('wanted', lambda: book_list(safe('/api/v1/wanted/missing?' + urllib.parse.urlencode({'page': 1, 'pageSize': MAX_LIST, 'sortKey': 'releaseDate', 'sortDirection': 'descending', 'includeAuthor': 'true'})), books)),
        ('calendar', lambda: book_list(safe('/api/v1/calendar?' + urllib.parse.urlencode({'start': stamp(now), 'end': stamp(now + CALENDAR_DAYS * 86400), 'unmonitored': 'false', 'includeAuthor': 'true'})), books)),
        ('history', lambda: history_rows(safe('/api/v1/history?' + urllib.parse.urlencode({'page': 1, 'pageSize': MAX_LIST, 'sortKey': 'date', 'sortDirection': 'descending', 'includeBook': 'true'})), books, stamp(now - HISTORY_DAYS * 86400))),
    )
    for name, read in parts:
        rows = read()
        if rows is None:
            missed.append(name)
        else:
            body[name] = rows
    slim = fit_report(body)
    status, data = post('/books/report', body)
    if not 200 <= status < 300 and cfg is not None:
        cfg['failed'] = True
    if cfg is not None:
        cfg['outcome'] = '%d books, %d authors' % (len(body['books']), len(body.get('authors') or []))
    return ['books: report sent, %d books, %d authors%s%s, site answered %d' % (
        len(body['books']), len(body.get('authors') or []), (', not read: ' + ', '.join(missed)) if missed else '',
        ('; to fit the site\'s 4 MB, left out: ' + ', '.join(slim)) if slim else '', status)]
