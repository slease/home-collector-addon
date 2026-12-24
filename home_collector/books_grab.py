#!/usr/bin/env python3
"""The Home collector's book downloads job (1.0.97, roadmap R-0568 step 5.10). collector.py's JOBS entry 'grabs' calls run() once a minute.

The site picks a book and one copy, and holds that copy's download file. This job carries it: it hands the file to SABnzbd on the
house network, says how it is going, and sends the finished book back. It judges nothing: the site checks the book.
  GET  <site>/books/grabs/jobs                the tries waiting or on their way, and the ones to let go of
  GET  <site>/books/grabs/<id>/<try>/nzb      one try's download file (NZB_MAX at most, and really one)
  POST <site>/books/grabs/status              {v: 1, ready: {sab, folder, why?}, jobs: [{id, try_no, state, percent?, word?}]}
  POST <site>/books/grabs/<id>/<try>/file     the finished EPUB's bytes
Every 5 minutes, and every minute while a try is open. A site that does not know these addresses yet (404) is asked again in an hour.

Options, all five or the job does nothing and says "not set up": sab_url, sab_key (SABnzbd's full key: its add-only key cannot read the
queue), sab_books_category, sab_books_root (the category's folder as SABnzbd names it) and books_drop_dir (the same folder in here,
under the media folder, read only).

SABnzbd's key goes to sab_url alone: a house address (a private one, checked before each call), no redirect followed, no proxy, and the
key in the request's body, never in an address, so no address that anything logs can carry it. Every failure becomes a fixed sentence
or the error's type before it is printed; as a second guard, anything printed has the key, sab_url and the site's link cut out of it.

A job is ours only when its name ends in the tag [<Add id>-<try>] AND it is in our category. Its name is the author and title in plain
letters and digits before the tag, so the folder SABnzbd makes, which is the book's home, reads as the book. Before a file is handed
over, SABnzbd's queue and history are read for its tag, so an answer lost on the way never downloads a book twice.

What is removed from SABnzbd, one job at a time by its own id and never "all":
  a failed or locked job of ours, or one SABnzbd paused as a duplicate, once the site has taken the word, with its partial files
  an unfinished job of ours in the queue, when the site names that try as one to let go of
Never a finished job, never one being unpacked, and never anything that is not ours. Nothing is written or deleted in the folder itself.

The finished book: SABnzbd's history names its folder, which must sit inside sab_books_root (never the root itself). It is opened
under books_drop_dir one step at a time without following a link, so a link is refused at every step, one swapped in after the look
included. It must hold exactly one EPUB, a plain file of FILE_MAX at most, counted while it is read.

What leaves this machine: a try's id and number, a state word, a percent, one of five failure words (missing, locked, unpack, duplicate,
other), two yes-or-no answers, one word on why SABnzbd is not ready, and the book's bytes. Never a path, a post's name, a key or an address.

SABnzbd's API as its 5.2 page and its source describe it (read 12/23/26), not checked against a live one: addfile, queue, history, and
delete by id with del_files, which removes a failed job's files and never a finished one's. Every field is read as optional.

Python 3 standard library only. run(cfg, now, http=None) -> the new state (collector.py saves it to /data/jobs/grabs.json).
"""
import ipaddress
import json
import os
import re
import socket
import stat
import unicodedata
import urllib.error
import urllib.parse
import urllib.request

UA = 'lease-home-collector/1'
IDLE_S, OPEN_S, OLD_SITE_S = 5 * 60 - 10, 50, 60 * 60
NZB_MAX = 5 * 1024 * 1024
FILE_MAX = 50 * 1024 * 1024
ANSWER_MAX = 4 * 1024 * 1024
JOBS_MAX, ROWS_MAX = 20, 200
MISSES = 3          # looks in a row that find neither a job nor a finished folder before the try is called failed
WALK_DEPTH, WALK_MAX = 3, 500
AGAIN_S = (5 * 60, 15 * 60, 60 * 60)   # the wait before the same finished book is sent again, after each time the site did not take it
OPTIONS = ('sab_url', 'sab_key', 'sab_books_category', 'sab_books_root', 'books_drop_dir')
TAG = re.compile(r'\[(bg-\d{13}[0-9a-f]{8})-(\d{1,3})\]$')
ID = re.compile(r'^bg-\d{13}[0-9a-f]{8}$')
NZO = re.compile(r'^[A-Za-z0-9_-]{4,80}$')


class Refused(Exception):
    """A plain sentence, safe to print: it is only ever made from the fixed words in this file. why: one fixed word for the site when
    SABnzbd is what failed (address, name, key or down)."""
    def __init__(self, text, why='down'):
        super().__init__(text)
        self.why = why


# ---- the two ways out

class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_SAB = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect)
_SITE = urllib.request.build_opener(_NoRedirect)


def _send(opener, method, url, headers, body, timeout, cap):
    """(status, bytes), or (status, None) when the answer is over cap. Raises OSError or ValueError, whose text is never printed."""
    req = urllib.request.Request(url, data=body, method=method, headers=headers)
    try:
        with opener.open(req, timeout=timeout) as r:
            data = r.read(cap + 1)
            return r.status, (data if len(data) <= cap else None)
    except urllib.error.HTTPError as e:
        return e.code, e.read(2000)


def sab_http(url, headers, body, timeout=30):   # the tests replace these two
    return _send(_SAB, 'POST', url, headers, body, timeout, ANSWER_MAX)


def site_http(method, url, headers, body, timeout=30, cap=ANSWER_MAX):
    return _send(_SITE, method, url, headers, body, timeout, cap)


def resolve(host):
    return {a[4][0] for a in socket.getaddrinfo(host, None)}


def house_address(url, look=None):
    """Whether sab_url is a plain http or https address on the house network: every address it stands for is a private one."""
    try:
        u = urllib.parse.urlsplit(url)
        host = u.hostname
        if u.scheme not in ('http', 'https') or not host or u.username is not None or u.password is not None or u.query or u.fragment:
            return False
        u.port   # a port that is no number raises
    except ValueError:
        return False
    try:
        found = [ipaddress.ip_address(host)]
    except ValueError:
        try:
            found = [ipaddress.ip_address(a.split('%')[0]) for a in (look or resolve)(host)]
        except (OSError, ValueError, UnicodeError):
            return False
    return bool(found) and all(a.is_private and not (a.is_loopback or a.is_link_local or a.is_unspecified or a.is_multicast) for a in found)


# ---- options

def options(cfg):
    return {k: str(cfg.get(k) or '').strip() for k in OPTIONS}


def site_base(cfg):
    s = str(cfg.get('push_url') or '').rstrip('/')
    if s.endswith('/push'):
        s = s[:-5]
    return s if s.startswith('https://') and '/collector/' in s else ''


def scrub(text, cfg):
    """The second guard on anything printed: the key, SABnzbd's address and the site's link cut out."""
    out, o = str(text), options(cfg)
    for v in (o['sab_key'], o['sab_url'], o['sab_url'].rstrip('/'), str(cfg.get('push_url') or ''), site_base(cfg)):
        if v:
            out = out.replace(v, '***').replace(urllib.parse.quote(v, safe=''), '***')
    return out[:300]


# ---- names

def plain(v, n):
    t = unicodedata.normalize('NFKD', str(v or ''))
    t = re.sub(r"['\u2019]", '', ''.join(c for c in t if not unicodedata.combining(c)))
    return re.sub(r'[^A-Za-z0-9]+', ' ', t).strip()[:n].strip()


def job_name(job):
    """'Author - Title [bg-...-1]'. Letters and digits only before the tag, so nothing in it can read as a password or a folder."""
    return '%s - %s [%s-%d]' % (plain(job['author'], 50) or 'Unknown', plain(job['title'], 70) or 'Book', job['id'], job['try_no'])


def tag_of(name):
    m = TAG.search(str(name or '').strip())
    return (m.group(1), int(m.group(2))) if m else None


def fail_word(message):
    m = str(message or '').lower()
    if re.search(r'password|encrypt', m):
        return 'locked'
    if re.search(r'missing|incomplete|abort|not enough|repair|not on your server|cannot be completed', m):
        return 'missing'
    if re.search(r'unpack|extract|unrar|unzip|7zip', m):
        return 'unpack'
    return 'other'


# ---- SABnzbd

class Sab:
    def __init__(self, o):
        self.url, self.key, self.cat = o['sab_url'].rstrip('/') + ('' if o['sab_url'].rstrip('/').endswith('/api') else '/api'), o['sab_key'], o['sab_books_category']

    def _call(self, body, ctype, timeout=30):
        if not house_address(self.url):
            raise Refused('sab_url is not an address on the house network', 'address')
        try:
            status, data = sab_http(self.url, {'Content-Type': ctype, 'User-Agent': UA, 'Accept': 'application/json'}, body, timeout)
        except (OSError, ValueError) as e:
            raise Refused('SABnzbd did not answer (%s)' % type(e).__name__) from None
        if status in (301, 302, 303, 307, 308):
            raise Refused('SABnzbd sent the call elsewhere, which is not followed')
        if status in (401, 403):
            if b'hostname' in (data or b'').lower():   # its host whitelist: a name it was not told of
                raise Refused('SABnzbd refused the name in sab_url; add it to its host whitelist, or use the number', 'name')
            raise Refused('SABnzbd refused the key or this machine', 'key')
        if status != 200 or data is None:
            raise Refused('SABnzbd did not answer as expected (%d)' % status)
        try:
            ans = json.loads(data.decode('utf-8'))
        except ValueError:
            raise Refused('SABnzbd refused the key, or sent something else', 'key') from None
        if not isinstance(ans, dict):
            raise Refused('SABnzbd sent something else')
        if ans.get('status') is False and 'api key' in str(ans.get('error') or '').lower():
            raise Refused('SABnzbd refused the key', 'key')
        return ans

    def ask(self, **fields):
        return self._call(urllib.parse.urlencode(dict(fields, apikey=self.key, output='json')).encode('ascii'), 'application/x-www-form-urlencoded')

    def _ours(self, slots, name_key, cat_key):
        out = {}
        for s in slots if isinstance(slots, list) else []:
            if not isinstance(s, dict) or not NZO.match(str(s.get('nzo_id') or '')):
                continue
            tag = tag_of(s.get(name_key))
            if tag and str(s.get(cat_key) or '').lower() == self.cat.lower():
                out.setdefault(tag, s)
        return out

    def queue(self):
        q = self.ask(mode='queue', search='bg-', limit=ROWS_MAX).get('queue')
        if not isinstance(q, dict) or not isinstance(q.get('slots'), list):
            raise Refused('SABnzbd did not send its queue')
        return self._ours(q['slots'], 'filename', 'cat')

    def history(self):
        h = self.ask(mode='history', search='bg-', limit=ROWS_MAX).get('history')
        if not isinstance(h, dict) or not isinstance(h.get('slots'), list):
            raise Refused('SABnzbd did not send its history')
        return self._ours(h['slots'], 'name', 'category')

    def add(self, name, nzb):
        """Whether SABnzbd took the file."""
        b = '----books' + os.urandom(16).hex()
        parts = [('apikey', self.key), ('mode', 'addfile'), ('output', 'json'), ('nzbname', name), ('cat', self.cat)]
        body = b''.join(('--%s\r\nContent-Disposition: form-data; name="%s"\r\n\r\n%s\r\n' % (b, k, v)).encode('utf-8') for k, v in parts)
        body += ('--%s\r\nContent-Disposition: form-data; name="nzbfile"; filename="%s.nzb"\r\nContent-Type: application/x-nzb\r\n\r\n' % (b, name)).encode('ascii') + nzb + ('\r\n--%s--\r\n' % b).encode('ascii')
        ans = self._call(body, 'multipart/form-data; boundary=' + b, 60)
        return ans.get('status') is True and bool(ans.get('nzo_ids'))

    def drop(self, where, slot):
        """Remove one job by its id. where: queue (an unfinished one) or history (a failed one: SABnzbd keeps a finished job's files)."""
        self.ask(mode=where, name='delete', value=slot['nzo_id'], del_files=1)


def queue_state(slot):
    """One queue slot as (state, percent or word)."""
    labels = ' '.join(str(x) for x in slot.get('labels') or []).upper() if isinstance(slot.get('labels'), list) else ''
    if 'ENCRYPTED' in labels:
        return 'failed', 'locked'
    if 'DUPLICATE' in labels and str(slot.get('status') or '').lower() == 'paused':
        return 'failed', 'duplicate'   # it would wait for a person at SABnzbd for good
    try:
        pc = max(0, min(100, int(float(slot.get('percentage') or 0))))
    except (TypeError, ValueError):
        pc = 0
    return ('downloading', pc) if pc or str(slot.get('status') or '').lower() == 'downloading' else ('queued', None)


# ---- the finished book

def parts_under(storage, root):
    """SABnzbd's finished folder as steps under its books folder, or None: never the folder itself, a step up or an empty step."""
    s, r = str(storage or '').replace('\\', '/').rstrip('/'), str(root or '').replace('\\', '/').rstrip('/')
    if not r or not s.startswith(r + '/'):
        return None
    steps = s[len(r) + 1:].split('/')
    return steps if all(x and x not in ('.', '..') and '\0' not in x for x in steps) else None


def _open(name, dir_fd, folder):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | getattr(os, 'O_CLOEXEC', 0) | (os.O_DIRECTORY if folder else 0)
    return os.open(name, flags, dir_fd=dir_fd)


def read_book(storage, root, drop):
    """The one EPUB in a finished folder. Raises FileNotFoundError when the folder is not there (yet), else Refused."""
    steps = parts_under(storage, root)
    if steps is None:
        raise Refused('the finished folder is outside the books folder')
    fds, found, seen = [], [], [0]
    try:
        fds.append(os.open(os.path.realpath(drop), os.O_RDONLY | os.O_DIRECTORY | getattr(os, 'O_CLOEXEC', 0)))
        for i, step in enumerate(steps):
            last = i == len(steps) - 1
            if last and step.lower().endswith('.epub'):   # SABnzbd named the file itself
                try:
                    fds.append(_open(step, fds[-1], True))
                except NotADirectoryError:
                    found.append((fds[-1], step))
                    break
            else:
                fds.append(_open(step, fds[-1], True))
        if not found:
            _walk(fds[-1], 1, fds, found, seen)
        if len(found) != 1:
            raise Refused('the finished folder holds %s' % ('no EPUB' if not found else 'more than one EPUB'))
        fd = _open(found[0][1], found[0][0], False)
        fds.append(fd)
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise Refused('the book is not a plain file')
        out, n = [], 0
        while n <= FILE_MAX:
            piece = os.read(fd, min(1 << 20, FILE_MAX + 1 - n))
            if not piece:
                break
            out.append(piece)
            n += len(piece)
        if n > FILE_MAX:
            raise Refused('the book is over 50 MB')
        data = b''.join(out)
        if data[:4] != b'PK\x03\x04':
            raise Refused('the book is not really an EPUB')
        return data
    except FileNotFoundError:
        raise
    except OSError as e:   # a link (ELOOP), a file where a folder should be, no permission
        raise Refused('the finished folder could not be read (%s)' % type(e).__name__) from None
    finally:
        for fd in fds:
            os.close(fd)


def _walk(fd, depth, fds, found, seen):
    with os.scandir(fd) as it:
        rows = sorted((e.name, e.is_dir(follow_symlinks=False), e.is_symlink()) for e in it)
    for name, folder, link in rows:
        seen[0] += 1
        if seen[0] > WALK_MAX:
            raise Refused('the finished folder holds too many files')
        if folder and depth < WALK_DEPTH:
            fds.append(_open(name, fd, True))
            _walk(fds[-1], depth + 1, fds, found, seen)
        elif not folder and name.lower().endswith('.epub') and not name.startswith('.'):
            if link:
                raise Refused('the book is a link')
            found.append((fd, name))


def folder_ready(drop):
    try:
        with os.scandir(drop) as it:
            next(it, None)
        return os.path.isabs(drop)
    except OSError:
        return False


# ---- one pass

def check_jobs(ans):
    """The site's answer as (jobs, cancel), only what is in shape."""
    def key(x):
        return isinstance(x, dict) and ID.match(str(x.get('id') or '')) and type(x.get('try_no')) is int and 0 < x['try_no'] < 1000
    jobs = [x for x in ans.get('jobs') or [] if key(x) and x.get('state') in ('house', 'downloading')][:JOBS_MAX] if isinstance(ans.get('jobs'), list) else []
    cancel = [(x['id'], x['try_no']) for x in ans['cancel'] if key(x)][:50] if isinstance(ans.get('cancel'), list) else []
    open_now = {(j['id'], j['try_no']) for j in jobs}
    return jobs, [c for c in cancel if c not in open_now]


def run(cfg, now, http=None):
    """One pass from the add-on's loop. http is collector.py's, not used: it follows redirects and has no cap."""
    state = dict(cfg.get('state')) if isinstance(cfg.get('state'), dict) else {}
    o = options(cfg)
    blank = [k for k in OPTIONS if not o[k]]
    if blank or not site_base(cfg):
        cfg['outcome'] = 'not set up' + (' (still blank: %s)' % ', '.join(blank) if blank and len(blank) < len(OPTIONS) else '')
        return state
    if now < float(state.get('next_at') or 0) and not cfg.get('fresh'):
        cfg['outcome'] = 'waiting'
        return state
    try:
        cfg['outcome'] = scrub(_pass(cfg, o, now, state), cfg)
    except Refused as e:
        cfg['failed'], cfg['outcome'] = True, scrub(e, cfg)
    except Exception as e:   # its text could hold an address: the type alone
        cfg['failed'], cfg['outcome'] = True, 'stopped on a %s' % type(e).__name__
        state['next_at'] = now + OPEN_S
    return state


def _pass(cfg, o, now, state):
    site, hdr = site_base(cfg) + '/books/grabs/', {'User-Agent': UA, 'Accept': 'application/json'}

    def call(method, path, body=None, ctype='application/json', timeout=30, cap=ANSWER_MAX):
        try:
            return site_http(method, site + path, dict(hdr, **({'Content-Type': ctype} if body is not None else {})), body, timeout, cap)
        except (OSError, ValueError) as e:
            raise Refused('the site did not answer (%s)' % type(e).__name__) from None

    state['next_at'] = now + IDLE_S
    status, data = call('GET', 'jobs')
    if status == 404:
        state['next_at'] = now + OLD_SITE_S
        return 'the site does not take book downloads yet'
    try:
        ans = json.loads((data or b'').decode('utf-8')) if status == 200 else None
    except ValueError:
        ans = None
    if not isinstance(ans, dict) or ans.get('ok') is not True:
        raise Refused('the site did not send its list (%d)' % status)
    jobs, cancel = check_jobs(ans)
    if jobs:
        state['next_at'] = now + OPEN_S
    track = {k: v for k, v in (state.get('track') or {}).items() if isinstance(v, dict)}
    gone = {k: v for k, v in (state.get('let_go') or {}).items() if now - float(v or 0) < 8 * 86400}
    keys = {'%s-%d' % (j['id'], j['try_no']) for j in jobs}
    track = {k: v for k, v in track.items() if k in keys}
    gone = {k: v for k, v in gone.items() if k not in keys}   # wanted again: a later stop must cancel it again
    state.update(track=track, let_go=gone)

    def tell(ready, rows):
        body = json.dumps({'v': 1, 'ready': ready, 'jobs': rows}, separators=(',', ':')).encode('utf-8')
        s, _ = call('POST', 'status', body, timeout=120)   # a failed copy makes the site fetch the next one before it answers
        if s != 200:
            raise Refused('the site did not take the report (%d)' % s)

    sab, ready = Sab(o), {'sab': False, 'folder': folder_ready(o['books_drop_dir'])}
    try:
        queue, history = sab.queue(), sab.history()
        ready['sab'] = True
    except Refused as e:
        tell(dict(ready, why=e.why), [])
        raise
    dropped, trouble = 0, []   # one book's trouble never keeps the others, or the report, from going
    for c in cancel:
        k = '%s-%d' % c
        if k in gone:
            continue
        if c in queue:
            try:
                sab.drop('queue', queue[c])   # looked for again next time, and forgotten only once it is not there
                dropped += 1
            except Refused as e:
                trouble.append(str(e))
        else:
            gone[k] = now

    rows, failed, books, said, no_adds = [], [], [], [], 0
    for j in jobs:
        t = (j['id'], j['try_no'])
        k = '%s-%d' % t
        row, seen = {'id': t[0], 'try_no': t[1]}, track.setdefault(k, {})

        def fail(word, slot=None, where=None, row=row):   # bound now: it is also called after the loop has moved on
            rows.append(dict(row, state='failed', word=word))
            if slot:
                failed.append((where, slot))

        if t in queue:
            seen.update(sent=True, misses=0)
            st, x = queue_state(queue[t])
            if st == 'failed':
                fail(x, queue[t], 'queue')
            else:
                rows.append(dict(row, state=st, **({'percent': x} if st == 'downloading' else {})))
        elif t in history:
            slot, st = history[t], str(history[t].get('status') or '').lower()
            seen['sent'] = True
            if st == 'failed':
                fail(fail_word(slot.get('fail_message')), slot, 'history')
            elif st == 'completed':
                books.append((row, slot, seen, fail))
            else:
                rows.append(dict(row, state='downloading', percent=100))   # being checked or unpacked
        elif seen.get('sent') or j['state'] == 'downloading':
            seen['misses'] = int(seen.get('misses') or 0) + 1   # it can be between the queue and the history for a moment
            if seen['misses'] >= MISSES:
                fail('other')
        elif no_adds < 2:   # SABnzbd not answering twice: the rest wait for the next pass
            try:
                s, nzb = call('GET', '%s/%d/nzb' % t, cap=NZB_MAX)
            except Refused as e:
                trouble.append(str(e))
                continue
            if s == 404:
                continue   # stopped since the list was read, or its file is gone
            if s != 200:
                trouble.append('the site did not send a download file (%d)' % s)
                continue
            if nzb is None or not re.search(rb'<nzb[\s>]', nzb[:4096], re.I):
                fail('other')
                continue
            try:
                took = sab.add(job_name(j), nzb)
            except Refused as e:   # it may have it all the same: the next pass looks before it adds
                no_adds += 1
                trouble.append(str(e))
                continue
            if took:
                seen.update(sent=True, misses=0)
                rows.append(dict(row, state='queued'))
            else:
                seen['no'] = int(seen.get('no') or 0) + 1
                if seen['no'] >= MISSES:
                    fail('other')

    for row, slot, seen, fail in books:
        if now < float(seen.get('again_at') or 0):
            continue
        try:
            data = read_book(slot.get('storage'), o['sab_books_root'], o['books_drop_dir'])
        except FileNotFoundError:   # the share can lag behind SABnzbd
            seen['misses'] = int(seen.get('misses') or 0) + 1
            if seen['misses'] >= 2 * MISSES:
                said.append('a finished folder was not there')
                fail('other')
            continue
        except Refused as e:
            said.append(str(e))
            fail('other')
            continue
        try:
            s, _ = call('POST', '%s/%d/file' % (row['id'], row['try_no']), data, 'application/epub+zip', timeout=180)
        except Refused as e:
            s = None
            trouble.append(str(e))
        if s in (400, 413):
            said.append('the site refused a book')
            fail('other')
        elif s == 200:
            said.append('a book went to the site')
        elif s != 404:   # 404: no longer waiting for it
            k = int(seen.get('sends') or 0)
            seen.update(sends=k + 1, again_at=now + AGAIN_S[min(k, len(AGAIN_S) - 1)])
            if s is not None:
                trouble.append('the site did not take a book (%d)' % s)
    tell(ready, rows)
    for where, slot in failed:   # only once the site has the word
        try:
            sab.drop(where, slot)
        except Refused as e:
            trouble.append(str(e))
    if trouble:
        cfg['failed'] = True
        said = list(dict.fromkeys(trouble)) + said
    return '; '.join(['%d open' % len(jobs)] + ([] if ready['folder'] else ['books_drop_dir cannot be read']) + (['%d let go' % dropped] if dropped else []) + said)
