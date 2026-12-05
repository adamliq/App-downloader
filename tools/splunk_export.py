#!/usr/bin/env python3
"""splunk-export: export very large Splunk search results to split, compressed files.

Commands
  export    (default) run the export
  estimate  pilot-export a sample window and extrapolate rows, size and time
  verify    check an export directory against its manifest (sizes, SHA-256, rows)

How export works
* The time range is cut into slices (--slice). Each slice is streamed from the
  export endpoint (/services/search/v2/jobs/export), which sends results while
  the search runs, without storing them in a job first, so the job's max_count
  and the results endpoint's maxresultrows limits don't apply.
* Slices run in separate worker processes (--parallel), so throughput scales
  with CPU cores, not just network overlap.
* Each slice writes its own part files, rolled over by size or rows
  (--split-size / --split-rows), gzipped by default, with SHA-256 and row
  counts recorded in <out>/manifest.json.
* Progress is checkpointed per slice. Re-running the same command resumes:
  finished slices are kept and unfinished ones are redone. Failed or stalled
  streams are retried with backoff.
* --sid exports the results of an existing search job instead (paged).

Only the Python 3.9+ standard library is needed (Linux, macOS, Windows).

On Splunk Cloud the REST API (port 8089) must be enabled for your source IP
(Admin Config Service "search-api" allow list), and you need an
authentication token (Settings > Tokens).

Example:
  export SPLUNK_URL=https://acme.splunkcloud.com:8089 SPLUNK_TOKEN=...
  splunk_export.py estimate --search 'index=web' --earliest -5d@d --latest @d --slice 15m
  splunk_export.py export   --search 'index=web' --earliest -5d@d --latest @d --slice 15m \\
      --parallel 4 --format csv --split-size 1GB --out ./web_export
  splunk_export.py verify ./web_export
"""
import argparse
import base64
import concurrent.futures
import csv
import datetime
import gzip
import hashlib
import io
import json
import multiprocessing
import os
import re
import shutil
import signal
import ssl
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

VERSION = '2.4.0'
INTERNAL_KEEP = {'_time', '_raw'}
TRANSFORMING_RE = re.compile(r'\|\s*(stats|chart|timechart|top|rare|dedup|sort|head|tail|transaction|eventstats|streamstats|join|append|appendcols|tstats|inputlookup|rest|dbinspect|metadata|geostats|xyseries|untable)\b', re.I)
BUSY_PATIENCE = 1800    # seconds to wait out Splunk's concurrent search limit
OUTAGE_PATIENCE = 600   # seconds to wait out a load balancer answering for an unreachable Splunk
RETRY_AFTER_MAX = 300   # longest Retry-After that is honoured, in seconds
PROGRESS_EVERY = 2000  # rows between progress/stop checks in workers


# ----------------------------------------------------------------------------
# Parsing helpers
# ----------------------------------------------------------------------------

def parse_duration(s):
    s = str(s).strip().lower()
    if s in ('', '0'):
        return 0
    m = re.fullmatch(r'(\d+(?:\.\d+)?)\s*(s|sec|m|min|h|hr|d|day|w|week)?s?', s)
    if not m:
        raise argparse.ArgumentTypeError('invalid duration %r (e.g. 30m, 1h, 1d)' % s)
    return int(round(float(m.group(1)) * {'s': 1, 'm': 60, 'h': 3600, 'd': 86400, 'w': 604800}[(m.group(2) or 's')[0]]))


def parse_size(s):
    s = str(s).strip().lower()
    if s in ('', '0'):
        return 0
    m = re.fullmatch(r'(\d+(?:\.\d+)?)\s*(b|k|kb|kib|m|mb|mib|g|gb|gib|t|tb|tib)?', s)
    if not m:
        raise argparse.ArgumentTypeError('invalid size %r (e.g. 500MB, 2GB)' % s)
    return int(float(m.group(1)) * 1024 ** 'bkmgt'.index((m.group(2) or 'b')[0]))


def fmt_bytes(n):
    for unit in ('B', 'KB', 'MB', 'GB', 'TB'):
        if n < 1024 or unit == 'TB':
            return ('%d %s' if unit == 'B' else '%.1f %s') % (n, unit)
        n /= 1024.0


def fmt_secs(s):
    s = int(round(s))
    if s < 60:
        return '%ds' % s
    if s < 3600:
        return '%dm%02ds' % (s // 60, s % 60)
    return '%dh%02dm' % (s // 3600, s % 3600 // 60)


def normalize_search(spl):
    s = spl.strip()
    if not s:
        raise SystemExit('error: empty search')
    if s.startswith('|') or re.match(r'search\s', s, re.I):
        return s
    return 'search ' + s


def fmt_epoch(t):
    return ('%.3f' % t).rstrip('0').rstrip('.')


def plan_slices(lo, hi, step):
    if not hi > lo:
        raise SystemExit('error: empty time range (earliest >= latest)')
    if step <= 0:
        return [(lo, hi)]
    out = []
    t = lo
    while t < hi:
        out.append((t, min(hi, t + step)))
        t += step
    return out


def iso(t):
    return time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(t))


# ----------------------------------------------------------------------------
# Logging (workers send their messages to the main process through a queue,
# so output stays ordered and capturable)
# ----------------------------------------------------------------------------

_LOG_QUEUE = None


def log(msg):
    line = '[%s] %s' % (time.strftime('%H:%M:%S'), msg)
    if _LOG_QUEUE is not None:
        _LOG_QUEUE.put(line)
    else:
        print(line, file=sys.stderr, flush=True)


# ----------------------------------------------------------------------------
# REST client
# ----------------------------------------------------------------------------

class SplunkError(Exception):
    def __init__(self, msg, retryable=False, busy=False, outage=False, retry_after=0):
        super().__init__(msg)
        self.retryable = retryable
        self.busy = busy                # refused: concurrent search limit reached
        self.outage = outage            # a gateway answered instead of Splunk
        self.retry_after = retry_after  # seconds the server asked us to stay away

    def __reduce__(self):  # keep the flags across process boundaries
        return (SplunkError, (str(self), self.retryable, self.busy, self.outage, self.retry_after))


def plain_text(body):
    """Readable one-line text from an error body that may be an HTML page."""
    body = re.sub(r'(?is)<(script|style)\b.*?</\1>', ' ', body)
    body = re.sub(r'<[^>]*>', ' ', body)
    return re.sub(r'\s+', ' ', body).strip()[:300]


def wait_for(e, state, tries, base=2):
    """Seconds to wait before trying again after error `e`, or None to give up.

    `state` is a dict kept by the caller across tries of one piece of work.
    The concurrent search limit and gateway outages are waited out by time,
    not by number of tries; everything else is limited to `tries` retries.
    """
    if not e.retryable:
        return None
    now = time.time()
    extra = min(RETRY_AFTER_MAX, max(0, e.retry_after))
    for flag, patience in (('busy', BUSY_PATIENCE), ('outage', OUTAGE_PATIENCE)):
        if getattr(e, flag):
            since = state.setdefault(flag + '_since', now)
            if now - since < patience:
                n = state[flag + '_n'] = state.get(flag + '_n', 0) + 1
                return max(extra, min(30, base * 2 ** (n - 1)))
            return None
    state['n'] = state.get('n', 0) + 1
    if state['n'] > tries:
        return None
    return max(extra, min(60, base * 2 ** (state['n'] - 1)))


class Stopped(Exception):
    """Raised in workers when the user interrupts the export."""


class Client:
    def __init__(self, url, token=None, username=None, password=None, app='search', owner='-',
                 ca_bundle=None, insecure=False, timeout=300):
        self.base = url.rstrip('/')
        self.ns = '/servicesNS/%s/%s/' % (urllib.parse.quote(owner, safe=''), urllib.parse.quote(app, safe=''))
        self.timeout = timeout
        if token:
            self.auth = 'Bearer ' + token
        elif username and password:
            self.auth = 'Basic ' + base64.b64encode(('%s:%s' % (username, password)).encode()).decode()
        else:
            raise SystemExit('error: give --token (or SPLUNK_TOKEN) or --username/--password')
        if self.base.startswith('https'):
            self.ctx = ssl.create_default_context(cafile=ca_bundle)
            if insecure:
                self.ctx.check_hostname = False
                self.ctx.verify_mode = ssl.CERT_NONE
        else:
            self.ctx = None
        self.export_path = 'search/v2/jobs/export'

    @classmethod
    def from_args(cls, a):
        return cls(a.url, a.token, a.username, a.password, a.app, ca_bundle=a.ca_bundle,
                   insecure=a.insecure, timeout=a.timeout)

    def open(self, method, path, params=None):
        data = urllib.parse.urlencode(params or {}, doseq=True).encode()
        url = self.base + self.ns + path
        if method == 'GET' and params:
            url += '?' + data.decode()
        req = urllib.request.Request(url, data=data if method == 'POST' else None, method=method)
        req.add_header('Authorization', self.auth)
        req.add_header('User-Agent', 'splunk-large-export/' + VERSION)
        if method == 'POST':
            req.add_header('Content-Type', 'application/x-www-form-urlencoded')
        try:
            return urllib.request.urlopen(req, timeout=self.timeout, context=self.ctx)
        except urllib.error.HTTPError as e:
            body = e.read().decode('utf-8', 'replace')
            from_splunk = True
            try:
                msg = '; '.join(m.get('text', '') for m in json.loads(body).get('messages', []))
            except (ValueError, AttributeError, TypeError):
                msg, from_splunk = plain_text(body), False
            try:
                after = float(e.headers.get('Retry-After') or 0)
            except ValueError:
                after = 0
            raise SplunkError('HTTP %d on %s: %s' % (e.code, path, msg), retryable=e.code >= 500 or e.code == 429,
                              busy=e.code == 503 and bool(re.search(r'(?i)maximum number of concurrent|concurrency_limit', msg)),
                              outage=e.code in (502, 503, 504) and not from_splunk, retry_after=after) from None
        except (urllib.error.URLError, OSError) as e:
            raise SplunkError('connection error on %s: %s' % (path, getattr(e, 'reason', e)), retryable=True) from None

    def get_json(self, path, params=None):
        try:
            with self.open('GET', path, dict({'output_mode': 'json'}, **(params or {}))) as r:
                return json.load(r)
        except (OSError, ValueError) as e:
            raise SplunkError('bad response on %s: %s' % (path, e), retryable=True) from None

    def resolve_range(self, earliest, latest):
        params = {'search': '| makeresults | addinfo | table info_min_time info_max_time',
                  'exec_mode': 'oneshot', 'output_mode': 'json'}
        if earliest:
            params['earliest_time'] = earliest
        if latest:
            params['latest_time'] = latest
        with self.open('POST', 'search/jobs', params) as r:
            res = json.load(r)['results'][0]
        hi = res['info_max_time']
        return float(res['info_min_time']), (time.time() if str(hi) == '+Infinity' else float(hi))

    def export(self, search, earliest, latest, all_fields=False):
        """Yield result dicts from the streaming export endpoint."""
        params = {'search': search, 'output_mode': 'json', 'earliest_time': fmt_epoch(earliest),
                  'latest_time': fmt_epoch(latest)}
        if all_fields:
            params['rf'] = '*'
        try:
            resp = self.open('POST', self.export_path, params)
        except SplunkError as e:
            if 'HTTP 404' not in str(e) or self.export_path == 'search/jobs/export':
                raise
            self.export_path = 'search/jobs/export'  # pre-9.x endpoint
            resp = self.open('POST', self.export_path, params)
        with resp:
            for obj in iter_json_stream(resp):
                if 'result' in obj:
                    if obj.get('preview'):
                        continue
                    yield obj['result']
                elif obj.get('messages'):
                    for m in obj['messages']:
                        if m.get('type') in ('FATAL', 'ERROR'):
                            raise SplunkError('search error: %s' % m.get('text'), retryable=False)

    def job_results(self, sid, start=0, page=50000, stop=None):
        """Yield result dicts of an existing job (waiting for it to finish), paged."""
        path = 'search/jobs/%s' % urllib.parse.quote(sid, safe='')
        delay = 1
        while True:
            try:
                job = self.get_json(path)['entry'][0]['content']
            except SplunkError as e:
                if 'HTTP 404' in str(e):
                    raise SplunkError('job %s not found (expired, deleted, or owned by another user?)' % sid) from None
                raise
            if job.get('isFailed') or job.get('dispatchState') == 'FAILED':
                raise SplunkError('job %s failed' % sid)
            if job.get('isDone') or job.get('dispatchState') == 'DONE':
                break
            if delay == 1:
                log('job %s is still running (%s, %d%%); waiting for it to finish' % (
                    sid, job.get('dispatchState'), round(float(job.get('doneProgress') or 0) * 100)))
            if stop is not None and stop.wait(delay):
                raise Stopped()
            if stop is None:
                time.sleep(delay)
            delay = min(delay * 2, 10)
        if job.get('isFinalized') in (True, 1, '1'):
            log('WARNING: job %s was finalized (stopped early), so its results may be incomplete' % sid)
        total = int(job.get('resultCount') or 0)
        offset = start
        while offset < total:
            data = retry(lambda: self.get_json('search/jobs/%s/results' % urllib.parse.quote(sid, safe=''),
                                               {'output_mode': 'json_rows', 'offset': offset, 'count': page}), 4)
            if 'rows' not in data:
                raise SplunkError('unexpected results format from job %s (no "rows")' % sid)
            fields = [f if isinstance(f, str) else f.get('name') for f in data.get('fields', [])]
            rows = data['rows']
            if not rows:
                raise SplunkError('job %s returned no rows at offset %d of %d (results expired?)' % (sid, offset, total),
                                  retryable=True)
            for row in rows:
                yield {f: v for f, v in zip(fields, row) if v is not None}
            offset += len(rows)


def iter_json_stream(resp, chunk_size=1 << 20):
    """Parse a stream of concatenated / newline-delimited JSON objects."""
    dec = json.JSONDecoder()
    reader = io.TextIOWrapper(resp, encoding='utf-8', errors='replace', newline='')
    buf = ''
    while True:
        try:
            data = reader.read(chunk_size)
        except Exception as e:  # IncompleteRead, ConnectionReset, socket timeout (stall)...
            raise SplunkError('stream interrupted: %s' % (e or type(e).__name__), retryable=True) from None
        if not data:
            break
        buf += data
        pos = 0
        n = len(buf)
        while True:
            while pos < n and buf[pos] in ' \t\r\n':
                pos += 1
            if pos >= n:
                break
            try:
                obj, end = dec.raw_decode(buf, pos)
            except ValueError:
                break  # incomplete object, need more data
            yield obj
            pos = end
        buf = buf[pos:]
    if buf.strip():
        raise SplunkError('stream ended with an incomplete JSON object (connection dropped?)', retryable=True)


def retry(fn, tries, stop=None):
    state = {}
    while True:
        try:
            return fn()
        except SplunkError as e:
            delay = wait_for(e, state, tries)
            if delay is None:
                raise
            if e.busy and state['busy_n'] == 1:
                log('Splunk is at its concurrent search limit; waiting for a free slot (up to %d min)' % (BUSY_PATIENCE // 60))
            if stop is not None and stop.wait(delay):
                raise Stopped()
            if stop is None:
                time.sleep(delay)


# ----------------------------------------------------------------------------
# Writing
# ----------------------------------------------------------------------------

class HashingFile:
    """File wrapper that hashes and counts what is written (the on-disk bytes)."""

    def __init__(self, path):
        self.f = open(path, 'wb')
        self.sha = hashlib.sha256()
        self.size = 0

    def write(self, b):
        self.sha.update(b)
        self.size += len(b)
        return self.f.write(b)

    def flush(self):
        self.f.flush()

    def close(self):
        self.f.close()


_CSV_SPECIAL = re.compile('[",\r\n]').search


def _csv_cell(v):
    """One CSV cell: quoted only when needed (RFC 4180), multivalues newline-joined."""
    if v.__class__ is not str:
        if v is None:
            return ''
        if isinstance(v, list):
            # Multivalue field: newline-join, like Splunk's own CSV export.
            v = '\n'.join([x if x.__class__ is str else str(x) for x in v])
        else:
            v = str(v)
    return '"' + v.replace('"', '""') + '"' if _CSV_SPECIAL(v) else v


_TSV_SPECIAL = re.compile('[\t\n\r\\\\]').search


def _tsv_cell(v):
    """One TSV cell: tab, newline, carriage return and backslash written as \\t \\n \\r \\\\ (as the Splunk app does)."""
    if v.__class__ is not str:
        if v is None:
            return ''
        if isinstance(v, list):
            v = '\n'.join([x if x.__class__ is str else str(x) for x in v])
        else:
            v = str(v)
    if not _TSV_SPECIAL(v):
        return v
    return v.replace('\\', '\\\\').replace('\t', '\\t').replace('\n', '\\n').replace('\r', '\\r')


def to_epoch(v):
    """Splunk's _time text (2023-11-14T22:13:19.000+00:00) as epoch seconds with 3 decimals; anything else unchanged."""
    if v.__class__ is not str:
        return v
    try:
        t = datetime.datetime.fromisoformat(v.replace('Z', '+00:00'))
    except ValueError:
        return v
    if t.tzinfo is None:
        t = t.replace(tzinfo=datetime.timezone.utc)
    return '%.3f' % (round(t.timestamp() * 1000) / 1000)


def csv_line(values):
    """Format one CSV row. About 2.5x faster than csv.writer for typical events."""
    line = ','.join([_csv_cell(v) for v in values])
    return (line or '""') + '\n'  # a lone empty field must not become a blank line


class SliceWriter:
    """Writes one slice's rows into rolling part files.

    This is the hot path of the export: every row goes through add(). It
    avoids per-cell function calls, checks the schema with one set comparison
    per row, and hands bytes to the compressor in large batches.
    """

    BATCH = 1 << 18  # bytes buffered before they go to the compressor / file

    def __init__(self, out_dir, prefix, slice_no, fmt, gz, max_bytes, max_rows, fields, drop_internal,
                 schema_lookahead=10000, gzip_level=6, bom=False, time_format='iso'):
        self.out_dir, self.prefix, self.slice_no = out_dir, prefix, slice_no
        self.fmt, self.gz, self.max_bytes, self.max_rows = fmt, gz, max_bytes, max_rows
        self.delimited = fmt in ('csv', 'tsv')   # has a header row
        self.bom = bool(bom) and self.delimited   # UTF-8 byte order mark, so Excel reads the file as UTF-8
        self.epoch = time_format == 'epoch'
        self.gzip_level = gzip_level
        self.fixed = list(fields) if fields else None
        self.drop_internal = drop_internal
        self.lookahead = schema_lookahead  # CSV: rows buffered to discover columns before the header
        self.parts = []
        self.cur = None
        self.header = None
        self.pending = []
        self._known = set()   # every field name seen so far (kept or dropped)
        self._drop = set()    # the dropped ones (internal fields)
        self._batch = []
        self._batch_bytes = 0
        # Per-part counters live on the instance: cheaper than dict lookups per row.
        self._rows = 0
        self._bytes = 0
        self._limit_rows = max_rows or float('inf')
        self._limit_bytes = max_bytes or float('inf')

    def _name(self, n):
        ext = {'csv': '.csv', 'tsv': '.tsv'}.get(self.fmt, '.jsonl')
        return '%s_s%05d_p%03d%s%s' % (self.prefix, self.slice_no, n, ext, '.gz' if self.gz else '')

    def _keep(self, k):
        return not (self.drop_internal and k.startswith('_') and k not in INTERNAL_KEEP)

    def _learn(self, keys):
        """Register new field names; returns the new ones that are kept."""
        new = []
        for k in keys:
            if k not in self._known:
                self._known.add(k)
                if self.fixed is not None:
                    continue
                if self._keep(k):
                    new.append(k)
                else:
                    self._drop.add(k)
        return new

    def _open(self):
        name = self._name(len(self.parts) + 1)
        raw = HashingFile(os.path.join(self.out_dir, name + '.tmp'))
        stream = gzip.GzipFile(filename='', mode='wb', fileobj=raw, compresslevel=self.gzip_level, mtime=0) if self.gz else raw
        self.cur = {'name': name, 'raw': raw, 'stream': stream}
        self._rows = self._bytes = 0
        if self.delimited:
            line = csv_line(self.header) if self.fmt == 'csv' else '\t'.join(_tsv_cell(h) for h in self.header) + '\n'
            b = (b'\xef\xbb\xbf' if self.bom else b'') + line.encode('utf-8')
            self._batch.append(b)
            self._batch_bytes += len(b)
            self._bytes = len(b)

    def _flush(self):
        if self._batch:
            self.cur['stream'].write(b''.join(self._batch))
            self._batch = []
            self._batch_bytes = 0

    def _close(self):
        c = self.cur
        if not c:
            return
        self._flush()
        if c['stream'] is not c['raw']:
            c['stream'].close()
        c['raw'].close()
        os.replace(os.path.join(self.out_dir, c['name'] + '.tmp'), os.path.join(self.out_dir, c['name']))
        self.parts.append({'file': c['name'], 'rows': self._rows, 'bytes_uncompressed': self._bytes,
                           'bytes': c['raw'].size, 'sha256': c['raw'].sha.hexdigest()})
        self.cur = None

    def _emit(self, b):
        """Append one encoded row, rolling to a new part first if it would not fit."""
        n = len(b)
        if self.cur is None:
            self._open()
        elif self._rows and (self._rows >= self._limit_rows or self._bytes + n > self._limit_bytes):
            self._close()
            self._open()
        self._batch.append(b)
        self._rows += 1
        self._bytes += n
        self._batch_bytes += n
        if self._batch_bytes >= self.BATCH:
            self._flush()

    def _emit_csv(self, row):
        get = row.get
        if self.fmt == 'tsv':
            self._emit(('\t'.join([_tsv_cell(get(k, '')) for k in self.header]) + '\n').encode('utf-8'))
            return
        line = ','.join([_csv_cell(get(k, '')) for k in self.header])
        self._emit(((line or '""') + '\n').encode('utf-8'))

    def _set_header(self, rows):
        for r in rows:
            self._learn(r)
        if self.fixed:
            self.header = self.fixed
            return
        cols = []
        seen = set()
        for r in rows:
            for k in r:
                if k not in seen and k not in self._drop:
                    seen.add(k)
                    cols.append(k)
        # _time first, _raw last, the rest in first-seen order
        cols.sort(key=lambda k: 0 if k == '_time' else (2 if k == '_raw' else 1))
        self.header = cols

    def add(self, row):
        if self.epoch and '_time' in row:
            row['_time'] = to_epoch(row['_time'])
        if self.fmt == 'jsonl':
            if not row.keys() <= self._known:
                self._learn(row)
            if self.fixed:
                obj = {k: row[k] for k in self.fixed if k in row}
            elif self._drop and not self._drop.isdisjoint(row):
                drop = self._drop
                obj = {k: v for k, v in row.items() if k not in drop}
            else:
                obj = row
            self._emit((_json_line(obj) + '\n').encode('utf-8'))
            return
        if self.header is None:
            self.pending.append(row)
            if len(self.pending) >= self.lookahead:
                self._drain()
            return
        if not row.keys() <= self._known:
            new = self._learn(row)
            if new:
                # New column: start a new part with the wider header.
                self._close()
                self.header = self.header + new
        self._emit_csv(row)

    def _drain(self):
        self._set_header(self.pending)
        rows, self.pending = self.pending, []
        for r in rows:
            self._emit_csv(r)

    def finish(self):
        if self.delimited and self.header is None and self.pending:
            self._drain()
        self._close()
        return self.parts

    def discard(self):
        c = self.cur
        if c:
            try:
                if c['stream'] is not c['raw']:
                    c['stream'].close()
                c['raw'].close()
            except Exception:
                pass
            try:
                os.remove(os.path.join(self.out_dir, c['name'] + '.tmp'))
            except OSError:
                pass
            self.cur = None
        for p in self.parts:
            try:
                os.remove(os.path.join(self.out_dir, p['file']))
            except OSError:
                pass
        self.parts = []


_json_line = json.JSONEncoder(ensure_ascii=False, separators=(',', ':')).encode


# ----------------------------------------------------------------------------
# Worker processes
# ----------------------------------------------------------------------------

_W = {}


def _worker_init(args, stop, rows_counter, log_queue, parent_pid):
    global _LOG_QUEUE
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # the main process decides when to stop
    _LOG_QUEUE = log_queue
    _W.update(args=args, client=Client.from_args(args), stop=stop, rows=rows_counter)

    # If the main process dies without cleaning up (kill -9, terminal closed),
    # exit at once, so an orphaned worker can never race a resumed run on the
    # same files.
    def watch_parent():
        while True:
            time.sleep(1)
            if os.getppid() != parent_pid:
                os._exit(1)
    threading.Thread(target=watch_parent, daemon=True).start()


def _count(n):
    c = _W['rows']
    with c.get_lock():
        c.value += n


def export_slice(s):
    """Export one slice (runs in a worker process). Returns (rows, parts)."""
    a, client, stop = _W['args'], _W['client'], _W['stop']
    state = {}
    while True:
        w = SliceWriter(a.out, a.prefix, s['n'], a.format, a.gzip, a.split_size, a.split_rows,
                        a.fields, not a.keep_internal, a.schema_lookahead, a.gzip_level, a.bom, a.time_format)
        rows = counted = 0
        try:
            if stop.is_set():
                raise Stopped()
            if s.get('sid'):
                source = client.job_results(s['sid'], stop=stop)
            else:
                source = client.export(a.search, s['earliest'], s['latest'], a.all_fields)
            for row in source:
                w.add(row)
                rows += 1
                if rows % PROGRESS_EVERY == 0:
                    _count(PROGRESS_EVERY)
                    counted += PROGRESS_EVERY
                    if stop.is_set():
                        raise Stopped()
            parts = w.finish()
            _count(rows - counted)
            return rows, parts
        except SplunkError as e:
            w.discard()
            _count(-counted)
            delay = wait_for(e, state, a.retries, a.retry_base)
            if delay is None:
                raise
            if e.busy or e.outage:
                if state.get('busy_n', 0) + state.get('outage_n', 0) == 1 or delay >= 30:
                    log('slice %d: %s; waiting %gs (%s)' % (s['n'], e, delay, 'Splunk is at its concurrent search limit'
                                                             if e.busy else 'Splunk is not reachable behind its gateway'))
            else:
                log('slice %d: %s; retrying in %gs (attempt %d/%d)' % (s['n'], e, delay, state['n'] + 1, a.retries + 1))
            if stop.wait(delay):
                raise Stopped()
        except BaseException:
            w.discard()
            _count(-counted)
            raise


# ----------------------------------------------------------------------------
# PowerShell verify script
# ----------------------------------------------------------------------------

VERIFY_PS1 = '\r\n'.join([
    '<#',
    'Large Export: verify this export.',
    '',
    'Checks that every exported file is in this folder, has the recorded size',
    'and the recorded SHA-256 checksum. Needs nothing but Windows PowerShell.',
    '',
    'Run it from a PowerShell window:',
    '    powershell -ExecutionPolicy Bypass -File ".\\@@NAME@@"',
    '',
    'Exit code: 0 = everything matches, 1 = something is missing or different.',
    '',
    'Export:   @@ID@@',
    'Finished: @@FIN@@',
    'Files:    @@FILES@@   Rows: @@ROWS@@',
    '#>',
    "$ErrorActionPreference = 'Stop'",
    '$dir = Split-Path -Parent $MyInvocation.MyCommand.Path',
    '',
    '# One line per file: name <TAB> size in bytes <TAB> SHA-256 <TAB> rows   ("-" = not recorded)',
    "$list = @'",
    '@@LIST@@',
    "'@",
    '',
    '$items = @($list -split "`r?`n" | Where-Object { $_.Trim() -ne \'\' })',
    '$known = @{}',
    '$ok = 0; $missing = 0; $wrongSize = 0; $wrongHash = 0; $notHashed = 0; $n = 0',
    'foreach ($line in $items) {',
    '    $f = $line -split "`t"',
    '    $name = $f[0]; $size = $f[1]; $sha = $f[2]',
    '    $known[$name] = $true',
    '    $n++',
    '    Write-Progress -Activity \'Verifying export\' -Status "$n of $($items.Count): $name" -PercentComplete ([int](100 * ($n - 1) / $items.Count))',
    '    $path = Join-Path $dir $name',
    '    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {',
    '        Write-Host "MISSING      $name" -ForegroundColor Red',
    '        $missing++',
    '        continue',
    '    }',
    "    if ($size -ne '-') {",
    '        $len = (Get-Item -LiteralPath $path).Length',
    '        if ($len -ne [int64]$size) {',
    '            Write-Host "WRONG SIZE   $name  ($len bytes, expected $size)" -ForegroundColor Red',
    '            $wrongSize++',
    '            continue',
    '        }',
    '    }',
    "    if ($sha -ne '-') {",
    '        $actual = (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash',
    '        if ($actual -ne $sha) {',
    '            Write-Host "WRONG HASH   $name  ($($actual.ToLower()), expected $sha)" -ForegroundColor Red',
    '            $wrongHash++',
    '            continue',
    '        }',
    '    } else {',
    '        $notHashed++',
    '    }',
    '    $ok++',
    '}',
    "Write-Progress -Activity 'Verifying export' -Completed",
    '',
    "$pattern = '@@PAT@@'",
    '$extra = @()',
    "if ($pattern -ne '') {",
    '    $extra = @(Get-ChildItem -LiteralPath $dir | Where-Object { -not $_.PSIsContainer -and $_.Name -like $pattern -and -not $known.ContainsKey($_.Name) })',
    '    foreach ($e in $extra) { Write-Host "NOT IN LIST  $($e.Name)" -ForegroundColor Yellow }',
    '}',
    '',
    '$problems = $missing + $wrongSize + $wrongHash',
    "Write-Host ''",
    'Write-Host "Files expected: $($items.Count)   OK: $ok   Missing: $missing   Wrong size: $wrongSize   Wrong hash: $wrongHash"',
    'if ($notHashed -gt 0) { Write-Host "$notHashed file(s) have no recorded checksum (the export ran with checksums off): only presence and size were checked." -ForegroundColor Yellow }',
    'if ($extra.Count -gt 0) { Write-Host "$($extra.Count) file(s) look like part of this export but are not in the list." -ForegroundColor Yellow }',
    'if ($problems -eq 0) {',
    "    Write-Host 'RESULT: OK - every file is present and matches.' -ForegroundColor Green",
    '    exit 0',
    '} else {',
    '    Write-Host "RESULT: FAILED - $problems file(s) missing or different." -ForegroundColor Red',
    '    exit 1',
    '}',
    '',
])


def build_verify_script(script_name, parts, export_id=None, finished=None, part_pattern=''):
    """The PowerShell script saved with every export (the same script the Splunk app writes;
    keep the two in step). parts: [{'file', 'bytes', 'sha256', 'rows'}]."""
    rows = sum(p.get('rows') or 0 for p in parts)
    listing = '\r\n'.join('\t'.join([p['file'], '-' if p.get('bytes') is None else str(p['bytes']), p.get('sha256') or '-',
                                      str(p.get('rows') or 0)]) for p in parts)
    out = VERIFY_PS1
    for k, v in (('@@NAME@@', script_name), ('@@ID@@', export_id or '-'), ('@@FIN@@', finished or '-'), ('@@PAT@@', part_pattern),
                 ('@@FILES@@', str(len(parts))), ('@@ROWS@@', str(rows))):
        out = out.replace(k, v)
    return out.replace('@@LIST@@', listing)


def build_verify_sh(script_name, parts, export_id=None, finished=None, part_pattern=''):
    """The sh script saved with every export (the same script the Splunk app writes; keep the two in step)."""
    rows = sum(p.get('rows') or 0 for p in parts)
    listing = ['\t'.join([p['file'], '-' if p.get('bytes') is None else str(p['bytes']), p.get('sha256') or '-',
                          str(p.get('rows') or 0)]) for p in parts]
    return '\n'.join([
        '#!/bin/sh',
        '# Large Export: verify this export.',
        '#',
        '# Checks that every exported file is in this folder, has the recorded size',
        '# and the recorded SHA-256 checksum. Needs sh and sha256sum (Linux, Git Bash)',
        '# or shasum (macOS).',
        '#',
        '# Run it in the export folder:   sh ' + script_name,
        '# Exit code: 0 = everything matches, 1 = something is missing or different.',
        '#',
        '# Export:   ' + (export_id or '-'),
        '# Finished: ' + (finished or '-'),
        '# Files:    %d   Rows: %d' % (len(parts), rows),
        'cd "$(dirname "$0")" || exit 1',
        'if command -v sha256sum >/dev/null 2>&1; then sha() { sha256sum "$1" | cut -d " " -f 1; }',
        'elif command -v shasum >/dev/null 2>&1; then sha() { shasum -a 256 "$1" | cut -d " " -f 1; }',
        'else sha() { echo -; }; echo "sha256sum or shasum not found: checking presence and size only"; fi',
        'tab=$(printf "\\t")',
        'ok=0; missing=0; wrong_size=0; wrong_hash=0; not_hashed=0; extra=0; listed="|"',
        'while IFS="$tab" read -r name size hash rows; do',
        '    [ -n "$name" ] || continue',
        '    listed="$listed$name|"',
        '    if [ ! -f "$name" ]; then echo "MISSING      $name"; missing=$((missing + 1)); continue; fi',
        '    if [ "$size" != "-" ]; then',
        '        len=$(wc -c < "$name" | tr -d " ")',
        '        if [ "$len" != "$size" ]; then echo "WRONG SIZE   $name  ($len bytes, expected $size)"; wrong_size=$((wrong_size + 1)); continue; fi',
        '    fi',
        '    if [ "$hash" != "-" ]; then',
        '        actual=$(sha "$name")',
        '        if [ "$actual" = "-" ]; then not_hashed=$((not_hashed + 1))',
        '        elif [ "$actual" != "$hash" ]; then echo "WRONG HASH   $name  ($actual, expected $hash)"; wrong_hash=$((wrong_hash + 1)); continue; fi',
        '    else',
        '        not_hashed=$((not_hashed + 1))',
        '    fi',
        '    ok=$((ok + 1))',
        "done <<'LX_FILE_LIST'",
    ] + listing + [
        'LX_FILE_LIST',
        ('for f in ' + part_pattern + '; do') if part_pattern else 'for f in; do',
        '    [ -f "$f" ] || continue',
        '    case "$listed" in *"|$f|"*) ;; *) echo "EXTRA        $f  (not part of this export)"; extra=$((extra + 1)) ;; esac',
        'done',
        'echo',
        'echo "%d file(s) listed: $ok OK, $missing missing, $wrong_size wrong size, $wrong_hash wrong checksum."' % len(parts),
        'if [ "$not_hashed" -gt 0 ]; then echo "$not_hashed file(s) had no checksum to compare (size checked only)."; fi',
        'if [ "$extra" -gt 0 ]; then echo "$extra other file(s) look like part files but are not in the list."; fi',
        'if [ $((missing + wrong_size + wrong_hash)) -eq 0 ]; then echo "RESULT: OK"; exit 0; fi',
        'echo "RESULT: FAILED"',
        'exit 1',
        '',
    ])


def who_am_i(client):
    """The signed-in user's name, or '' if Splunk will not say."""
    try:
        d = client.get_json('authentication/current-context')
        return d['entry'][0]['content'].get('username') or ''
    except (SplunkError, KeyError, IndexError, TypeError, AttributeError):
        return ''


def build_summary(m, a, user=''):
    """summary.txt: what was exported, when and by whom, in plain text."""
    rng = m.get('range')
    lines = [
        'splunk-export %s: export summary' % VERSION,
        '',
        'Exported by:   ' + (user or '(not recorded)'),
        'Started:       ' + (m.get('started') or '-'),
        'Finished:      ' + (m.get('finished') or '-'),
        ('Search job:    ' + a.sid) if a.sid else ('Search:        ' + ' '.join((a.search or '').split())),
        None if a.sid else 'App context:   ' + a.app,
        ('Time range:    %s  to  %s  (UTC; earliest included, latest excluded)' % (iso(rng[0]), iso(rng[1]))) if rng else None,
        ('As entered:    %s  to  %s' % (a.earliest, a.latest)) if rng else None,
        'Rows:          ' + format(m.get('rows', 0), ','),
        'Files:         %d  (%s on disk, %s uncompressed)' % (m.get('files', 0), fmt_bytes(m.get('bytes', 0)), fmt_bytes(m.get('bytes_uncompressed', 0))),
        'Format:        ' + a.format + (', gzip' if a.gzip else '') + (', UTF-8 byte order mark' if a.bom and a.format != 'jsonl' else '')
        + (', _time in epoch seconds' if a.time_format == 'epoch' else ''),
        '',
        'Files in this export:',
        '  %-18s the data' % (a.prefix + '_s*'),
        '  %-18s rows, size and SHA-256 of every file, the settings' % 'manifest.json',
        '  %-18s checks every file (Windows PowerShell)' % 'verify.ps1',
        '  %-18s checks every file (Linux, macOS, Git Bash)' % 'verify.sh',
        '  %-18s checksums for sha256sum -c' % 'sha256.txt',
        '',
        'To check the files: powershell -ExecutionPolicy Bypass -File .\\verify.ps1   or   sh verify.sh   or   splunk-export verify <folder>',
        '',
    ]
    return '\n'.join(l for l in lines if l is not None)


# ----------------------------------------------------------------------------
# Orchestration
# ----------------------------------------------------------------------------

class Exporter:
    def __init__(self, args, quiet=False):
        self.a = args
        self.quiet = quiet
        self.t0 = time.time()

    def manifest_path(self):
        return os.path.join(self.a.out, 'manifest.json')

    def save(self, m):
        tmp = self.manifest_path() + '.tmp'
        with open(tmp, 'w') as f:
            json.dump(m, f, indent=1)
        os.replace(tmp, self.manifest_path())

    def fingerprint(self):
        a = self.a
        return {'search': a.search, 'sid': a.sid, 'earliest': a.earliest, 'latest': a.latest, 'slice': a.slice,
                'format': a.format, 'gzip': a.gzip, 'split_size': a.split_size, 'split_rows': a.split_rows,
                'fields': a.fields, 'keep_internal': a.keep_internal, 'all_fields': a.all_fields,
                'app': a.app, 'prefix': a.prefix, 'time_format': a.time_format, 'bom': a.bom}

    def load_or_plan(self, client):
        os.makedirs(self.a.out, exist_ok=True)
        if os.path.exists(self.manifest_path()) and not self.a.restart:
            with open(self.manifest_path()) as f:
                m = json.load(f)
            old = dict(m.get('config') or {})
            old.setdefault('sid', None)  # manifests written by 1.x
            old.setdefault('time_format', 'iso')  # and by 2.3 and earlier
            old.setdefault('bom', False)
            if old != self.fingerprint():
                raise SystemExit('error: %s holds an export with different settings. Use the same arguments to '
                                 'resume, a different --out, or --restart to start over.' % self.a.out)
            done = sum(1 for s in m['slices'] if s['status'] == 'done')
            log('Resuming: %d/%d slices already done' % (done, len(m['slices'])))
            return m
        if self.a.restart and os.path.exists(self.manifest_path()):
            with open(self.manifest_path()) as f:
                old = json.load(f)
            for s in old.get('slices', []):
                for p in s.get('parts', []):
                    try:
                        os.remove(os.path.join(self.a.out, p['file']))
                    except OSError:
                        pass
        m = {'tool': 'splunk_export.py', 'version': VERSION, 'config': self.fingerprint(),
             'complete': False, 'started': iso(time.time())}
        if self.a.sid:
            m['range'] = None
            m['slices'] = [{'n': 1, 'sid': self.a.sid, 'status': 'pending', 'rows': 0, 'parts': []}]
            log('Exporting the results of existing job %s' % self.a.sid)
        else:
            lo, hi = retry(lambda: client.resolve_range(self.a.earliest, self.a.latest), self.a.retries)
            if lo <= 0:
                raise SystemExit('error: the time range needs a bounded earliest time (got all time); set --earliest')
            slices = plan_slices(lo, hi, self.a.slice)
            log('Time range %s -> %s, %d slice(s)' % (iso(lo), iso(hi), len(slices)))
            m['range'] = [lo, hi]
            m['slices'] = [{'n': i + 1, 'earliest': e, 'latest': l, 'status': 'pending', 'rows': 0, 'parts': []}
                           for i, (e, l) in enumerate(slices)]
        self.save(m)
        return m

    def run(self):
        a = self.a
        client = Client.from_args(a)
        m = self.load_or_plan(client)
        # Leftovers of unfinished slices (from a crash or Ctrl-C) are removed and redone.
        prefixes = tuple('%s_s%05d_' % (a.prefix, s['n']) for s in m['slices'] if s['status'] != 'done')
        if prefixes:
            for name in os.listdir(a.out):
                if name.startswith(prefixes):
                    os.remove(os.path.join(a.out, name))
        for s in m['slices']:
            if s['status'] != 'done':
                s.update(status='pending', rows=0, parts=[])
                s.pop('error', None)
        todo = [s for s in m['slices'] if s['status'] != 'done']
        total = len(m['slices'])
        state = {'done': total - len(todo), 'rows_done': sum(s['rows'] for s in m['slices'] if s['status'] == 'done'),
                 'disk': sum(p['bytes'] for s in m['slices'] for p in s['parts']), 'start_done': total - len(todo)}
        failed = []
        ctx = multiprocessing.get_context('spawn')
        stop = ctx.Event()
        live_rows = ctx.Value('q', 0)
        logq = ctx.Queue()
        finished = threading.Event()
        printer = threading.Thread(target=self._print_logs, args=(logq, finished), daemon=True)
        printer.start()
        reporter = threading.Thread(target=self._report, args=(state, total, live_rows, finished), daemon=True)
        reporter.start()
        pool = concurrent.futures.ProcessPoolExecutor(
            max_workers=max(1, min(a.parallel, len(todo) or 1)), mp_context=ctx,
            initializer=_worker_init, initargs=(a, stop, live_rows, logq, os.getpid()))
        interrupted = False
        try:
            futs = {pool.submit(export_slice, s): s for s in todo}
            for fut in concurrent.futures.as_completed(futs):
                s = futs[fut]
                try:
                    rows, parts = fut.result()
                except (Stopped, concurrent.futures.CancelledError):
                    continue
                except SplunkError as e:
                    s['status'] = 'failed'
                    s['error'] = str(e)
                    failed.append(s)
                    log('slice %d FAILED: %s' % (s['n'], e))
                except concurrent.futures.process.BrokenProcessPool as e:
                    raise SystemExit('error: a worker process died (%s). Re-run the same command to resume.' % e)
                else:
                    s.update(status='done', rows=rows, parts=parts)
                    state['done'] += 1
                    state['rows_done'] += rows
                    state['disk'] += sum(p['bytes'] for p in parts)
                    with live_rows.get_lock():
                        live_rows.value -= rows
                self.save(m)
        except KeyboardInterrupt:
            interrupted = True
            stop.set()
            log('Interrupted: stopping workers. Finished slices are saved; re-run the same command to resume.')
        finally:
            stop.set()
            procs = list((getattr(pool, '_processes', None) or {}).values())
            pool.shutdown(wait=False, cancel_futures=True)
            # Give workers a moment to notice the stop flag, then make sure they are gone.
            deadline = time.time() + 15
            for p in procs:
                p.join(max(0.1, deadline - time.time()))
            for p in procs:
                if p.is_alive():
                    p.terminate()
            self.save(m)
            finished.set()
            reporter.join(1)
            printer.join(2)
        if interrupted:
            return 130
        rows = sum(s['rows'] for s in m['slices'])
        files = sum(len(s['parts']) for s in m['slices'])
        size = sum(p['bytes'] for s in m['slices'] for p in s['parts'])
        raw = sum(p['bytes_uncompressed'] for s in m['slices'] for p in s['parts'])
        m.update(complete=not failed, rows=rows, files=files, bytes=size, bytes_uncompressed=raw, finished=iso(time.time()))
        self.save(m)
        extras = ('verify.ps1', 'verify.sh', 'sha256.txt', 'summary.txt')
        if failed:
            for name in extras:   # never leave files that describe another state
                if os.path.exists(os.path.join(self.a.out, name)):
                    os.remove(os.path.join(self.a.out, name))
        else:
            # Check the files without this tool (present, right size, right SHA-256), and describe the export.
            parts = [p for s in m['slices'] for p in s['parts']]
            texts = {
                'verify.ps1': build_verify_script('verify.ps1', parts, finished=m.get('finished'), part_pattern=self.a.prefix + '_s*'),
                'verify.sh': build_verify_sh('verify.sh', parts, finished=m.get('finished'), part_pattern=self.a.prefix + '_s*'),
                'sha256.txt': ''.join('%s  %s\n' % (p['sha256'], p['file']) for p in parts),
                'summary.txt': build_summary(m, self.a, who_am_i(client)),
            }
            for name in extras:
                try:
                    with open(os.path.join(self.a.out, name), 'w', newline='', encoding='utf-8') as f:
                        f.write(texts[name])
                except OSError as e:
                    log('could not write %s: %s' % (name, e))
        el = time.time() - self.t0
        log('%s: %s rows, %d file(s), %s on disk (%s uncompressed), %s, %s rows/s' % (
            'Done' if not failed else 'Finished with %d failed slice(s); re-run to retry them' % len(failed),
            format(rows, ','), files, fmt_bytes(size), fmt_bytes(raw), fmt_secs(el),
            format(int((rows - 0) / max(el, 1e-9)), ',')))
        self.result = {'rows': rows, 'files': files, 'bytes': size, 'bytes_uncompressed': raw, 'seconds': el,
                       'slices': total, 'failed': len(failed)}
        return 0 if not failed else 2

    @staticmethod
    def _print_logs(q, finished):
        while True:
            try:
                print(q.get(timeout=0.2), file=sys.stderr, flush=True)
            except Exception:
                if finished.is_set():
                    break

    def _report(self, state, total, live_rows, finished):
        if self.quiet or (not sys.stderr.isatty() and not self.a.progress):
            return
        interval = self.a.progress_interval
        while not finished.wait(interval):
            el = time.time() - self.t0
            rows = state['rows_done'] + live_rows.value
            done_now = state['done'] - state['start_done']
            todo = total - state['start_done']
            eta = ''
            if done_now:
                frac = done_now / todo
                eta = ', ETA %s' % fmt_secs(el / frac - el)
            log('progress: %d/%d slices, %s rows (%s rows/s), %s written%s' % (
                state['done'], total, format(rows, ','), format(int(rows / max(el, 1e-9)), ','), fmt_bytes(state['disk']), eta))


# ----------------------------------------------------------------------------
# estimate / verify
# ----------------------------------------------------------------------------

def cmd_estimate(a):
    """Pilot-export a sample window with the real settings, then extrapolate."""
    client = Client.from_args(a)
    lo, hi = retry(lambda: client.resolve_range(a.earliest, a.latest), a.retries)
    if lo <= 0:
        raise SystemExit('error: the time range needs a bounded earliest time; set --earliest')
    span = hi - lo
    sample = min(a.sample, span)
    tmp = tempfile.mkdtemp(prefix='splunk-export-estimate-')
    try:
        s_lo = hi - sample if a.sample_at == 'end' else lo + (span - sample) / 2
        b = argparse.Namespace(**vars(a))
        b.out, b.restart, b.progress, b.earliest, b.latest = tmp, True, False, fmt_epoch(s_lo), fmt_epoch(s_lo + sample)
        log('Pilot: exporting %s of data (%s -> %s) with the same settings...' % (
            fmt_secs(sample), iso(s_lo), iso(s_lo + sample)))
        ex = Exporter(b, quiet=True)
        rc = ex.run()
        if rc:
            raise SystemExit('error: the pilot export failed (exit %d)' % rc)
        r = ex.result
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    factor = span / sample
    slices_total = len(plan_slices(lo, hi, a.slice))
    slices_sample = max(1, r['slices'])
    waves_sample = -(-slices_sample // a.parallel)
    waves_total = -(-slices_total // a.parallel)
    est_time = r['seconds'] / waves_sample * waves_total
    est_raw = r['bytes_uncompressed'] * factor
    est = {
        'range': [iso(lo), iso(hi)], 'sample_seconds': sample, 'sample_rows': r['rows'],
        'sample_export_seconds': round(r['seconds'], 1),
        'estimated_rows': int(r['rows'] * factor),
        'estimated_bytes_uncompressed': int(est_raw),
        'estimated_bytes_on_disk': int(r['bytes'] * factor),
        # Each slice writes its own files, so every slice ends with a partly filled one.
        'estimated_files': slices_total * max(1, int(-(-(est_raw / slices_total) // a.split_size))) if a.split_size else slices_total,
        'slices': slices_total,
        'estimated_seconds': int(est_time),
    }
    rows_per_slice = r['rows'] / slices_sample
    print('\nEstimate for %s -> %s (%s of data, extrapolated from a %s pilot):' % (
        est['range'][0], est['range'][1], fmt_secs(span), fmt_secs(sample)))
    print('  rows              ~%s' % format(est['estimated_rows'], ','))
    print('  size              ~%s uncompressed, ~%s on disk (%s%s)' % (
        fmt_bytes(est_raw), fmt_bytes(est['estimated_bytes_on_disk']), a.format, ', gzip' if a.gzip else ''))
    print('  slices            %s x %s, ~%s rows each' % (format(slices_total, ','), fmt_secs(a.slice) if a.slice else 'all',
                                                          format(int(rows_per_slice), ',')))
    print('  files             ~%s at --split-size %s' % (format(est['estimated_files'], ','), fmt_bytes(a.split_size)))
    print('  time              ~%s with --parallel %d (pilot took %s)' % (fmt_secs(est_time), a.parallel, fmt_secs(r['seconds'])))
    if r['rows'] == 0:
        print('  NOTE: the pilot returned no rows; check the search and time range, or use --sample-at middle.')
    if a.json:
        print(json.dumps(est))
    return 0


def cmd_verify(a):
    """Check an export directory against its manifest."""
    path = os.path.join(a.dir, 'manifest.json')
    try:
        with open(path) as f:
            m = json.load(f)
    except (OSError, ValueError) as e:
        raise SystemExit('error: cannot read %s: %s' % (path, e))
    problems = []
    if not m.get('complete'):
        bad = [s['n'] for s in m['slices'] if s['status'] != 'done']
        problems.append('export is not complete: %d slice(s) not done (e.g. %s). Re-run the export command to finish it.'
                        % (len(bad), bad[:5]))
    listed = set()
    rows_total = files = size_total = 0
    for s in m['slices']:
        if s['status'] != 'done':
            continue
        slice_rows = 0
        for p in s['parts']:
            files += 1
            listed.add(p['file'])
            fp = os.path.join(a.dir, p['file'])
            if not os.path.exists(fp):
                problems.append('%s: missing' % p['file'])
                continue
            size = os.path.getsize(fp)
            size_total += size
            if size != p['bytes']:
                problems.append('%s: %d bytes, manifest says %d' % (p['file'], size, p['bytes']))
                continue
            sha = hashlib.sha256()
            with open(fp, 'rb') as f:
                for chunk in iter(lambda: f.read(1 << 20), b''):
                    sha.update(chunk)
            if sha.hexdigest() != p['sha256']:
                problems.append('%s: SHA-256 mismatch (file changed or corrupt)' % p['file'])
                continue
            if a.rows:
                opener = gzip.open if fp.endswith('.gz') else open
                try:
                    with opener(fp, 'rt', encoding='utf-8-sig', newline='') as f:
                        if '.csv' in fp:
                            n = sum(1 for _ in csv.reader(f)) - 1
                        elif '.tsv' in fp:
                            n = sum(1 for line in f if line.strip()) - 1
                        else:
                            n = sum(1 for line in f if line.strip())
                except (OSError, EOFError, csv.Error) as e:
                    problems.append('%s: unreadable (%s)' % (p['file'], e))
                    continue
                if n != p['rows']:
                    problems.append('%s: %d rows, manifest says %d' % (p['file'], n, p['rows']))
            slice_rows += p['rows']
        if slice_rows != s['rows']:
            problems.append('slice %d: parts hold %d rows, slice says %d' % (s['n'], slice_rows, s['rows']))
        rows_total += slice_rows
    extra = sorted(n for n in os.listdir(a.dir) if n not in listed and n != 'manifest.json'
                   and n.startswith(m['config']['prefix'] + '_s'))
    if extra:
        problems.append('%d file(s) not in the manifest (leftovers of an interrupted run?): %s' % (len(extra), extra[:5]))
    print('%s: %d file(s), %s rows, %s on disk%s' % (a.dir, files, format(rows_total, ','), fmt_bytes(size_total),
                                                     ', rows re-counted' if a.rows else ''))
    for p in problems[:50]:
        print('  PROBLEM: ' + p)
    if len(problems) > 50:
        print('  ... and %d more' % (len(problems) - 50))
    print('OK' if not problems else 'FAILED (%d problem(s))' % len(problems))
    return 0 if not problems else 1


# ----------------------------------------------------------------------------
# CLI
# ----------------------------------------------------------------------------

def _add_connection(p):
    g = p.add_argument_group('connection')
    g.add_argument('--url', default=os.environ.get('SPLUNK_URL'), help='splunkd URL, e.g. https://acme.splunkcloud.com:8089 (env SPLUNK_URL)')
    g.add_argument('--token', default=os.environ.get('SPLUNK_TOKEN'), help='authentication token (env SPLUNK_TOKEN)')
    g.add_argument('--username', default=os.environ.get('SPLUNK_USERNAME'), help='(env SPLUNK_USERNAME)')
    g.add_argument('--password', default=os.environ.get('SPLUNK_PASSWORD'), help='(env SPLUNK_PASSWORD)')
    g.add_argument('--app', default='search', help='app context for macros/lookups (default: search)')
    g.add_argument('--ca-bundle', help='CA bundle for verifying the server certificate')
    g.add_argument('--insecure', action='store_true', help='do not verify TLS certificates (self-signed test servers only)')
    g.add_argument('--timeout', type=float, default=300, help='seconds without data before a connection counts as stalled and is retried (default 300)')


def _add_search(p, estimate=False):
    g = p.add_argument_group('search')
    s = g.add_mutually_exclusive_group(required=True)
    s.add_argument('--search', help='SPL to run')
    s.add_argument('--search-file', help='read the SPL from a file')
    if not estimate:
        s.add_argument('--sid', help='export the results of this existing (finished) search job instead')
    g.add_argument('--earliest', help='earliest time, e.g. -5d@d or 2024-01-01T00:00:00 (required with --search)')
    g.add_argument('--latest', default='now', help='latest time (default now)')
    g.add_argument('--slice', type=parse_duration, default=3600, help='time slice size, e.g. 15m, 1h; 0 = one search (default 1h)')
    g.add_argument('--parallel', type=int, default=4, help='slices exported at once, each in its own process (default 4; mind your search quota)')
    g.add_argument('--all-fields', action='store_true', help='extract all fields (rf=*)')
    g.add_argument('--retries', type=int, default=4, help='retries per slice on network/server errors (default 4)')
    g.add_argument('--retry-base', type=float, default=2, help=argparse.SUPPRESS)  # first backoff delay (s); doubles


def _add_output(p, estimate=False):
    g = p.add_argument_group('output')
    if not estimate:
        g.add_argument('--out', required=True, help='output directory (holds part files and manifest.json)')
        g.add_argument('--prefix', default='export', help='file name prefix (default export)')
    g.add_argument('--format', choices=('csv', 'tsv', 'jsonl'), default='csv')
    g.add_argument('--time-format', choices=('iso', 'epoch'), default='iso', help='_time as Splunk returns it (iso, default) or as epoch seconds')
    g.add_argument('--bom', action='store_true', help='CSV/TSV: start each file with a UTF-8 byte order mark, so Excel reads it as UTF-8')
    g.add_argument('--no-gzip', dest='gzip', action='store_false', help='write uncompressed files')
    g.add_argument('--gzip-level', type=int, choices=range(1, 10), default=6, metavar='1-9',
                   help='gzip effort: 1 = fastest, 9 = smallest (default 6)')
    g.add_argument('--split-size', type=parse_size, default=parse_size('1GB'), help='roll to a new file after this many uncompressed bytes (default 1GB, 0 = off)')
    g.add_argument('--split-rows', type=int, default=0, help='roll to a new file after this many rows (0 = off)')
    g.add_argument('--fields', type=lambda v: [x.strip() for x in v.split(',') if x.strip()], help='comma-separated fields: fixed columns, everything else dropped')
    g.add_argument('--keep-internal', action='store_true', help='keep internal fields (_bkt, _cd, _si, ...)')
    g.add_argument('--schema-lookahead', type=int, default=10000, help=argparse.SUPPRESS)
    if not estimate:
        g.add_argument('--restart', action='store_true', help='discard a previous export in --out and start over')
        g.add_argument('--dry-run', action='store_true', help='show the slices and exit')
        g.add_argument('--progress', action='store_true', help='print progress even when stderr is not a terminal')
        g.add_argument('--progress-interval', type=float, default=10, help='seconds between progress lines (default 10)')


def build_parser():
    p = argparse.ArgumentParser(description=__doc__.split('\n\n')[0],
                                formatter_class=argparse.RawDescriptionHelpFormatter,
                                epilog='Run "%(prog)s <command> -h" for the options of each command.\n\n' + __doc__.split('Example:')[1])
    p.add_argument('--version', action='version', version='%(prog)s ' + VERSION)
    sub = p.add_subparsers(dest='command')
    e = sub.add_parser('export', help='run the export (default command)', formatter_class=argparse.RawDescriptionHelpFormatter)
    _add_connection(e)
    _add_search(e)
    _add_output(e)
    es = sub.add_parser('estimate', help='pilot-export a sample and extrapolate rows, size and time')
    _add_connection(es)
    _add_search(es, estimate=True)
    _add_output(es, estimate=True)
    es.add_argument('--sample', type=parse_duration, default=3600, help='how much data to pilot-export (default 1h)')
    es.add_argument('--sample-at', choices=('end', 'middle'), default='end', help='where in the range to take the sample (default end)')
    es.add_argument('--json', action='store_true', help='also print the estimate as JSON')
    v = sub.add_parser('verify', help='check an export directory against its manifest')
    v.add_argument('dir', help='export directory (the --out of the export)')
    v.add_argument('--rows', action='store_true', help='also decompress every file and re-count its rows (slower)')
    return p


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] not in ('export', 'estimate', 'verify', '-h', '--help', '--version'):
        argv.insert(0, 'export')  # 1.x command lines keep working
    # Splunk relative times start with "-" (e.g. -7d@d), which argparse would
    # take for an option: glue them to their flag.
    for i in range(len(argv) - 2, -1, -1):
        if argv[i] in ('--earliest', '--latest') and argv[i + 1].startswith('-'):
            argv[i:i + 2] = ['%s=%s' % (argv[i], argv[i + 1])]
    p = build_parser()
    a = p.parse_args(argv)
    if not a.command:
        p.print_help()
        return 2
    if a.command == 'verify':
        return cmd_verify(a)

    if not a.url:
        p.error('--url (or SPLUNK_URL) is required')
    if a.search_file:
        with open(a.search_file) as f:
            a.search = f.read()
    if getattr(a, 'sid', None):
        a.search, a.earliest, a.latest, a.slice = None, None, None, 0
    else:
        a.sid = None
        if not a.earliest:
            p.error('--earliest is required with --search')
        a.search = normalize_search(a.search)
    a.parallel = max(1, a.parallel)
    if a.insecure:
        log('WARNING: TLS certificate verification is disabled')
    if a.search and a.slice and TRANSFORMING_RE.search(a.search):
        log('WARNING: the search looks like it has a transforming/ordering command. Each slice is a separate '
            'search, so stats/sort/dedup/head are computed per slice. Use --slice 0 for one global result.')

    if a.command == 'estimate':
        a.sid, a.prefix = None, 'estimate'
        return cmd_estimate(a)

    a.prefix = re.sub(r'[^A-Za-z0-9._-]+', '_', a.prefix)
    if a.dry_run:
        client = Client.from_args(a)
        lo, hi = client.resolve_range(a.earliest, a.latest)
        for i, (e, l) in enumerate(plan_slices(lo, hi, a.slice)):
            print('%5d  %s  %s' % (i + 1, iso(e), iso(l)))
        return 0
    prev = signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    try:
        return Exporter(a).run()
    except KeyboardInterrupt:
        return 130
    finally:
        signal.signal(signal.SIGTERM, prev)


if __name__ == '__main__':
    sys.exit(main())
