#!/usr/bin/env python3
"""splunk_export.py - export very large Splunk search results to split files.

Uses the streaming export endpoint (/services/search/v2/jobs/export), which
sends results as the search produces them. It does not store them in a
search job first, so the job's max_count and the results endpoint's
maxresultrows limits do not apply.

* The time range is cut into slices; slices run in parallel (--parallel).
* Each slice is written to its own part files, which roll over by size or
  row count (--split-size / --split-rows) and are gzipped by default.
* Progress is checkpointed per slice in <out>/manifest.json. Re-running the
  same command resumes: finished slices are kept and unfinished ones are
  redone. A failed slice is retried with backoff.
* Every file gets a SHA-256 and a row count in the manifest.

Only the Python 3.8+ standard library is needed.

On Splunk Cloud the REST API (port 8089) must be enabled for your source IP
(Admin Config Service "search-api" allow list), and you need an
authentication token (Settings > Tokens).

Example:
  export SPLUNK_TOKEN=...
  python3 splunk_export.py --url https://acme.splunkcloud.com:8089 \\
      --search 'index=web sourcetype=access_combined' \\
      --earliest -30d@d --latest @d --slice 1h --parallel 4 \\
      --format csv --split-size 1GB --out ./web_export
"""
import argparse
import base64
import concurrent.futures
import csv
import gzip
import hashlib
import io
import json
import os
import re
import signal
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

VERSION = '1.0.0'
INTERNAL_KEEP = {'_time', '_raw'}
TRANSFORMING_RE = re.compile(r'\|\s*(stats|chart|timechart|top|rare|dedup|sort|head|tail|transaction|eventstats|streamstats|join|append|appendcols|tstats|inputlookup|rest|dbinspect|metadata|geostats|xyseries|untable)\b', re.I)
SCHEMA_LOOKAHEAD = 10000  # CSV: buffer this many rows to discover columns before writing a header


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


# ----------------------------------------------------------------------------
# REST client
# ----------------------------------------------------------------------------

class SplunkError(Exception):
    def __init__(self, msg, retryable=False):
        super().__init__(msg)
        self.retryable = retryable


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

    def open(self, method, path, params):
        data = urllib.parse.urlencode(params, doseq=True).encode()
        req = urllib.request.Request(self.base + self.ns + path, data=data if method == 'POST' else None, method=method)
        req.add_header('Authorization', self.auth)
        req.add_header('User-Agent', 'splunk-large-export/' + VERSION)
        if method == 'POST':
            req.add_header('Content-Type', 'application/x-www-form-urlencoded')
        try:
            return urllib.request.urlopen(req, timeout=self.timeout, context=self.ctx)
        except urllib.error.HTTPError as e:
            body = e.read().decode('utf-8', 'replace')
            try:
                msg = '; '.join(m.get('text', '') for m in json.loads(body).get('messages', []))
            except ValueError:
                msg = re.sub(r'\s+', ' ', body)[:300]
            raise SplunkError('HTTP %d on %s: %s' % (e.code, path, msg), retryable=e.code >= 500 or e.code == 429) from None
        except (urllib.error.URLError, OSError) as e:
            raise SplunkError('connection error on %s: %s' % (path, getattr(e, 'reason', e)), retryable=True) from None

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


def iter_json_stream(resp, chunk_size=1 << 20):
    """Parse a stream of concatenated / newline-delimited JSON objects."""
    dec = json.JSONDecoder()
    reader = io.TextIOWrapper(resp, encoding='utf-8', errors='replace', newline='')
    buf = ''
    while True:
        try:
            data = reader.read(chunk_size)
        except Exception as e:  # http.client.IncompleteRead, ConnectionReset...
            raise SplunkError('stream interrupted: %s' % e, retryable=True) from None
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


class SliceWriter:
    """Writes one slice's rows into rolling part files."""

    def __init__(self, out_dir, prefix, slice_no, fmt, gz, max_bytes, max_rows, fields, drop_internal):
        self.out_dir, self.prefix, self.slice_no = out_dir, prefix, slice_no
        self.fmt, self.gz, self.max_bytes, self.max_rows = fmt, gz, max_bytes, max_rows
        self.fixed = list(fields) if fields else None
        self.drop_internal = drop_internal
        self.parts = []
        self.cur = None
        self.header = None
        self.pending = []  # CSV schema look-ahead buffer
        self.rowbuf = io.StringIO()
        self.csvw = csv.writer(self.rowbuf, lineterminator='\n')

    def _name(self, n):
        ext = '.csv' if self.fmt == 'csv' else '.jsonl'
        return '%s_s%05d_p%03d%s%s' % (self.prefix, self.slice_no, n, ext, '.gz' if self.gz else '')

    def _keep(self, k):
        return not (self.drop_internal and k.startswith('_') and k not in INTERNAL_KEEP)

    def _open(self):
        name = self._name(len(self.parts) + 1)
        raw = HashingFile(os.path.join(self.out_dir, name + '.tmp'))
        stream = gzip.GzipFile(filename='', mode='wb', fileobj=raw, compresslevel=6, mtime=0) if self.gz else raw
        self.cur = {'name': name, 'raw': raw, 'stream': stream, 'rows': 0, 'bytes': 0}
        if self.fmt == 'csv':
            self._write_bytes(self._csv_line(self.header))

    def _close(self):
        c = self.cur
        if not c:
            return
        if c['stream'] is not c['raw']:
            c['stream'].close()
        c['raw'].close()
        os.replace(os.path.join(self.out_dir, c['name'] + '.tmp'), os.path.join(self.out_dir, c['name']))
        self.parts.append({'file': c['name'], 'rows': c['rows'], 'bytes_uncompressed': c['bytes'],
                           'bytes': c['raw'].size, 'sha256': c['raw'].sha.hexdigest()})
        self.cur = None

    def _write_bytes(self, b):
        self.cur['stream'].write(b)
        self.cur['bytes'] += len(b)

    def _csv_line(self, values):
        self.csvw.writerow(values)
        s = self.rowbuf.getvalue()
        self.rowbuf.seek(0)
        self.rowbuf.truncate()
        return s.encode('utf-8')

    @staticmethod
    def _cell(v):
        if v is None:
            return ''
        if isinstance(v, list):
            return '\n'.join(str(x) for x in v)
        return v

    def _emit(self, line):
        c = self.cur
        if c and c['rows'] and ((self.max_rows and c['rows'] >= self.max_rows) or
                                (self.max_bytes and c['bytes'] + len(line) > self.max_bytes)):
            self._close()
        if not self.cur:
            self._open()
        self._write_bytes(line)
        self.cur['rows'] += 1

    def _emit_csv(self, row):
        self._emit(self._csv_line([self._cell(row.get(k)) for k in self.header]))

    def _set_header(self, rows):
        if self.fixed:
            self.header = self.fixed
            return
        cols = []
        seen = set()
        for r in rows:
            for k in r:
                if k not in seen and self._keep(k):
                    seen.add(k)
                    cols.append(k)
        # _time first, _raw last, the rest in first-seen order
        cols.sort(key=lambda k: 0 if k == '_time' else (2 if k == '_raw' else 1))
        self.header = cols

    def add(self, row):
        if self.fmt == 'jsonl':
            if self.fixed:
                obj = {k: row[k] for k in self.fixed if k in row}
            else:
                obj = {k: v for k, v in row.items() if self._keep(k)}
            self._emit((json.dumps(obj, ensure_ascii=False, separators=(',', ':')) + '\n').encode('utf-8'))
            return
        if self.header is None:
            self.pending.append(row)
            if len(self.pending) >= SCHEMA_LOOKAHEAD:
                self._drain()
            return
        if not self.fixed and any(k not in self._header_set and self._keep(k) for k in row):
            # New column: start a new part with the wider header.
            self._close()
            self.header = self.header + [k for k in row if k not in self._header_set and self._keep(k)]
            self._header_set = set(self.header)
        self._emit_csv(row)

    def _drain(self):
        self._set_header(self.pending)
        self._header_set = set(self.header)
        rows, self.pending = self.pending, []
        for r in rows:
            self._emit_csv(r)

    def finish(self):
        if self.fmt == 'csv' and self.header is None and self.pending:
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


# ----------------------------------------------------------------------------
# Orchestration
# ----------------------------------------------------------------------------

class Exporter:
    def __init__(self, client, args):
        self.c = client
        self.a = args
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.rows_done = 0
        self.bytes_done = 0
        self.rows_live = 0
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
        return {'search': a.search, 'earliest': a.earliest, 'latest': a.latest, 'slice': a.slice,
                'format': a.format, 'gzip': a.gzip, 'split_size': a.split_size, 'split_rows': a.split_rows,
                'fields': a.fields, 'keep_internal': a.keep_internal, 'all_fields': a.all_fields,
                'app': a.app, 'prefix': a.prefix}

    def load_or_plan(self):
        os.makedirs(self.a.out, exist_ok=True)
        if os.path.exists(self.manifest_path()) and not self.a.restart:
            with open(self.manifest_path()) as f:
                m = json.load(f)
            if m.get('config') != self.fingerprint():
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
        lo, hi = retry(lambda: self.c.resolve_range(self.a.earliest, self.a.latest), self.a.retries)
        if lo <= 0:
            raise SystemExit('error: the time range needs a bounded earliest time (got all time); set --earliest')
        slices = plan_slices(lo, hi, self.a.slice)
        log('Time range %s -> %s, %d slice(s)' % (iso(lo), iso(hi), len(slices)))
        m = {'tool': 'splunk_export.py', 'version': VERSION, 'config': self.fingerprint(),
             'range': [lo, hi], 'complete': False, 'started': iso(time.time()),
             'slices': [{'n': i + 1, 'earliest': e, 'latest': l, 'status': 'pending', 'rows': 0, 'parts': []}
                        for i, (e, l) in enumerate(slices)]}
        self.save(m)
        return m

    def run_slice(self, s):
        a = self.a
        attempt = 0
        while True:
            attempt += 1
            w = SliceWriter(a.out, a.prefix, s['n'], a.format, a.gzip, a.split_size, a.split_rows,
                            a.fields, not a.keep_internal)
            rows = 0
            try:
                for row in self.c.export(a.search, s['earliest'], s['latest'], a.all_fields):
                    if self.stop.is_set():
                        raise KeyboardInterrupt
                    w.add(row)
                    rows += 1
                    if rows % 5000 == 0:
                        with self.lock:
                            self.rows_live += 5000
                parts = w.finish()
                with self.lock:
                    self.rows_live -= rows - rows % 5000
                    self.rows_done += rows
                    self.bytes_done += sum(p['bytes'] for p in parts)
                return rows, parts
            except SplunkError as e:
                w.discard()
                with self.lock:
                    self.rows_live -= rows - rows % 5000
                if not e.retryable or attempt > a.retries:
                    raise
                delay = min(60, 2 ** attempt)
                log('slice %d: %s; retrying in %ds (attempt %d/%d)' % (s['n'], e, delay, attempt + 1, a.retries + 1))
                if self.stop.wait(delay):
                    raise KeyboardInterrupt
            except BaseException:
                w.discard()
                with self.lock:
                    self.rows_live -= rows - rows % 5000
                raise

    def run(self):
        m = self.load_or_plan()
        # Unfinished slices from an earlier run: remove leftovers and redo.
        for s in m['slices']:
            if s['status'] != 'done':
                for name in os.listdir(self.a.out):
                    if name.startswith('%s_s%05d_' % (self.a.prefix, s['n'])):
                        os.remove(os.path.join(self.a.out, name))
                s.update(status='pending', rows=0, parts=[])
        todo = [s for s in m['slices'] if s['status'] != 'done']
        total = len(m['slices'])
        done_count = total - len(todo)
        failed = []
        progress = threading.Thread(target=self.report, args=(lambda: done_count, total), daemon=True)
        progress.start()
        with concurrent.futures.ThreadPoolExecutor(max_workers=self.a.parallel) as pool:
            futs = {pool.submit(self.run_slice, s): s for s in todo}
            try:
                for fut in concurrent.futures.as_completed(futs):
                    s = futs[fut]
                    try:
                        rows, parts = fut.result()
                    except KeyboardInterrupt:
                        continue
                    except SplunkError as e:
                        s['status'] = 'failed'
                        s['error'] = str(e)
                        failed.append(s)
                        log('slice %d FAILED: %s' % (s['n'], e))
                    else:
                        s.update(status='done', rows=rows, parts=parts)
                        s.pop('error', None)
                        done_count += 1
                    with self.lock:
                        self.save(m)
            except KeyboardInterrupt:
                self.stop.set()
                log('Interrupted; waiting for running slices to stop. Re-run the same command to resume.')
                for f in futs:
                    f.cancel()
                raise
        self.stop.set()
        rows = sum(s['rows'] for s in m['slices'])
        files = sum(len(s['parts']) for s in m['slices'])
        size = sum(p['bytes'] for s in m['slices'] for p in s['parts'])
        m.update(complete=not failed, rows=rows, files=files, bytes=size, finished=iso(time.time()))
        self.save(m)
        log('%s: %s rows, %d file(s), %s on disk, %.0fs' % ('Done' if not failed else 'Finished with %d failed slice(s)' % len(failed),
                                                          format(rows, ','), files, fmt_bytes(size), time.time() - self.t0))
        return 0 if not failed else 2

    def report(self, done_fn, total):
        if not sys.stderr.isatty() and not self.a.progress:
            return
        while not self.stop.wait(5):
            el = time.time() - self.t0
            with self.lock:
                rows = self.rows_done + self.rows_live
                b = self.bytes_done
            log('progress: %d/%d slices, %s rows (%.0f rows/s), %s written' % (done_fn(), total, format(rows, ','), rows / max(el, 1e-9), fmt_bytes(b)))


def retry(fn, tries):
    for attempt in range(tries + 1):
        try:
            return fn()
        except SplunkError as e:
            if not e.retryable or attempt == tries:
                raise
            time.sleep(min(60, 2 ** (attempt + 1)))


def iso(t):
    return time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(t))


def log(msg):
    print('[%s] %s' % (time.strftime('%H:%M:%S'), msg), file=sys.stderr, flush=True)


def main(argv=None):
    p = argparse.ArgumentParser(description='Export large Splunk search results to split, compressed files.',
                                formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__doc__.split('Example:')[1])
    g = p.add_argument_group('connection')
    g.add_argument('--url', default=os.environ.get('SPLUNK_URL'), help='splunkd URL, e.g. https://acme.splunkcloud.com:8089 (env SPLUNK_URL)')
    g.add_argument('--token', default=os.environ.get('SPLUNK_TOKEN'), help='authentication token (env SPLUNK_TOKEN)')
    g.add_argument('--username', default=os.environ.get('SPLUNK_USERNAME'))
    g.add_argument('--password', default=os.environ.get('SPLUNK_PASSWORD'), help='(env SPLUNK_PASSWORD)')
    g.add_argument('--app', default='search', help='app context for macros/lookups (default: search)')
    g.add_argument('--ca-bundle', help='CA bundle for verifying the server certificate')
    g.add_argument('--insecure', action='store_true', help='do not verify TLS certificates (self-signed test servers only)')
    g.add_argument('--timeout', type=float, default=300, help='socket timeout in seconds (default 300)')
    g = p.add_argument_group('search')
    s = g.add_mutually_exclusive_group(required=True)
    s.add_argument('--search', help='SPL to run')
    s.add_argument('--search-file', help='read the SPL from a file')
    g.add_argument('--earliest', required=True, help='earliest time, e.g. -7d@d or 2024-01-01T00:00:00')
    g.add_argument('--latest', default='now', help='latest time (default now)')
    g.add_argument('--slice', type=parse_duration, default=3600, help='time slice size, e.g. 15m, 1h, 1d; 0 = one search (default 1h)')
    g.add_argument('--parallel', type=int, default=4, help='slices exported concurrently (default 4; mind your search quota)')
    g.add_argument('--all-fields', action='store_true', help='extract all fields (rf=*)')
    g.add_argument('--retries', type=int, default=4, help='retries per slice on network/server errors (default 4)')
    g = p.add_argument_group('output')
    g.add_argument('--out', required=True, help='output directory (holds part files and manifest.json)')
    g.add_argument('--prefix', default='export', help='file name prefix (default export)')
    g.add_argument('--format', choices=('csv', 'jsonl'), default='csv')
    g.add_argument('--no-gzip', dest='gzip', action='store_false', help='write uncompressed files')
    g.add_argument('--split-size', type=parse_size, default=parse_size('1GB'), help='roll to a new file after this many uncompressed bytes (default 1GB, 0 = off)')
    g.add_argument('--split-rows', type=int, default=0, help='roll to a new file after this many rows (0 = off)')
    g.add_argument('--fields', type=lambda v: [x.strip() for x in v.split(',') if x.strip()], help='comma-separated fields: fixed columns, everything else dropped')
    g.add_argument('--keep-internal', action='store_true', help='keep internal fields (_bkt, _cd, _si, ...)')
    g.add_argument('--restart', action='store_true', help='discard a previous export in --out and start over')
    g.add_argument('--dry-run', action='store_true', help='show the slices and exit')
    g.add_argument('--progress', action='store_true', help='print progress even when stderr is not a terminal')
    # Splunk relative times start with "-" (e.g. -7d@d), which argparse would
    # take for an option: glue them to their flag.
    argv = list(sys.argv[1:] if argv is None else argv)
    for i in range(len(argv) - 2, -1, -1):
        if argv[i] in ('--earliest', '--latest') and argv[i + 1].startswith('-'):
            argv[i:i + 2] = ['%s=%s' % (argv[i], argv[i + 1])]
    a = p.parse_args(argv)

    if not a.url:
        p.error('--url (or SPLUNK_URL) is required')
    if a.search_file:
        with open(a.search_file) as f:
            a.search = f.read()
    a.search = normalize_search(a.search)
    a.prefix = re.sub(r'[^A-Za-z0-9._-]+', '_', a.prefix)
    a.parallel = max(1, a.parallel)
    if a.insecure:
        log('WARNING: TLS certificate verification is disabled')
    if a.slice and TRANSFORMING_RE.search(a.search):
        log('WARNING: the search looks like it has a transforming/ordering command. Each slice is a separate '
            'search, so stats/sort/dedup/head are computed per slice. Use --slice 0 for one global result.')

    client = Client(a.url, a.token, a.username, a.password, a.app, ca_bundle=a.ca_bundle, insecure=a.insecure, timeout=a.timeout)
    ex = Exporter(client, a)
    if a.dry_run:
        lo, hi = client.resolve_range(a.earliest, a.latest)
        for i, (e, l) in enumerate(plan_slices(lo, hi, a.slice)):
            print('%5d  %s  %s' % (i + 1, iso(e), iso(l)))
        return 0
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    try:
        return ex.run()
    except KeyboardInterrupt:
        return 130


if __name__ == '__main__':
    sys.exit(main())
