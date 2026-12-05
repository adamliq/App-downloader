"""A small fake of the splunkd REST endpoints the exporters use.

It's deterministic: there is one event every STEP seconds (on multiples of
STEP), returned newest-first like Splunk does. Each event has a few normal
fields, a multivalue field, a sparse field, a value that needs CSV quoting,
and some internal fields.

Endpoints (with or without the Splunk Web prefix /<locale>/splunkd/__raw):
  POST {ns}/search/jobs                     normal + oneshot (addinfo only)
  GET  {ns}/search/jobs/<sid>
  GET  {ns}/search/jobs/<sid>/results       output_mode=json_rows, offset/count
  DELETE {ns}/search/jobs/<sid>
  POST {ns}/search/v2/jobs/export           streaming output_mode=json
It also serves the app's dashboard harness for the browser test.
"""
import hashlib
import json
import os
import re
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

STEP = 10
APP_STATIC = os.path.join(os.path.dirname(__file__), '..', 'large_export', 'appserver', 'static')


def parse_time(value, now):
    if value in (None, '', 'now'):
        return now
    if re.fullmatch(r'-?\d+(\.\d+)?', value):
        return float(value)
    m = re.fullmatch(r'-(\d+)([smhd])', value)
    if m:
        return now - int(m.group(1)) * {'s': 1, 'm': 60, 'h': 3600, 'd': 86400}[m.group(2)]
    raise ValueError('mock cannot parse time %r' % value)


# Stress-test knobs, set through GET /_mock?opts=<json>. Defaults keep the
# behaviour the regular tests expect.
DEFAULT_OPTS = {
    'step': STEP,        # seconds between events
    'pad': 0,            # extra bytes appended to _raw
    'noise': 0,          # extra bytes of pseudo-random text in _raw (realistic gzip ratio)
    'weird': False,      # hostile values: unicode, CR/LF, quotes, tabs, leading spaces
    'wide': 0,           # number of extra fields f0..fN on every event
    'drift': 0,          # each event gets one of N rotating field names (schema drift)
    'huge_every': 0,     # every Nth event carries a 1 MB field
    'huge_bytes': 1048576,  # size of that field
    'html_rate': 0.0,    # chance a call answers 200 with an HTML page (SSO sign-in page, proxy error page)
    'busy_dispatches': 0,  # this many dispatches in a row are refused: concurrent search limit reached
    'job_fail_rate': 0.0,  # chance a job ends FAILED (search process died)
    'retry_after': 0,    # 429/503 faults carry Retry-After: N seconds
    'badjson_rate': 0.0, # chance a 200 answer is cut-off JSON
    'outage_after': 0,   # after this many API calls Splunk is down for outage_secs (load balancer 503 pages), and comes back with no jobs
    'outage_secs': 0,
    'status_vanish_rate': 0.0,  # chance a status poll finds the job gone (404)
    'max_body': 0,       # responses larger than this arrive empty (what Chromium does above ~512 MB)
    'gap_hours': 0,      # no events in hours where hour % gap_hours == 0
    'burst': {},         # {"<epoch>": count}: many events with the same timestamp
    'error_rate': 0.0,   # chance of 503/429 on status/results/dispatch
    'reset_rate': 0.0,   # chance of dropping the connection without a response
    'vanish_rate': 0.0,  # chance per results call that the job is gone (404)
    'slow_polls': 1,     # status polls before a job reports DONE
    'seed': 1,
    'density': 1,        # events per timestamp (e.g. 266 per second = 23M per day)
    'stream_reset_rate': 0.0,  # chance an export stream is cut off part-way
    'stream_stall_rate': 0.0,  # chance an export stream stops sending (hangs) part-way
}


def event_times(earliest, latest, opts=None):
    o = opts or DEFAULT_OPTS
    step = o['step']
    t = int(-(-earliest // step) * step)  # ceil to step
    out = []
    gap = o['gap_hours']
    while t < latest:
        if not (gap and (t // 3600) % gap == 0):
            if o['density'] > 1:
                out.extend((t, j) for j in range(o['density']))
            else:
                out.append((t, 0))
        t += step
    for ts, count in o['burst'].items():
        ts = int(ts)
        if earliest <= ts < latest:
            out.extend((ts, j) for j in range(1, int(count) + 1))
    out.sort(reverse=True)  # newest first
    return out


WEIRD = ['caf\u00e9 \U0001F600 \u05e9\u05dc\u05d5\u05dd', 'line1\r\nline2\nline3', '"quoted", and, commas',
         ' leading and trailing ', 'tab\there', '=cmd|calc', '', 'back\\slash \\" mixed']


def make_event(t, opts=None):
    o = opts or DEFAULT_OPTS
    j = 0
    if isinstance(t, tuple):
        t, j = t
    step = o['step']
    n = t // step
    ev = {
        '_time': datetime.fromtimestamp(t, timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.000+00:00'),
        '_raw': 'event %d status=%d msg="hello, \"world\""' % (n, 200 + n % 3),
        'host': 'web-%02d' % (n % 4),
        'status': str(200 + n % 3),
        'seq': str(n),
        'mv': ['a%d' % (n % 5), 'b%d' % (n % 7)],
        '_bkt': 'main~1~X', '_cd': '1:%d' % n, '_si': ['idx', 'main'], '_serial': str(n),
    }
    if n % 5 == 0:
        ev['sparse'] = 'x' * (n % 3 + 1)
    if o.get('density', 1) > 1:
        ev['seq'] = str(n * o['density'] + j)
    elif j:
        ev['seq'] = '%d.%d' % (n, j)
    if o is DEFAULT_OPTS:
        return ev
    if o['pad']:
        ev['_raw'] += ' pad=' + ('%d' % n * (o['pad'] // len(str(n)) + 1))[:o['pad']]
    if o.get('noise'):
        h = hashlib.md5(b'%d.%d' % (n, j)).hexdigest()
        ev['_raw'] += ' sid=' + (h * (o['noise'] // 32 + 1))[:o['noise']]
    if o['weird']:
        ev['weird'] = WEIRD[n % len(WEIRD)]
        ev['_raw'] += ' ' + WEIRD[(n + 3) % len(WEIRD)]
        ev['mv'] = ev['mv'] + [WEIRD[(n + 1) % len(WEIRD)]]
    for i in range(o['wide']):
        ev['f%d' % i] = '%d_%d' % (i, n)
    if o['drift']:
        ev['drift_%d' % (n % o['drift'])] = str(n)
    if o['huge_every'] and n % o['huge_every'] == 0:
        ev['huge'] = ('%d ' % n) * (o['huge_bytes'] // (len(str(n)) + 1))
    return ev


class LazyTimes:
    """The newest-first event list of a time range, computed by index instead of
    materialized (uniform data only: no gaps or bursts)."""

    def __init__(self, earliest, latest, n, opts):
        step = opts['step']
        first = int(-(-earliest // step) * step)
        count = max(0, int(-(-(latest - first) // step)))
        self.last = first + (count - 1) * step
        self.step, self.d = step, max(1, opts['density'])
        self.n = min(n, count * self.d)

    def __len__(self):
        return self.n

    def __getitem__(self, sl):
        d, last, step = self.d, self.last, self.step
        return [(last - (i // d) * step, d - 1 - i % d) for i in range(*sl.indices(self.n))]


def stateless_job(sid):
    m = re.fullmatch(r'mockf_([\d.]+)_([\d.]+)_(\d+)_(\d)', sid)
    if not m:
        return None
    e, l, n, fin = float(m.group(1)), float(m.group(2)), int(m.group(3)), m.group(4) == '1'
    o = STATE.opts
    if o['gap_hours'] or o['burst']:
        times = event_times(e, l, o)[:n]
    else:
        times = LazyTimes(e, l, n, o)
    return {'times': times, 'polls': 10 ** 6, 'finalized': fin}


class State:
    def __init__(self):
        self.lock = threading.Lock()
        self.jobs = {}
        self.counter = 0
        self.now = 1_700_000_000.0
        self.maxresultrows = 1000
        self.job_cap = None              # emulate a server-side cap (auto-finalize)
        self.fail_export_once = set()    # earliest times whose export breaks once
        self.fail_results_once = 0       # number of 503s to return from /results
        self.require_csrf = True
        self.requests = []
        self.deleted = set()
        self.touches = []
        self.lose_dispatch = 0
        self.opts = dict(DEFAULT_OPTS)
        self.fork = False
        import random
        self.rng = random.Random(1)
        self.faults = {'error': 0, 'reset': 0, 'vanish': 0}
        self.blobs = {}     # Azure-like blob store: name -> bytes
        self.blocks = {}    # (name, block id) -> bytes, not yet committed


STATE = State()


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):  # keep test output quiet
        pass

    def handle(self):
        try:
            super().handle()
        except (ConnectionResetError, BrokenPipeError):   # the client went away (a pause, a closed tab)
            pass

    # -- helpers -------------------------------------------------------
    def _send(self, code, obj, ctype='application/json'):
        body = obj if isinstance(obj, bytes) else json.dumps(obj).encode()
        # Chromium gives an empty body, with no error, for a response over ~512 MB.
        if STATE.opts.get('max_body') and len(body) > STATE.opts['max_body'] and code == 200:
            body = b''
        self.send_response(code)
        self.send_header('Content-Type', ctype)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _err(self, code, text):
        self._send(code, {'messages': [{'type': 'ERROR', 'text': text}]})

    def _params(self):
        q = parse_qs(urlparse(self.path).query)
        if self.command == 'POST':
            length = int(self.headers.get('Content-Length') or 0)
            q.update(parse_qs(self.rfile.read(length).decode()))
        return {k: (v if len(v) > 1 else v[0]) for k, v in q.items()}

    def _route(self):
        path = urlparse(self.path).path
        web = re.match(r'^/[^/]+/splunkd/__raw(/.*)$', path)
        if web:
            # Splunk Web proxy: cookie session + CSRF header on writes.
            if STATE.require_csrf and self.command in ('POST', 'DELETE') and self.headers.get('X-Splunk-Form-Key') != 'csrf123':
                return None, 'csrf'
            path = web.group(1)
        else:
            auth = self.headers.get('Authorization', '')
            if not (auth.startswith('Bearer ') or auth.startswith('Basic ') or auth.startswith('Splunk ')):
                return None, 'auth'
        m = re.match(r'^/(?:services|servicesNS/[^/]+/[^/]+)/(.*)$', path)
        return (m.group(1) if m else None), None

    # -- verbs ---------------------------------------------------------
    def do_GET(self):
        path = urlparse(self.path).path
        if path.startswith('/_blob/'):
            return self._blob()
        if path == '/_mock':
            return self._control()
        if path.startswith('/static/'):
            return self._static(path[len('/static/'):])
        if '/app/large_export/' in path:
            return self._harness()
        self._api()

    def do_POST(self):
        self._api()

    def do_DELETE(self):
        if urlparse(self.path).path.startswith('/_blob/'):
            return self._blob()
        self._api()

    def do_PUT(self):
        if urlparse(self.path).path.startswith('/_blob/'):
            return self._blob()
        self._err(405, 'method not allowed')

    def _blob(self):
        """A small fake of Azure Blob storage with a container SAS (sig=testsig): Put Blob, Put Block,
        Put Block List, Delete Blob, Get Blob. Opts: blob_error_rate (503 ServerBusy)."""
        from urllib.parse import unquote
        u = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        name = unquote(u.path[len('/_blob/'):])
        length = int(self.headers.get('Content-Length') or 0)
        try:
            body = self.rfile.read(length) if length else b''
        except OSError:   # the client gave up (a paused upload)
            self.close_connection = True
            return

        def xml(code, c):
            return self._send(code, ('<?xml version="1.0" encoding="utf-8"?><Error><Code>%s</Code><Message>%s</Message></Error>' % (c, c)).encode(), 'application/xml')
        if q.get('sig') != 'testsig':
            return xml(403, 'AuthenticationFailed')
        with STATE.lock:
            roll = STATE.rng.random()
            if self.command in ('PUT', 'DELETE') and roll < STATE.opts.get('blob_error_rate', 0):
                STATE.faults['blob'] = STATE.faults.get('blob', 0) + 1
                return xml(503, 'ServerBusy')
            if self.command == 'PUT':
                if q.get('comp') == 'block':
                    STATE.blocks[(name, q.get('blockid'))] = body
                    return self._send(201, b'', 'text/plain')
                if q.get('comp') == 'blocklist':
                    ids = re.findall(r'<Latest>([^<]*)</Latest>', body.decode())
                    if not ids or any((name, i) not in STATE.blocks for i in ids):
                        return xml(400, 'InvalidBlockList')
                    STATE.blobs[name] = b''.join(STATE.blocks[(name, i)] for i in ids)
                    for k in [k for k in STATE.blocks if k[0] == name]:
                        del STATE.blocks[k]
                    return self._send(201, b'', 'text/plain')
                if self.headers.get('x-ms-blob-type') != 'BlockBlob':
                    return xml(400, 'MissingRequiredHeader')
                STATE.blobs[name] = body
                return self._send(201, b'', 'text/plain')
            if self.command == 'DELETE':
                if name not in STATE.blobs:
                    return xml(404, 'BlobNotFound')
                del STATE.blobs[name]
                return self._send(202, b'', 'text/plain')
            if name not in STATE.blobs:
                return xml(404, 'BlobNotFound')
            data = STATE.blobs[name]
        return self._send(200, data, 'application/octet-stream')

    def _control(self):
        q = {k: v[0] for k, v in parse_qs(urlparse(self.path).query).items()}
        with STATE.lock:
            if q.get('reset'):
                STATE.opts = dict(DEFAULT_OPTS)
                STATE.job_cap = None
                STATE.maxresultrows = 1000
                STATE.faults = {'error': 0, 'reset': 0, 'vanish': 0}
                STATE.requests = []
                STATE.touches = []
                STATE.lose_dispatch = 0
                STATE.api_calls = 0
                STATE.outage_until = 0
                STATE.outage_pending = False
                STATE.blobs = {}
                STATE.blocks = {}
            if 'job_cap' in q:
                STATE.job_cap = int(q['job_cap']) or None
            if 'fail_results_once' in q:
                STATE.fail_results_once = int(q['fail_results_once'])
            if 'maxresultrows' in q:
                STATE.maxresultrows = int(q['maxresultrows'])
            if 'lose_dispatch' in q:
                STATE.lose_dispatch = int(q['lose_dispatch'])
            if q.get('drop_jobs'):
                STATE.jobs.clear()
            if 'opts' in q:
                STATE.opts.update(json.loads(q['opts']))
                import random
                STATE.rng = random.Random(STATE.opts['seed'])
            info = {'jobs': sorted(STATE.jobs), 'deleted': sorted(STATE.deleted), 'requests': len(STATE.requests),
                    'dispatches': sum(1 for r in STATE.requests if r[1] == 'search/jobs' and r[2].get('exec_mode') == 'normal'),
                    'faults': STATE.faults, 'touches': STATE.touches,
                    'job_info': {sid: {'search': j.get('search'), 'custom': j.get('custom'), 'params': j.get('params')} for sid, j in STATE.jobs.items()},
                    'searches': [r[2].get('search') for r in STATE.requests if r[1] == 'search/jobs' and r[0] == 'POST'][-200:]}
            if q.get('blobs'):
                info['blobs'] = {n: {'size': len(b), 'sha256': hashlib.sha256(b).hexdigest()} for n, b in STATE.blobs.items()}
                info['uncommitted_blocks'] = len(STATE.blocks)
        self._send(200, info)

    def _static(self, name):
        fp = os.path.join(APP_STATIC, os.path.basename(name))
        if not os.path.exists(fp):
            return self._err(404, 'no such file')
        with open(fp, 'rb') as f:
            data = f.read()
        self._send(200, data, 'text/css' if fp.endswith('.css') else 'application/javascript')

    def _harness(self):
        html = ('<!doctype html><html><head><meta charset="utf-8"><title>Large Export</title>'
                '<link rel="stylesheet" href="/static/large_export.css"></head><body>'
                '<div id="lx-root"></div><script src="/static/large_export.js"></script></body></html>')
        self.send_response(200)
        self.send_header('Content-Type', 'text/html')
        self.send_header('Set-Cookie', 'splunkweb_csrf_token_8000=csrf123; Path=/')
        self.send_header('Content-Length', str(len(html)))
        self.end_headers()
        self.wfile.write(html.encode())

    def _api(self):
        rel, problem = self._route()
        if problem == 'csrf':
            return self._err(401, 'Splunk cannot authenticate the request. CSRF validation failed.')
        if problem == 'auth':
            return self._err(401, 'call not properly authenticated')
        if rel is None:
            return self._err(404, 'unknown endpoint')
        p = self._params()
        with STATE.lock:
            STATE.requests.append((self.command, rel, p))
            o = STATE.opts
            chaos = self.command != 'DELETE' and not (rel == 'search/jobs' and p.get('exec_mode') == 'oneshot')
            roll = STATE.rng.random() if chaos else 1.0
        if o.get('outage_after') and chaos:
            with STATE.lock:
                STATE.api_calls = getattr(STATE, 'api_calls', 0) + 1
                if STATE.api_calls == o['outage_after']:
                    STATE.outage_until = time.time() + o['outage_secs']
                    STATE.outage_pending = True
                down = time.time() < getattr(STATE, 'outage_until', 0)
                if not down and getattr(STATE, 'outage_pending', False):
                    STATE.outage_pending = False
                    STATE.jobs.clear()   # a restarted search head has forgotten the jobs
            if down:
                STATE.faults['outage'] = STATE.faults.get('outage', 0) + 1
                return self._send(503, b'<html><head><title>503 Service Temporarily Unavailable</title></head><body><center><h1>503 Service Temporarily Unavailable</h1></center></body></html>', 'text/html')
        if roll < o['reset_rate']:
            STATE.faults['reset'] += 1
            self.close_connection = True
            self.connection.shutdown(2)
            return
        if roll < o['reset_rate'] + o['error_rate']:
            STATE.faults['error'] += 1
            if o.get('retry_after'):
                body = json.dumps({'messages': [{'type': 'ERROR', 'text': 'injected fault'}]}).encode()
                self.send_response(429)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Retry-After', str(o['retry_after']))
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                with STATE.lock:
                    STATE.retry_after_from = time.time() + 0.3   # requests already on their way do not count
                    STATE.retry_after_until = time.time() + o['retry_after']
                return
            return self._err(503 if roll * 1000 % 2 < 1 else 429, 'injected fault')
        if o.get('retry_after') and chaos and getattr(STATE, 'retry_after_from', 0) < time.time() < getattr(STATE, 'retry_after_until', 0) - 0.05:
            STATE.faults['early'] = STATE.faults.get('early', 0) + 1   # the client came back before Retry-After
        base = o['reset_rate'] + o['error_rate']
        if roll < base + o.get('html_rate', 0):
            STATE.faults['html'] = STATE.faults.get('html', 0) + 1
            return self._send(200, b'<!DOCTYPE html><html><head><title>Sign in</title></head><body><form action="/saml/acs">Sign in to continue</form></body></html>', 'text/html')
        if roll < base + o.get('html_rate', 0) + o.get('badjson_rate', 0):
            STATE.faults['badjson'] = STATE.faults.get('badjson', 0) + 1
            return self._send(200, b'{"preview":false,"init_offset":0,"fields":["_time","_raw"],"rows":[["2023-11-14T22:13:19.000+00:00","event 1699', 'application/json')
        if rel in ('search/jobs', 'search/v2/jobs/export', 'search/jobs/export') and self.command == 'POST' and p.get('exec_mode') != 'oneshot':
            with STATE.lock:
                busy = STATE.opts.get('busy_dispatches', 0) > 0
                if busy:
                    STATE.opts['busy_dispatches'] -= 1
                    STATE.faults['busy'] = STATE.faults.get('busy', 0) + 1
            if busy:
                return self._err(503, 'Search not executed: The maximum number of concurrent historical searches on this instance has been reached., concurrency_category="historical", concurrency_context="user_instance-wide", current_concurrency=6, concurrency_limit=6')
        if rel == 'search/jobs' and self.command == 'POST':
            return self._create_job(p)
        if rel in ('search/v2/jobs/export', 'search/jobs/export') and self.command == 'POST':
            return self._export(p)
        # -- who am I, what may I do, my preferences, my saved searches --
        if rel == 'authentication/current-context' and self.command == 'GET':
            return self._send(200, {'entry': [{'name': 'context', 'content': {'username': 'tester', 'roles': STATE.opts.get('roles', ['user', 'power'])}}]})
        m = re.match(r'^authorization/roles/([^/]+)$', rel)
        if m and self.command == 'GET':
            quotas = STATE.opts.get('role_quotas', {'user': [3, 100], 'power': [10, 500]})
            if m.group(1) not in quotas:
                return self._err(403, 'insufficient permission to access this resource')
            q = quotas[m.group(1)]
            content = {'srchJobsQuota': q[0], 'srchDiskQuota': q[1], 'rtSrchJobsQuota': 6}
            imp = STATE.opts.get('role_imported', {}).get(m.group(1))   # limits inherited from imported roles
            if imp:
                content.update(imported_roles=['inherited'], imported_srchJobsQuota=imp[0], imported_srchDiskQuota=imp[1])
            cum = STATE.opts.get('role_cumulative', {}).get(m.group(1))
            if cum:
                content['cumulativeSrchJobsQuota'] = cum
            return self._send(200, {'entry': [{'name': m.group(1), 'content': content}]})
        if rel == 'data/user-prefs/general' and self.command == 'GET':
            return self._send(200, {'entry': [{'name': 'general', 'content': {'tz': STATE.opts.get('user_tz', 'Europe/Berlin')}}]})
        if rel == 'saved/searches' and self.command == 'GET':
            return self._send(200, {'entry': [
                {'name': 'Errors last week', 'content': {'search': 'index=main status=500', 'dispatch.earliest_time': '-7d@d', 'dispatch.latest_time': '@d'}},
                {'name': 'All web traffic', 'content': {'search': 'index=web | fields _time host status', 'dispatch.earliest_time': '-24h', 'dispatch.latest_time': 'now'}},
                {'name': 'No time range', 'content': {'search': '| inputlookup hosts.csv', 'dispatch.earliest_time': '', 'dispatch.latest_time': ''}}]})
        if rel == 'search/jobs' and self.command == 'GET':
            with STATE.lock:
                entries = [{'name': sid, 'content': {'sid': sid, 'custom': j.get('custom') or {}}} for sid, j in STATE.jobs.items()]
            return self._send(200, {'entry': entries})
        m = re.match(r'^search/jobs/([^/]+)/control$', rel)
        if m and self.command == 'POST':
            if m.group(1) not in STATE.jobs:
                return self._err(404, 'Unknown sid.')
            STATE.touches.append((m.group(1), p.get('action')))
            return self._send(200, {'messages': []})
        m = re.match(r'^search/jobs/([^/]+)(/results)?$', rel)
        if m:
            sid = m.group(1)
            job = STATE.jobs.get(sid) or stateless_job(sid)
            if not job:
                return self._err(404, 'Unknown sid.')
            if self.command == 'DELETE':
                STATE.jobs.pop(sid, None)
                STATE.deleted.add(sid)
                return self._send(200, {'messages': []})
            if m.group(2):
                return self._results(job, p)
            return self._status(sid, job)
        return self._err(404, 'unknown endpoint ' + rel)

    def _create_job(self, p):
        e = parse_time(p.get('earliest_time'), STATE.now) if p.get('earliest_time') else 0.0
        l = parse_time(p.get('latest_time'), STATE.now)
        if p.get('exec_mode') == 'oneshot':
            if 'addinfo' not in p.get('search', ''):
                return self._err(400, 'mock only supports addinfo oneshots')
            return self._send(200, {'results': [{'info_min_time': '%.3f' % e, 'info_max_time': '%.3f' % l}]})
        # The few bits of SPL the app appends to the user's search.
        spl = re.sub(r'```.*?```', '', p.get('search', '')).strip()
        custom = {k[len('custom.'):]: v for k, v in p.items() if k.startswith('custom.')}
        table = None
        m = re.search(r'\|\s*bin _time span=(\d+)s\s*\|\s*stats count by _time\s*\|\s*rename _time as t\s*\|\s*fields t count\s*$', spl)
        if m:
            span = int(m.group(1))
            counts = {}
            for t in event_times(e, l, STATE.opts):
                b = (t[0] if isinstance(t, tuple) else t) // span * span
                counts[b] = counts.get(b, 0) + 1
            table = (['t', 'count'], [[str(b), str(c)] for b, c in sorted(counts.items())])
        elif re.search(r'\|\s*head \d+\s*\|\s*fieldsummary maxvals=0\s*\|\s*fields field count\s*$', spl):
            sample = [make_event(t, STATE.opts) for t in event_times(e, l, STATE.opts)[:1000]]
            seen = {}
            for ev in sample:
                for k in ev:
                    seen[k] = seen.get(k, 0) + 1
            table = (['field', 'count'], [[k, str(c)] for k, c in seen.items()])
        elif re.search(r'\|\s*stats count\s*$', spl):
            table = (['count'], [[str(len(event_times(e, l, STATE.opts)))]])
        if table:
            with STATE.lock:
                STATE.counter += 1
                sid = 'mock.%d' % STATE.counter
                STATE.jobs[sid] = {'times': table[1], 'table': table, 'polls': 0, 'finalized': False, 'search': p.get('search'), 'custom': custom}
            return self._send(201, {'sid': sid})
        times = event_times(e, l, STATE.opts)
        if re.search(r'\|\s*reverse\s*$', spl):
            times = times[::-1]
        finalized = False
        max_count = int(p.get('max_count') or 10000)
        caps = [max_count] + ([STATE.job_cap] if STATE.job_cap else [])
        if len(times) > min(caps):
            finalized = STATE.job_cap is not None and len(times) > STATE.job_cap
            times = times[:min(caps)]
        if STATE.fork:
            # Each request runs in its own process, so nothing can be remembered:
            # the sid itself carries what is needed to rebuild the job.
            return self._send(201, {'sid': 'mockf_%r_%r_%d_%d' % (e, l, len(times), finalized)})
        with STATE.lock:
            STATE.counter += 1
            sid = 'mock.%d' % STATE.counter
            STATE.jobs[sid] = {'times': times, 'polls': 0, 'finalized': finalized, 'search': p.get('search'), 'custom': custom,
                               'params': {k: v for k, v in p.items() if k != 'search'}}
            lose = STATE.lose_dispatch > 0
            if lose:
                STATE.lose_dispatch -= 1
        if lose:
            # The job exists, but the client never hears about it.
            self.close_connection = True
            self.connection.shutdown(2)
            return
        self._send(201, {'sid': sid})

    def _status(self, sid, job):
        with STATE.lock:
            gone = STATE.rng.random() < STATE.opts.get('status_vanish_rate', 0)
            if gone:
                STATE.faults['statusvanish'] = STATE.faults.get('statusvanish', 0) + 1
                STATE.jobs.pop(sid, None)
        if gone:
            return self._err(404, 'Unknown sid.')
        job['polls'] += 1
        done = job['polls'] > STATE.opts['slow_polls']
        if done and 'failed' not in job:
            with STATE.lock:
                job['failed'] = STATE.rng.random() < STATE.opts.get('job_fail_rate', 0)
                if job['failed']:
                    STATE.faults['jobfail'] = STATE.faults.get('jobfail', 0) + 1
        if done and job.get('failed'):
            return self._send(200, {'entry': [{'name': sid, 'content': {'sid': sid, 'dispatchState': 'FAILED', 'isDone': False, 'isFailed': True, 'isFinalized': False, 'resultCount': 0,
                                                                         'messages': {'fatal': ['Search process did not exit cleanly, exit_code=-1, description="exited with signal 9".']}}}]})
        content = {
            'sid': sid,
            'dispatchState': 'DONE' if done else 'RUNNING',
            'isDone': done, 'isFailed': False, 'isFinalized': job['finalized'],
            'doneProgress': 1.0 if done else 0.5,
            'resultCount': len(job['times']) if done else 0,
        }
        self._send(200, {'entry': [{'name': sid, 'content': content}]})

    def _results(self, job, p):
        if STATE.fail_results_once > 0:
            STATE.fail_results_once -= 1
            return self._err(503, 'temporarily unavailable')
        if p.get('output_mode') != 'json_rows':
            return self._err(400, 'mock supports json_rows only')
        with STATE.lock:
            rate = STATE.opts['vanish_rate']
            # The first mid-job request always vanishes, so a run never passes without the fault.
            vanish = STATE.rng.random() < rate or (rate > 0 and not STATE.faults['vanish'] and int(p.get('offset', 0)) > 0)
        if vanish:
            STATE.faults['vanish'] += 1
            for sid, j in list(STATE.jobs.items()):
                if j is job:
                    STATE.jobs.pop(sid, None)
            return self._err(404, 'Unknown sid.')
        offset = int(p.get('offset', 0))
        count = int(p.get('count', 100)) or STATE.maxresultrows
        count = min(count, STATE.maxresultrows)
        opts = STATE.opts
        if job.get('table'):
            fields, rows = job['table']
            return self._send(200, {'preview': False, 'init_offset': offset, 'messages': [], 'fields': fields, 'rows': rows[offset:offset + count]})
        events = [make_event(t, opts) for t in job['times'][offset:offset + count]]
        del job
        wanted = p.get('f')
        if wanted:
            fields = [wanted] if isinstance(wanted, str) else wanted
        else:
            fields = []
            for ev in events:
                for k in ev:
                    if k not in fields:
                        fields.append(k)
        rows = [[ev.get(f) for f in fields] for ev in events]
        self._send(200, json.dumps({'preview': False, 'init_offset': offset, 'messages': [], 'fields': fields, 'rows': rows},
                                   ensure_ascii=False).encode('utf-8'))

    def _export(self, p):
        e = parse_time(p.get('earliest_time'), STATE.now) if p.get('earliest_time') else 0.0
        l = parse_time(p.get('latest_time'), STATE.now)
        opts = STATE.opts
        times = event_times(e, l, opts)
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Transfer-Encoding', 'chunked')
        self.end_headers()

        def chunk(data):
            self.wfile.write(b'%x\r\n%s\r\n' % (len(data), data))

        fail = stall = False
        with STATE.lock:
            if e in STATE.fail_export_once:
                STATE.fail_export_once.discard(e)
                fail = True
            roll = STATE.rng.random()
            cut_at = STATE.rng.random()
        if roll < opts['stream_reset_rate']:
            fail = True
            STATE.faults['stream_reset'] = STATE.faults.get('stream_reset', 0) + 1
        elif roll < opts['stream_reset_rate'] + opts['stream_stall_rate']:
            stall = True
            STATE.faults['stream_stall'] = STATE.faults.get('stream_stall', 0) + 1
        cut = int(len(times) * cut_at) if (fail and roll < 1) else len(times) // 2
        chunk(json.dumps({'preview': True, 'offset': 0, 'result': {'ignored': 'preview'}}).encode() + b'\n')
        buf = []
        for i, t in enumerate(times):
            if (fail or stall) and i == cut:
                if buf:
                    chunk(b''.join(buf))
                self.wfile.flush()
                if stall:
                    time.sleep(3600)  # keep the socket open but send nothing
                self.close_connection = True
                return  # drop the connection mid-stream (no terminating chunk)
            obj = {'preview': False, 'offset': i, 'result': make_event(t, opts)}
            if i == len(times) - 1:
                obj['lastrow'] = True
            # Splunk sometimes emits objects without newlines between them;
            # alternate to make sure the client copes with both.
            buf.append(json.dumps(obj).encode() + (b'\n' if i % 2 else b''))
            if len(buf) >= 200:
                chunk(b''.join(buf))
                buf = []
        if buf:
            chunk(b''.join(buf))
        chunk(json.dumps({'messages': [{'type': 'INFO', 'text': 'done'}]}).encode() + b'\n')
        self.wfile.write(b'0\r\n\r\n')


class ForkingServer(__import__('socketserver').ForkingMixIn, ThreadingHTTPServer):
    """One process per request: for throughput tests (state changes made while
    handling a request are not shared, so don't combine with fault injection)."""
    max_children = 64


def serve(port=0, fork=False):
    STATE.fork = fork
    srv = (ForkingServer if fork else ThreadingHTTPServer)(('127.0.0.1', port), Handler)
    srv.daemon_threads = True
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    return srv


if __name__ == '__main__':
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument('port', nargs='?', type=int, default=8089)
    ap.add_argument('--fork', action='store_true', help='one process per request (throughput tests)')
    ap.add_argument('--opts', default='{}', help='JSON stress knobs (see DEFAULT_OPTS)')
    ap.add_argument('--job-cap', type=int, default=0, help='server-side result cap per job (finalized)')
    ap.add_argument('--maxresultrows', type=int, default=1000)
    a = ap.parse_args()
    STATE.opts.update(json.loads(a.opts))
    STATE.job_cap = a.job_cap or None
    STATE.maxresultrows = a.maxresultrows
    s = serve(a.port, fork=a.fork)
    print('mock splunkd on http://127.0.0.1:%d' % s.server_address[1], flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        pass
