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


def event_times(earliest, latest):
    first = int(-(-earliest // STEP) * STEP)  # ceil to STEP
    t = first
    out = []
    while t < latest:
        out.append(t)
        t += STEP
    out.reverse()  # newest first
    return out


def make_event(t):
    n = t // STEP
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
    return ev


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


STATE = State()


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):  # keep test output quiet
        pass

    # -- helpers -------------------------------------------------------
    def _send(self, code, obj, ctype='application/json'):
        body = obj if isinstance(obj, bytes) else json.dumps(obj).encode()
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
        self._api()

    def _control(self):
        q = {k: v[0] for k, v in parse_qs(urlparse(self.path).query).items()}
        with STATE.lock:
            if 'job_cap' in q:
                STATE.job_cap = int(q['job_cap']) or None
            if 'fail_results_once' in q:
                STATE.fail_results_once = int(q['fail_results_once'])
            if 'maxresultrows' in q:
                STATE.maxresultrows = int(q['maxresultrows'])
            if q.get('drop_jobs'):
                STATE.jobs.clear()
            info = {'jobs': sorted(STATE.jobs), 'deleted': sorted(STATE.deleted), 'requests': len(STATE.requests),
                    'dispatches': sum(1 for r in STATE.requests if r[1] == 'search/jobs' and r[2].get('exec_mode') == 'normal')}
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
        if rel == 'search/jobs' and self.command == 'POST':
            return self._create_job(p)
        if rel in ('search/v2/jobs/export', 'search/jobs/export') and self.command == 'POST':
            return self._export(p)
        m = re.match(r'^search/jobs/([^/]+)(/results)?$', rel)
        if m:
            sid = m.group(1)
            job = STATE.jobs.get(sid)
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
        times = event_times(e, l)
        finalized = False
        max_count = int(p.get('max_count') or 10000)
        caps = [max_count] + ([STATE.job_cap] if STATE.job_cap else [])
        if len(times) > min(caps):
            finalized = STATE.job_cap is not None and len(times) > STATE.job_cap
            times = times[:min(caps)]
        with STATE.lock:
            STATE.counter += 1
            sid = 'mock.%d' % STATE.counter
            STATE.jobs[sid] = {'times': times, 'polls': 0, 'finalized': finalized, 'search': p.get('search')}
        self._send(201, {'sid': sid})

    def _status(self, sid, job):
        job['polls'] += 1
        done = job['polls'] >= 2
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
        offset = int(p.get('offset', 0))
        count = int(p.get('count', 100)) or STATE.maxresultrows
        count = min(count, STATE.maxresultrows)
        events = [make_event(t) for t in job['times'][offset:offset + count]]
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
        self._send(200, {'preview': False, 'init_offset': offset, 'messages': [], 'fields': fields, 'rows': rows})

    def _export(self, p):
        e = parse_time(p.get('earliest_time'), STATE.now) if p.get('earliest_time') else 0.0
        l = parse_time(p.get('latest_time'), STATE.now)
        times = event_times(e, l)
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Transfer-Encoding', 'chunked')
        self.end_headers()

        def chunk(data):
            self.wfile.write(b'%x\r\n%s\r\n' % (len(data), data))

        fail = False
        with STATE.lock:
            if e in STATE.fail_export_once:
                STATE.fail_export_once.discard(e)
                fail = True
        chunk(json.dumps({'preview': True, 'offset': 0, 'result': {'ignored': 'preview'}}).encode() + b'\n')
        buf = []
        for i, t in enumerate(times):
            if fail and i == len(times) // 2:
                if buf:
                    chunk(b''.join(buf))
                self.wfile.flush()
                self.close_connection = True
                return  # drop the connection mid-stream (no terminating chunk)
            obj = {'preview': False, 'offset': i, 'result': make_event(t)}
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


def serve(port=0):
    srv = ThreadingHTTPServer(('127.0.0.1', port), Handler)
    srv.daemon_threads = True
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    return srv


if __name__ == '__main__':
    import sys
    s = serve(int(sys.argv[1]) if len(sys.argv) > 1 else 8089)
    print('mock splunkd on http://127.0.0.1:%d' % s.server_address[1], flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        pass
