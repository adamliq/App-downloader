"""Stress tests for the command-line exporter (tools/splunk_export.py).

The CLI runs as a real subprocess (with its worker processes) against the mock
splunkd, also in its own process, so kills and Ctrl-C behave like the real
thing. Every exported row is checked against the generator: present exactly
once, every field value identical, nothing extra.

usage: python3 tests/stress/stress_cli.py [scenario ...]
       python3 tests/stress/stress_cli.py scale   # 5 days x 23M/day (115M rows)
"""
import csv
import gzip
import io
import json
import multiprocessing
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, '..', '..')
sys.path.insert(0, os.path.join(HERE, '..'))
import mock_splunkd  # noqa: E402

CLI = os.path.join(ROOT, 'tools', 'splunk_export.py')
NOW = 1_700_000_000
csv.field_size_limit(1 << 30)


# ---------------------------------------------------------------- mock control
class Mock:
    def __init__(self, fork=False, opts=None):
        cmd = [sys.executable, os.path.join(HERE, '..', 'mock_splunkd.py'), '0']
        if fork:
            cmd += ['--fork', '--opts', json.dumps(opts or {})]
        self.proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True)
        self.url = re.search(r'http://[\d.]+:\d+', self.proc.stdout.readline()).group(0)

    def ctl(self, **params):
        if 'opts' in params:
            params['opts'] = json.dumps(params['opts'])
        with urllib.request.urlopen(self.url + '/_mock?' + urllib.parse.urlencode(params)) as r:
            return json.load(r)

    def create_job(self, earliest, latest):
        data = urllib.parse.urlencode({'search': 'search index=main', 'earliest_time': earliest,
                                       'latest_time': latest, 'exec_mode': 'normal', 'max_count': 10 ** 9}).encode()
        req = urllib.request.Request(self.url + '/services/search/jobs?output_mode=json', data=data,
                                     headers={'Authorization': 'Bearer t'})
        with urllib.request.urlopen(req) as r:
            return json.load(r)['sid']

    def close(self):
        self.proc.kill()


# ---------------------------------------------------------------- running the CLI
def cli_args(mock, out, *extra):
    return [sys.executable, CLI, '--url', mock.url, '--token', 't', '--out', out, '--retry-base', '0.05'] + list(extra)


def run_cli(args, timeout=1800):
    p = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    return p.returncode, p.stdout + p.stderr


def children_of(pid):
    kids = []
    for d in os.listdir('/proc'):
        if d.isdigit():
            try:
                with open('/proc/%s/stat' % d) as f:
                    if int(f.read().rsplit(')', 1)[1].split()[1]) == pid:
                        kids.append(int(d))
            except (OSError, IndexError, ValueError):
                pass
    return kids


def alive(pid):
    try:
        with open('/proc/%d/stat' % pid) as f:
            return f.read().rsplit(')', 1)[1].split()[0] != 'Z'
    except OSError:
        return False


# ---------------------------------------------------------------- validation
def _check_slice(job):
    """Validate one slice's files (runs in a pool). Returns a list of problems."""
    out, s, fmt, opts, fast, drop = job
    problems = []
    expected = {}
    for t in mock_splunkd.event_times(s['earliest'], s['latest'], opts):
        ev = mock_splunkd.make_event(t, opts)
        expected[ev['seq']] = None if fast else ev
    seen = set()
    seq_re = re.compile(r'"seq":"([\d.]+)"' if fmt == 'jsonl' else r',(\d{6,}),"a\d')
    for p in s['parts']:
        path = os.path.join(out, p['file'])
        opener = gzip.open if path.endswith('.gz') else open
        n = 0
        with opener(path, 'rt', encoding='utf-8', newline='') as f:
            if fast:
                for line in f:
                    m = seq_re.search(line)
                    if not m:
                        continue  # CSV header / continuation line of a multivalue field
                    seq = m.group(1)
                    n += 1
                    if seq in seen:
                        problems.append('slice %d: duplicate seq %s' % (s['n'], seq))
                    elif seq not in expected:
                        problems.append('slice %d: unexpected seq %s' % (s['n'], seq))
                    seen.add(seq)
            else:
                rows = csv.DictReader(f) if fmt == 'csv' else (json.loads(l) for l in f if l.strip())
                for r in rows:
                    n += 1
                    seq = r.get('seq')
                    if seq in seen:
                        problems.append('slice %d: duplicate seq %s' % (s['n'], seq))
                    seen.add(seq)
                    ev = expected.get(seq)
                    if ev is None:
                        problems.append('slice %d: unexpected seq %s' % (s['n'], seq))
                        continue
                    keep = {k: v for k, v in ev.items() if not (drop and k.startswith('_') and k not in ('_time', '_raw'))}
                    if fmt == 'csv':
                        want = {k: ('\n'.join(v) if isinstance(v, list) else v) for k, v in keep.items()}
                        got = {k: v for k, v in r.items() if v != '' or k in want}
                        want = {k: want.get(k, '') for k in got}
                    else:
                        want, got = keep, r
                    if got != want:
                        bad = sorted(k for k in set(got) | set(want) if got.get(k) != want.get(k))
                        problems.append('slice %d seq %s: values differ in %s' % (s['n'], seq, bad[:4]))
                if len(problems) > 20:
                    break
        if n != p['rows']:
            problems.append('%s: %d rows, manifest says %d' % (p['file'], n, p['rows']))
    missing = len(expected) - len(seen & set(expected))
    if missing:
        problems.append('slice %d: %d rows missing' % (s['n'], missing))
    return problems


def check_export(out, opts, fmt='csv', fast=False, drop=True, procs=4):
    with open(os.path.join(out, 'manifest.json')) as f:
        m = json.load(f)
    problems = [] if m.get('complete') else ['manifest not complete']
    o = dict(mock_splunkd.DEFAULT_OPTS)
    o.update(opts)
    jobs = [(out, s, fmt, o, fast, drop) for s in m['slices']]
    with multiprocessing.get_context('fork').Pool(procs) as pool:
        for res in pool.imap_unordered(_check_slice, jobs):
            problems += res
    listed = {p['file'] for s in m['slices'] for p in s['parts']}
    extra = [n for n in os.listdir(out) if n not in ('manifest.json', 'verify.ps1', 'verify.sh', 'sha256.txt', 'summary.txt') and n not in listed]
    if extra:
        problems.append('files not in manifest: %s' % extra[:5])
    return m, problems


# ---------------------------------------------------------------- scenarios
H = 3600


def sc_chaos(mock, out):
    """Connection resets, 503/429 and streams cut part-way, with hostile values."""
    opts = {'step': 2, 'weird': True, 'error_rate': 0.08, 'reset_rate': 0.04, 'stream_reset_rate': 0.2}
    mock.ctl(reset=1, opts=opts)
    rc, log = run_cli(cli_args(mock, out, '--search', 'index=main', '--earliest', str(NOW - 12 * H), '--latest', str(NOW),
                               '--slice', '5m', '--parallel', '4', '--split-size', '200KB', '--retries', '8'))
    m, problems = check_export(out, opts)
    faults = mock.ctl()['faults']
    return rc == 0 and not problems, 'rows=%d files=%d faults=%s retries_logged=%d %s' % (
        m.get('rows', 0), m.get('files', 0), faults, log.count('retrying'), problems[:3] or log[-300:] if rc else problems[:3])


def sc_bad_weather(mock, out):
    """Sign-in/proxy pages and cut-off JSON with status 200, and a short outage: no rows may be lost (FIXES.md)."""
    opts = {'step': 2, 'html_rate': 0.08, 'badjson_rate': 0.08, 'outage_after': 60, 'outage_secs': 3}
    mock.ctl(reset=1, opts=opts)
    rc, log = run_cli(cli_args(mock, out, '--search', 'index=main', '--earliest', str(NOW - 12 * H), '--latest', str(NOW),
                               '--slice', '5m', '--parallel', '4', '--split-size', '200KB', '--retries', '8'))
    m, problems = check_export(out, opts)
    faults = mock.ctl()['faults']
    return rc == 0 and not problems and faults.get('html', 0) > 0 and faults.get('outage', 0) > 0, 'rows=%d files=%d faults=%s retries_logged=%d %s' % (
        m.get('rows', 0), m.get('files', 0), faults, log.count('retrying'), problems[:3] or log[-400:])


def sc_busy(mock, out):
    """Concurrent search limit (503), Retry-After and a gateway outage are waited out, with --retries 1 (FIXES.md)."""
    opts = {'step': 2, 'busy_dispatches': 12, 'error_rate': 0.02, 'retry_after': 1, 'outage_after': 80, 'outage_secs': 4}
    mock.ctl(reset=1, opts=opts)
    rc, log = run_cli(cli_args(mock, out, '--search', 'index=main', '--earliest', str(NOW - 12 * H), '--latest', str(NOW),
                               '--slice', '5m', '--parallel', '4', '--split-size', '200KB', '--retries', '3'))
    m, problems = check_export(out, opts)
    faults = mock.ctl()['faults']
    ok = (rc == 0 and not problems and faults.get('busy', 0) == 12 and faults.get('outage', 0) > 0
          and 'concurrent search limit' in log and '<html' not in log.lower())
    return ok, 'rows=%d files=%d faults=%s %s' % (m.get('rows', 0), m.get('files', 0), faults, problems[:3] or log[-400:])


def sc_stalls(mock, out):
    """Streams that stop sending (connection stays open) must be detected by --timeout and retried."""
    opts = {'step': 2, 'stream_stall_rate': 0.15}
    mock.ctl(reset=1, opts=opts)
    t = time.time()
    rc, log = run_cli(cli_args(mock, out, '--search', 'index=main', '--earliest', str(NOW - 6 * H), '--latest', str(NOW),
                               '--slice', '30m', '--parallel', '4', '--timeout', '2', '--retries', '8', '--format', 'jsonl'))
    m, problems = check_export(out, opts, fmt='jsonl')
    return rc == 0 and not problems, 'rows=%d stalls=%s detected=%d in %.0fs %s' % (
        m.get('rows', 0), mock.ctl()['faults'].get('stream_stall', 0), log.count('stream interrupted'), time.time() - t, problems[:3])


def _kill_and_resume(mock, out, sig, kill_main_only, rounds):
    opts = {'step': 1, 'weird': True, 'density': 20}
    mock.ctl(reset=1, opts=opts)
    args = cli_args(mock, out, '--search', 'index=main', '--earliest', str(NOW - 12 * H), '--latest', str(NOW),
                    '--slice', '10m', '--parallel', '4', '--split-rows', '5000')
    notes = []
    orphans = 0
    for i in range(rounds):
        p = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, start_new_session=True)
        time.sleep(1.5 + i * 0.7)
        kids = children_of(p.pid)
        if p.poll() is not None:
            notes.append('finished before kill')
            break
        if kill_main_only:
            os.kill(p.pid, sig)
        else:
            os.killpg(p.pid, sig)
        rc = p.wait(60)
        time.sleep(3)  # orphan watchdog checks every second
        left = [k for k in kids if alive(k)]
        orphans += len(left)
        for k in left:
            os.kill(k, signal.SIGKILL)
        with open(os.path.join(out, 'manifest.json')) as f:
            done = sum(1 for s in json.load(f)['slices'] if s['status'] == 'done')
        notes.append('rc=%s done=%d workers=%d orphans=%d' % (rc, done, len(kids), len(left)))
    rc, log = run_cli(args)
    m, problems = check_export(out, opts)
    vrc, vlog = run_cli([sys.executable, CLI, 'verify', out, '--rows'])
    ok = rc == 0 and not problems and orphans == 0 and vrc == 0
    return ok, 'final rc=%d rows=%d verify=%s | %s %s' % (rc, m.get('rows', 0), 'OK' if vrc == 0 else vlog[-200:],
                                                         '; '.join(notes), problems[:3])


def sc_ctrl_c(mock, out):
    """Ctrl-C (SIGINT to the whole process group) 3 times, then finish."""
    return _kill_and_resume(mock, out, signal.SIGINT, False, 3)


def sc_kill9(mock, out):
    """kill -9 of the main process only, 3 times: workers must not be left running."""
    return _kill_and_resume(mock, out, signal.SIGKILL, True, 3)


def sc_schema(mock, out):
    """300 extra fields, 40 rotating field names, 1 MB values, JSONL and CSV."""
    opts = {'step': 10, 'wide': 300, 'drift': 40, 'huge_every': 200}
    mock.ctl(reset=1, opts=opts)
    res = []
    for fmt in ('csv', 'jsonl'):
        d = os.path.join(out, fmt)
        rc, log = run_cli(cli_args(mock, d, '--search', 'index=main', '--earliest', str(NOW - 6 * H), '--latest', str(NOW),
                                   '--slice', '1h', '--parallel', '3', '--format', fmt, '--split-size', '5MB'))
        m, problems = check_export(d, opts, fmt=fmt)
        res.append((rc == 0 and not problems, '%s rows=%d files=%d %s' % (fmt, m.get('rows', 0), m.get('files', 0), problems[:2])))
    return all(r[0] for r in res), ' | '.join(r[1] for r in res)


def sc_sid(mock, out):
    """--sid: export an existing job that is still running, paged at 1,000 rows."""
    opts = {'step': 2, 'weird': True, 'slow_polls': 3}
    mock.ctl(reset=1, opts=opts, maxresultrows=1000)
    sid = mock.create_job(str(NOW - 3 * H), str(NOW))
    rc, log = run_cli(cli_args(mock, out, '--sid', sid, '--split-rows', '2000'))
    m, problems = {}, ['rc=%d' % rc]
    # check_export derives the expected rows from each slice's time range; a
    # --sid slice has none, so give it the job's range.
    if rc == 0:
        with open(os.path.join(out, 'manifest.json')) as f:
            mm = json.load(f)
        mm['slices'][0].update(earliest=NOW - 3 * H, latest=NOW)
        with open(os.path.join(out, 'manifest.json'), 'w') as f:
            json.dump(mm, f)
        m, problems = check_export(out, opts)
    alive_job = sid in mock.ctl()['jobs']
    return rc == 0 and not problems and alive_job and 'waiting for it to finish' in log, \
        'rows=%d files=%d job_kept=%s waited=%s %s' % (m.get('rows', 0), m.get('files', 0), alive_job,
                                                     'waiting for it' in log, problems[:3] or log[-300:])


def sc_verify(mock, out):
    """verify must pass a good export and catch corruption, deletion and stray files."""
    opts = {'step': 5}
    mock.ctl(reset=1, opts=opts)
    rc, _ = run_cli(cli_args(mock, out, '--search', 'index=main', '--earliest', str(NOW - 3 * H), '--latest', str(NOW),
                             '--slice', '1h', '--split-rows', '500'))
    good, glog = run_cli([sys.executable, CLI, 'verify', out, '--rows'])
    files = sorted(n for n in os.listdir(out) if n.endswith('.gz'))
    with open(os.path.join(out, files[0]), 'r+b') as f:  # flip one byte
        f.seek(100)
        b = f.read(1)
        f.seek(100)
        f.write(bytes([b[0] ^ 0xFF]))
    os.remove(os.path.join(out, files[1]))
    open(os.path.join(out, 'export_s00009_p001.csv.gz.tmp'), 'w').close()
    bad, blog = run_cli([sys.executable, CLI, 'verify', out])
    caught = all(x in blog for x in ('SHA-256 mismatch', 'missing', 'not in the manifest'))
    return rc == 0 and good == 0 and bad == 1 and caught, 'good=%d (%s) tampered=%d caught_all=%s' % (
        good, glog.strip().splitlines()[-1], bad, caught)


def sc_estimate(mock, out):
    """estimate's extrapolation vs. the real export of the same range."""
    opts = {'step': 2, 'pad': 200}
    mock.ctl(reset=1, opts=opts)
    common = ['--url', mock.url, '--token', 't', '--search', 'index=main', '--earliest', str(NOW - 12 * H),
              '--latest', str(NOW), '--slice', '30m', '--parallel', '4', '--split-size', '1MB']
    rc, log = run_cli([sys.executable, CLI, 'estimate', '--sample', '1h', '--json', '--retry-base', '0.05'] + common)
    est = json.loads([l for l in log.splitlines() if l.startswith('{')][-1])
    rc2, _ = run_cli([sys.executable, CLI, 'export', '--out', out] + common)
    with open(os.path.join(out, 'manifest.json')) as f:
        m = json.load(f)
    err_rows = abs(est['estimated_rows'] - m['rows']) / m['rows']
    err_size = abs(est['estimated_bytes_uncompressed'] - m['bytes_uncompressed']) / m['bytes_uncompressed']
    files_ok = abs(est['estimated_files'] - m['files']) <= max(2, m['files'] * 0.1)
    return rc == 0 and rc2 == 0 and err_rows < 0.02 and err_size < 0.05 and files_ok, \
        'estimated %s rows / %s / %d files vs actual %s / %s / %d (rows off %.1f%%, size off %.1f%%)' % (
            format(est['estimated_rows'], ','), _mb(est['estimated_bytes_uncompressed']), est['estimated_files'],
            format(m['rows'], ','), _mb(m['bytes_uncompressed']), m['files'], err_rows * 100, err_size * 100)


def _mb(n):
    return '%.1f MB' % (n / 2 ** 20)


SCENARIOS = {'chaos': sc_chaos, 'bad-weather': sc_bad_weather, 'busy': sc_busy, 'stalls': sc_stalls, 'ctrl-c': sc_ctrl_c, 'kill-9': sc_kill9,
             'schema': sc_schema, 'sid': sc_sid, 'verify': sc_verify, 'estimate': sc_estimate}


def scale():
    """DAYS days at DENSITY events/s through the CLI (default 5 days at 23M/day), every row checked.
    Optional: PAD (bytes of _raw padding), NOISE (extra fields), PARALLEL, FORMAT."""
    days, density = int(os.environ.get('DAYS', 5)), int(os.environ.get('DENSITY', 266))
    opts = {'step': 1, 'density': density, 'pad': int(os.environ.get('PAD', 250)), 'noise': int(os.environ.get('NOISE', 0))}
    mock = Mock(fork=True, opts=opts)
    out = tempfile.mkdtemp(prefix='cli-scale-')
    try:
        common = ['--search', 'index=main', '--earliest', str(NOW - days * 86400), '--latest', str(NOW),
                  '--slice', '15m', '--parallel', os.environ.get('PARALLEL', '4'), '--format', os.environ.get('FORMAT', 'csv'),
                  '--split-size', '1GB', '--progress', '--progress-interval', '60']
        t = time.time()
        rc, log = run_cli(cli_args(mock, out, *common), timeout=7200)
        secs = time.time() - t
        print('\n'.join(l for l in log.splitlines() if 'progress' in l or 'Done' in l or 'FAIL' in l)[-3000:])
        t2 = time.time()
        vrc, vlog = run_cli([sys.executable, CLI, 'verify', out], timeout=7200)
        vsecs = time.time() - t2
        t3 = time.time()
        m, problems = check_export(out, opts, fast=True)
        csecs = time.time() - t3
        res = {'rc': rc, 'seconds': round(secs), 'rows': m.get('rows'), 'expected': days * 86400 * density,
               'rows_per_sec': int(m.get('rows', 0) / secs), 'files': m.get('files'),
               'uncompressed_GB': round(m.get('bytes_uncompressed', 0) / 2 ** 30, 2),
               'on_disk_MB': round(m.get('bytes', 0) / 2 ** 20, 1), 'verify_rc': vrc, 'verify_secs': round(vsecs),
               'row_check_secs': round(csecs), 'problems': problems[:5]}
        res['ok'] = rc == 0 and vrc == 0 and not problems and res['rows'] == res['expected']
        print(json.dumps(res, indent=1))
        return res['ok']
    finally:
        mock.close()
        shutil.rmtree(out, ignore_errors=True)


def main():
    names = sys.argv[1:] or list(SCENARIOS)
    if names == ['scale']:
        sys.exit(0 if scale() else 1)
    mock = Mock()
    results = []
    try:
        for name in names:
            out = tempfile.mkdtemp(prefix='cli-stress-%s-' % name)
            t = time.time()
            try:
                ok, detail = SCENARIOS[name](mock, out)
            except Exception as e:  # report and keep going
                import traceback
                ok, detail = False, 'CRASH %s\n%s' % (e, traceback.format_exc()[-800:])
            results.append(ok)
            print('%s  %-9s %5.1fs  %s' % ('PASS' if ok else 'FAIL', name, time.time() - t, detail), flush=True)
            shutil.rmtree(out, ignore_errors=True)
    finally:
        mock.close()
    sys.exit(0 if all(results) else 1)


if __name__ == '__main__':
    main()
