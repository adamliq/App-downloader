"""Client-only throughput of the CLI pipeline (no network, no server).

Feeds a pre-generated export stream (the bytes splunkd would send) through
the same parse -> format -> compress -> hash -> write path a worker uses.

usage: python3 tests/bench/bench_cli.py [rows=200000]
"""
import io
import json
import os
import shutil
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, '..'))
sys.path.insert(0, os.path.join(HERE, '..', '..', 'tools'))
import mock_splunkd  # noqa: E402
import splunk_export as se  # noqa: E402


def make_stream(rows, newline=True):
    o = dict(mock_splunkd.DEFAULT_OPTS, step=1, density=266, pad=150, noise=96)
    times = mock_splunkd.event_times(1_700_000_000 - rows // 266 - 1, 1_700_000_000, o)[:rows]
    sep = b'\n' if newline else b''
    return sep.join(json.dumps({'preview': False, 'offset': i, 'result': mock_splunkd.make_event(t, o)}).encode()
                    for i, t in enumerate(times)) + sep


def run(stream, fmt, gz, level=None):
    out = tempfile.mkdtemp(prefix='bench-cli-')
    try:
        kw = {} if level is None else {'gzip_level': level}
        w = se.SliceWriter(out, 'b', 1, fmt, gz, 1 << 30, 0, None, True, **kw)
        t = time.perf_counter()
        n = 0
        for obj in se.iter_json_stream(io.BytesIO(stream)):
            if 'result' in obj and not obj.get('preview'):
                w.add(obj['result'])
                n += 1
        parts = w.finish()
        dt = time.perf_counter() - t
        return n / dt, sum(p['bytes'] for p in parts), sum(p['bytes_uncompressed'] for p in parts)
    finally:
        shutil.rmtree(out, ignore_errors=True)


if __name__ == '__main__':
    rows = int(sys.argv[1]) if len(sys.argv) > 1 else 200000
    stream = make_stream(rows)
    res = {}
    t = time.perf_counter()
    n = sum(1 for _ in se.iter_json_stream(io.BytesIO(stream)))
    res['parse only'] = n / (time.perf_counter() - t)
    concat = make_stream(rows, newline=False)
    t = time.perf_counter()
    n = sum(1 for _ in se.iter_json_stream(io.BytesIO(concat)))
    res['parse only (no newlines)'] = n / (time.perf_counter() - t)
    for fmt in ('csv', 'jsonl'):
        for gz in (False, True):
            r, disk, raw = run(stream, fmt, gz)
            res['%s%s' % (fmt, ' + gzip' if gz else '')] = r
            if gz:
                res['%s gzip ratio' % fmt] = raw / disk
    for k, v in res.items():
        print('%-26s %s' % (k, ('%.1fx' % v) if 'ratio' in k else format(int(v), ',') + ' rows/s'))
    print(json.dumps({k: round(v, 1) for k, v in res.items()}))
