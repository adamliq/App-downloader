// Client-only throughput of the app's export engine (no network, no server).
// A fake API hands back pre-serialized json_rows pages (parsed per fetch, as
// the real client does); output goes to a sink that only counts bytes.
//
// usage: node tests/bench/bench_engine.mjs [rows=500000]
import { createRequire } from 'node:module';
import { execFileSync } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const require = createRequire(import.meta.url);
const LX = require('../../large_export/appserver/static/large_export.js');
const ROWS = Number(process.argv[2] || 500000);
const PAGE = 50000;

// One 50,000-row page of mock events, serialized once by the mock's generator.
const pageText = execFileSync('python3', ['-c', `
import sys, json
sys.path.insert(0, ${JSON.stringify(path.join(here, '..'))})
import mock_splunkd as m
o = dict(m.DEFAULT_OPTS, step=1, density=266, pad=150, noise=96)
ts = m.event_times(1700000000 - ${PAGE} // 266 - 1, 1700000000, o)[:${PAGE}]
evs = [m.make_event(t, o) for t in ts]
fields = []
for e in evs:
    for k in e:
        if k not in fields: fields.append(k)
sys.stdout.write(json.dumps({'fields': fields, 'rows': [[e.get(f) for f in fields] for e in evs]}))
`], { encoding: 'utf8', maxBuffer: 1 << 28 });

function fakeApi() {
  return {
    resolveRange: async () => ({ min: 1, max: 2 }),
    dispatch: async () => 'sid',
    waitForJob: async () => ({ isDone: true, resultCount: ROWS }),
    getJob: async () => ({ isDone: true, resultCount: ROWS }),
    fetchPage: async (sid, offset, count) => {
      const d = JSON.parse(pageText);
      const n = Math.min(count, PAGE, ROWS - offset);
      return { fields: d.fields, rows: n === PAGE ? d.rows : d.rows.slice(0, n) };
    },
    deleteJob: async () => {}
  };
}

function countingSink() {
  const s = { bytes: 0, open: async () => ({ write: (u8) => { s.bytes += u8.length; }, close: () => {}, abort: () => {} }) };
  return s;
}

const res = {};
{
  const t = performance.now();
  for (let i = 0; i < ROWS / PAGE; i++) JSON.parse(pageText);
  res['parse only'] = ROWS / ((performance.now() - t) / 1000);
}
for (const format of ['csv', 'jsonl']) {
  for (const gzip of [false, true]) {
    const sink = countingSink();
    const t = performance.now();
    const m = await LX.runExport({ api: fakeApi(), sinkFactory: sink, config: { search: 'x', earliest: '1', latest: '2', sliceSec: 0, format, gzip, maxBytes: 2 ** 30, prefix: 'b' } });
    const dt = (performance.now() - t) / 1000;
    if (m.rows !== ROWS) throw new Error('row count ' + m.rows);
    res[format + (gzip ? ' + gzip' : '')] = ROWS / dt;
  }
}
for (const [k, v] of Object.entries(res)) console.log(k.padEnd(26), Math.round(v).toLocaleString() + ' rows/s');
console.log(JSON.stringify(Object.fromEntries(Object.entries(res).map(([k, v]) => [k, Math.round(v)]))));
