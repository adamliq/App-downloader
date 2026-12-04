// Tests for the browser exporter core, run against the mock splunkd through
// the same Splunk Web proxy paths and CSRF header the real app uses.
// Run: node --test tests/
import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { gunzipSync } from 'node:zlib';
import { createRequire } from 'node:module';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const require = createRequire(import.meta.url);
const LX = require('../large_export/appserver/static/large_export.js');

let proc, origin;

before(async () => {
  proc = spawn('python3', [path.join(here, 'mock_splunkd.py'), '0'], { stdio: ['ignore', 'pipe', 'inherit'] });
  origin = await new Promise((resolve, reject) => {
    proc.stdout.on('data', (d) => {
      const m = /http:\/\/[\d.]+:\d+/.exec(String(d));
      if (m) resolve(m[0]);
    });
    proc.on('exit', (c) => reject(new Error('mock exited ' + c)));
  });
});

after(() => proc.kill());

async function mock(params = {}) {
  const r = await fetch(origin + '/_mock?' + new URLSearchParams(params));
  return r.json();
}

function api() {
  return new LX.SplunkWebApi({ base: origin + '/en-US', app: 'search', document: { cookie: 'foo=1; splunkweb_csrf_token_8000=csrf123' }, pollMs: 5 });
}

function parseCsv(text) {
  const rows = [];
  let row = [], cell = '', q = false;
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (q) {
      if (ch === '"' && text[i + 1] === '"') { cell += '"'; i++; }
      else if (ch === '"') q = false;
      else cell += ch;
    } else if (ch === '"') q = true;
    else if (ch === ',') { row.push(cell); cell = ''; }
    else if (ch === '\n') { row.push(cell); rows.push(row); row = []; cell = ''; }
    else cell += ch;
  }
  const [header, ...data] = rows;
  return data.map((r) => Object.fromEntries(header.map((h, i) => [h, r[i]])));
}

function readParts(files, prefix) {
  const names = Object.keys(files).filter((n) => n.startsWith(prefix + '_part')).sort();
  return names.map((n) => {
    const buf = n.endsWith('.gz') ? gunzipSync(files[n]) : Buffer.from(files[n]);
    return { name: n, text: buf.toString('utf8') };
  });
}

const quiet = () => {};

test('csv + gzip, sliced, parallel, split by rows', async () => {
  await mock({ job_cap: 0, maxresultrows: 1000 });
  const sink = LX.memorySinkFactory();
  const logs = [];
  const m = await LX.runExport({
    api: api(), sinkFactory: sink,
    config: { search: 'index=main', earliest: '-6h', latest: 'now', sliceSec: 3600, parallel: 3, pageSize: 100, maxRows: 500, prefix: 't1' },
    log: (l, msg) => logs.push(msg)
  });
  assert.equal(m.rows, 2160);
  assert.equal(m.slices, 6);
  assert.equal(m.parts.length, 5); // 2160 / 500, parts span slices
  assert.ok(sink.files['t1_manifest.json']);
  const seqs = new Set();
  for (const p of readParts(sink.files, 't1')) {
    const rows = parseCsv(p.text);
    const header = Object.keys(rows[0]);
    assert.equal(header.includes('_bkt'), false);
    assert.equal(header.includes('_time'), true);
    for (const r of rows) {
      const n = Number(r.seq);
      assert.equal(r.mv, `a${n % 5}\nb${n % 7}`);
      assert.match(r._raw, /msg="hello, "world""/);
      seqs.add(n);
    }
  }
  assert.equal(seqs.size, 2160);
  const st = await mock();
  assert.equal(st.jobs.length, 0, 'all jobs deleted afterwards');
});

test('truncated jobs are split adaptively', async () => {
  await mock({ job_cap: 200 }); // server auto-finalizes jobs over 200 results
  const sink = LX.memorySinkFactory();
  const logs = [];
  const m = await LX.runExport({
    api: api(), sinkFactory: sink,
    config: { search: 'index=main', earliest: '-2h', sliceSec: 3600, maxCount: 100000, format: 'jsonl', gzip: false, prefix: 't2' },
    log: (l, msg) => logs.push(msg)
  });
  await mock({ job_cap: 0 });
  assert.equal(m.rows, 720);
  assert.equal(m.slices, 4); // each 1h slice (360) split into 2 x 30m (180)
  assert.ok(logs.some((l) => /splitting/.test(l)));
  assert.deepEqual(m.warnings, []);
  const n = readParts(sink.files, 't2').map((p) => p.text.trim().split('\n').length).reduce((a, b) => a + b);
  assert.equal(n, 720);
});

test('max_count limit also triggers splitting', async () => {
  const sink = LX.memorySinkFactory();
  const m = await LX.runExport({
    api: api(), sinkFactory: sink,
    config: { search: 'index=main', earliest: '-1h', sliceSec: 3600, maxCount: 100, prefix: 't3' }, log: quiet
  });
  assert.equal(m.rows, 360);
  assert.equal(m.slices, 4);
});

test('jsonl with fixed field list', async () => {
  const sink = LX.memorySinkFactory();
  const m = await LX.runExport({
    api: api(), sinkFactory: sink,
    config: { search: 'index=main', earliest: '-1h', sliceSec: 0, format: 'jsonl', fieldList: ['seq', 'mv', 'sparse'], prefix: 't4' }, log: quiet
  });
  const lines = readParts(sink.files, 't4')[0].text.trim().split('\n').map((l) => JSON.parse(l));
  assert.equal(lines.length, 360);
  assert.deepEqual(Object.keys(lines.find((o) => o.sparse)), ['seq', 'mv', 'sparse']);
  assert.ok(Array.isArray(lines[0].mv));
  assert.equal(m.parts[0].file, 't4_part00001.jsonl.gz');
});

test('transient 503 on results is retried', async () => {
  await mock({ fail_results_once: 2 });
  const sink = LX.memorySinkFactory();
  const logs = [];
  const engine = LX.runExport({
    api: api(), sinkFactory: sink,
    config: { search: 'index=main', earliest: '-1h', sliceSec: 0, prefix: 't5' }, log: (l, m) => logs.push(m)
  });
  const m = await engine;
  assert.equal(m.rows, 360);
  assert.equal(logs.filter((l) => /retrying/.test(l)).length, 2);
});

async function pauseAndResume(dropJobs) {
  const prefix = dropJobs ? 't7' : 't6';
  const cps = LX.memoryCheckpoints();
  const sink1 = LX.memorySinkFactory();
  const ctrl = new AbortController();
  let pages = 0;
  const realApi = api();
  const fetchPage = realApi.fetchPage.bind(realApi);
  realApi.fetchPage = async (...a) => {
    if (++pages === 7) ctrl.abort(); // pause half way through slice 2
    return fetchPage(...a);
  };
  await assert.rejects(LX.runExport({
    api: realApi, sinkFactory: sink1, checkpoints: cps, signal: ctrl.signal, log: quiet,
    config: { search: 'index=main', earliest: '-3h', sliceSec: 3600, pageSize: 50, maxRows: 120, parallel: 1, gzip: false, prefix }
  }), { name: 'AbortError' });
  const cp = cps.load();
  assert.ok(cp && cp.parts.length > 0);
  if (dropJobs) await mock({ drop_jobs: 1 });
  const sink2 = LX.memorySinkFactory();
  const logs = [];
  const m = await LX.runExport({ api: api(), sinkFactory: sink2, checkpoints: cps, resumeFrom: cp, log: (l, x) => logs.push(x) });
  assert.equal(cps.load(), null, 'checkpoint cleared when done');
  const files = { ...sink1.files, ...sink2.files };
  const seqs = [];
  for (const p of readParts(files, prefix)) for (const r of parseCsv(p.text)) seqs.push(Number(r.seq));
  assert.equal(seqs.length, 1080);
  assert.equal(new Set(seqs).size, 1080);
  assert.equal(m.rows, 1080);
  assert.equal(m.parts.length, 10); // 9 full parts + the partial one committed at pause
  return { logs, m };
}

test('pause and resume reuses the job and loses/duplicates nothing', async () => {
  const { logs } = await pauseAndResume(false);
  assert.ok(!logs.some((l) => /re-run/.test(l)));
});

test('resume after the job expired re-runs the slice and skips rows', async () => {
  const { m } = await pauseAndResume(true);
  assert.ok(m.warnings.some((w) => /re-run/.test(w)));
});

test('export from an existing SID does not delete that job', async () => {
  const a = api();
  const sid = await a.dispatch({ search: 'search index=main', earliest: 1700000000 - 1800, latest: 1700000000 });
  const sink = LX.memorySinkFactory();
  const m = await LX.runExport({ api: a, sinkFactory: sink, config: { sid, prefix: 't8' }, log: quiet });
  assert.equal(m.rows, 180);
  const st = await mock();
  assert.ok(st.jobs.includes(sid));
});

test('size split and helpers', async () => {
  assert.equal(LX.parseDuration('15m'), 900);
  assert.equal(LX.parseSize('250MB'), 250 * 1024 * 1024);
  assert.equal(LX.normalizeSearch('index=x'), 'search index=x');
  assert.equal(LX.looksTransforming('index=x | stats count by host'), true);
  assert.equal(LX.looksTransforming('index=x | fields host'), false);
  assert.equal(LX.csvLine(['a,b', 'q"q', ['x', 'y'], null]), '"a,b","q""q","x\ny",\n');
  const sink = LX.memorySinkFactory();
  const m = await LX.runExport({
    api: api(), sinkFactory: sink, log: quiet,
    config: { search: 'index=main', earliest: '-1h', sliceSec: 0, gzip: false, maxBytes: 16 * 1024, prefix: 't9' }
  });
  for (const p of m.parts) assert.ok(sink.files[p.file].length <= 16 * 1024);
  assert.ok(m.parts.length > 2);
});

test('all-time range is rejected', async () => {
  await assert.rejects(LX.runExport({ api: api(), sinkFactory: LX.memorySinkFactory(), config: { search: 'x', earliest: '', latest: 'now' } }), /bounded earliest/);
});
