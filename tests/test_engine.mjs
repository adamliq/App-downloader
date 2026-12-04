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

// In-process API: `cap` rows per page at most, responses arrive out of order.
function fakePagedApi(total, cap, makeRow) {
  const st = { inFlight: 0, maxInFlight: 0, calls: [] };
  return {
    st,
    resolveRange: async () => ({ min: 1000, max: 2000 }),
    dispatch: async () => 'sid',
    waitForJob: async () => ({ isDone: true, resultCount: total }),
    getJob: async () => ({ isDone: true, resultCount: total }),
    deleteJob: async () => {},
    fetchPage: async (sid, offset, count) => {
      st.calls.push(offset);
      st.maxInFlight = Math.max(st.maxInFlight, ++st.inFlight);
      await new Promise((r) => setTimeout(r, (offset * 7) % 13));
      st.inFlight--;
      const rows = [];
      for (let i = offset; i < Math.min(total, offset + Math.min(count, cap)); i++) rows.push(makeRow(i));
      return { fields: ['n', 'text'], rows };
    }
  };
}

test('result pages are fetched ahead but written in order, even when the server caps the page size', async () => {
  for (const pageParallel of [1, 3, 6]) {
    const a = fakePagedApi(1000, 70, (i) => [String(i), 'row ' + i]);
    const sink = LX.memorySinkFactory();
    const m = await LX.runExport({
      api: a, sinkFactory: sink, log: quiet,
      config: { search: 'x', earliest: '1', latest: '2', sliceSec: 0, gzip: false, pageSize: 100, pageParallel, prefix: 'pp' }
    });
    assert.equal(m.rows, 1000);
    const rows = readParts(sink.files, 'pp').flatMap((p) => parseCsv(p.text));
    assert.deepEqual(rows.map((r) => Number(r.n)), Array.from({ length: 1000 }, (_, i) => i));
    assert.equal(a.st.maxInFlight, pageParallel);
    // Every offset that was written was requested at a multiple of the real page size.
    for (let o = 0; o < 1000; o += 70) assert.ok(a.st.calls.includes(o), 'offset ' + o);
  }
});

test('byte counts and JSON lines are exact for non-ASCII rows', async () => {
  const values = ['plain', 'café', '日本語', 'emoji \u{1F600}', 'lone \ud83d surrogate', ' padded ', 'q"uote', '', ['m1', 'mé'], null];
  const makeRow = (i) => [String(i), values[i % values.length]];
  for (const format of ['csv', 'jsonl']) {
    const sink = LX.memorySinkFactory();
    const m = await LX.runExport({
      api: fakePagedApi(500, 200, makeRow), sinkFactory: sink, log: quiet,
      config: { search: 'x', earliest: '1', latest: '2', sliceSec: 0, gzip: false, format, maxBytes: 2000, prefix: 'u' + format }
    });
    assert.equal(m.rows, 500);
    assert.ok(m.parts.length > 3);
    let n = 0;
    for (const p of m.parts) {
      const bytes = sink.files[p.file];
      assert.equal(bytes.length, p.bytes_uncompressed, p.file);
      assert.ok(bytes.length <= 2000);
      if (format !== 'jsonl') { n += p.rows; continue; }
      for (const line of Buffer.from(bytes).toString('utf8').split('\n').filter(Boolean)) {
        const v = values[n % values.length];
        const want = v === null ? { n: String(n) } : { n: String(n), text: v };
        assert.equal(line, Buffer.from(JSON.stringify(want)).toString('utf8'));
        n++;
      }
    }
    assert.equal(n, 500);
  }
});

test('retry: HTTP errors are limited by attempts, network errors by time, and offline time does not count', async () => {
  const quietOpts = { baseDelay: 2 };
  let calls = 0;
  const http = () => { calls++; const e = new Error('HTTP 503'); e.status = 503; e.retryable = true; throw e; };
  await assert.rejects(LX.retry(http, quietOpts), /503/);
  assert.equal(calls, 5);

  calls = 0;
  const net = () => { calls++; const e = new Error('Network error: reset'); e.retryable = true; throw e; };
  const t0 = Date.now();
  await assert.rejects(LX.retry(net, { baseDelay: 2, networkPatienceMs: 80 }), /Network error/);
  assert.ok(Date.now() - t0 >= 80);
  assert.ok(calls > 5, 'kept trying for the whole window, got ' + calls);

  // Offline for longer than the patience window, then back: must succeed.
  const saved = Object.getOwnPropertyDescriptor(globalThis, 'navigator');
  const nav = { onLine: false };
  Object.defineProperty(globalThis, 'navigator', { value: nav, configurable: true });
  try {
    const logs = [];
    setTimeout(() => { nav.onLine = true; }, 300);
    const out = await LX.retry(async () => { if (!nav.onLine) { const e = new Error('Network error: offline'); e.retryable = true; throw e; } return 'ok'; },
      { baseDelay: 2, networkPatienceMs: 50, log: (l, m) => logs.push(m) });
    assert.equal(out, 'ok');
    assert.ok(logs.some((m) => /offline/.test(m)) && logs.some((m) => /network is back/.test(m)));
  } finally {
    if (saved) Object.defineProperty(globalThis, 'navigator', saved); else delete globalThis.navigator;
  }
});

test('an ended Splunk session stops with a clear message and is not retried', async () => {
  let calls = 0;
  const a = new LX.SplunkWebApi({ base: origin + '/en-US', app: 'search', fetch: async () => { calls++; return new Response('{"messages":[{"text":"call not properly authenticated"}]}', { status: 401 }); } });
  await assert.rejects(LX.runExport({ api: a, sinkFactory: LX.memorySinkFactory(), log: quiet, retryDelayMs: 1, config: { search: 'x', earliest: '-1h', latest: 'now' } }),
    (e) => e.sessionEnded === true && /Sign in to Splunk again/.test(e.message));
  assert.equal(calls, 1);
});

test('wide rows reduce the number of result pages in flight; progress carries an ETA field', async () => {
  const wide = 'w'.repeat(2000);
  const a = fakePagedApi(600, 100, (i) => [String(i), wide]);
  const logs = [];
  const seen = [];
  const m = await LX.runExport({
    api: a, sinkFactory: LX.memorySinkFactory(), log: (l, msg) => logs.push(msg), onProgress: (p) => seen.push(p),
    config: { search: 'x', earliest: '1', latest: '2', sliceSec: 0, gzip: false, pageSize: 100, pageParallel: 4, pageMemoryMB: 2, prefix: 'wide' }
  });
  assert.equal(m.rows, 600);
  assert.equal(a.st.maxInFlight, 1);
  assert.ok(logs.some((x) => /result pages in flight are limited to 1/.test(x)));
  assert.ok(seen.length > 0 && seen.every((p) => 'etaSec' in p));
  assert.equal(LX.formatDuration(42), '42s');
  assert.equal(LX.formatDuration(600), '10 min');
  assert.equal(LX.formatDuration(2 * 3600 + 5 * 60), '2h 05m');
});
