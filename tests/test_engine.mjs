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
    config: { search: 'x', earliest: '1', latest: '2', sliceSec: 0, gzip: false, pageSize: 100, pageParallel: 4, pageMemoryMB: 1, prefix: 'wide' }
  });
  assert.equal(m.rows, 600);
  assert.equal(a.st.maxInFlight, 1);
  assert.ok(logs.some((x) => /result pages in flight are limited to 1/.test(x)));
  assert.ok(seen.length > 0 && seen.every((p) => 'etaSec' in p));
  assert.equal(LX.formatDuration(42), '42s');
  assert.equal(LX.formatDuration(600), '10 min');
  assert.equal(LX.formatDuration(2 * 3600 + 5 * 60), '2h 05m');
});

// ---------------------------------------------------------------- 1.4 features
import { createHash, randomBytes } from 'node:crypto';

function memDir(files) {
  return {
    list: async () => Object.keys(files).map((name) => ({ name, size: files[name].length })),
    read: async (name) => {
      let sent = false;
      return { read: async () => (sent ? { done: true } : ((sent = true), { done: false, value: files[name] })) };
    }
  };
}

const seqsOf = (sink, prefix) => readParts(sink.files, prefix).flatMap((p) => parseCsv(p.text)).map((r) => Number(r.seq));

test('SHA-256 matches a reference implementation for any chunking', () => {
  for (let t = 0; t < 200; t++) {
    const data = randomBytes(Math.floor(Math.random() * 3000));
    const h = new LX.Sha256();
    for (let i = 0; i < data.length;) { const k = 1 + Math.floor(Math.random() * 150); h.update(data.subarray(i, i + k)); i += k; }
    assert.equal(h.hex(), createHash('sha256').update(data).digest('hex'));
  }
});

test('manifest checksums match the files; verify finds tampering, missing and leftover files', async () => {
  await mock({ reset: 1 });
  const sink = LX.memorySinkFactory();
  const m = await LX.runExport({ api: api(), sinkFactory: sink, log: quiet, writeLog: true, config: { search: 'index=main', earliest: '-3h', sliceSec: 3600, maxRows: 400, prefix: 'v1' } });
  assert.equal(m.parts.length, 3);
  for (const p of m.parts) {
    assert.equal(p.sha256, createHash('sha256').update(sink.files[p.file]).digest('hex'));
    assert.equal(p.bytes, sink.files[p.file].length);
  }
  const logName = Object.keys(sink.files).find((n) => /^v1_log_\d{8}_\d{6}\.txt$/.test(n));
  assert.ok(logName, 'log file written');
  assert.match(Buffer.from(sink.files[logName]).toString(), /INFO Done: 1,080 rows/);

  let r = await LX.verifyExport(memDir(sink.files));
  assert.deepEqual([r.ok, r.files, r.rows, r.problems, r.extras], [true, 3, 1080, [], []]);

  const bad = { ...sink.files };
  const flipped = Uint8Array.from(bad['v1_part00002.csv.gz']);
  flipped[flipped.length >> 1] ^= 1;
  bad['v1_part00002.csv.gz'] = flipped;
  delete bad['v1_part00003.csv.gz'];
  bad['v1_part00009.csv.gz.crswap'] = new Uint8Array(3);
  r = await LX.verifyExport(memDir(bad));
  assert.equal(r.ok, false);
  assert.equal(r.problems.length, 2);
  assert.match(r.problems.join('\n'), /part00002.*SHA-256 mismatch/);
  assert.match(r.problems.join('\n'), /part00003.*missing/);
  assert.deepEqual(r.extras, ['v1_part00009.csv.gz.crswap']);

  r = await LX.verifyExport(memDir({ 'x.txt': new Uint8Array(1) }));
  assert.match(r.problems[0], /No manifest/);
});

test('row order: newest first and oldest first are consistent across slices and files', async () => {
  await mock({ reset: 1 });
  for (const [order, sign] of [['newest', -1], ['oldest', 1]]) {
    const sink = LX.memorySinkFactory();
    const m = await LX.runExport({ api: api(), sinkFactory: sink, log: quiet, config: { search: 'index=main', earliest: '-5h', sliceSec: 3600, parallel: 3, maxRows: 700, order, prefix: 'o' + order } });
    assert.equal(m.rows, 1800);
    assert.equal(m.order, order);
    const seqs = seqsOf(sink, 'o' + order);
    assert.equal(new Set(seqs).size, 1800);
    for (let i = 1; i < seqs.length; i++) assert.equal(Math.sign(seqs[i] - seqs[i - 1]), sign, order + ' at row ' + i);
  }
});

test('newest-first order survives truncation splits and a pause/resume', async () => {
  await mock({ reset: 1, job_cap: 100 });
  const sink = LX.memorySinkFactory();
  const cps = LX.memoryCheckpoints();
  const ctl = new AbortController();
  const a = api();
  const real = a.fetchPage.bind(a);
  let calls = 0;
  a.fetchPage = async (...args) => { if (++calls === 4) ctl.abort(); return real(...args); };
  const cfg = { search: 'index=main', earliest: '-2h', sliceSec: 3600, pageSize: 40, maxRows: 150, prefix: 'os' };
  await assert.rejects(LX.runExport({ api: a, sinkFactory: sink, checkpoints: cps, signal: ctl.signal, log: quiet, config: cfg }), { name: 'AbortError' });
  const m = await LX.runExport({ api: api(), sinkFactory: sink, checkpoints: cps, resumeFrom: cps.load(), log: quiet });
  assert.equal(m.rows, 720);
  const seqs = seqsOf(sink, 'os');
  assert.equal(new Set(seqs).size, 720);
  for (let i = 1; i < seqs.length; i++) assert.ok(seqs[i] < seqs[i - 1]);
  await mock({ job_cap: 0 });
});

test('jobs are tagged; a job whose dispatch response was lost is cleaned up at the end', async () => {
  await mock({ reset: 1, drop_jobs: 1, lose_dispatch: 1 });
  const a = api();
  a.retryDelayMs = 1;
  const logs = [];
  const m = await LX.runExport({ api: a, sinkFactory: LX.memorySinkFactory(), retryDelayMs: 1, log: (l, msg) => logs.push(msg), config: { search: 'index=main', earliest: '-2h', sliceSec: 3600, searchMode: 'fast', prefix: 'tag' } });
  assert.equal(m.rows, 720);
  assert.match(m.exportId, /^[a-z0-9]{12}$/);
  assert.ok(logs.some((x) => /Removed 1 leftover search job/.test(x)), logs.join('\n'));
  const st = await mock();
  assert.deepEqual(st.jobs, [], 'no jobs left behind');
  const searches = st.searches.filter((x) => x && !/addinfo/.test(x));
  assert.ok(searches.length >= 3);
  for (const x of searches) assert.ok(x.endsWith(' ```large_export:' + m.exportId + '```'), x);
});

test('the search is left alone when tagging is off; search mode is passed on', async () => {
  await mock({ reset: 1, drop_jobs: 1 });
  const seen = [];
  const a = api();
  const dispatch = a.dispatch.bind(a);
  a.dispatch = (o, s) => { seen.push(o); return dispatch(o, s); };
  await LX.runExport({ api: a, sinkFactory: LX.memorySinkFactory(), log: quiet, config: { search: 'index=main', earliest: '-1h', sliceSec: 0, auditTag: false, order: 'oldest', searchMode: 'verbose', prefix: 'nt' } });
  assert.equal(seen[0].search, 'search index=main | reverse');
  assert.equal(seen[0].searchMode, 'verbose');
});

test('planBoundaries cuts slices of about the target size and isolates dense buckets', () => {
  const b = LX.planBoundaries(0, 600, [[0, 50], [60, 50], [120, 50], [180, 500], [240, 10], [300, 10], [540, 10]], 60, 100);
  assert.deepEqual(b, [0, 120, 180, 240, 600]);
  assert.deepEqual(LX.planBoundaries(5, 95, [], 60, 100), [5, 95]);
  assert.deepEqual(LX.planBoundaries(30, 200, [[0, 500]], 60, 100), [30, 60, 200]);
});

test('automatic slice sizing: exact, and no truncation splits where fixed slices would need them', async () => {
  await mock({ reset: 1, job_cap: 200 });
  const run = async (extra, prefix) => {
    const sink = LX.memorySinkFactory();
    const logs = [];
    const m = await LX.runExport({ api: api(), sinkFactory: sink, log: (l, msg) => logs.push(msg), config: { search: 'index=main', earliest: '-4h', sliceSec: 3600, prefix, ...extra } });
    return { m, logs, seqs: seqsOf(sink, prefix) };
  };
  const fixed = await run({}, 'fx');
  assert.ok(fixed.logs.some((x) => /splitting it in two/.test(x)), 'baseline: 360 rows per hour against a 200-row cap must split');
  const auto = await run({ autoSlice: true, targetRows: 150 }, 'au');
  assert.equal(auto.m.rows, 1440);
  assert.equal(new Set(auto.seqs).size, 1440);
  assert.equal(auto.logs.some((x) => /splitting it in two/.test(x)), false, auto.logs.join('\n'));
  assert.equal(auto.m.planned.rows, 1440);
  assert.ok(auto.m.slices >= 10 && auto.m.slices <= 13, 'slices: ' + auto.m.slices);
  assert.deepEqual((await mock({ job_cap: 0 })).jobs, []);
});

test('count check runs once per slice and agrees; estimate predicts the export', async () => {
  await mock({ reset: 1, drop_jobs: 1 });
  const cfg = { search: 'index=main', earliest: '-3h', sliceSec: 3600, gzip: false, prefix: 'cc' };
  const est = await LX.estimateExport({ api: api(), config: cfg, log: quiet });
  const sink = LX.memorySinkFactory();
  const m = await LX.runExport({ api: api(), sinkFactory: sink, log: quiet, config: { ...cfg, countCheck: true } });
  assert.deepEqual(m.countCheck, { run: 3, mismatches: 0 });
  assert.equal(m.warningCount, 0);
  assert.equal(est.rows, m.rows);
  assert.equal(est.slices, 3);
  assert.equal(est.maxBucket, 6);
  assert.ok(Math.abs(est.bytes - m.bytes_uncompressed) / m.bytes_uncompressed < 0.05, est.bytes + ' vs ' + m.bytes_uncompressed);
  assert.deepEqual((await mock()).jobs, []);
});

test('raw format writes _raw only, and says so when _raw is missing', async () => {
  await mock({ reset: 1 });
  const sink = LX.memorySinkFactory();
  const m = await LX.runExport({ api: api(), sinkFactory: sink, log: quiet, config: { search: 'index=main', earliest: '-1h', sliceSec: 0, format: 'raw', gzip: false, prefix: 'raw' } });
  assert.equal(m.rows, 360);
  const lines = Buffer.from(sink.files['raw_part00001.txt']).toString().trimEnd().split('\n');
  assert.equal(lines.length, 360);
  for (const l of lines) assert.match(l, /^event \d+ status=20\d msg="hello, "world""$/);
  await assert.rejects(LX.runExport({ api: api(), sinkFactory: LX.memorySinkFactory(), log: quiet, config: { search: 'index=main', earliest: '-1h', sliceSec: 0, format: 'raw', fieldList: ['host'], prefix: 'raw2' } }), /needs the _raw field/);
});

test('touching a job reaches Splunk', async () => {
  await mock({ reset: 1, drop_jobs: 1 });
  const a = api();
  const sid = await a.dispatch({ search: 'search index=main', earliest: 1699990000, latest: 1699993600 });
  await a.touchJob(sid);
  assert.deepEqual((await mock()).touches, [[sid, 'touch']]);
  await a.deleteJob(sid);
});

test('picked dates become epoch seconds; relative times and epochs pass through', () => {
  // Runs in whatever TZ the process has; the suite is also run under several TZ values.
  const local = new Date(2026, 11, 4, 9, 30, 0);
  assert.equal(LX.toSplunkTime('2026-12-04T09:30'), (local.getTime() / 1000).toFixed(3));
  assert.equal(LX.toSplunkTime('2026-12-04 09:30:00'), (local.getTime() / 1000).toFixed(3));
  assert.equal(LX.toSplunkTime(' 2026-12-04 '), (new Date(2026, 11, 4).getTime() / 1000).toFixed(3));
  assert.equal(LX.toSplunkTime('2026-12-04T09:30:00+11:00'), '1796337000.000');
  assert.equal(LX.toSplunkTime('2026-12-03T22:30:00Z'), '1796337000.000');
  assert.equal(LX.toSplunkTime('2026-12-03T17:30:00.250-0500'), '1796337000.250');
  for (const rel of ['-24h@h', 'now', '@d', '-7d@d+2h', '1700000000', '1700000000.5', '', '12/04/2026:09:30:00', '2026-02-31', '2026-13-01T00:00']) {
    assert.equal(LX.toSplunkTime(rel), rel);
  }
  // localIso round-trips, including across daylight-saving changes of the local zone.
  for (const d of [local, new Date(2026, 2, 8, 2, 30), new Date(2026, 3, 5, 2, 30), new Date(2026, 9, 4, 2, 30), new Date(2026, 10, 1, 1, 30), new Date(2024, 1, 29, 23, 59, 59)]) {
    const iso = LX.localIso(d);
    assert.match(iso, /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d[+-]\d\d:\d\d$/);
    assert.equal(LX.parseAbsoluteTime(iso).getTime(), d.getTime(), iso);
  }
});

test('picked dates in a chosen time zone, and their UTC equivalents', () => {
  // The same answers whatever the TZ of this process.
  assert.equal(LX.toSplunkTime('2026-12-04T09:30', 'Australia/Sydney'), '1796337000.000');
  assert.equal(LX.toSplunkTime('2026-12-03T22:30', 'UTC'), '1796337000.000');
  assert.equal(LX.toSplunkTime('2026-12-03 17:30', 'America/New_York'), '1796337000.000');
  assert.equal(LX.toSplunkTime('2026-07-01T12:00', 'America/New_York'), (Date.UTC(2026, 6, 1, 16) / 1000).toFixed(3)); // daylight time
  assert.equal(LX.toSplunkTime('2026-12-04T11:15', 'Pacific/Chatham'), (Date.UTC(2026, 11, 3, 21, 30) / 1000).toFixed(3)); // +13:45
  assert.equal(LX.toSplunkTime('2026-12-04T04:00', 'Asia/Kolkata'), (Date.UTC(2026, 11, 3, 22, 30) / 1000).toFixed(3));
  // An explicit offset wins over the chosen zone; relative times pass through; bad dates are left alone.
  assert.equal(LX.toSplunkTime('2026-12-04T09:30:00+11:00', 'America/New_York'), '1796337000.000');
  assert.equal(LX.toSplunkTime('-7d@d', 'UTC'), '-7d@d');
  assert.equal(LX.toSplunkTime('2026-02-31', 'UTC'), '2026-02-31');
  const d = new Date(1796337000000);
  assert.equal(LX.zonedIso(d, 'Australia/Sydney'), '2026-12-04T09:30:00+11:00');
  assert.equal(LX.zonedIso(d, 'America/New_York'), '2026-12-03T17:30:00-05:00');
  assert.equal(LX.zonedIso(d, 'UTC'), '2026-12-03T22:30:00+00:00');
  assert.equal(LX.zonedIso(d, ''), LX.localIso(d));
  assert.equal(LX.utcText(d), '2026-12-03 22:30:00 UTC');
  assert.equal(LX.zoneOffsetMinutes(new Date(Date.UTC(2026, 6, 1)), 'Australia/Sydney'), 600);
  // Round trip across both New York daylight-saving changes of 2026, every 30 minutes.
  for (const start of [Date.UTC(2026, 2, 8, 4), Date.UTC(2026, 10, 1, 3)]) {
    for (let i = 0; i < 12; i++) {
      const t = new Date(start + i * 1800000);
      assert.equal(LX.parseAbsoluteTime(LX.zonedIso(t, 'America/New_York'), 'UTC').getTime(), t.getTime());
    }
  }
  // A wall time just after the spring-forward gap resolves to the right instant.
  assert.equal(LX.toSplunkTime('2026-03-08T03:30', 'America/New_York'), (Date.UTC(2026, 2, 8, 7, 30) / 1000).toFixed(3));
});

test('a results page too large to read is fetched again in smaller pieces', async () => {
  // Chromium returns an empty body (no error) above ~512 MB; here anything over 10 rows is "too large".
  const asked = [];
  const api = new LX.SplunkWebApi({
    base: '', app: 'search', document: { cookie: '' },
    fetch: async (url) => {
      const q = new URL('http://x' + url).searchParams;
      const offset = Number(q.get('offset')), count = Number(q.get('count'));
      asked.push(count);
      const body = count > 10 ? '' : JSON.stringify({ fields: ['n'], rows: Array.from({ length: count }, (_, i) => [String(offset + i)]) });
      return { ok: true, status: 200, text: async () => body };
    }
  });
  const page = await api.fetchPage('sid1', 0, 100, null);
  assert.deepEqual(asked, [100, 50, 25, 12, 6]);
  assert.equal(page.rows.length, 6);
  assert.equal(api.maxPage, 6);
  // Later requests start at the reduced size instead of failing again.
  asked.length = 0;
  assert.equal((await api.fetchPage('sid1', 6, 100, null)).rows[0][0], '6');
  assert.deepEqual(asked, [6]);
  // A body the runtime refuses to build as a string (Node, Firefox) is handled the same way.
  const api2 = new LX.SplunkWebApi({
    base: '', app: 'search', document: { cookie: '' },
    fetch: async (url) => {
      const count = Number(new URL('http://x' + url).searchParams.get('count'));
      return { ok: true, status: 200, text: async () => { if (count > 1) throw new RangeError('Invalid string length'); throw new RangeError('Invalid string length'); } };
    }
  });
  await assert.rejects(api2.fetchPage('sid2', 0, 8, null), (e) => /One event is too large/.test(e.message) && e.retryable === false);
});

test('the checkpoint is stored in blocks: round trip, cheap saves, interrupted save, clear', () => {
  const m = new Map();
  let writes = [];
  const storage = {
    get length() { return m.size; }, key: (i) => [...m.keys()][i] ?? null,
    getItem: (k) => (m.has(k) ? m.get(k) : null),
    setItem: (k, v) => { if (storage.failOn && storage.failOn(k)) throw new Error('quota'); writes.push(k); m.set(k, String(v)); },
    removeItem: (k) => { m.delete(k); }
  };
  const cps = LX.localStorageCheckpoints(storage);
  assert.equal(cps.load(), null);
  const state = { version: 2, exportId: 'e1', startedAt: 't', resume: { offset: 0, sid: null }, parts: [] };
  for (let i = 0; i < 1234; i++) {
    state.parts.push([i, i * 10, i * 3, 'sha' + i]);
    state.resume = { offset: i, sid: 's' + i };
    writes = [];
    cps.save(state);
    // One block and the head per save, however many files there are.
    assert.equal(writes.length, 2, 'save ' + i);
  }
  assert.deepEqual(cps.load(), state);
  // A new page (new store object) reads the same thing and keeps going.
  const cps2 = LX.localStorageCheckpoints(storage);
  assert.deepEqual(cps2.load(), state);
  state.parts.push([1234, 1, 1, 'x']);
  cps2.save(state);
  assert.deepEqual(cps.load(), state);
  // A save cut short after the block but before the head: the previous checkpoint is still what loads.
  const before = JSON.parse(JSON.stringify(state));
  state.parts.push([1235, 1, 1, 'y']);
  storage.failOn = (k) => !/:parts:/.test(k);
  assert.throws(() => cps2.save(state));
  storage.failOn = null;
  assert.deepEqual(cps2.load(), before);
  // Fewer files (a resume that starts again from an earlier point) drops the extra blocks.
  state.parts.length = 300;
  cps2.save(state);
  assert.deepEqual(cps2.load(), state);
  assert.equal([...m.keys()].filter((k) => /:parts:/.test(k)).length, 1);
  // A different export replaces everything; clear removes everything.
  const other = { version: 2, exportId: 'e2', startedAt: 't2', parts: [[1, 2, 3, 'z']] };
  cps2.save(other);
  assert.deepEqual(cps2.load(), other);
  cps2.clear();
  assert.equal(m.size, 0);
  assert.equal(cps2.load(), null);
  // A checkpoint written by 1.6.1 or earlier (one key, parts inside) still loads.
  m.set('large_export:checkpoint:v2', JSON.stringify(other));
  assert.deepEqual(LX.localStorageCheckpoints(storage).load(), other);
});

test('retry: concurrent-search limit and outages are waited out; Retry-After is honoured', async () => {
  const mk = (seq) => {
    let i = 0;
    return new LX.SplunkWebApi({ base: '', app: 'search', document: { cookie: '' }, fetch: async () => {
      const r = seq[Math.min(i++, seq.length - 1)];
      return { ok: r.status < 300, status: r.status, headers: { get: (h) => (h === 'Retry-After' ? r.retryAfter : null) }, text: async () => r.body };
    } });
  };
  const busy = { status: 503, body: JSON.stringify({ messages: [{ type: 'ERROR', text: 'Search not executed: The maximum number of concurrent historical searches on this instance has been reached.' }] }) };
  const lb = { status: 503, body: '<html><body><h1>503 Service Temporarily Unavailable</h1></body></html>' };
  const ok = { status: 201, body: '{"sid":"s1"}' };
  const logs = [];
  const rOpts = { baseDelay: 1, log: (l, m) => logs.push(m) };
  // 7 refusals, and 7 load balancer pages, are more than the 5 tries a plain error gets.
  const api = mk([...Array(7).fill(busy), ok]);
  assert.equal(await LX.retry(() => api.dispatch({ search: 'search x' }), rOpts), 's1');
  const apiLb = mk([...Array(7).fill(lb), ok]);
  assert.equal(await LX.retry(() => apiLb.dispatch({ search: 'search x' }), rOpts), 's1');
  assert.equal(logs.filter((m) => /concurrent search limit/.test(m)).length, 1, 'said once');
  assert.ok(logs.some((m) => /503 Service Temporarily Unavailable/.test(m) && !/</.test(m)), 'HTML is stripped from the message');
  // A page instead of JSON with status 200 is an error, not "no data".
  const api2 = mk([{ status: 200, body: '<html>Sign in</html>' }]);
  await assert.rejects(LX.retry(() => api2.getJob('s1'), { baseDelay: 1, tries: 2 }), /web page instead of data/);
  const api3 = mk([{ status: 200, body: '{"rows":[["a' }, { status: 200, body: '{"fields":["a"],"rows":[["1"]]}' }]);
  assert.deepEqual((await LX.retry(() => api3.fetchPage('s1', 0, 10), { baseDelay: 1 })).rows, [['1']]);
  // Retry-After: the next request (any request) waits.
  const api4 = mk([{ status: 429, body: '{"messages":[{"type":"ERROR","text":"slow down"}]}', retryAfter: '1' }, ok]);
  const t0 = Date.now();
  assert.equal(await LX.retry(() => api4.dispatch({ search: 'search x' }), { baseDelay: 1 }), 's1');
  assert.ok(Date.now() - t0 >= 950, 'waited ' + (Date.now() - t0) + ' ms');
});

test('PowerShell verify script: lists every file with size and hash; the CLI writes the same script', async () => {
  const { execFileSync } = await import('node:child_process');
  const parts = [
    { file: 'web_part00001.csv.gz', bytes: 4217407, sha256: 'a1'.repeat(32), rows: 50000 },
    { file: 'web_part00002.csv.gz', bytes: 291616, sha256: 'b2'.repeat(32), rows: 3456 },
    { file: 'web_part00003.csv.gz', rows: 7 }   // checksums off: presence only
  ];
  const info = { exportId: 'lx-abc', finishedAt: '2026-12-05T00:00:00.000Z', partPattern: 'web_part*' };
  const ps = LX.buildVerifyScript('web_verify.ps1', parts, info);
  assert.ok(ps.includes("web_part00001.csv.gz\t4217407\t" + 'a1'.repeat(32) + "\t50000\r\n"));
  assert.ok(ps.includes("web_part00003.csv.gz\t-\t-\t7\r\n'@\r\n"));
  assert.ok(ps.includes('powershell -ExecutionPolicy Bypass -File ".\\web_verify.ps1"'));
  assert.ok(ps.includes('Files:    3   Rows: 53463'));
  assert.ok(ps.includes("$pattern = 'web_part*'"));
  assert.ok(!/[^\r]\n/.test(ps), 'Windows line endings throughout');
  assert.ok(/^[\x09\x0d\x0a\x20-\x7e]*$/.test(ps), 'plain ASCII, so no encoding questions in Windows PowerShell 5.1');
  // Balanced quotes and braces outside the data block (a cheap syntax check; PowerShell is not available here).
  const code = ps.replace(/@'[^]*?\r\n'@/, '').replace(/<#[^]*?#>/, '');
  assert.equal((code.match(/\{/g) || []).length, (code.match(/\}/g) || []).length);
  assert.equal((code.match(/\(/g) || []).length, (code.match(/\)/g) || []).length);
  for (const line of code.split('\r\n')) {
    assert.equal((line.match(/"/g) || []).length % 2, 0, line);
    assert.equal((line.replace(/"[^"]*"/g, '').match(/'/g) || []).length % 2, 0, line);
  }
  const py = execFileSync('python3', ['-c', `
import sys, json
sys.path.insert(0, 'tools')
import splunk_export as se
sys.stdout.buffer.write(se.build_verify_script('web_verify.ps1', json.loads(sys.argv[1]), export_id='lx-abc', finished='2026-12-05T00:00:00.000Z', part_pattern='web_part*').encode())
`, JSON.stringify(parts)], { cwd: new URL('..', import.meta.url).pathname, encoding: 'utf8' });
  assert.equal(py, ps);
});

test('the sh verify script is the same from the app and the command-line tool', async () => {
  const { execFileSync } = await import('node:child_process');
  const parts = [
    { file: 'web_part00001.csv.gz', bytes: 4217407, sha256: 'a1'.repeat(32), rows: 50000 },
    { file: 'web_part00003.csv.gz', rows: 7 }
  ];
  const js = LX.buildVerifyShScript('verify.sh', parts, { exportId: 'lx-abc', finishedAt: '2026-12-05T00:00:00.000Z', partPattern: 'web_part*' });
  assert.ok(js.includes('web_part00001.csv.gz\t4217407\t' + 'a1'.repeat(32) + '\t50000\nweb_part00003.csv.gz\t-\t-\t7\nLX_FILE_LIST\n'));
  assert.ok(/^[\x09\x0a\x20-\x7e]*$/.test(js));
  const py = execFileSync('python3', ['-c', `
import sys, json
sys.path.insert(0, 'tools')
import splunk_export as se
sys.stdout.write(se.build_verify_sh('verify.sh', json.loads(sys.argv[1]), export_id='lx-abc', finished='2026-12-05T00:00:00.000Z', part_pattern='web_part*'))
`, JSON.stringify(parts)], { cwd: new URL('..', import.meta.url).pathname, encoding: 'utf8' });
  assert.equal(py, js);
  assert.equal(execFileSync('sh', ['-n'], { input: js }).length, 0, 'sh -n: no syntax errors');
});

test('TSV with byte order mark and epoch _time; checksum file; slice detail and range in the manifest; no resume file left', async () => {
  await mock({ reset: 1 });
  const sink = LX.memorySinkFactory();
  const m = await LX.runExport({
    api: api(), sinkFactory: sink, log: quiet,
    config: { search: 'index=main', earliest: String(1700000000 - 7200), latest: '1700000000', sliceSec: 3600, format: 'tsv', bom: true,
      timeFormat: 'epoch', fieldList: ['_time', 'seq', 'mv', '_raw'], prefix: 'tv', gzip: false }
  });
  assert.equal(m.rows, 720);
  assert.deepEqual(m.range, { earliest: 1699992800, latest: 1700000000 });
  assert.equal(m.sliceDetailComplete, true);
  assert.deepEqual(m.sliceDetail.map((s) => s.rows), [360, 360]);
  assert.equal(m.sliceDetail.reduce((a, s) => a + (s.latest - s.earliest), 0), 7200);
  const buf = Buffer.from(sink.files['tv_part00001.tsv']);
  assert.deepEqual([...buf.subarray(0, 3)], [0xEF, 0xBB, 0xBF]);
  assert.equal(buf.length, m.parts[0].bytes);
  const lines = buf.toString('utf8').slice(1).trimEnd().split('\n');
  assert.equal(lines[0], '_time\tseq\tmv\t_raw');
  assert.equal(lines.length, 721);
  for (const l of lines.slice(1)) {
    const c = l.split('\t');
    assert.equal(c.length, 4, l);
    assert.match(c[0], /^1699\d{6}\.\d{3}$/);
    assert.ok(!/[\r]/.test(l));
  }
  assert.equal(LX.tsvCell('a\tb\nc\\d'), 'a\\tb\\nc\\\\d');
  const sums = Buffer.from(sink.files['tv_sha256.txt']).toString();
  assert.equal(sums, m.parts.map((p) => p.sha256 + '  ' + p.file + '\n').join(''));
  assert.equal(createHash('sha256').update(buf).digest('hex'), m.parts[0].sha256);
  assert.ok(!('tv_resume.json' in sink.files));
  assert.ok('tv_verify.ps1' in sink.files);
  assert.deepEqual([LX.normalizeConfig({ search: 'x', timeFormat: 'weird' }).timeFormat, LX.normalizeConfig({ search: 'x', format: 'xml' }).format], ['iso', 'csv']);
});

test('pre-flight check: role limits lower the parallelism and are reported', async () => {
  await mock({ reset: 1, opts: JSON.stringify({ roles: ['user'], role_quotas: { user: [3, 100] } }) });
  const pf = await LX.preflight(api(), LX.normalizeConfig({ search: 'index=main', earliest: '-1h', parallel: 6, prefix: 'p' }));
  assert.equal(pf.username, 'tester');
  assert.deepEqual([pf.jobs, pf.diskMB, pf.parallel], [3, 100, 2]);
  assert.ok(pf.notes.some(([level, text]) => level === 'warn' && /2/.test(text)), JSON.stringify(pf.notes));
  await mock({ reset: 1 });
  const ok = await LX.preflight(api(), LX.normalizeConfig({ search: 'index=main', earliest: '-1h', parallel: 4, prefix: 'p' }));
  assert.deepEqual([ok.jobs, ok.parallel], [10, 4]);
  assert.ok(!ok.notes.some(([level]) => level === 'warn'));
});

test('field picker sample lists the fields of the search', async () => {
  await mock({ reset: 1 });
  const fields = await LX.sampleFields(api(), LX.normalizeConfig({ search: 'index=main', earliest: '-1h', latest: 'now', prefix: 'p' }), {});
  const names = fields.map((f) => f.field || f.name || f[0]);
  for (const f of ['_time', '_raw', 'host', 'seq']) assert.ok(names.includes(f), f + ' in ' + JSON.stringify(names));
  // Sample jobs are deleted without waiting for the answer: allow that request to land.
  let st = await mock();
  for (let i = 0; i < 40 && st.jobs.length; i++) { await new Promise((r) => setTimeout(r, 50)); st = await mock(); }
  assert.equal(st.jobs.length, 0);
});

test('the first results page is small, and later pages are sized from the rows seen', async () => {
  await mock({ reset: 1, opts: JSON.stringify({ pad: 20000 }) });
  const a = api();
  const counts = [];
  const orig = a.fetchPage.bind(a);
  a.fetchPage = (sid, offset, n, ...rest) => { counts.push(n); return orig(sid, offset, n, ...rest); };
  const logs = [];
  const sink = LX.memorySinkFactory();
  const m = await LX.runExport({ api: a, sinkFactory: sink, log: (l, msg) => logs.push(msg),
    config: { search: 'index=main', earliest: '-10h', latest: 'now', sliceSec: 0, pageSize: 50000, prefix: 'pg', hash: false } });
  assert.equal(m.rows, 3600);
  assert.equal(counts[0], 1000, 'probe');
  const later = counts.filter((n) => n !== 1000);
  assert.ok(later.length && later.every((n) => n > 1000 && n < 50000), JSON.stringify(counts));
  assert.ok(logs.some((l) => /rows are requested at a time/.test(l)), logs.join('\n'));
});

test('sh verify script: passes on the export, and reports missing, changed, resized and extra files (sh, dash, bash; sha256sum and shasum)', async () => {
  const { execFileSync, spawnSync } = await import('node:child_process');
  const fs = await import('node:fs');
  const os = await import('node:os');
  await mock({ reset: 1 });
  const sink = LX.memorySinkFactory();
  const m = await LX.runExport({ api: api(), sinkFactory: sink, log: quiet,
    config: { search: 'index=main', earliest: String(1700000000 - 7200), latest: '1700000000', sliceSec: 3600, maxRows: 300, prefix: 'sh t' } });
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lx-sh-'));
  for (const [n, b] of Object.entries(sink.files)) fs.writeFileSync(path.join(dir, n), Buffer.from(b));
  const script = path.join(dir, 'sh_t_verify.sh');
  assert.ok(fs.existsSync(script) && fs.existsSync(path.join(dir, 'sh_t_summary.txt')));
  const run = (shell, env) => spawnSync(shell, [script], { encoding: 'utf8', env: { ...process.env, ...(env || {}) } });
  for (const shell of ['sh', 'dash', 'bash']) {
    const r = run(shell);
    assert.equal(r.status, 0, shell + ': ' + r.stdout + r.stderr);
    assert.match(r.stdout, new RegExp(m.parts.length + ' file\\(s\\) listed: ' + m.parts.length + ' OK, 0 missing, 0 wrong size, 0 wrong checksum\\.\\nRESULT: OK'));
  }
  // macOS has shasum but no sha256sum.
  const bin = fs.mkdtempSync(path.join(os.tmpdir(), 'lx-bin-'));
  for (const t of ['shasum', 'cut', 'wc', 'tr', 'dirname', 'printf']) {
    const w = execFileSync('sh', ['-c', 'command -v ' + t], { encoding: 'utf8' }).trim();
    if (w.startsWith('/')) fs.symlinkSync(w, path.join(bin, t));
  }
  const mac = spawnSync('/usr/bin/dash', [script], { encoding: 'utf8', env: { PATH: bin } });
  assert.equal(mac.status, 0, mac.stdout + mac.stderr);
  // Damage: one missing, one changed (same size), one truncated, one extra.
  const parts = m.parts.map((p) => path.join(dir, p.file));
  fs.unlinkSync(parts[0]);
  const b1 = fs.readFileSync(parts[1]); b1[b1.length - 5] ^= 0xff; fs.writeFileSync(parts[1], b1);
  fs.truncateSync(parts[2], 10);
  fs.writeFileSync(path.join(dir, 'sh_t_part99999.csv.gz'), 'x');
  const bad = run('dash');
  assert.equal(bad.status, 1);
  assert.match(bad.stdout, /MISSING      sh_t_part00001\.csv\.gz/);
  assert.match(bad.stdout, /WRONG HASH   sh_t_part00002\.csv\.gz/);
  assert.match(bad.stdout, /WRONG SIZE   sh_t_part00003\.csv\.gz  \(10 bytes/);
  assert.match(bad.stdout, /EXTRA        sh_t_part99999\.csv\.gz/);
  assert.match(bad.stdout, /1 missing, 1 wrong size, 1 wrong checksum[\s\S]*RESULT: FAILED/);
  // Run from another directory: the script checks its own folder.
  assert.equal(spawnSync('sh', [script], { cwd: os.tmpdir() }).status, 1);
  fs.rmSync(dir, { recursive: true });
  fs.rmSync(bin, { recursive: true });
});

test('summary file describes the export', async () => {
  await mock({ reset: 1 });
  const sink = LX.memorySinkFactory();
  const m = await LX.runExport({ api: api(), sinkFactory: sink, log: quiet,
    config: { search: 'index=main\n| fields _time _raw', earliest: String(1700000000 - 3600), latest: '1700000000', sliceSec: 0, prefix: 'sum', exportedBy: 'tester', timeFormat: 'epoch' } });
  const text = Buffer.from(sink.files['sum_summary.txt']).toString();
  assert.match(text, /^Large Export \d+\.\d+\.\d+: export summary\n/);
  assert.match(text, /Exported by:   tester\n/);
  assert.match(text, /Search:        search index=main \| fields _time _raw\n/);
  assert.match(text, /Time range:    2023-11-14T21:13:20Z  to  2023-11-14T22:13:20Z/);
  assert.match(text, /Rows:          360\n/);
  assert.match(text, new RegExp('Files:         ' + m.parts.length + '  \\('));
  assert.match(text, /Format:        csv, gzip, _time in epoch seconds, newest first\n/);
  assert.ok(!/\n\n\n/.test(text));
  assert.equal(m.exportedBy, 'tester');
});

test('slices with warnings are listed in the manifest', async () => {
  await mock({ reset: 1 });
  await mock({ job_cap: 100 });
  const m = await LX.runExport({ api: api(), sinkFactory: LX.memorySinkFactory(), log: quiet,
    config: { search: 'index=main', earliest: String(1700000000 - 7200), latest: '1700000000', sliceSec: 3600, minSliceSec: 1800, prefix: 'ws' } });
  await mock({ job_cap: 0 });
  assert.ok(m.warningCount > 0);
  assert.ok(m.slicesWithWarnings.length > 0 && m.slicesWithWarnings.length <= 4, JSON.stringify(m.slicesWithWarnings));
  for (const w of m.slicesWithWarnings) assert.ok(w.latest - w.earliest === 1800, JSON.stringify(w));
});

test('requests per second can be capped', async () => {
  await mock({ reset: 1 });
  const a = api();
  const times = [];
  const orig = a.fetch;
  a.fetch = (u, i) => { times.push(Date.now()); return orig(u, i); };
  await LX.runExport({ api: a, sinkFactory: LX.memorySinkFactory(), log: quiet,
    config: { search: 'index=main', earliest: String(1700000000 - 3600), latest: '1700000000', sliceSec: 900, prefix: 'rc', maxRequestsPerSec: 20 } });
  assert.ok(times.length > 10);
  for (let i = 1; i < times.length; i++) assert.ok(times[i] - times[i - 1] >= 45, 'gap ' + (times[i] - times[i - 1]) + ' ms at ' + i);
});

test('role limits include inherited roles; a shared limit is mentioned', async () => {
  await mock({ reset: 1, opts: JSON.stringify({ roles: ['user'], role_quotas: { user: [3, 100] }, role_imported: { user: [6, 250] }, role_cumulative: { user: 40 } }) });
  const pf = await LX.preflight(api(), LX.normalizeConfig({ search: 'index=main', earliest: '-1h', parallel: 8, prefix: 'p' }));
  assert.deepEqual([pf.jobs, pf.diskMB, pf.parallel, pf.cumulative], [6, 250, 5, 40]);
  assert.ok(pf.notes.some(([, t]) => /shared by everyone with that role/.test(t)));
  await mock({ reset: 1 });
});

test('field sample is spread over the range', async () => {
  await mock({ reset: 1 });
  const a = api();
  const ranges = [];
  const orig = a.dispatch.bind(a);
  a.dispatch = (o, ...rest) => { if (/fieldsummary/.test(o.search)) ranges.push([o.earliest, o.latest, /head (\d+)/.exec(o.search)[1]]); return orig(o, ...rest); };
  const found = await LX.sampleFields(a, LX.normalizeConfig({ search: 'index=main', earliest: String(1700000000 - 5000), latest: '1700000000', prefix: 'p' }), {});
  assert.equal(ranges.length, 5, JSON.stringify(ranges));
  assert.deepEqual(ranges.map((r) => r[2]), ['200', '200', '200', '200', '200']);
  assert.equal(ranges[0][0], 1699995000);
  assert.equal(ranges[4][1], 1700000000);
  for (let i = 1; i < 5; i++) assert.equal(ranges[i][0], ranges[i - 1][1]);
  assert.ok(found.find((f) => f.field === '_raw').count > 200);
});

test('Azure Blob sink: export straight into a container, through faults; large files go in blocks', async () => {
  await mock({ reset: 1, opts: JSON.stringify({ blob_error_rate: 0.3, pad: 12000 }) });
  const sink = LX.azureSinkFactory(origin + '/_blob/exports/daily?sv=2022-11-02&sp=cw&sig=testsig', { rOpts: { baseDelay: 5, tries: 8 } });
  assert.equal(sink.where, origin.replace('http://', '') + '/_blob/exports/daily');
  await mock({ opts: JSON.stringify({ blob_error_rate: 0 }) });
  await sink.check('az');
  await mock({ opts: JSON.stringify({ blob_error_rate: 0.3 }) });
  const m = await LX.runExport({ api: api(), sinkFactory: sink, log: quiet, retryDelayMs: 5,
    config: { search: 'index=main', earliest: String(1700000000 - 6 * 3600), latest: '1700000000', sliceSec: 3600, prefix: 'az', maxBytes: 10 * 1024 * 1024, gzip: false } });
  const st = await (await fetch(origin + '/_mock?blobs=1')).json();
  assert.ok(st.faults.blob > 0, 'faults were injected: ' + JSON.stringify(st.faults) + ' ' + JSON.stringify(m.parts.map((p) => p.bytes)));
  const names = Object.keys(st.blobs).sort();
  assert.ok(names.every((n) => n.startsWith('exports/daily/az_')), names.join());
  assert.ok(!names.some((n) => /resume\.json|write-test/.test(n)), names.join());
  for (const p of m.parts) {
    const b = st.blobs['exports/daily/' + p.file];
    assert.ok(b, p.file);
    assert.deepEqual([b.size, b.sha256], [p.bytes, p.sha256]);
  }
  assert.ok(m.parts.some((p) => p.bytes > 8 * 1024 * 1024), 'at least one file was sent in blocks');
  assert.equal(st.uncommitted_blocks, 0);
  for (const f of ['az_manifest.json', 'az_verify.ps1', 'az_verify.sh', 'az_sha256.txt', 'az_summary.txt']) assert.ok(st.blobs['exports/daily/' + f], f);
  assert.equal(m.rows, 2160);
  assert.match(m.destination, /_blob\/exports\/daily$/);
  // A wrong signature fails at once, with a reason.
  await assert.rejects(LX.azureSinkFactory(origin + '/_blob/exports?sv=1&sig=wrong').check('x'), /HTTP 403 AuthenticationFailed\. The SAS URL may have expired/);
  assert.throws(() => LX.parseBlobUrl('https://acct.blob.core.windows.net/c'), /SAS/);
  assert.throws(() => LX.parseBlobUrl('https://acct.blob.core.windows.net/?sv=1&sig=x'), /container/);
  await mock({ reset: 1 });
});

test('folder picker failures are explained by kind', () => {
  const blocked = LX.folderPickerMessage({ name: 'NotAllowedError', message: 'not allowed' });
  assert.match(blocked, /did not allow access to a folder \(NotAllowedError: not allowed\)/);
  assert.match(blocked, /File editing/);
  assert.match(blocked, /policy/);
  assert.match(blocked, /download parts/);
  assert.match(LX.folderPickerMessage({ name: 'SecurityError', message: 'gesture' }), /Click the button again/);
  assert.match(LX.folderPickerMessage({ name: 'TypeError', message: 'x' }), /Pick or create a normal folder/);
});
