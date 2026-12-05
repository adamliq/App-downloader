// Stress scenarios for the Large Export engine (the code the dashboard runs),
// against the mock splunkd with fault injection. Files go to real disk through
// a sink that behaves like Chrome's File System Access API (writes go to a
// .crswap file that only becomes the real file on close()).
//
// Run: node tests/stress/stress_engine.mjs [scenario ...]
import { spawn, execFileSync } from 'node:child_process';
import { createRequire } from 'node:module';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const require = createRequire(import.meta.url);
const LX = require('../../large_export/appserver/static/large_export.js');
const NOW = 1_700_000_000;

// ---------------------------------------------------------------- helpers
function diskSink(dir) {
  return {
    kind: 'disk',
    async open(name) {
      const tmp = path.join(dir, name + '.crswap');
      const fh = await fs.promises.open(tmp, 'w');
      return {
        write: (u8) => fh.write(u8),
        close: async () => { await fh.close(); await fs.promises.rename(tmp, path.join(dir, name)); },
        abort: async () => { await fh.close().catch(() => {}); await fs.promises.unlink(tmp).catch(() => {}); }
      };
    },
    remove: (name) => fs.promises.unlink(path.join(dir, name))
  };
}

// Like window.localStorage: ~5M UTF-16 code units per origin, keys included.
// The app's own checkpoint store runs on top of it.
function quotaStorage(limitChars = 5_000_000) {
  const m = new Map();
  let used = 0;
  const stats = { saves: 0, maxChars: 0, charsWritten: 0 };
  return {
    stats,
    get length() { return m.size; },
    key: (i) => [...m.keys()][i] ?? null,
    getItem: (k) => (m.has(k) ? m.get(k) : null),
    setItem: (k, v) => {
      v = String(v);
      const next = used - (m.has(k) ? k.length + m.get(k).length : 0) + k.length + v.length;
      stats.saves++;
      stats.charsWritten += v.length;
      stats.maxChars = Math.max(stats.maxChars, next);
      if (next > limitChars) {
        const e = new Error("Failed to execute 'setItem' on 'Storage': Setting the value of '" + k + "' exceeded the quota.");
        e.name = 'QuotaExceededError';
        throw e;
      }
      m.set(k, v);
      used = next;
    },
    removeItem: (k) => { if (m.has(k)) { used -= k.length + m.get(k).length; m.delete(k); } }
  };
}
function quotaCheckpoints(limitChars) {
  const storage = quotaStorage(limitChars);
  const cps = LX.localStorageCheckpoints(storage);
  cps.stats = storage.stats;
  return cps;
}

let origin, proc;
async function startMock() {
  proc = spawn('python3', [path.join(here, '..', 'mock_splunkd.py'), '0'], { stdio: ['ignore', 'pipe', 'inherit'] });
  origin = await new Promise((resolve) => proc.stdout.on('data', (d) => {
    const m = /http:\/\/[\d.]+:\d+/.exec(String(d));
    if (m) resolve(m[0]);
  }));
}
async function mock(params) {
  const r = await fetch(origin + '/_mock?' + new URLSearchParams(params));
  return r.json();
}
function makeApi() {
  return new LX.SplunkWebApi({ base: origin + '/en-US', app: 'search', document: { cookie: 'splunkweb_csrf_token_8000=csrf123' }, pollMs: 5, retryDelayMs: 20 });
}

// Run to completion like a user would: on failure, press Resume (up to maxResumes).
async function runToCompletion(sc, dir) {
  const cps = sc.checkpoints || quotaCheckpoints();
  const disk = diskSink(dir);
  // Hard-crash simulation: after N writes the "tab dies": writes never return,
  // nothing is closed, and we resume from whatever checkpoint was last saved.
  let crashesLeft = sc.crashes || 0, crashes = 0, crashed = null;
  const sink = {
    kind: 'folder',
    remove: (name) => disk.remove(name),
    open: async (name) => {
      const f = await disk.open(name);
      const mine = runEpoch;
      const isPart = name.includes('_part');
      return {
        write: (u8) => {
          if (mine !== runEpoch) return new Promise(() => {});   // a run that "died" never writes again
          if (!isPart) return f.write(u8);                       // faults are injected into the data files
          if (stallsLeft > 0 && --writesUntilStall <= 0) { stallsLeft--; writesUntilStall = 3 + Math.floor(rand() * 10); return new Promise(() => {}); }
          if (crashesLeft > 0 && --writesUntilCrash <= 0) { crashed && crashed(); return new Promise(() => {}); }
          if (diskFullIn > 0 && --diskFullIn === 0) { const e = new Error('The operation failed because it would cause the application to exceed its storage quota.'); e.name = 'QuotaExceededError'; return Promise.reject(e); }
          return f.write(u8);
        },
        close: () => f.close(), abort: () => f.abort()
      };
    }
  };
  let runEpoch = 0;
  let diskFullIn = sc.diskFullAfter || 0;
  let stallsLeft = sc.stalls || 0, writesUntilStall = 3 + Math.floor(rand() * 10);
  let writesUntilCrash = 2 + Math.floor(rand() * (sc.crashEvery || 10));
  const logs = [];
  let resumes = 0, pauses = 0, errors = [];
  let pagesUntilPause = sc.pauses ? 1 + Math.floor(rand() * sc.pauseEvery) : Infinity;
  let pausesLeft = sc.pauses || 0;
  for (;;) {
    runEpoch++;
    const ctrl = new AbortController();
    const api = makeApi();
    if (pausesLeft > 0) {
      const real = api.fetchPage.bind(api);
      api.fetchPage = async (...a) => {
        if (--pagesUntilPause <= 0 && !ctrl.signal.aborted) ctrl.abort();
        return real(...a);
      };
    }
    // "Resume from a folder": the browser's checkpoint is gone; <prefix>_resume.json in the folder is used.
    let resumeFrom = cps.load();
    if (sc.resumeFromFile && (pauses || resumes)) {
      cps.clear();
      resumeFrom = JSON.parse(fs.readFileSync(path.join(dir, sc.config.prefix + '_resume.json'), 'utf8'));
    }
    const crash = new Promise((res) => { crashed = () => res('crash'); });
    try {
      const run = LX.runExport({
        api, sinkFactory: sink, checkpoints: cps, signal: ctrl.signal, retryDelayMs: 20, ioTimeoutMs: sc.ioTimeoutMs, resumeFileMs: sc.resumeFileMs,
        config: resumeFrom ? undefined : sc.config, resumeFrom: resumeFrom || undefined,
        log: (lvl, m) => logs.push(lvl + ' ' + m)
      });
      run.catch(() => {});
      const manifest = await Promise.race([run, crash]);
      if (manifest === 'crash') {
        // The dead tab's pending jobs are left to expire, like in real life.
        crashes++;
        crashesLeft--;
        writesUntilCrash = 2 + Math.floor(rand() * (sc.crashEvery || 10));
        // Crashed before the first file was saved: nothing to resume, start over.
        continue;
      }
      return { manifest, resumes, pauses, crashes, errors, logs, cps };
    } catch (e) {
      if (e.name === 'AbortError') {
        pauses++;
        pausesLeft--;
        pagesUntilPause = 1 + Math.floor(rand() * sc.pauseEvery);
        if (sc.expireJobsOnPause && rand() < sc.expireJobsOnPause) await mock({ drop_jobs: 1 });
        if (sc.stopAfterPauses && pauses >= sc.stopAfterPauses) return { manifest: null, resumes, pauses, errors, logs, cps };
        continue;
      }
      errors.push(e.message);
      if (!cps.load()) return { manifest: null, resumes, pauses, errors, logs, cps, fatal: e.message };
      if (++resumes > (sc.maxResumes ?? 0)) return { manifest: null, resumes, pauses, errors, logs, cps, fatal: e.message };
    }
  }
}

const SEED = Number(process.env.SEED || 42);
let seed = SEED;
function rand() { seed = (seed * 1103515245 + 12345) % 2147483648; return seed / 2147483648; }

// ---------------------------------------------------------------- scenarios
const H = 3600;
const base = (hours) => ({ search: 'index=main', earliest: String(NOW - hours * H), latest: String(NOW) });
const SCENARIOS = {
  'chaos-csv': {
    desc: '21,600 hostile-valued rows; 8% 503/429, 4% dropped connections, 1% jobs vanish mid-download, slow jobs; 4 parallel',
    opts: { step: 2, weird: true, error_rate: 0.08, reset_rate: 0.04, vanish_rate: 0.01, slow_polls: 3 },
    config: { ...base(12), sliceSec: 1800, parallel: 4, pageSize: 300, maxRows: 700, format: 'csv', gzip: true },
    maxResumes: 50, allowWarnings: /search job disappeared/
  },
  'chaos-jsonl': {
    desc: 'same faults, JSON Lines, split at 256 KB',
    opts: { step: 2, weird: true, error_rate: 0.08, reset_rate: 0.04, vanish_rate: 0.01, slow_polls: 3, seed: 7 },
    config: { ...base(12), sliceSec: 1800, parallel: 4, pageSize: 300, maxBytes: 256 * 1024, format: 'jsonl', gzip: true },
    maxResumes: 50, allowWarnings: /search job disappeared/
  },
  'vanishing-jobs': {
    desc: '5% of result requests find the job deleted (TTL expiry / admin / SH restart); must recover in-run',
    opts: { step: 2, weird: true, vanish_rate: 0.05, seed: 3 },
    config: { ...base(6), sliceSec: 3600, parallel: 2, pageSize: 200, maxRows: 2000, format: 'csv', gzip: true },
    expectWarnings: true
  },
  'crash-storm': {
    desc: '8 hard crashes (writes hang, nothing closed); resume from the last checkpoint each time',
    opts: { step: 2, weird: true },
    config: { ...base(6), sliceSec: 1200, parallel: 3, pageSize: 250, maxRows: 900, format: 'csv', gzip: true },
    crashes: 8, crashEvery: 4, ignoreLeftoverJobs: true
  },
  'stalled-disk': {
    desc: '4 disk writes hang forever (stalled drive); the watchdog must fail them so the user can resume',
    opts: { step: 2 },
    config: { ...base(4), sliceSec: 1800, parallel: 2, pageSize: 250, maxRows: 800, format: 'csv', gzip: false },
    stalls: 4, ioTimeoutMs: 300, maxResumes: 10, expectResumes: 4
  },
  'pause-storm': {
    desc: '30 random pauses; 40% of the time the jobs expire while paused',
    opts: { step: 2, weird: true },
    config: { ...base(6), sliceSec: 1200, parallel: 3, pageSize: 250, maxRows: 900, format: 'csv', gzip: true },
    pauses: 30, pauseEvery: 6, expireJobsOnPause: 0.4
  },
  'wide-drift-csv': {
    desc: '300 extra fields on every event + 40 rotating field names (schema drift), CSV',
    opts: { wide: 300, drift: 40 },
    config: { ...base(6), sliceSec: 3600, parallel: 2, pageSize: 200, format: 'csv', gzip: true }
  },
  'wide-drift-jsonl': {
    desc: 'same, JSON Lines',
    opts: { wide: 300, drift: 40 },
    config: { ...base(6), sliceSec: 3600, parallel: 2, pageSize: 200, format: 'jsonl', gzip: true }
  },
  'huge-values': {
    desc: '1 MB field on every 300th event, 2 KB padding on all, split at 4 MB',
    opts: { huge_every: 300, pad: 2000 },
    config: { ...base(6), sliceSec: 3600, parallel: 2, pageSize: 50, maxBytes: 4 * 1024 * 1024, format: 'csv', gzip: true }
  },
  'deep-split-exact': {
    desc: 'server caps jobs at 50 results; 1 event/s; one 1h slice must split down to <50s pieces',
    opts: { step: 1 }, jobCap: 50,
    config: { ...base(1), sliceSec: 3600, minSliceSec: 1, parallel: 4, format: 'csv', gzip: false }
  },
  'deep-split-floor': {
    desc: 'same, but the 60s minimum slice still holds 60 > 50 results: must warn, not hide it',
    opts: { step: 1 }, jobCap: 50, expectTruncation: true,
    config: { ...base(1), sliceSec: 3600, parallel: 4, format: 'csv', gzip: false }
  },
  'burst': {
    desc: '5,000 events in one second, job cap 1,000: unsplittable, must warn',
    opts: { step: 10, burst: { [NOW - 1800]: 5000 } }, jobCap: 1000, expectTruncation: true,
    config: { ...base(1), sliceSec: 3600, minSliceSec: 1, parallel: 2, format: 'jsonl', gzip: true }
  },
  'gaps': {
    desc: 'every other hour empty; 15-minute slices',
    opts: { step: 5, gap_hours: 2 },
    config: { ...base(12), sliceSec: 900, parallel: 4, format: 'csv', gzip: true, maxRows: 1000 }
  },
  'long-range-checkpoint': {
    desc: '1 year in 1-minute slices (525,600 slices): the checkpoint must fit in localStorage (5M chars)',
    opts: { step: 3600 },
    config: { search: 'index=main', earliest: String(NOW - 365 * 86400), latest: String(NOW), sliceSec: 60, parallel: 2, maxRows: 1, format: 'csv', gzip: false },
    pauses: 3, pauseEvery: 3, stopAfterPauses: 3, partial: true
  },

  // ---- iteration scenarios (FIXES.md) ----
  'sso-html-pages': {
    desc: 'now and then a call answers 200 with an HTML sign-in/proxy page instead of JSON: no rows may be lost',
    opts: { step: 2, html_rate: 0.08 },
    config: { search: 'index=main', earliest: String(NOW - 4 * 3600), latest: String(NOW), sliceSec: 900, parallel: 2, pageSize: 300, format: 'csv', gzip: true }
  },
  'cut-off-json': {
    desc: 'now and then a 200 answer is cut-off JSON: no rows may be lost',
    opts: { step: 2, badjson_rate: 0.08 },
    config: { search: 'index=main', earliest: String(NOW - 4 * 3600), latest: String(NOW), sliceSec: 900, parallel: 2, pageSize: 300, format: 'jsonl', gzip: true }
  },
  'search-quota-busy': {
    desc: 'the concurrent search limit is reached for a while (30 dispatches refused): the export must wait, not fail',
    opts: { step: 2, busy_dispatches: 30 },
    config: { search: 'index=main', earliest: String(NOW - 4 * 3600), latest: String(NOW), sliceSec: 900, parallel: 4, format: 'csv', gzip: true }
  },
  'failed-jobs': {
    desc: 'some search jobs end FAILED (search process died): the slice is run again',
    opts: { step: 2, job_fail_rate: 0.1 },
    config: { search: 'index=main', earliest: String(NOW - 6 * 3600), latest: String(NOW), sliceSec: 900, parallel: 2, format: 'csv', gzip: true }
  },
  'retry-after': {
    desc: '429 answers carry Retry-After: the client must not come back early', expectNoEarly: true,
    opts: { step: 2, error_rate: 0.05, retry_after: 1 },
    config: { search: 'index=main', earliest: String(NOW - 2 * 3600), latest: String(NOW), sliceSec: 900, parallel: 2, pageSize: 300, format: 'csv', gzip: true }
  },
  'outage-restart': {
    desc: 'Splunk is down for 4 s mid-export (503 pages from the load balancer) and comes back with all jobs gone',
    opts: { step: 2, outage_after: 40, outage_secs: 4 }, allowWarnings: /search job disappeared/,
    config: { search: 'index=main', earliest: String(NOW - 4 * 3600), latest: String(NOW), sliceSec: 900, parallel: 2, pageSize: 300, format: 'csv', gzip: true }
  },
  'status-vanish': {
    desc: 'jobs disappear while still being polled (404 on the status call): the slice is run again',
    opts: { step: 2, status_vanish_rate: 0.04, slow_polls: 3 },
    config: { search: 'index=main', earliest: String(NOW - 6 * 3600), latest: String(NOW), sliceSec: 900, parallel: 2, format: 'csv', gzip: true }
  },
  'disk-full': {
    desc: 'the disk fills up mid-export (write fails): a clear message, and Resume finishes exactly once space is freed',
    opts: { step: 1 }, diskFullAfter: 12, maxResumes: 1, expectResumes: 1, expectError: /disk is full/i,
    config: { search: 'index=main', earliest: String(NOW - 4 * 3600), latest: String(NOW), sliceSec: 900, parallel: 2, pageSize: 500, maxRows: 2000, format: 'csv', gzip: true }
  },
  'resume-from-folder': {
    desc: 'paused 6 times; every resume uses <prefix>_resume.json from the folder, as if the browser had forgotten the export',
    opts: { step: 2 }, pauses: 6, pauseEvery: 12, resumeFromFile: true, resumeFileMs: 0,
    config: { search: 'index=main', earliest: String(NOW - 6 * 3600), latest: String(NOW), sliceSec: 900, parallel: 2, pageSize: 300, maxRows: 700, format: 'csv', gzip: true }
  },
  'large-rows-page-size': {
    desc: '1 MB events: the page size must drop after the probe, with no oversized request (max_body would blank it)', expectLog: /rows are requested at a time/,
    opts: { step: 20, huge_every: 1, max_body: 100 << 20 }, maxresultrows: 50000,
    config: { search: 'index=main', earliest: String(NOW - 2 * 3600), latest: String(NOW), sliceSec: 0, parallel: 1, format: 'jsonl', gzip: true }
  },
  'busy-lowers-parallel': {
    desc: 'concurrent search limit hit: parallel jobs are lowered for the rest of the run', expectLog: /parallel jobs are lowered to/,
    opts: { step: 2, busy_dispatches: 6 },
    config: { search: 'index=main', earliest: String(NOW - 4 * 3600), latest: String(NOW), sliceSec: 900, parallel: 4, format: 'csv', gzip: true }
  },

  // ---- limits: run only when named, or with LIMITS=1 ----
  'limit-files-20k': {
    limit: true, desc: '20,000 part files in one folder (1 row each)',
    opts: { step: 60 },
    config: { search: 'index=main', earliest: String(NOW - 20000 * 60), latest: String(NOW), sliceSec: 86400, parallel: 2, maxRows: 1, format: 'csv', gzip: false }
  },
  'limit-files-80k': {
    limit: true, allowWarnings: /Could not save the resume checkpoint/, desc: '80,000 part files with checksums: the checkpoint outgrows localStorage; the export must still finish',
    opts: { step: 60 },
    config: { search: 'index=main', earliest: String(NOW - 80000 * 60), latest: String(NOW), sliceSec: 86400, parallel: 2, maxRows: 1, format: 'csv', gzip: false }
  },
  'limit-files-80k-nohash': {
    limit: true, desc: '80,000 part files without checksums',
    opts: { step: 60 },
    config: { search: 'index=main', earliest: String(NOW - 80000 * 60), latest: String(NOW), sliceSec: 86400, parallel: 2, maxRows: 1, format: 'csv', gzip: false, hash: false }
  },
  'limit-row-32mb': {
    limit: true, desc: 'events with a 32 MB field', opts: { step: 60, huge_every: 20, huge_bytes: 32 << 20 },
    config: { search: 'index=main', earliest: String(NOW - 3600), latest: String(NOW), sliceSec: 900, parallel: 2, format: 'csv', gzip: true }
  },
  'limit-row-128mb': {
    limit: true, desc: 'events with a 128 MB field', opts: { step: 60, huge_every: 20, huge_bytes: 128 << 20 },
    config: { search: 'index=main', earliest: String(NOW - 3600), latest: String(NOW), sliceSec: 900, parallel: 2, format: 'jsonl', gzip: true }
  },
  'limit-row-300mb': {
    limit: true, desc: 'events with a 300 MB field', opts: { step: 60, huge_every: 30, huge_bytes: 300 << 20 },
    config: { search: 'index=main', earliest: String(NOW - 3600), latest: String(NOW), sliceSec: 900, parallel: 1, pageParallel: 1, format: 'jsonl', gzip: true }
  },
  'limit-row-600mb': {
    limit: true, expectFatal: /One event is too large for the browser/, desc: 'an event with a 600 MB field (larger than a JavaScript string can be): must stop quickly with a clear message', opts: { step: 60, huge_every: 60, huge_bytes: 600 << 20 },
    config: { search: 'index=main', earliest: String(NOW - 3600), latest: String(NOW), sliceSec: 900, parallel: 1, pageParallel: 1, format: 'jsonl', gzip: true }
  },
  'limit-page-too-big': {
    limit: true, desc: 'result pages larger than the browser can read arrive empty: rows per request must shrink, no rows lost',
    opts: { step: 10, huge_every: 7, max_body: 6 << 20 }, allowWarnings: /^$/, expectPageShrink: true,
    config: { search: 'index=main', earliest: String(NOW - 7200), latest: String(NOW), sliceSec: 1800, parallel: 2, pageSize: 500, format: 'jsonl', gzip: true }
  },
  'limit-wide-5k': {
    limit: true, desc: '5,000 columns', opts: { step: 10, wide: 5000 },
    config: { search: 'index=main', earliest: String(NOW - 3600), latest: String(NOW), sliceSec: 900, parallel: 2, format: 'csv', gzip: true }
  },
  'limit-wide-30k': {
    limit: true, desc: '30,000 columns', opts: { step: 60, wide: 30000 },
    config: { search: 'index=main', earliest: String(NOW - 3600), latest: String(NOW), sliceSec: 900, parallel: 2, format: 'csv', gzip: true }
  },
  'limit-drift-20k': {
    limit: true, desc: '20,000 different field names appearing over time (CSV header keeps growing)', opts: { step: 1, drift: 20000 },
    config: { search: 'index=main', earliest: String(NOW - 6 * 3600), latest: String(NOW), sliceSec: 900, parallel: 2, format: 'csv', gzip: true }
  },
  'limit-parallel-32': {
    limit: true, desc: '32 parallel jobs and 16 requests in flight', opts: { step: 1 },
    config: { search: 'index=main', earliest: String(NOW - 2 * 86400), latest: String(NOW), sliceSec: 900, parallel: 32, pageParallel: 16, pageSize: 500, format: 'csv', gzip: true }
  },
  'limit-one-job-2m': {
    limit: true, desc: '2,000,000 rows from a single job with no slicing', opts: { step: 1, density: 10 },
    config: { search: 'index=main', earliest: String(NOW - 200000), latest: String(NOW), sliceSec: 0, parallel: 1, format: 'csv', gzip: true, maxCount: 5000000 }, maxresultrows: 50000
  },
  'limit-slices-10k': {
    limit: true, desc: '7 days in 1-minute slices, nearly all empty (10,080 searches)', opts: { step: 3600 },
    config: { search: 'index=main', earliest: String(NOW - 7 * 86400), latest: String(NOW), sliceSec: 60, parallel: 4, format: 'csv', gzip: false }
  }
};

// ---------------------------------------------------------------- main
await startMock();
const only = process.argv.slice(2);
const results = [];
try {
  for (const [name, sc] of Object.entries(SCENARIOS)) {
    if (only.length ? !only.includes(name) : !!sc.limit !== !!process.env.LIMITS) continue;
    await mock({ reset: 1, opts: JSON.stringify({ ...(sc.opts || {}), seed: ((sc.opts || {}).seed || 1) * 1000 + SEED }), job_cap: sc.jobCap || 0, maxresultrows: sc.maxresultrows || 1000 });
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lx-stress-' + name + '-'));
    const prefix = name.replace(/[^a-z0-9]/g, '_');
    sc.config = { ...sc.config, prefix };
    const t0 = Date.now();
    let r, crash = null;
    try { r = await runToCompletion(sc, dir); } catch (e) { crash = e.stack; }
    const secs = (Date.now() - t0) / 1000;
    const st = await mock({});
    const res = { name, secs, faults: st.faults, dispatches: st.dispatches, leftoverJobs: st.jobs.length };
    if (crash) { res.ok = false; res.fatal = crash; results.push(res); console.log(JSON.stringify(res)); continue; }
    Object.assign(res, { resumes: r.resumes, pauses: r.pauses, checkpointMaxChars: r.cps.stats?.maxChars, checkpointCharsWritten: r.cps.stats?.charsWritten });
    if (r.fatal && process.env.DEBUG_LOG) console.log(r.logs.slice(-12).join('\n'));
    if (sc.expectFatal) {
      res.ok = !!r.fatal && sc.expectFatal.test(r.fatal) && secs < 300;
      res.fatal = r.fatal;
      sc.ignoreLeftoverJobs = true;
    } else if (r.fatal) {
      res.ok = false;
      res.fatal = r.fatal;
    } else if (sc.partial) {
      res.ok = r.pauses === sc.stopAfterPauses && r.errors.length === 0 && !!r.cps.load();
      if (r.errors.length) res.fatal = r.errors[0];
    } else {
      const spec = {
        dir, prefix, format: sc.config.format, opts: sc.opts,
        earliest: Number(sc.config.earliest), latest: Number(sc.config.latest),
        maxBytes: sc.config.maxBytes, maxRows: sc.config.maxRows, allowMissing: !!sc.expectTruncation
      };
      let report;
      try {
        report = JSON.parse(execFileSync('python3', [path.join(here, 'validate.py'), JSON.stringify(spec)], { encoding: 'utf8', maxBuffer: 1 << 26 }));
      } catch (e) { report = JSON.parse(e.stdout); }
      res.validation = report;
      // The checksum file must satisfy the real sha256sum, and no resume file may outlive a finished export.
      if (sc.config.hash !== false) {
        try { execFileSync('sha256sum', ['-c', '--quiet', prefix + '_sha256.txt'], { cwd: dir, encoding: 'utf8', stdio: 'pipe' }); res.sha256sum = 'OK'; }
        catch (e) { res.sha256sum = String(e.stderr || e.message).slice(0, 200); report.ok = false; }
      }
      if (fs.existsSync(path.join(dir, prefix + '_resume.json'))) { res.resumeFileLeft = true; report.ok = false; }
      res.rows = report.found;
      res.files = report.files;
      res.warnings = r.manifest.warnings.length;
      res.warningSamples = [...new Set(r.manifest.warnings.map((w) => w.replace(/\[.*?\)/, '[..)').replace(/[\d,]+ rows/, 'N rows')))].slice(0, 3);
      res.ok = report.ok && (sc.expectTruncation ? report.missing > 0 && res.warnings > 0 : sc.expectWarnings ? res.warnings > 0 && r.resumes === 0 : sc.expectResumes ? r.resumes === sc.expectResumes : res.warnings === 0 || r.pauses > 0 || r.resumes > 0 || r.crashes > 0 ||
        (sc.allowWarnings && r.manifest.warnings.every((w) => sc.allowWarnings.test(w))));
      if (sc.expectLog) { res.ok = res.ok && r.logs.some((l) => sc.expectLog.test(l)); }
      if (sc.expectError) { res.ok = res.ok && r.errors.some((e) => sc.expectError.test(e)); }
      if (sc.expectNoEarly) { res.early = st.faults.early || 0; res.ok = res.ok && !res.early; }
      if (sc.expectPageShrink) { res.pageShrinkLogged = r.logs.some((l) => /too large for the browser/.test(l)); res.ok = res.ok && res.pageShrinkLogged && res.warnings === 0; }
      res.resumeErrors = [...new Set(r.errors.map((e) => e.replace(/mock\.\d+/g, 'mock.N')))].slice(0, 3);
    }
    res.leftoverJobsOk = res.leftoverJobs === 0 || !!sc.ignoreLeftoverJobs;
    if (r && r.crashes !== undefined) res.crashes = r.crashes;
    fs.rmSync(dir, { recursive: true, force: true });
    results.push(res);
    console.log(JSON.stringify(res));
  }
} finally {
  proc.kill();
}
const failed = results.filter((r) => !r.ok);
console.log('\n' + results.map((r) => `${r.ok ? 'PASS' : 'FAIL'}  ${r.name.padEnd(22)} ${String(r.rows ?? '-').padStart(7)} rows  ${String(r.files ?? '-').padStart(5)} files  ${r.secs.toFixed(1).padStart(6)}s  resumes=${r.resumes ?? '-'} pauses=${r.pauses ?? '-'}${r.fatal ? '  ' + r.fatal.split('\n')[0].slice(0, 120) : ''}`).join('\n'));
process.exit(failed.length ? 1 : 0);
