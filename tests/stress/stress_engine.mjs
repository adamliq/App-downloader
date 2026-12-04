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
    }
  };
}

// Like window.localStorage: ~5M UTF-16 code units per origin.
function quotaCheckpoints(limitChars = 5_000_000) {
  let v = null;
  const stats = { saves: 0, maxChars: 0 };
  return {
    stats,
    load: () => (v ? JSON.parse(v) : null),
    save: (s) => {
      const str = JSON.stringify(s);
      stats.saves++;
      stats.maxChars = Math.max(stats.maxChars, str.length);
      if (str.length > limitChars) {
        const e = new Error("Failed to execute 'setItem' on 'Storage': Setting the value of 'large_export:checkpoint:v1' exceeded the quota.");
        e.name = 'QuotaExceededError';
        throw e;
      }
      v = str;
    },
    clear: () => { v = null; }
  };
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
    open: async (name) => {
      const f = await disk.open(name);
      return {
        write: (u8) => {
          if (stallsLeft > 0 && --writesUntilStall <= 0) { stallsLeft--; writesUntilStall = 3 + Math.floor(rand() * 10); return new Promise(() => {}); }
          if (crashesLeft > 0 && --writesUntilCrash <= 0) { crashed && crashed(); return new Promise(() => {}); }
          return f.write(u8);
        },
        close: () => f.close(), abort: () => f.abort()
      };
    }
  };
  let stallsLeft = sc.stalls || 0, writesUntilStall = 3 + Math.floor(rand() * 10);
  let writesUntilCrash = 2 + Math.floor(rand() * (sc.crashEvery || 10));
  const logs = [];
  let resumes = 0, pauses = 0, errors = [];
  let pagesUntilPause = sc.pauses ? 1 + Math.floor(rand() * sc.pauseEvery) : Infinity;
  let pausesLeft = sc.pauses || 0;
  for (;;) {
    const ctrl = new AbortController();
    const api = makeApi();
    if (pausesLeft > 0) {
      const real = api.fetchPage.bind(api);
      api.fetchPage = async (...a) => {
        if (--pagesUntilPause <= 0 && !ctrl.signal.aborted) ctrl.abort();
        return real(...a);
      };
    }
    const resumeFrom = cps.load();
    const crash = new Promise((res) => { crashed = () => res('crash'); });
    try {
      const run = LX.runExport({
        api, sinkFactory: sink, checkpoints: cps, signal: ctrl.signal, retryDelayMs: 20, ioTimeoutMs: sc.ioTimeoutMs,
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
  }
};

// ---------------------------------------------------------------- main
await startMock();
const only = process.argv.slice(2);
const results = [];
try {
  for (const [name, sc] of Object.entries(SCENARIOS)) {
    if (only.length && !only.includes(name)) continue;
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
    Object.assign(res, { resumes: r.resumes, pauses: r.pauses, checkpointMaxChars: r.cps.stats?.maxChars });
    if (r.fatal) {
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
      res.rows = report.found;
      res.files = report.files;
      res.warnings = r.manifest.warnings.length;
      res.warningSamples = [...new Set(r.manifest.warnings.map((w) => w.replace(/\[.*?\)/, '[..)').replace(/[\d,]+ rows/, 'N rows')))].slice(0, 3);
      res.ok = report.ok && (sc.expectTruncation ? report.missing > 0 && res.warnings > 0 : sc.expectWarnings ? res.warnings > 0 && r.resumes === 0 : sc.expectResumes ? r.resumes === sc.expectResumes : res.warnings === 0 || r.pauses > 0 || r.resumes > 0 || r.crashes > 0 ||
        (sc.allowWarnings && r.manifest.warnings.every((w) => sc.allowWarnings.test(w))));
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
