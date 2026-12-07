// Volume / memory stress test of the real dashboard in headless Chromium.
// Exports ROWS events (~600 B each as JSON) through the UI into a folder
// (File System Access API, backed by OPFS), sampling the page's JS heap and
// the renderer's RSS throughout, then verifies every row in the browser.
//
// Run: node tests/stress/volume_browser.mjs [rows=2000000] [format=jsonl] [gzip=1] [screenshot.png]
//
// Optional environment:
//   DENSITY=266   events per second (266/s = 23M/day); rows / DENSITY = seconds of data
//   PAD=400       bytes of padding in _raw          JOB_CAP=n  server caps jobs at n results (finalized)
//   SLICE=1d      slice size in the form             SPLIT=256MB  split size
//   PAUSE_AT=0.4  press Pause at this fraction of rows, then Resume from the banner
import { spawn, execSync } from 'node:child_process';
import { createRequire } from 'node:module';
import path from 'node:path';
import fs from 'node:fs';
import os from 'node:os';
import { fileURLToPath } from 'node:url';

const require = createRequire(import.meta.url);
const { chromium } = require('playwright');
const here = path.dirname(fileURLToPath(import.meta.url));
const ROWS = Number(process.argv[2] || 2_000_000);
const FORMAT = process.argv[3] || 'jsonl';
const GZIP = (process.argv[4] ?? '1') === '1';
const SHOT = process.argv[5];
const NOW = 1_700_000_000;
const DENSITY = Number(process.env.DENSITY || 1);
const SECONDS = Math.ceil(ROWS / DENSITY);
const PAD = Number(process.env.PAD ?? 400);
const SLICE = process.env.SLICE || '1d';
const SPLIT = process.env.SPLIT || '256MB';
const SPLIT_BYTES = (() => { const m = /^(\d+)\s*(MB|GB)$/i.exec(SPLIT); return Number(m[1]) * 2 ** (m[2].toUpperCase() === 'GB' ? 30 : 20); })();
const PAUSE_AT = Number(process.env.PAUSE_AT || 0);
const FIRST_SEQ = (NOW - SECONDS) * DENSITY;
if (SECONDS * DENSITY !== ROWS) throw new Error('rows must be a multiple of DENSITY');

// The mock forks one process per request, so parallel requests really run in parallel.
const mockOpts = { step: 1, pad: Number(process.env.PAD ?? 400), density: Number(process.env.DENSITY || 1), noise: Number(process.env.NOISE || 0) };
const proc = spawn('python3', [path.join(here, '..', 'mock_splunkd.py'), '0', '--fork', '--opts', JSON.stringify(mockOpts),
  '--job-cap', process.env.JOB_CAP || '0', '--maxresultrows', '50000'], { stdio: ['ignore', 'pipe', 'inherit'] });
const origin = await new Promise((resolve) => proc.stdout.on('data', (d) => {
  const m = /http:\/\/[\d.]+:\d+/.exec(String(d));
  if (m) resolve(m[0]);
}));

function rendererRssMB() {
  // Largest chromium renderer process (the page).
  const out = execSync("ps -eo rss,args | grep -- '--type=renderer' | grep -v grep || true").toString();
  return Math.max(0, ...out.trim().split('\n').filter(Boolean).map((l) => Number(l.trim().split(/\s+/)[0]) / 1024));
}

// A persistent (on-disk) profile, like a real user's browser. The default
// Playwright context is incognito-like, where OPFS lives in memory.
const profile = fs.mkdtempSync(path.join(os.tmpdir(), 'lx-volume-profile-'));
const browser = await chromium.launchPersistentContext(profile);
const samples = [];
try {
  const page = browser.pages()[0] || await browser.newPage();
  page.on('pageerror', (e) => console.error('PAGE ERROR', e));
  let crashed = false;
  page.on('crash', () => { crashed = true; console.error('\nRENDERER CRASHED'); });
  page.on('console', (m) => { if (m.type() === 'error' || m.type() === 'warning') console.error('\nCONSOLE', m.type(), m.text()); });
  await page.addInitScript(() => localStorage.setItem('large_export:more:v1', '{"search":true,"output":true,"azure":true}'));
  await page.addInitScript(() => {
    window.showDirectoryPicker = async () => (await navigator.storage.getDirectory()).getDirectoryHandle('volume', { create: true });
  });
  const cdp = await page.context().newCDPSession(page);
  await cdp.send('Performance.enable');
  // The export runs in a worker with its own heap; reach it through the page's CDP session.
  const workerSessions = new Set();
  const waiting = new Map();
  let msgId = 0;
  cdp.on('Target.attachedToTarget', (e) => { if (e.targetInfo.type === 'worker') workerSessions.add(e.sessionId); });
  cdp.on('Target.detachedFromTarget', (e) => workerSessions.delete(e.sessionId));
  cdp.on('Target.receivedMessageFromTarget', (e) => {
    const m = JSON.parse(e.message);
    const w = waiting.get(m.id);
    if (w) { waiting.delete(m.id); w(m.result || null); }
  });
  await cdp.send('Target.setAutoAttach', { autoAttach: true, waitForDebuggerOnStart: false, flatten: false });
  const workerSend = (method, params) => new Promise((resolve) => {
    const sessionId = [...workerSessions].at(-1);
    if (!sessionId) return resolve(null);
    const id = ++msgId;
    waiting.set(id, resolve);
    cdp.send('Target.sendMessageToTarget', { sessionId, message: JSON.stringify({ id, method, params: params || {} }) }).catch(() => resolve(null));
    setTimeout(() => { waiting.delete(id); resolve(null); }, 30000);
  });
  const workerHeap = async () => ((await workerSend('Runtime.getHeapUsage')) || {}).usedSize / 1048576 || 0;
  await page.goto(origin.replace('127.0.0.1', 'localhost') + '/en-US/app/large_export/large_export');
  await page.fill('textarea[name=search]', 'index=main');
  await page.fill('input[name=earliest]', String(NOW - SECONDS));
  await page.fill('input[name=latest]', String(NOW));
  await page.fill('input[name=slice]', SLICE);
  await page.fill('input[name=parallel]', '2');
  await page.selectOption('select[name=format]', FORMAT);
  await page.fill('input[name=maxBytes]', SPLIT);
  await page.fill('input[name=prefix]', 'vol');
  if (!GZIP) await page.uncheck('input[name=gzip]');

  const t0 = Date.now();
  await page.click('.lx-start-folder');
  let done = false;
  let paused = null;
  let profiling = null;
  while (!done) {
    await new Promise((r) => setTimeout(r, 2000));
    if (crashed) throw new Error('renderer crashed after ' + ((Date.now() - t0) / 1000).toFixed(0) + 's; last status: ' + (samples.at(-1) || {}).status);
    const { metrics: pre } = await cdp.send('Performance.getMetrics');
    const heapPre = pre.find((m) => m.name === 'JSHeapUsedSize').value / 1048576;
    await cdp.send('HeapProfiler.collectGarbage'); // live (retained) heap, to spot leaks
    const { metrics } = await cdp.send('Performance.getMetrics');
    const heap = metrics.find((m) => m.name === 'JSHeapUsedSize').value / 1048576;
    const status = await page.textContent('.lx-stats');
    const log = await page.textContent('.lx-log');
    // The export runs in a worker, whose heap is separate from the page's.
    const workerHeapMB = await workerHeap();
    await workerSend('HeapProfiler.collectGarbage');
    const workerLiveMB = await workerHeap();
    samples.push({ t: (Date.now() - t0) / 1000, heapMB: heapPre, liveHeapMB: heap, workerHeapMB, workerLiveMB, rssMB: rendererRssMB(), status });
    process.stderr.write(`\r${samples.at(-1).t.toFixed(0)}s heap=${heap.toFixed(0)}MB worker=${workerLiveMB.toFixed(0)}MB rss=${samples.at(-1).rssMB.toFixed(0)}MB  ${status}        `);
    // PROFILE=file.cpuprofile: a CPU profile of the export worker from 20 s to 50 s into the run.
    if (process.env.PROFILE && !profiling && samples.at(-1).t > 20) {
      profiling = 'on';
      await workerSend('Profiler.enable');
      await workerSend('Profiler.setSamplingInterval', { interval: 200 });
      await workerSend('Profiler.start');
    } else if (profiling === 'on' && samples.at(-1).t > 50) {
      profiling = 'done';
      const r = await workerSend('Profiler.stop');
      if (r && r.profile) fs.writeFileSync(process.env.PROFILE, JSON.stringify(r.profile));
    }
    if (/Done:/.test(log)) done = true;
    if (/ERROR|error/.test(log) && !done) throw new Error('export error: ' + log.split('\n').slice(-5).join(' | '));
    if (Date.now() - t0 > 150 * 60 * 1000) throw new Error('timeout');
    const rowsNow = Number(((/([\d,]+) rows/.exec(status) || [])[1] || '0').replace(/,/g, ''));
    if (PAUSE_AT && !paused && rowsNow >= PAUSE_AT * ROWS) {
      // Press Pause, wait for it to settle, then resume from the banner, as a user would.
      await page.click('.lx-stop');
      await page.waitForFunction(() => /Paused/.test(document.querySelector('.lx-log').textContent), null, { timeout: 600000 });
      const banner = await page.textContent('.lx-resume');
      paused = { atRows: rowsNow, atSec: Math.round((Date.now() - t0) / 1000), banner: banner.slice(0, 200) };
      process.stderr.write(`\nPAUSED at ${rowsNow} rows: ${paused.banner}\n`);
      await new Promise((r) => setTimeout(r, 3000));
      await page.click('.lx-resume button:has-text("Resume into folder")');
    }
  }
  const secs = (Date.now() - t0) / 1000;
  process.stderr.write('\n');
  if (SHOT) await page.screenshot({ path: SHOT, fullPage: true });

  // Verify in the page: stream every file back, count rows, check each seq exactly once.
  const fullLog = await page.textContent('.lx-log');

  // The app's own check of the folder against the manifest (sizes and SHA-256).
  const tv = Date.now();
  await page.click('.lx-verify');
  await page.waitForFunction(() => /Verified:|Verification failed|ERROR/.test(document.querySelector('.lx-log').textContent), null, { timeout: 60 * 60 * 1000 });
  const verifyLog = await page.textContent('.lx-log');
  const appVerify = { ok: /Verified:/.test(verifyLog), seconds: +((Date.now() - tv) / 1000).toFixed(1), result: verifyLog.split(/\d+:\d+:\d+ [AP]M\s+/).pop().slice(0, 200) };
  const check = await page.evaluate(async ({ FIRST_SEQ, ROWS, FORMAT }) => {
    const dir = await (await navigator.storage.getDirectory()).getDirectoryHandle('volume');
    const seen = new Uint8Array(ROWS);
    let rows = 0, dups = 0, bad = 0, files = 0, diskBytes = 0, manifest = null;
    const names = [];
    for await (const [name] of dir.entries()) names.push(name);
    names.sort();
    for (const name of names) {
      const f = await (await dir.getFileHandle(name)).getFile();
      if (name.endsWith('manifest.json')) { manifest = JSON.parse(await f.text()); continue; }
      if (/_log_[0-9_]+\.txt$/.test(name) || /_(verify\.ps1|verify\.sh|sha256\.txt|summary\.txt|resume\.json)$/.test(name)) continue;
      files++;
      diskBytes += f.size;
      let s = f.stream();
      if (name.endsWith('.gz')) s = s.pipeThrough(new DecompressionStream('gzip'));
      const reader = s.pipeThrough(new TextDecoderStream()).getReader();
      let carry = '';
      const re = FORMAT === 'jsonl' ? /"seq":"(\d+)"/ : /,(\d{6,}),"a\d/;
      let first = FORMAT === 'csv';
      for (;;) {
        const { done, value } = await reader.read();
        const chunk = done ? carry + '\n' : carry + value;
        const lines = chunk.split('\n');
        carry = done ? '' : lines.pop();
        for (const line of lines) {
          if (!line) continue;
          if (first) { first = false; continue; }
          const m = re.exec(line);
          if (!m) { bad++; continue; }
          const i = Number(m[1]) - FIRST_SEQ;
          if (i < 0 || i >= ROWS) { bad++; continue; }
          if (seen[i]) dups++;
          seen[i] = 1;
          rows++;
        }
        if (done) break;
      }
    }
    let missing = 0;
    for (let i = 0; i < ROWS; i++) if (!seen[i]) missing++;
    return { rows, dups, bad, missing, files, diskBytes, manifestRows: manifest && manifest.rows, uncompressed: manifest && manifest.bytes_uncompressed, maxPart: manifest && Math.max(...manifest.parts.map((p) => p.bytes_uncompressed)), slices: manifest && manifest.slices, warnings: manifest && manifest.warningCount };
  }, { FIRST_SEQ, ROWS, FORMAT });

  const heaps = samples.map((s) => s.heapMB);
  const rss = samples.map((s) => s.rssMB);
  const report = {
    rows: ROWS, format: FORMAT, gzip: GZIP, seconds: secs, minutes: +(secs / 60).toFixed(1),
    density: DENSITY, days: +(SECONDS / 86400).toFixed(2), slice: SLICE, jobCap: Number(process.env.JOB_CAP || 0),
    slicesRun: check.slices, autoSplits: (fullLog.match(/splitting it in two/g) || []).length, manifestWarnings: check.warnings,
    pause: paused,
    rowsPerSec: Math.round(ROWS / secs),
    uncompressedGB: +(check.uncompressed / 2 ** 30).toFixed(2),
    onDiskMB: +(check.diskBytes / 2 ** 20).toFixed(1),
    MBperSec: +(check.uncompressed / 2 ** 20 / secs).toFixed(1),
    files: check.files, maxPartMB: +(check.maxPart / 2 ** 20).toFixed(1),
    heapMB: { min: Math.round(Math.min(...heaps)), max: Math.round(Math.max(...heaps)), last: Math.round(heaps.at(-1)) },
    workerHeapMB: (() => {
      const w = samples.map((s) => s.workerHeapMB).filter((v) => v > 0);
      if (!w.length) return null;
      const q = Math.max(1, w.length >> 2);
      const avg = (a) => Math.round(a.reduce((x, y) => x + y, 0) / a.length);
      const live = samples.map((s) => s.workerLiveMB).filter((v) => v > 0);
      return { min: Math.round(Math.min(...w)), max: Math.round(Math.max(...w)),
        liveAfterGc: { firstQuarterAvg: avg(live.slice(0, q)), lastQuarterAvg: avg(live.slice(-q)), max: Math.round(Math.max(...live)) } };
    })(),
    inWorker: /Running in a background worker/.test(fullLog),
    rendererRssMB: { max: Math.round(Math.max(...rss)), firstQuarterMax: Math.round(Math.max(...rss.slice(0, Math.max(1, rss.length >> 2)))), lastQuarterMax: Math.round(Math.max(...rss.slice(-Math.max(1, rss.length >> 2)))) },
    liveHeapAfterGcMB: (() => {
      const live = samples.map((s) => s.liveHeapMB);
      const q = Math.max(1, live.length >> 2);
      const avg = (a) => Math.round(a.reduce((x, y) => x + y, 0) / a.length);
      return { firstQuarterAvg: avg(live.slice(0, q)), lastQuarterAvg: avg(live.slice(-q)), max: Math.round(Math.max(...live)) };
    })(),
    heapFirstHalfMaxMB: Math.round(Math.max(...heaps.slice(0, heaps.length >> 1))),
    heapSecondHalfMaxMB: Math.round(Math.max(...heaps.slice(heaps.length >> 1))),
    verify: { found: check.rows, missing: check.missing, duplicates: check.dups, continuationLines: FORMAT === 'csv' ? check.bad : undefined, unexpectedLines: check.bad - (FORMAT === 'csv' ? check.rows : 0), manifestRows: check.manifestRows }
  };
  // CSV rows span two lines (the multivalue field holds a newline), so a line-based
  // reader sees exactly one continuation line per row.
  report.appVerify = appVerify;
  report.ok = appVerify.ok && check.rows === ROWS && !check.missing && !check.dups && check.bad === (FORMAT === 'csv' ? ROWS : 0) && check.manifestRows === ROWS && check.maxPart <= SPLIT_BYTES;
  console.log(JSON.stringify(report, null, 1));
  process.exitCode = report.ok ? 0 : 1;
} finally {
  await browser.close();
  proc.kill();
  fs.rmSync(profile, { recursive: true, force: true });
}
