// End-to-end test of the dashboard UI in headless Chromium against the mock.
// Run: node tests/e2e_browser.mjs [screenshot.png]
import { spawn } from 'node:child_process';
import { createRequire } from 'node:module';
import { gunzipSync } from 'node:zlib';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import assert from 'node:assert/strict';

const require = createRequire(import.meta.url);
const { chromium } = require('playwright');
const here = path.dirname(fileURLToPath(import.meta.url));

const proc = spawn('python3', [path.join(here, 'mock_splunkd.py'), '0'], { stdio: ['ignore', 'pipe', 'inherit'] });
const origin = await new Promise((resolve) => proc.stdout.on('data', (d) => {
  const m = /http:\/\/[\d.]+:\d+/.exec(String(d));
  if (m) resolve(m[0]);
}));
const page_url = origin.replace('127.0.0.1', 'localhost') + '/en-US/app/large_export/large_export'; // localhost = secure context

const browser = await chromium.launch();
try {
  const ctx = await browser.newContext({ acceptDownloads: true });
  const page = await ctx.newPage();
  page.on('pageerror', (e) => { throw e; });

  // ---- 1. Folder mode (File System Access API, backed by OPFS here) ----
  await page.addInitScript(() => {
    window.showDirectoryPicker = async () => {
      const mode = localStorage.getItem('test:picker');
      if (mode === 'blocked') throw new DOMException('blocked by policy', 'SecurityError');
      if (mode === 'none') throw new Error('the folder picker must not be needed here');
      const root = await navigator.storage.getDirectory();
      return root.getDirectoryHandle(mode || 'export-test', { create: true });
    };
  });
  await page.goto(page_url);
  await page.fill('textarea[name=search]', 'index=main sourcetype=access');
  await page.fill('input[name=earliest]', '-4h');
  await page.fill('input[name=slice]', '1h');
  await page.fill('input[name=maxRows]', '400');
  await page.fill('input[name=prefix]', 'web');
  await page.click('.lx-start-folder');
  await page.waitForFunction(() => /Done:/.test(document.querySelector('.lx-log').textContent), null, { timeout: 60000 });
  const folder = await page.evaluate(async () => {
    const dir = await (await navigator.storage.getDirectory()).getDirectoryHandle('export-test');
    const out = {};
    for await (const [name, h] of dir.entries()) {
      const f = await h.getFile();
      const stream = name.endsWith('.gz') ? f.stream().pipeThrough(new DecompressionStream('gzip')) : f.stream();
      out[name] = await new Response(stream).text();
    }
    return out;
  });
  const logFile = Object.keys(folder).find((n) => /^web_log_\d{8}_\d{6}\.txt$/.test(n));
  assert.ok(logFile, 'log file saved next to the export');
  assert.match(folder[logFile], /INFO Done: 1,440 rows/);
  const names = Object.keys(folder).filter((n) => n !== logFile).sort();
  assert.deepEqual(names, ['web_manifest.json', 'web_part00001.csv.gz', 'web_part00002.csv.gz', 'web_part00003.csv.gz', 'web_part00004.csv.gz', 'web_verify.ps1']);
  // The PowerShell verify script lists every data file with the size and SHA-256 the file really has on disk.
  const onDisk = await page.evaluate(async () => {
    const dir = await (await navigator.storage.getDirectory()).getDirectoryHandle('export-test');
    const out = {};
    for await (const [name, h] of dir.entries()) {
      const buf = await (await h.getFile()).arrayBuffer();
      const hash = [...new Uint8Array(await crypto.subtle.digest('SHA-256', buf))].map((b) => b.toString(16).padStart(2, '0')).join('');
      out[name] = [buf.byteLength, hash];
    }
    return out;
  });
  const listed = /\$list = @'\r\n([^]*?)\r\n'@/.exec(folder['web_verify.ps1'])[1].split('\r\n').map((l) => l.split('\t'));
  assert.deepEqual(listed.map((l) => l[0]), names.filter((n) => n.endsWith('.gz')));
  for (const [name, size, sha] of listed) assert.deepEqual([Number(size), sha], onDisk[name], name);
  assert.equal(listed.reduce((a, l) => a + Number(l[3]), 0), 1440);
  assert.match(await page.textContent('.lx-log'), /Saved web_verify\.ps1/);
  const manifest = JSON.parse(folder['web_manifest.json']);
  assert.equal(manifest.rows, 1440);
  const dataLines = names.filter((n) => n.endsWith('.gz')).map((n) => folder[n]).join('').match(/^\d{4}-\d\d-\d\dT/gm).length;
  assert.equal(dataLines, 1440);
  assert.match(await page.textContent('.lx-log'), /Running in a background worker/);
  console.log('folder mode OK:', names.join(', '));
  if (process.argv[2]) await page.screenshot({ path: process.argv[2], fullPage: true });

  // ---- 2. Download mode (fallback for browsers without the API) ----
  const downloads = [];
  page.on('download', (d) => downloads.push(d));
  await page.check('input[name=lx-mode][value=search]');
  await page.fill('input[name=maxRows]', '0');
  await page.fill('input[name=maxBytes]', '64KB');
  await page.selectOption('select[name=format]', 'jsonl');
  await page.fill('input[name=prefix]', 'dl');
  await page.fill('input[name=earliest]', '-2h');
  await page.click('.lx-start-dl');
  await page.waitForFunction(() => /Done:.*720 rows/.test(document.querySelector('.lx-log').textContent), null, { timeout: 60000 });
  await page.waitForTimeout(500);
  let rows = 0;
  for (const d of downloads) {
    const buf = fs.readFileSync(await d.path());
    if (d.suggestedFilename().endsWith('.gz')) {
      assert.ok(buf.length <= 64 * 1024);
      rows += gunzipSync(buf).toString().trim().split('\n').length;
    }
  }
  assert.equal(rows, 720);
  assert.ok(downloads.some((d) => d.suggestedFilename() === 'dl_manifest.json'));
  assert.ok(downloads.some((d) => d.suggestedFilename() === 'dl_verify.ps1'));
  assert.match(await page.textContent('.lx-log'), /Running in a background worker/);
  console.log('download mode OK:', downloads.length, 'files');

  // ---- 3. A folder the browser refuses (managed Edge policy) ----
  await page.evaluate(() => localStorage.setItem('test:picker', 'blocked'));
  await page.click('.lx-start-folder');
  await page.waitForFunction(() => /did not allow access to a folder/.test(document.querySelector('.lx-log').textContent), null, { timeout: 10000 });
  assert.match(await page.textContent('.lx-log'), /policy/);
  assert.equal(await page.isEnabled('.lx-start-folder'), true);
  console.log('blocked folder OK');

  // ---- 4. Second tab is refused; pause, reload, resume without choosing the folder again ----
  await fetch(origin + '/_mock?' + new URLSearchParams({ opts: JSON.stringify({ slow_polls: 2 }) }));
  await page.evaluate(() => localStorage.setItem('test:picker', 'resume-test'));
  await page.selectOption('select[name=format]', 'csv');
  await page.fill('input[name=maxBytes]', '1GB');
  await page.fill('input[name=maxRows]', '300');
  await page.fill('input[name=prefix]', 'rs');
  await page.fill('input[name=earliest]', '-6h');
  await page.click('.lx-start-folder');
  await page.waitForFunction(() => /slice 1 /.test(document.querySelector('.lx-log').textContent), null, { timeout: 30000 });

  const page2 = await ctx.newPage();
  await page2.goto(page_url);
  await page2.fill('textarea[name=search]', 'index=main');
  await page2.click('.lx-start-dl');
  await page2.waitForFunction(() => /Another tab or window is already running/.test(document.querySelector('.lx-log').textContent), null, { timeout: 10000 });
  await page2.close();
  console.log('second tab refused OK');

  await page.waitForFunction(() => /\b[1-9]\d* file\(s\)/.test(document.querySelector('.lx-stats').textContent), null, { timeout: 60000 });
  await page.click('.lx-stop');
  await page.waitForFunction(() => /Paused\./.test(document.querySelector('.lx-log').textContent), null, { timeout: 30000 });
  await page.evaluate(() => localStorage.setItem('test:picker', 'none'));
  await page.reload();
  await page.click('.lx-resume button:has-text("Resume into folder")');
  await page.waitForFunction(() => /Done:|picker must not/.test(document.querySelector('.lx-log').textContent), null, { timeout: 120000 });
  const log4 = await page.textContent('.lx-log');
  assert.match(log4, /Continuing in the same folder \("resume-test"\)/);
  assert.match(log4, /Done: 2,160 rows/);
  const resumed = await page.evaluate(async () => {
    const dir = await (await navigator.storage.getDirectory()).getDirectoryHandle('resume-test');
    let lines = 0;
    const names = [];
    for await (const [name, h] of dir.entries()) {
      names.push(name);
      if (!name.endsWith('.gz')) continue;
      const text = await new Response((await h.getFile()).stream().pipeThrough(new DecompressionStream('gzip'))).text();
      lines += text.match(/^\d{4}-\d\d-\d\dT/gm).length;
    }
    return { lines, names };
  });
  assert.equal(resumed.lines, 2160);
  assert.ok(resumed.names.every((n) => n.startsWith('rs_')), resumed.names.join(','));
  console.log('pause + reload + resume into remembered folder OK');

  // ---- 5. Network drops mid-export (Wi-Fi/VPN/sleep): carries on by itself; tab title shows the outcome ----
  await page.evaluate(() => localStorage.setItem('test:picker', 'offline-test'));
  await page.fill('textarea[name=search]', 'index=main');
  await page.fill('input[name=maxRows]', '0');
  await page.fill('input[name=prefix]', 'off');
  await page.fill('input[name=earliest]', '-6h');
  await page.fill('input[name=slice]', '1h');
  await page.click('.lx-start-folder');
  await page.waitForFunction(() => /slice 2 /.test(document.querySelector('.lx-log').textContent), null, { timeout: 60000 });
  assert.match(await page.title(), /^\d+% - /);
  await ctx.setOffline(true);
  await page.waitForTimeout(6000);
  await ctx.setOffline(false);
  await page.waitForFunction(() => /Done:|Progress saved|Paused/.test(document.querySelector('.lx-log').textContent), null, { timeout: 120000 });
  const log5 = await page.textContent('.lx-log');
  assert.match(log5, /Done: 2,160 rows/);
  assert.match(log5, /network is offline|Request failed \(Network error/i);
  assert.match(await page.title(), /^Done - /);
  console.log('network drop survived OK:', /network is offline/.test(log5) ? 'waited while offline' : 'retried');

  // ---- 6. Verify a folder: passes, then catches a changed file ----
  await page.click('.lx-verify');
  await page.waitForFunction(() => /Verified:|Verification failed/.test(document.querySelector('.lx-log').textContent), null, { timeout: 30000 });
  assert.match(await page.textContent('.lx-log'), /Verified: 1 file\(s\), 2,160 rows/);
  await page.evaluate(async () => {
    const dir = await (await navigator.storage.getDirectory()).getDirectoryHandle('offline-test');
    const fh = await dir.getFileHandle('off_part00001.csv.gz');
    const bytes = new Uint8Array(await (await fh.getFile()).arrayBuffer());
    bytes[bytes.length >> 1] ^= 1;
    const w = await fh.createWritable();
    await w.write(bytes);
    await w.close();
  });
  await page.click('.lx-verify');
  await page.waitForFunction(() => /Verification failed/.test(document.querySelector('.lx-log').textContent), null, { timeout: 30000 });
  assert.match(await page.textContent('.lx-log'), /off_part00001\.csv\.gz: contents differ.*Verification failed: 1 problem/s);
  console.log('verify OK');

  // ---- 7. Estimate ----
  await fetch(origin + '/_mock?' + new URLSearchParams({ opts: JSON.stringify({ slow_polls: 1 }) }));
  await page.click('.lx-estimate');
  await page.waitForFunction(() => /About [\d,]+ rows|error/i.test(document.querySelector('.lx-log').textContent), null, { timeout: 30000 });
  assert.match(await page.textContent('.lx-log'), /About 2,160 rows, .* in about 1 file\(s\) and 6 search job\(s\)/);
  console.log('estimate OK');

  // ---- 8. Settings are remembered; a link prefills the form ----
  await page.goto(page_url + '?search=' + encodeURIComponent('index=linked | fields host') + '&earliest=-2h%40h&format=jsonl&order=oldest');
  const form = await page.evaluate(() => Object.fromEntries(['search', 'earliest', 'latest', 'slice', 'format', 'order', 'maxRows'].map((n) => [n, document.querySelector('[name="' + n + '"]').value])));
  assert.deepEqual(form, { search: 'index=linked | fields host', earliest: '-2h@h', latest: 'now', slice: '1h', format: 'jsonl', order: 'oldest', maxRows: '0' });
  await page.goto(page_url + '?sid=1700000000.42');
  assert.equal(await page.inputValue('input[name=sid]'), '1700000000.42');
  assert.equal(await page.isVisible('input[name=sid]'), true);
  assert.equal(await page.isVisible('textarea[name=search]'), false);
  console.log('remembered settings + link prefill OK');

  // ---- 9. Date and time pickers, in a browser set to Sydney time (UTC+11) ----
  // The mock's "now" is 2023-11-14T22:13:20Z = 2023-11-15 09:13:20 in Sydney.
  const ctx2 = await browser.newContext({ timezoneId: 'Australia/Sydney', locale: 'en-AU' });
  const p2 = await ctx2.newPage();
  p2.on('pageerror', (e) => { throw e; });
  await p2.addInitScript(() => {
    window.showDirectoryPicker = async () => (await navigator.storage.getDirectory()).getDirectoryHandle('picker-test', { create: true });
  });
  await p2.goto(page_url);
  assert.match(await p2.textContent('.lx-time-hint'), /UTC\+11:00/);
  assert.equal(await p2.inputValue('.lx-dt[data-for=earliest]'), '', 'no date shown for a relative time');
  await p2.fill('.lx-dt[data-for=earliest]', '2023-11-15T06:00');
  await p2.fill('.lx-dt[data-for=latest]', '2023-11-15T08:00');
  assert.equal(await p2.inputValue('input[name=earliest]'), '2023-11-15T06:00:00+11:00');
  assert.equal(await p2.inputValue('input[name=latest]'), '2023-11-15T08:00:00+11:00');
  // Typing an absolute time moves the picker; typing a relative one clears it.
  await p2.fill('input[name=latest]', '2023-11-15 08:30');
  assert.equal(await p2.inputValue('.lx-dt[data-for=latest]'), '2023-11-15T08:30');
  await p2.fill('input[name=latest]', 'now');
  assert.equal(await p2.inputValue('.lx-dt[data-for=latest]'), '');
  await p2.fill('.lx-dt[data-for=latest]', '2023-11-15T08:00');
  await p2.fill('textarea[name=search]', 'index=main');
  await p2.fill('input[name=slice]', '30m');
  await p2.fill('input[name=prefix]', 'pick');
  await p2.click('.lx-start-folder');
  await p2.waitForFunction(() => /Done:|ERROR|error/.test(document.querySelector('.lx-log').textContent), null, { timeout: 60000 });
  const log9 = await p2.textContent('.lx-log');
  assert.match(log9, /Time range 2023-11-14T19:00:00\.000Z -> 2023-11-14T21:00:00\.000Z split into 4 slice/);
  assert.match(log9, /Done: 720 rows/);
  const man9 = await p2.evaluate(async () => {
    const dir = await (await navigator.storage.getDirectory()).getDirectoryHandle('picker-test');
    return JSON.parse(await (await (await dir.getFileHandle('pick_manifest.json')).getFile()).text());
  });
  assert.deepEqual([man9.earliest, man9.latest, man9.rows], ['1699988400.000', '1699995600.000', 720]);
  // The picked range is remembered and shown again in the pickers.
  await p2.reload();
  assert.equal(await p2.inputValue('input[name=earliest]'), '2023-11-15T06:00:00+11:00');
  assert.equal(await p2.inputValue('.lx-dt[data-for=earliest]'), '2023-11-15T06:00');
  // Time zone choice and the UTC equivalents.
  assert.match(await p2.textContent('select[name=timeZone] option:checked'), /This computer \(Australia\/Sydney\)/);
  assert.equal(await p2.textContent('.lx-utc-earliest'), '2023-11-14 19:00:00 UTC');
  assert.equal(await p2.textContent('.lx-utc-latest'), '2023-11-14 21:00:00 UTC');
  // Changing the zone keeps the clock time and moves the instant.
  await p2.selectOption('select[name=timeZone]', 'UTC');
  assert.equal(await p2.inputValue('input[name=earliest]'), '2023-11-15T06:00:00+00:00');
  assert.equal(await p2.textContent('.lx-utc-earliest'), '2023-11-15 06:00:00 UTC');
  await p2.selectOption('select[name=timeZone]', 'America/New_York');
  assert.equal(await p2.inputValue('input[name=earliest]'), '2023-11-15T06:00:00-05:00');
  assert.equal(await p2.inputValue('.lx-dt[data-for=earliest]'), '2023-11-15T06:00');
  assert.equal(await p2.textContent('.lx-utc-earliest'), '2023-11-15 11:00:00 UTC');
  assert.match(await p2.textContent('.lx-time-hint'), /America\/New_York, UTC-05:00/);
  // A picked time in the chosen zone; a relative time has no fixed UTC value.
  await p2.fill('.lx-dt[data-for=earliest]', '2023-11-14T14:00');
  await p2.fill('.lx-dt[data-for=latest]', '2023-11-14T16:00');
  assert.equal(await p2.inputValue('input[name=latest]'), '2023-11-14T16:00:00-05:00');
  assert.equal(await p2.textContent('.lx-utc-latest'), '2023-11-14 21:00:00 UTC');
  await p2.fill('input[name=prefix]', 'pickny');
  await p2.click('.lx-start-folder');
  let manNy = null;
  for (let i = 0; i < 300 && !(manNy && manNy.rows === 720); i++) {
    await p2.waitForTimeout(200);
    manNy = await p2.evaluate(async () => {
      try {
        const dir = await (await navigator.storage.getDirectory()).getDirectoryHandle('picker-test');
        return JSON.parse(await (await (await dir.getFileHandle('pickny_manifest.json')).getFile()).text());
      } catch (e) { return null; }
    });
  }
  assert.deepEqual([manNy.earliest, manNy.latest, manNy.rows], ['1699988400.000', '1699995600.000', 720]);
  await p2.fill('input[name=latest]', 'now');
  assert.match(await p2.textContent('.lx-utc-latest'), /relative time/);
  await p2.reload();
  assert.equal(await p2.inputValue('select[name=timeZone]'), 'America/New_York');
  assert.equal(await p2.inputValue('.lx-dt[data-for=earliest]'), '2023-11-14T14:00');
  await ctx2.close();
  console.log('date and time pickers + time zone + UTC OK');

  // ---- 10. Bad weather, in the real page (FIXES.md 1.1-2.3) ----
  // Sign-in pages instead of JSON, cut-off answers, the concurrent search limit,
  // failed jobs, and a 3-second outage after which Splunk has forgotten its jobs.
  await fetch(origin + '/_mock?' + new URLSearchParams({ reset: 1, opts: JSON.stringify({ html_rate: 0.04, badjson_rate: 0.04, busy_dispatches: 3, job_fail_rate: 0.1, outage_after: 45, outage_secs: 3, seed: 7 }) }));
  const ctx3 = await browser.newContext();
  const p3 = await ctx3.newPage();
  p3.on('pageerror', (e) => { throw e; });
  await p3.addInitScript(() => {
    window.showDirectoryPicker = async () => (await navigator.storage.getDirectory()).getDirectoryHandle('weather-test', { create: true });
  });
  await p3.goto(page_url);
  await p3.fill('textarea[name=search]', 'index=main');
  await p3.fill('input[name=earliest]', String(1700000000 - 4 * 3600));
  await p3.fill('input[name=latest]', '1700000000');
  await p3.fill('input[name=slice]', '15m');
  await p3.fill('input[name=pageSize]', '100');
  await p3.fill('input[name=prefix]', 'weather');
  await p3.click('.lx-start-folder');
  await p3.waitForFunction(() => /Done:|ERROR/.test(document.querySelector('.lx-log').textContent), null, { timeout: 280000 });
  const log10 = await p3.textContent('.lx-log');
  assert.match(log10, /Done: 1,440 rows/, log10.slice(-1500));
  assert.match(log10, /concurrent search limit/);
  assert.match(log10, /web page instead of data|incomplete answer/);
  const man10 = await p3.evaluate(async () => {
    const dir = await (await navigator.storage.getDirectory()).getDirectoryHandle('weather-test');
    return JSON.parse(await (await (await dir.getFileHandle('weather_manifest.json')).getFile()).text());
  });
  assert.equal(man10.rows, 1440);
  const faults10 = (await (await fetch(origin + '/_mock')).json()).faults;
  assert.ok(faults10.html > 0 && faults10.busy === 3 && faults10.outage > 0, JSON.stringify(faults10));
  // Only "job disappeared, slice re-run" warnings are acceptable; nothing may say rows were skipped or lost.
  assert.ok(man10.warnings.every((w) => /disappeared/.test(w)), JSON.stringify(man10.warnings));
  await p3.click('.lx-verify');
  await p3.waitForFunction(() => /Verified:|Verification failed/.test(document.querySelector('.lx-log').textContent), null, { timeout: 60000 });
  assert.match(await p3.textContent('.lx-log'), /Verified: /);
  await ctx3.close();
  await fetch(origin + '/_mock?' + new URLSearchParams({ reset: 1 }));
  console.log('bad weather in the browser OK: ' + JSON.stringify(faults10));
  console.log('E2E PASS');
} finally {
  await browser.close();
  proc.kill();
}
