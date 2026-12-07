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
  await ctx.addInitScript(() => localStorage.setItem('large_export:more:v1', '{"search":true,"output":true,"azure":true}'));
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
  assert.deepEqual(names, ['web_manifest.json', 'web_part00001.csv.gz', 'web_part00002.csv.gz', 'web_part00003.csv.gz', 'web_part00004.csv.gz', 'web_sha256.txt', 'web_summary.txt', 'web_verify.ps1', 'web_verify.sh']);
  assert.match(await page.textContent('.lx-log'), /Signed in as tester\. Your role allows 10 concurrent search\(es\) and 500 MB/);
  assert.equal(folder['web_sha256.txt'].trim().split('\n').length, 4);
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
  assert.match(await page.title(), /^(\d+%|Done) - /);   // the export may already be done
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
  await ctx2.addInitScript(() => localStorage.setItem('large_export:more:v1', '{"search":true,"output":true,"azure":true}'));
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
  await ctx3.addInitScript(() => localStorage.setItem('large_export:more:v1', '{"search":true,"output":true,"azure":true}'));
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

  // ---- 11. Form features of 1.9.0 ----
  await fetch(origin + '/_mock?' + new URLSearchParams({ reset: 1 }));
  const ctx4 = await browser.newContext({ timezoneId: 'Australia/Sydney', locale: 'en-AU' });
  await ctx4.addInitScript(() => localStorage.setItem('large_export:more:v1', '{"search":true,"output":true,"azure":true}'));
  const p4 = await ctx4.newPage();
  p4.on('pageerror', (e) => { throw e; });
  let promptAnswer = 'Nightly web';
  p4.on('dialog', (d) => (d.type() === 'prompt' ? d.accept(promptAnswer) : d.accept()));
  await p4.addInitScript(() => {
    window.showDirectoryPicker = async () => (await navigator.storage.getDirectory()).getDirectoryHandle('features-test', { create: true });
  });
  await p4.goto(page_url);
  const logText = () => p4.textContent('.lx-log');
  const readDir = () => p4.evaluate(async () => {
    const dir = await (await navigator.storage.getDirectory()).getDirectoryHandle('features-test');
    const out = {};
    for await (const [name, h] of dir.entries()) {
      const f = await h.getFile();
      out[name] = name.endsWith('.gz') ? new TextDecoder('utf-8', { ignoreBOM: true }).decode(await new Response(f.stream().pipeThrough(new DecompressionStream('gzip'))).arrayBuffer()) : await f.text();
    }
    return out;
  });
  // Quick ranges and the range summary.
  await p4.click('.lx-q[data-e="-1d@d"]');
  assert.deepEqual([await p4.inputValue('input[name=earliest]'), await p4.inputValue('input[name=latest]')], ['-1d@d', '@d']);
  assert.equal(await p4.textContent('.lx-range'), '');
  await p4.fill('.lx-dt[data-for=earliest]', '2023-11-15T06:00');
  await p4.fill('.lx-dt[data-for=latest]', '2023-11-15T08:00');
  await p4.fill('input[name=slice]', '30m');
  assert.equal(await p4.textContent('.lx-range'), 'Range: 2h 00m = 4 slices of 30 min');
  await p4.fill('.lx-dt[data-for=latest]', '2023-11-15T05:00');
  assert.match(await p4.textContent('.lx-range'), /Earliest is not before Latest/);
  await p4.fill('.lx-dt[data-for=latest]', '2023-11-15T08:00');
  // The time zone from the Splunk preferences is offered.
  await p4.waitForSelector('option.lx-splunk-tz', { state: 'attached' });
  assert.equal(await p4.textContent('option.lx-splunk-tz'), 'Splunk profile (Europe/Berlin)');
  assert.equal(await p4.inputValue('select[name=timeZone]'), '');
  // A saved search fills the form.
  await p4.click('.lx-saved-load');
  await p4.waitForSelector('.lx-saved:not([hidden])');
  await p4.selectOption('.lx-saved', { label: 'Errors last week' });
  assert.deepEqual([await p4.inputValue('textarea[name=search]'), await p4.inputValue('input[name=earliest]'), await p4.inputValue('input[name=latest]')], ['index=main status=500', '-7d@d', '@d']);
  // Pick fields from a sample.
  await p4.fill('textarea[name=search]', 'index=main');
  await p4.fill('input[name=earliest]', String(1700000000 - 7200));
  await p4.fill('input[name=latest]', '1700000000');
  await p4.click('.lx-fields-pick');
  await p4.waitForSelector('.lx-fields-list:not([hidden]) input[value=host]');
  await p4.check('.lx-fields-list input[value=_time]');
  await p4.check('.lx-fields-list input[value=host]');
  await p4.check('.lx-fields-list input[value=_raw]');
  await p4.uncheck('.lx-fields-list input[value=host]');
  await p4.check('.lx-fields-list input[value=status]');
  assert.equal(await p4.inputValue('input[name=fieldList]'), '_time, _raw, status');
  // TSV, epoch times and the Excel byte order mark.
  await p4.selectOption('select[name=format]', 'tsv');
  await p4.selectOption('select[name=timeFormat]', 'epoch');
  await p4.check('input[name=bom]');
  await p4.fill('input[name=slice]', '1h');
  await p4.fill('input[name=prefix]', 'tsv');
  // Save these settings under a name.
  await p4.click('.lx-profile-save');
  assert.equal(await p4.inputValue('.lx-profile'), 'Nightly web');
  await p4.click('.lx-start-folder');
  await p4.waitForFunction(() => /Done: 720 rows/.test(document.querySelector('.lx-log').textContent), null, { timeout: 60000 });
  await p4.waitForFunction(() => !document.querySelector('.lx-since-last').hidden);
  let files = await readDir();
  const tsv = files['tsv_part00001.tsv.gz'];
  assert.ok(tsv.startsWith('\uFEFF_time\t_raw\tstatus\n'), JSON.stringify(tsv.slice(0, 60)));
  const firstRow = tsv.split('\n')[1].split('\t');
  assert.equal(firstRow[0], '1699999990.000');
  assert.match(firstRow[1], /^event 169999999 status=\d+ msg="hello, \\?"world\\?""$/);
  assert.equal(tsv.trim().split('\n').length, 721);
  const man11 = JSON.parse(files['tsv_manifest.json']);
  assert.deepEqual(man11.range, { earliest: 1699992800, latest: 1700000000 });
  assert.deepEqual(man11.sliceDetail, [{ earliest: 1699996400, latest: 1700000000, rows: 360 }, { earliest: 1699992800, latest: 1699996400, rows: 360 }]);
  assert.ok(!('tsv_resume.json' in files), 'no resume file after a finished export');
  // "Since the last export" continues exactly where that one ended.
  assert.match(await p4.textContent('.lx-since-last'), /Since the last export \(2023-11-14 22:13:20 UTC\)/);
  await p4.click('.lx-since-last');
  assert.deepEqual([await p4.inputValue('input[name=earliest]'), await p4.inputValue('input[name=latest]')], ['1700000000', 'now']);
  // The saved settings come back after changing the form.
  await p4.selectOption('select[name=format]', 'csv');
  await p4.fill('textarea[name=search]', 'index=other');
  await p4.selectOption('.lx-profile', 'Nightly web');
  assert.deepEqual([await p4.inputValue('select[name=format]'), await p4.inputValue('textarea[name=search]'), await p4.inputValue('input[name=prefix]'), await p4.isChecked('input[name=bom]')], ['tsv', 'index=main', 'tsv', true]);
  await p4.reload();
  assert.ok((await p4.locator('.lx-profile option').allTextContents()).includes('Nightly web'));
  // Queue: two exports, one folder.
  await p4.fill('textarea[name=search]', 'index=main');
  await p4.fill('input[name=earliest]', String(1700000000 - 3600));
  await p4.fill('input[name=latest]', '1700000000');
  await p4.selectOption('select[name=format]', 'csv');
  await p4.fill('input[name=prefix]', '');
  await p4.click('.lx-queue-add');
  await p4.waitForFunction(() => /Give the export a file name prefix/.test(document.querySelector('.lx-log').textContent));
  await p4.fill('input[name=prefix]', 'q1');
  await p4.click('.lx-queue-add');
  await p4.click('.lx-queue-add');
  await p4.waitForFunction(() => /already has an export with the prefix "q1"/.test(document.querySelector('.lx-log').textContent));
  await p4.fill('input[name=earliest]', String(1700000000 - 7200));
  await p4.selectOption('select[name=format]', 'jsonl');
  await p4.fill('input[name=prefix]', 'q2');
  await p4.click('.lx-queue-add');
  assert.equal(await p4.textContent('.lx-queue-run'), 'Run queue (2)');
  assert.equal(await p4.locator('.lx-queue-item').count(), 2);
  await p4.click('.lx-queue-run');
  await p4.waitForFunction(() => /Queue: all 2 export\(s\) finished/.test(document.querySelector('.lx-log').textContent), null, { timeout: 120000 });
  files = await readDir();
  assert.deepEqual([JSON.parse(files['q1_manifest.json']).rows, JSON.parse(files['q2_manifest.json']).rows], [360, 720]);
  assert.ok('q1_part00001.csv.gz' in files && 'q2_part00001.jsonl.gz' in files);
  assert.equal(await p4.locator('.lx-queue-item').count(), 0);
  assert.equal(await p4.textContent('.lx-queue-run'), 'Run queue');
  // Resume from the resume file in the folder, after the browser has forgotten the export.
  await fetch(origin + '/_mock?' + new URLSearchParams({ opts: JSON.stringify({ slow_polls: 2 }) }));
  await p4.fill('textarea[name=search]', 'index=main');
  await p4.fill('input[name=earliest]', String(1700000000 - 6 * 3600));
  await p4.fill('input[name=latest]', '1700000000');
  await p4.fill('input[name=slice]', '15m');
  await p4.selectOption('select[name=format]', 'csv');
  await p4.fill('input[name=maxRows]', '300');
  await p4.fill('input[name=pageSize]', '100');
  await p4.fill('input[name=prefix]', 'rf');
  await p4.click('.lx-start-folder');
  await p4.waitForFunction(() => /\b[3-9] file\(s\)/.test(document.querySelector('.lx-stats').textContent), null, { timeout: 60000 });
  await p4.click('.lx-stop');
  await p4.waitForFunction(() => /Paused\./.test(document.querySelector('.lx-log').textContent));
  files = await readDir();
  const resumeState = JSON.parse(files['rf_resume.json']);
  assert.ok(resumeState.parts.length >= 3 && resumeState.config.prefix === 'rf');
  await p4.evaluate(() => { for (const k of Object.keys(localStorage)) if (k.startsWith('large_export:checkpoint')) localStorage.removeItem(k); });
  await p4.reload();
  assert.ok(await p4.isHidden('.lx-resume'), 'the browser no longer knows about the export');
  await p4.click('.lx-resume-folder');
  await p4.waitForFunction(() => /Done: 2,160 rows/.test(document.querySelector('.lx-log').textContent), null, { timeout: 120000 });
  assert.match(await logText(), /Resuming export "rf"/);
  files = await readDir();
  assert.ok(!('rf_resume.json' in files));
  const rfRows = Object.keys(files).filter((n) => /^rf_part.*\.gz$/.test(n)).map((n) => files[n].trim().split('\n').length - 1).reduce((a, b) => a + b, 0);
  assert.equal(rfRows, 2160);
  await p4.click('.lx-verify');
  await p4.waitForFunction(() => /Verified:|Verification failed/.test(document.querySelector('.lx-log').textContent), null, { timeout: 60000 });
  assert.match(await logText(), /Verified: /);
  await ctx4.close();
  await fetch(origin + '/_mock?' + new URLSearchParams({ reset: 1 }));
  console.log('1.9.0 form features OK');

  // ---- 12. Features of 1.10.0 ----
  await fetch(origin + '/_mock?' + new URLSearchParams({ reset: 1 }));
  const qsite = origin.replace('127.0.0.1', 'localhost');
  const qctx = await browser.newContext({ timezoneId: 'Australia/Sydney', locale: 'en-AU', acceptDownloads: true });
  await qctx.addInitScript(() => localStorage.setItem('large_export:more:v1', '{"search":true,"output":true,"azure":true}'));
  const q5 = await qctx.newPage();
  q5.on('pageerror', (e) => { throw e; });
  q5.on('dialog', (d) => (d.type() === 'prompt' ? d.accept('Web daily') : d.accept()));
  await q5.addInitScript(() => {
    window.showDirectoryPicker = async () => (await navigator.storage.getDirectory()).getDirectoryHandle('features-110', { create: true });
  });
  await q5.goto(page_url);
  const qlog = () => q5.textContent('.lx-log');
  const qwait = (re, timeout) => q5.waitForFunction((src) => new RegExp(src).test(document.querySelector('.lx-log').textContent), re.source, { timeout: timeout || 60000 });
  const qblobs = async () => (await (await fetch(origin + '/_mock?blobs=1')).json()).blobs;
  const qform = async (o) => {
    await q5.check('input[name="lx-mode"][value="search"]');
    await q5.fill('textarea[name=search]', o.search || 'index=main');
    await q5.fill('input[name=earliest]', String(o.earliest));
    await q5.fill('input[name=latest]', String(o.latest || 1700000000));
    await q5.fill('input[name=slice]', o.slice || '1h');
    await q5.fill('input[name=prefix]', o.prefix);
  };

  // Azure upload: a missing CORS rule (another origin) and a wrong signature fail at once, with a reason.
  await qform({ earliest: 1700000000 - 7200, prefix: 'az' });
  await q5.fill('input[name=maxRequestsPerSec]', '25');
  await q5.fill('.lx-azure-url', origin + '/_blob/exports?sv=2022-11-02&sp=cw&sig=testsig');
  await q5.click('.lx-start-azure');
  await qwait(/Cannot reach the storage account .*CORS rule/);
  await q5.fill('.lx-azure-url', qsite + '/_blob/exports?sv=2022-11-02&sp=cw&sig=wrong');
  await q5.click('.lx-start-azure');
  await qwait(/HTTP 403 AuthenticationFailed/);
  // The real thing, with the request cap on, and saved settings selected.
  await q5.fill('.lx-azure-url', qsite + '/_blob/exports/daily?sv=2022-11-02&sp=cw&sig=testsig');
  await q5.click('.lx-profile-save');
  await q5.click('.lx-start-azure');
  await qwait(/Done: 720 rows/);
  assert.match(await qlog(), /At most 25 request\(s\) per second/);
  assert.match(await qlog(), /Uploading to localhost:\d+\/_blob\/exports\/daily/);
  let b = await qblobs();
  const azMan = JSON.parse(await (await fetch(qsite + '/_blob/exports/daily/az_manifest.json?sig=testsig')).text());
  assert.equal(azMan.rows, 720);
  assert.equal(azMan.exportedBy, 'tester');
  for (const prt of azMan.parts) assert.equal(b['exports/daily/' + prt.file].sha256, prt.sha256);
  for (const f of ['az_verify.ps1', 'az_verify.sh', 'az_sha256.txt', 'az_summary.txt']) assert.ok(b['exports/daily/' + f], f);
  assert.ok(!Object.keys(b).some((n) => /resume\.json|write-test/.test(n)), Object.keys(b).join());
  assert.match(await (await fetch(qsite + '/_blob/exports/daily/az_summary.txt?sig=testsig')).text(), /Uploaded to:   localhost:\d+\/_blob\/exports\/daily/);
  // "Since the last export" follows the saved settings even after the search text changes.
  await q5.fill('textarea[name=search]', 'index=main | where 1=1');
  await q5.waitForFunction(() => !document.querySelector('.lx-since-last').hidden);
  console.log('upload to Azure + request cap + since-last by saved settings OK');

  // Pause an upload, reload (the SAS URL is not kept), resume it.
  await fetch(origin + '/_mock?' + new URLSearchParams({ opts: JSON.stringify({ slow_polls: 2 }) }));
  await q5.selectOption('.lx-profile', '');
  await qform({ earliest: 1700000000 - 6 * 3600, slice: '15m', prefix: 'azp' });
  await q5.fill('input[name=maxRows]', '300');
  await q5.fill('input[name=pageSize]', '100');
  await q5.fill('input[name=maxRequestsPerSec]', '0');
  await q5.click('.lx-start-azure');
  await q5.waitForFunction(() => /\b[3-9] file\(s\)/.test(document.querySelector('.lx-stats').textContent), null, { timeout: 60000 });
  await q5.click('.lx-stop');
  await qwait(/Paused\./);
  await q5.reload();
  assert.equal(await q5.inputValue('.lx-azure-url'), '');
  await q5.click('.lx-resume button:has-text("Resume upload to Azure")');
  await qwait(/Paste the container SAS URL .* to resume the upload/);
  await q5.fill('.lx-azure-url', qsite + '/_blob/exports/daily?sv=2022-11-02&sp=cw&sig=testsig');
  await q5.click('.lx-resume button:has-text("Resume upload to Azure")');
  await qwait(/Done: 2,160 rows/, 120000);
  b = await qblobs();
  const azpMan = JSON.parse(await (await fetch(qsite + '/_blob/exports/daily/azp_manifest.json?sig=testsig')).text());
  let azpRows = 0;
  for (const prt of azpMan.parts) {
    assert.equal(b['exports/daily/' + prt.file].sha256, prt.sha256);
    const body = Buffer.from(await (await fetch(qsite + '/_blob/exports/daily/' + prt.file + '?sig=testsig')).arrayBuffer());
    azpRows += gunzipSync(body).toString().split('\n').filter((l) => /^2023-/.test(l)).length;   // rows start with _time; multivalue cells span lines
  }
  assert.equal(azpRows, 2160);
  assert.ok(!Object.keys(b).some((n) => /azp_resume\.json/.test(n)));
  await fetch(origin + '/_mock?' + new URLSearchParams({ opts: JSON.stringify({ slow_polls: 0 }) }));
  await q5.fill('input[name=maxRows]', '0');
  await q5.fill('input[name=pageSize]', '50000');
  console.log('upload paused, page reloaded, upload resumed OK');

  // Start at a set time; Pause while waiting cancels.
  await qform({ earliest: 1700000000 - 3600, prefix: 'later' });
  const inSecs = (n) => q5.evaluate((sec) => {
    const d = new Date(Date.now() + sec * 1000);
    const z = (x) => String(x).padStart(2, '0');
    return d.getFullYear() + '-' + z(d.getMonth() + 1) + '-' + z(d.getDate()) + 'T' + z(d.getHours()) + ':' + z(d.getMinutes()) + ':' + z(d.getSeconds());
  }, n);
  await q5.fill('.lx-start-at', await inSecs(600));
  await q5.click('.lx-start-folder');
  await qwait(/Waiting until .* to start/);
  await q5.waitForFunction(() => /Starts in (9|10) min/.test(document.querySelector('.lx-stats').textContent), null, { timeout: 10000 }).catch(async (e) => { console.log('STATS:', await q5.textContent('.lx-stats'), 'STATUS hidden:', await q5.isHidden('.lx-status')); throw e; });
  await q5.click('.lx-stop');
  await qwait(/Cancelled before the start time\./);
  assert.ok(await q5.isHidden('.lx-resume'));
  const t0 = Date.now();
  await q5.fill('.lx-start-at', await inSecs(4));
  await q5.click('.lx-start-folder');
  await qwait(/Done: 360 rows/);
  assert.ok(Date.now() - t0 >= 2500, 'waited for the start time');
  assert.match(await qlog(), /Starting now\./);
  await q5.fill('.lx-start-at', '');
  console.log('start at a set time OK');

  // Slices with warnings can be queued again on their own.
  // One event a second and a cap of 30 results per job: even the smallest slices (75 s) are truncated.
  await fetch(origin + '/_mock?' + new URLSearchParams({ job_cap: 30, opts: JSON.stringify({ step: 1 }) }));
  await qform({ earliest: 1700000000 - 600, slice: '10m', prefix: 'capped' });
  await q5.evaluate(() => { document.querySelector('.lx-log').textContent = ''; });
  await q5.click('.lx-start-folder');
  await qwait(/Done: [\d,]+ rows in \d+ file/);
  await fetch(origin + '/_mock?' + new URLSearchParams({ job_cap: 0 }));
  await q5.waitForSelector('.lx-redo:not([hidden])', { timeout: 10000 });
  const nRedo = await q5.locator('.lx-redo-item').count();
  assert.ok(nRedo >= 2, 'slices with warnings listed: ' + nRedo);
  await q5.click('.lx-redo-all');
  assert.equal(await q5.locator('.lx-queue-item').count(), nRedo);
  assert.match(await q5.textContent('.lx-queue'), /1\. capped_redo1: index=main  \[1699999925 to 1700000000\]/);
  console.log('re-export of slices with warnings OK:', nRedo);

  // Queue that goes on after a failure: a missing job first, then the slices.
  await q5.check('input[name="lx-mode"][value="sid"]');
  await q5.fill('input[name=sid]', 'no-such-job');
  await q5.fill('input[name=prefix]', 'bad');
  await q5.click('.lx-queue-add');
  await q5.evaluate(() => {   // put it first
    const q = JSON.parse(localStorage.getItem('large_export:queue:v1'));
    q.unshift(q.pop());
    localStorage.setItem('large_export:queue:v1', JSON.stringify(q));
  });
  await q5.reload();
  await q5.check('.lx-queue-continue');
  await q5.click('.lx-queue-run');
  await qwait(/Queue: "capped_redo\d+" finished\.[^]*$/, 180000);
  await q5.waitForFunction(() => !document.querySelector('.lx-queue-run').disabled || /did not finish/.test(document.querySelector('.lx-log').textContent), null, { timeout: 180000 });
  await q5.waitForFunction(() => document.querySelectorAll('.lx-queue-item').length === 1, null, { timeout: 180000 });
  assert.match(await qlog(), /Queue: "bad" did not finish; it stays in the queue.*Going on with the next export\./);
  assert.match(await q5.textContent('.lx-queue'), /bad: job no-such-job/);
  const qdir = await q5.evaluate(async () => {
    const dir = await (await navigator.storage.getDirectory()).getDirectoryHandle('features-110');
    const out = [];
    for await (const [name] of dir.entries()) out.push(name);
    return out;
  });
  for (let i = 1; i <= nRedo; i++) assert.ok(qdir.includes('capped_redo' + i + '_manifest.json'), 'redo ' + i);
  await q5.evaluate(() => localStorage.removeItem('large_export:queue:v1'));
  await fetch(origin + '/_mock?' + new URLSearchParams({ opts: JSON.stringify({ step: 10 }) }));
  console.log('queue goes on after a failure OK');

  // Settings to a file and back.
  const [dlSettings] = await Promise.all([q5.waitForEvent('download'), q5.click('.lx-settings-export')]);
  assert.equal(dlSettings.suggestedFilename(), 'large_export_settings.json');
  const settingsFile = await dlSettings.path();
  const settingsData = JSON.parse(fs.readFileSync(settingsFile, 'utf8'));
  assert.ok(settingsData.profiles['Web daily'] && settingsData.last['profile:Web daily']);
  await q5.evaluate(() => { localStorage.removeItem('large_export:profiles:v1'); localStorage.removeItem('large_export:last:v1'); });
  await q5.reload();
  assert.equal(await q5.locator('.lx-profile option').count(), 1);
  await q5.setInputFiles('.lx-settings-file', settingsFile);
  await qwait(/Imported 1 saved setting\(s\) \(1 new\)/);
  assert.ok((await q5.locator('.lx-profile option').allTextContents()).includes('Web daily'));
  // Saved-search filter.
  await q5.click('.lx-saved-load');
  await q5.waitForSelector('.lx-saved-filter:not([hidden])');
  await q5.fill('.lx-saved-filter', 'web');
  assert.deepEqual(await q5.locator('.lx-saved option').allTextContents(), ['1 of 3 saved searches match...', 'All web traffic']);
  await q5.fill('.lx-saved-filter', 'status=500');
  assert.deepEqual((await q5.locator('.lx-saved option').allTextContents()).slice(1), ['Errors last week']);
  await qctx.close();
  console.log('settings export/import + saved-search filter OK');

  // A browser without folder access: the resume file is downloaded on Pause, and "Resume from a file" continues.
  await fetch(origin + '/_mock?' + new URLSearchParams({ reset: 1 }));
  await fetch(origin + '/_mock?' + new URLSearchParams({ opts: JSON.stringify({ slow_polls: 2 }) }));
  const qctx6 = await browser.newContext({ acceptDownloads: true });
  await qctx6.addInitScript(() => localStorage.setItem('large_export:more:v1', '{"search":true,"output":true,"azure":true}'));
  const q6 = await qctx6.newPage();
  q6.on('pageerror', (e) => { throw e; });
  q6.on('dialog', (d) => d.accept());
  await q6.addInitScript(() => { delete window.showDirectoryPicker; });
  const dls = [];
  q6.on('download', (d) => dls.push(d));
  await q6.goto(page_url);
  assert.equal(await q6.textContent('.lx-resume-folder'), 'Resume from a file');
  await q6.fill('textarea[name=search]', 'index=main');
  await q6.fill('input[name=earliest]', String(1700000000 - 6 * 3600));
  await q6.fill('input[name=latest]', '1700000000');
  await q6.fill('input[name=slice]', '15m');
  await q6.fill('input[name=maxRows]', '300');
  await q6.fill('input[name=pageSize]', '100');
  await q6.fill('input[name=prefix]', 'nofs');
  await q6.click('.lx-start-dl');
  await q6.waitForFunction(() => /\b[3-9] file\(s\)/.test(document.querySelector('.lx-stats').textContent), null, { timeout: 60000 });
  await q6.click('.lx-stop');
  await q6.waitForFunction(() => /Downloaded nofs_resume\.json/.test(document.querySelector('.lx-log').textContent), null, { timeout: 30000 });
  await q6.waitForFunction(() => true);
  const resumeDl = await (async () => { for (let i = 0; i < 50; i++) { const d = dls.find((x) => x.suggestedFilename() === 'nofs_resume.json'); if (d) return d; await new Promise((r) => setTimeout(r, 100)); } })();
  const resumePath = await resumeDl.path();
  await q6.evaluate(() => { for (const k of Object.keys(localStorage)) if (k.startsWith('large_export:checkpoint')) localStorage.removeItem(k); });
  await q6.reload();
  assert.ok(await q6.isHidden('.lx-resume'));
  await q6.setInputFiles('.lx-resume-file', resumePath);
  await q6.waitForFunction(() => /Done: 2,160 rows/.test(document.querySelector('.lx-log').textContent), null, { timeout: 120000 });
  let nofsRows = 0;
  const seen = new Set();
  for (const d of dls) {
    const n = d.suggestedFilename();
    if (!/^nofs_part\d+\.csv\.gz$/.test(n) || seen.has(n)) continue;
    seen.add(n);
    nofsRows += gunzipSync(fs.readFileSync(await d.path())).toString().split('\n').filter((l) => /^2023-/.test(l)).length;
  }
  assert.equal(nofsRows, 2160);
  await qctx6.close();
  await fetch(origin + '/_mock?' + new URLSearchParams({ reset: 1 }));
  console.log('download mode: resume file downloaded, "Resume from a file" OK');
  console.log('E2E PASS');
} finally {
  await browser.close();
  proc.kill();
}
