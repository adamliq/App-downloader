// Takes a screenshot of each step a user goes through, against the mock.
// The mock page has no Splunk header or theme; the app area is the real thing.
// Run: node tests/screenshots.mjs [out dir = docs/screenshots]
import { spawn } from 'node:child_process';
import { createRequire } from 'node:module';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const require = createRequire(import.meta.url);
const { chromium } = require('playwright');
const here = path.dirname(fileURLToPath(import.meta.url));
const out = path.resolve(process.argv[2] || path.join(here, '..', 'docs', 'screenshots'));
fs.mkdirSync(out, { recursive: true });

const opts = { step: 1, density: 40, pad: 120, noise: 64, slow_polls: 1 };
const proc = spawn('python3', [path.join(here, 'mock_splunkd.py'), '0', '--opts', JSON.stringify(opts), '--maxresultrows', '50000'], { stdio: ['ignore', 'pipe', 'inherit'] });
const origin = await new Promise((resolve) => proc.stdout.on('data', (d) => {
  const m = /http:\/\/[\d.]+:\d+/.exec(String(d));
  if (m) resolve(m[0]);
}));
const url = origin.replace('127.0.0.1', 'localhost') + '/en-US/app/large_export/large_export';
const browser = await chromium.launch();
try {
  const ctx = await browser.newContext({ viewport: { width: 1180, height: 900 }, deviceScaleFactor: 2, timezoneId: 'Australia/Sydney' });
  const page = await ctx.newPage();
  await page.addInitScript(() => {
    window.showDirectoryPicker = async () => (await navigator.storage.getDirectory()).getDirectoryHandle('splunk_export', { create: true });
  });
  let n = 0;
  const shot = async (name) => {
    const file = path.join(out, String(++n).padStart(2, '0') + '_' + name + '.png');
    await page.screenshot({ path: file, fullPage: true });
    console.log(file);
  };
  const logHas = (re, timeout = 120000) => page.waitForFunction((src) => new RegExp(src).test(document.querySelector('.lx-log').textContent), re.source, { timeout });

  await page.goto(url);
  await shot('open_the_app');

  await page.fill('textarea[name=search]', 'index=web sourcetype=access_combined');
  // Picked with the date and time pickers (the mock's "now" is 2023-11-14 22:13 UTC, 09:13 the next day in Sydney).
  await page.fill('.lx-dt[data-for=earliest]', '2023-11-15T03:00');
  await page.fill('.lx-dt[data-for=latest]', '2023-11-15T09:00');
  await page.fill('input[name=slice]', '15m');
  await page.fill('input[name=maxBytes]', '50MB');
  await page.fill('input[name=prefix]', 'web_access');
  await shot('fill_in_the_form');

  await page.click('.lx-estimate');
  await logHas(/About [\d,]+ rows/);
  await shot('estimate');

  await page.click('.lx-start-folder');
  await page.waitForFunction(() => /\b[2-9] file\(s\)/.test(document.querySelector('.lx-stats').textContent), null, { timeout: 120000 });
  await shot('export_running');

  await page.click('.lx-stop');
  await logHas(/Paused\./);
  await shot('paused_with_resume_banner');

  await page.reload();
  await page.waitForSelector('.lx-resume button');
  await shot('after_reload_resume_offered');

  await page.click('.lx-resume button:has-text("Resume into folder")');
  await logHas(/Done:/, 300000);
  await shot('export_finished');

  await page.click('.lx-verify');
  await logHas(/Verified:/);
  await shot('verify_passed');

  await page.evaluate(async () => {
    const dir = await (await navigator.storage.getDirectory()).getDirectoryHandle('splunk_export');
    const fh = await dir.getFileHandle('web_access_part00002.csv.gz');
    const bytes = new Uint8Array(await (await fh.getFile()).arrayBuffer());
    bytes[bytes.length >> 1] ^= 1;
    const w = await fh.createWritable();
    await w.write(bytes);
    await w.close();
  });
  await page.click('.lx-verify');
  await logHas(/Verification failed/);
  await shot('verify_finds_a_damaged_file');

  // What ends up in the folder.
  const listing = await page.evaluate(async () => {
    const dir = await (await navigator.storage.getDirectory()).getDirectoryHandle('splunk_export');
    const rows = [];
    for await (const [name, h] of dir.entries()) rows.push([name, (await h.getFile()).size]);
    return rows.sort();
  });
  fs.writeFileSync(path.join(out, 'folder_contents.txt'), listing.map(([name, size]) => name.padEnd(40) + String(size).padStart(12) + ' bytes').join('\n') + '\n');

  // The rarely used settings are folded away: open them, as a user would (the app remembers it).
  await page.evaluate(() => document.querySelectorAll('.lx details.lx-more').forEach((d) => { d.open = true; }));
  await page.selectOption('select[name=format]', 'raw');
  await page.check('input[name=autoSlice]');
  await page.check('input[name=countCheck]');
  await page.selectOption('select[name=order]', 'oldest');
  await shot('optional_settings');

  await page.goto(url + '?sid=1733300000.12345');
  await shot('export_an_existing_job');

  // Time range close-ups: picked times, relative times, and another time zone.
  await page.goto(url);
  const timeShot = async (name) => {
    const file = path.join(out, String(++n).padStart(2, '0') + '_' + name + '.png');
    await page.locator('fieldset').first().screenshot({ path: file });
    console.log(file);
  };
  await page.selectOption('select[name=timeZone]', '');
  await page.fill('.lx-dt[data-for=earliest]', '2023-11-15T03:00');
  await page.fill('.lx-dt[data-for=latest]', '2023-11-15T09:00');
  await timeShot('time_picked_in_computer_zone');
  await page.fill('input[name=earliest]', '-7d@d');
  await page.fill('input[name=latest]', 'now');
  await timeShot('time_relative');
  await page.selectOption('select[name=timeZone]', 'America/New_York');
  await page.fill('.lx-dt[data-for=earliest]', '2023-11-14T11:00');
  await page.fill('.lx-dt[data-for=latest]', '2023-11-14T17:00');
  await timeShot('time_picked_in_another_zone');

  // Form features added in 1.9.0.
  page.on('dialog', (d) => (d.type() === 'prompt' ? d.accept('Nightly web export') : d.accept()));
  await page.goto(url);
  await page.evaluate(() => { for (const k of Object.keys(localStorage)) if (/large_export:(queue|profiles)/.test(k)) localStorage.removeItem(k); });
  await page.reload();
  await page.click('.lx-saved-load');
  await page.waitForSelector('.lx-saved:not([hidden])');
  await page.selectOption('.lx-saved', { label: 'All web traffic' });
  await page.fill('textarea[name=search]', 'index=main');
  await page.selectOption('select[name=timeZone]', 'UTC');
  await page.fill('.lx-dt[data-for=earliest]', '2023-11-14T16:00');
  await page.fill('.lx-dt[data-for=latest]', '2023-11-14T22:00');
  await page.fill('input[name=slice]', '15m');
  await page.click('.lx-fields-pick');
  await page.waitForSelector('.lx-fields-list:not([hidden]) input[value=host]');
  for (const f of ['_time', 'host', 'status', '_raw']) await page.check('.lx-fields-list input[value=' + f + ']');
  await page.selectOption('select[name=format]', 'tsv');
  await page.selectOption('select[name=timeFormat]', 'epoch');
  await page.fill('input[name=prefix]', 'web_tuesday');
  await page.click('.lx-queue-add');
  await page.fill('.lx-dt[data-for=earliest]', '2023-11-13T16:00');
  await page.fill('.lx-dt[data-for=latest]', '2023-11-13T22:00');
  await page.fill('input[name=prefix]', 'web_monday');
  await page.click('.lx-queue-add');
  await page.click('.lx-profile-save');
  await shot('form_features');

  // Features added in 1.10.0: upload to Azure, a start time, the request cap, slices with warnings.
  await page.evaluate(() => localStorage.removeItem('large_export:queue:v1'));
  await page.reload();
  await page.selectOption('.lx-profile', '');
  await fetch(origin + '/_mock?' + new URLSearchParams({ job_cap: 30, opts: JSON.stringify({ step: 1 }) }));
  await page.fill('textarea[name=search]', 'index=main');
  await page.selectOption('select[name=timeZone]', 'UTC');
  await page.fill('.lx-dt[data-for=earliest]', '2023-11-14T22:03');
  await page.fill('.lx-dt[data-for=latest]', '2023-11-14T22:13');
  await page.fill('input[name=slice]', '10m');
  await page.fill('input[name=fieldList]', '');
  await page.selectOption('select[name=format]', 'csv');
  await page.selectOption('select[name=timeFormat]', 'iso');
  await page.fill('input[name=maxRequestsPerSec]', '5');
  await page.fill('input[name=prefix]', 'web_upload');
  const site = origin.replace('127.0.0.1', 'localhost');
  await page.fill('.lx-azure-url', site + '/_blob/exports?sv=2022-11-02&sp=cw&se=2026-12-31&sig=testsig');
  await page.evaluate(() => { document.querySelector('.lx-azure-url').type = 'text'; });   // shown for the picture only
  await page.click('.lx-start-azure');
  await page.waitForFunction(() => /Done: [\d,]+ rows/.test(document.querySelector('.lx-log').textContent), null, { timeout: 120000 });
  await page.waitForSelector('.lx-redo:not([hidden])');
  await fetch(origin + '/_mock?' + new URLSearchParams({ job_cap: 0 }));
  await page.fill('.lx-start-at', '2026-12-06T01:30');
  await shot('upload_and_schedule');
} finally {
  await browser.close();
  proc.kill();
}
