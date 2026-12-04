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
      const root = await navigator.storage.getDirectory();
      return root.getDirectoryHandle('export-test', { create: true });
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
  const names = Object.keys(folder).sort();
  assert.deepEqual(names, ['web_manifest.json', 'web_part00001.csv.gz', 'web_part00002.csv.gz', 'web_part00003.csv.gz', 'web_part00004.csv.gz']);
  const manifest = JSON.parse(folder['web_manifest.json']);
  assert.equal(manifest.rows, 1440);
  const dataLines = names.filter((n) => n.endsWith('.gz')).map((n) => folder[n]).join('').match(/^\d{4}-\d\d-\d\dT/gm).length;
  assert.equal(dataLines, 1440);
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
  console.log('download mode OK:', downloads.length, 'files');
  console.log('E2E PASS');
} finally {
  await browser.close();
  proc.kill();
}
