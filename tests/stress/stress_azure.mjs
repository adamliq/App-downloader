// Stress test of the upload to Azure Blob storage, against the mock's blob store:
// faults from Splunk and from the storage service, pauses and resumes, files large
// enough to go in blocks. Every row that ends up in the container is checked.
//
//   SEED=1 node tests/stress/stress_azure.mjs
import { spawn } from 'node:child_process';
import { createRequire } from 'node:module';
import { gunzipSync } from 'node:zlib';
import { createHash } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const require = createRequire(import.meta.url);
const LX = require('../../large_export/appserver/static/large_export.js');
const NOW = 1_700_000_000;
const SEED = Number(process.env.SEED || 1);

const proc = spawn('python3', [path.join(here, '..', 'mock_splunkd.py'), '0'], { stdio: ['ignore', 'pipe', 'inherit'] });
const origin = await new Promise((resolve) => proc.stdout.on('data', (d) => {
  const m = /http:\/\/[\d.]+:\d+/.exec(String(d));
  if (m) resolve(m[0]);
}));
const mock = async (params) => (await fetch(origin + '/_mock?' + new URLSearchParams(params || {}))).json();
let seed = SEED;
const rand = () => { seed = (seed * 1103515245 + 12345) % 2147483648; return seed / 2147483648; };

const SCENARIOS = {
  'blob-faults': {
    desc: '15% of storage requests fail (503 ServerBusy), 5% of Splunk requests fail; 4 pauses',
    opts: { step: 2, error_rate: 0.05, blob_error_rate: 0.15 },
    config: { sliceSec: 1800, parallel: 3, pageSize: 400, maxRows: 900, hours: 12 },
    pauses: 4
  },
  'big-files-in-blocks': {
    desc: 'rows of about 4 KB, files of 20 MB sent as 8 MB blocks; 10% storage faults; 3 pauses',
    opts: { step: 4, pad: 4000, blob_error_rate: 0.1 },
    config: { sliceSec: 3600, parallel: 2, pageSize: 2000, maxBytes: 20 * 1024 * 1024, gzip: false, hours: 30 },
    pauses: 3
  },
  'resume-after-restart': {
    desc: 'the tab is closed 5 times (checkpoint kept, sink rebuilt from the SAS URL each time)',
    opts: { step: 2, blob_error_rate: 0.12, slow_polls: 1 },
    config: { sliceSec: 900, parallel: 2, pageSize: 150, maxRows: 400, hours: 6 },
    pauses: 5
  }
};

async function run(name, sc) {
  await mock({ reset: 1, opts: JSON.stringify({ ...sc.opts, seed: SEED }) });
  const sas = origin + '/_blob/stress/' + name + '?sv=2022-11-02&sp=cw&sig=testsig';
  const cps = LX.memoryCheckpoints();
  const t0 = Date.now();
  let pauses = 0, errors = 0, manifest = null;
  const config = { search: 'index=main', earliest: String(NOW - sc.config.hours * 3600), latest: String(NOW), prefix: name, ...sc.config };
  delete config.hours;
  for (let round = 0; round < 60 && !manifest; round++) {
    const ctrl = new AbortController();
    const api = new LX.SplunkWebApi({ base: origin + '/en-US', app: 'search', document: { cookie: 'splunkweb_csrf_token_8000=csrf123' }, pollMs: 5 });
    if (pauses < sc.pauses) {
      let pagesLeft = 2 + Math.floor(rand() * 12);
      const real = api.fetchPage.bind(api);
      api.fetchPage = async (...a) => { if (--pagesLeft <= 0 && !ctrl.signal.aborted) ctrl.abort(); return real(...a); };
    }
    const sink = LX.azureSinkFactory(sas, { signal: ctrl.signal, rOpts: { signal: ctrl.signal, baseDelay: 10, tries: 10 } });
    const resumeFrom = cps.load();
    try {
      manifest = await LX.runExport({ api, sinkFactory: sink, checkpoints: cps, signal: ctrl.signal, retryDelayMs: 10, log: () => {},
        config: resumeFrom ? undefined : config, resumeFrom: resumeFrom || undefined });
    } catch (e) {
      if (e.name === 'AbortError') pauses++;
      else { errors++; if (!cps.load()) throw e; }
    }
  }
  if (!manifest) throw new Error('did not finish');
  const st = await mock({ blobs: 1 });
  const problems = [];
  const seqs = new Set();
  let dup = 0, rows = 0;
  for (const p of manifest.parts) {
    const b = st.blobs['stress/' + name + '/' + p.file];
    if (!b) { problems.push('missing ' + p.file); continue; }
    if (b.sha256 !== p.sha256 || b.size !== p.bytes) { problems.push('different ' + p.file); continue; }
    const raw = Buffer.from(await (await fetch(origin + '/_blob/stress/' + name + '/' + p.file + '?sig=testsig')).arrayBuffer());
    if (createHash('sha256').update(raw).digest('hex') !== p.sha256) problems.push('download differs ' + p.file);
    const text = (p.file.endsWith('.gz') ? gunzipSync(raw) : raw).toString();
    // Rows start with _time, which is different for every event (multivalue cells may span lines).
    for (const line of text.split('\n')) {
      if (!/^2023-/.test(line)) continue;
      rows++;
      const seq = line.slice(0, line.indexOf(','));
      if (seqs.has(seq)) dup++; else seqs.add(seq);
    }
  }
  const expected = sc.config.hours * 3600 / sc.opts.step;
  const leftovers = Object.keys(st.blobs).filter((n) => n.startsWith('stress/' + name + '/') && /_part/.test(n) && !manifest.parts.some((p) => n.endsWith('/' + p.file)));
  const extraFiles = Object.keys(st.blobs).filter((n) => /resume\.json|write-test/.test(n));
  const ok = !problems.length && rows === expected && manifest.rows === expected && dup === 0 && !leftovers.length && !extraFiles.length && pauses === sc.pauses && (st.faults.blob || 0) > 0;
  console.log((ok ? 'PASS' : 'FAIL') + '  ' + name.padEnd(22) + ((Date.now() - t0) / 1000).toFixed(1) + 's  rows=' + rows + '/' + expected + ' dup=' + dup + ' files=' + manifest.parts.length +
    ' pauses=' + pauses + ' errors=' + errors + ' blobFaults=' + (st.faults.blob || 0) + ' splunkFaults=' + st.faults.error + (problems.length ? ' ' + problems.slice(0, 3).join('; ') : '') +
    (leftovers.length ? ' leftovers=' + leftovers.join() : '') + (extraFiles.length ? ' extra=' + extraFiles.join() : ''));
  return ok;
}

let failed = 0;
try {
  const only = process.argv.slice(2);
  for (const [name, sc] of Object.entries(SCENARIOS)) {
    if (only.length && !only.includes(name)) continue;
    try { if (!(await run(name, sc))) failed++; } catch (e) { failed++; console.log('FAIL  ' + name + '  ' + e.message); }
  }
} finally {
  proc.kill();
}
console.log(failed ? failed + ' scenario(s) failed' : 'all passed (seed ' + SEED + ')');
process.exit(failed ? 1 : 0);
