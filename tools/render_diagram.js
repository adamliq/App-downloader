// Renders docs/how_it_works.mmd to docs/how_it_works.png (for the README).
// Usage: node tools/render_diagram.js <path to mermaid.min.js>
//   e.g. npm install mermaid@10 somewhere, then pass node_modules/mermaid/dist/mermaid.min.js
const { chromium } = require('playwright');
const fs = require('fs');
const path = require('path');
(async () => {
  const root = path.join(__dirname, '..');
  const src = fs.readFileSync(path.join(root, 'docs', 'how_it_works.mmd'), 'utf8');
  const b = await chromium.launch();
  const p = await b.newPage({ viewport: { width: 1600, height: 1200 }, deviceScaleFactor: 2 });
  await p.setContent('<html><body style="margin:0;background:#fff"><div id="d" style="padding:24px;display:inline-block;font-family:Segoe UI,Arial,sans-serif"></div></body></html>');
  await p.addScriptTag({ path: process.argv[2] });
  await p.evaluate(async (src) => {
    mermaid.initialize({ startOnLoad: false, theme: 'neutral', flowchart: { htmlLabels: true, useMaxWidth: false } });
    const r = await mermaid.render('g', src);
    document.getElementById('d').innerHTML = r.svg;
  }, src);
  await p.locator('#d').screenshot({ path: path.join(root, 'docs', 'how_it_works.png') });
  await b.close();
})().catch((e) => { console.error(String(e).slice(0, 800)); process.exit(1); });
