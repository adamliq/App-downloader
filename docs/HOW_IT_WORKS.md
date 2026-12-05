# How Large Export works

![How Large Export works](how_it_works.png)

The image is rendered from [how_it_works.mmd](how_it_works.mmd) with `node tools/render_diagram.js <path to mermaid.min.js>`.

1. **Form.** You enter a search and a time range in the dashboard and choose a folder.
2. **Slices.** The engine, running in a background worker in the browser, cuts the time range into slices (for example 15 minutes each).
3. **Search jobs.** Each slice is its own search job, started through Splunk Web with your signed-in session, so your permissions and quotas apply. A few run in parallel.
4. **Pages.** The results of each finished job are downloaded in pages, in order.
5. **Files.** Rows are formatted, compressed, checksummed and written straight into the folder, starting a new file at the split size. Nothing large is held in memory.
6. **Checkpoint.** After every file the position is saved in the browser, so Pause, a crash or a reload can Resume from the last finished file.
7. **Finish.** When every slice is done, the manifest, the PowerShell verify script and the log are written.

If Splunk or the network misbehaves (not shown in the diagram), the engine waits and retries, re-runs failed or lost jobs, and splits a slice that hits the result limit. See [FIXES.md](../FIXES.md).

The app has no server-side code: everything runs in the browser against Splunk's standard search REST API through Splunk Web.
