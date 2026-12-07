# App-downloader: large result exports for Splunk (Cloud)

Splunk Cloud makes it hard to export search results that run to gigabytes: the UI export truncates or times out, results per job are capped, and you can't reach the search head's filesystem. This repo has two tools that split the work into small, resumable pieces and write **split, gzip-compressed files**:

| | `large_export/`: Splunk app | `tools/splunk_export.py`: CLI |
|---|---|---|
| Runs | In the browser, through Splunk Web | Anywhere with Python 3.9+ (`pip install .` → `splunk-export`) |
| Needs | App installed; Chrome/Edge recommended | REST API (8089) access plus a token |
| Fetch method | Job per time slice, paged `/results` | Streaming `/search/v2/jobs/export` per slice |
| Splitting | By size and/or rows, one ordered file sequence | By size and/or rows, per slice |
| Resume | Checkpoint per file (in browser storage) | Checkpoint per slice (`manifest.json`) |
| Server-side code | **None** (dashboard, JS, CSS) | n/a |

For a worked example of a large export (5 days at 23M events/day: settings, size and time estimates), see [docs/SIZING.md](docs/SIZING.md).

See [docs/RESEARCH.md](docs/RESEARCH.md) for the problem analysis and the other methods considered (UI export, `outputcsv`/`dump`, SDKs, push-to-S3, DDSS, Ingest Actions/Edge Processor, DB Connect).

## 1. The Splunk app (`large_export`)

### Install
```bash
./tools/package_app.sh          # -> dist/large_export-1.12.0.spl (a built copy is committed in dist/)
```
- **Splunk Cloud**: Apps → Manage Apps → *Upload App* (private app). It goes through automated vetting. The app has no Python, no REST handlers, no inputs and no outbound connections, only a Simple XML dashboard with a JS/CSS file.
- **Splunk Enterprise**: Apps → Install app from file, or untar into `$SPLUNK_HOME/etc/apps/`.

### Use
Open **Large Export** from the app menu.

1. Enter the SPL, the time range and a **slice size**. Each slice runs as its own search job. Pick a size where a slice returns well under a few million rows (e.g. `15m` to `1h` for busy indexes).
2. Pick the output: CSV, TSV, JSON Lines or raw events (`_raw` only), `_time` as ISO text or epoch seconds, an optional byte order mark so Excel reads CSV as UTF-8, gzip, row order (newest or oldest first), split every *N* GB and/or *N* rows, an optional fixed field list.
   Optional: **Estimate** first. It counts the events and samples their size, then shows the expected rows, size, files and search jobs.
3. Click **Choose folder & start** (Chrome/Edge). Files stream straight to disk, so memory stays flat even for very large exports. In other browsers, **Start (download parts)** downloads each part as it completes (each part is held in memory first, so keep parts ≤ 250MB).
4. **Pause** at any time. A **Resume** banner shows up on the page, even after a reload. It continues in the same folder; Edge may ask you to allow access again.

**Edge notes.** The tab can be in the background, but must stay open. If Edge puts it to sleep anyway, add the Splunk site under Settings → System and performance → *Never put these sites to sleep*. Choose or create a normal folder: Edge refuses Downloads, Documents and Desktop themselves. On a managed computer where folder access is disabled by policy, the app says so and **Start (download parts)** still works. Only one tab per Splunk site can export at a time.

Or switch to **Results of an existing job (SID)** to page out a job you already ran.

Output: `prefix_part00001.csv.gz`, `prefix_part00002.csv.gz`, … plus `prefix_manifest.json` (row count, size and SHA-256 of every file, the resolved time range, rows per slice, slices with warnings, and any warnings), `prefix_sha256.txt` (for `sha256sum -c`), `prefix_summary.txt`, `prefix_verify.ps1`, `prefix_verify.sh` and `prefix_log_<time>.txt` (the log of each run). While an export is unfinished the folder also holds `prefix_resume.json`.

**Verify a folder** re-reads a finished export and checks every file against the manifest: present, right size, right SHA-256, no leftovers.

**Time range.** Earliest and Latest take Splunk relative times (`-7d@d`, `@d`, `now`), or pick a date and time with the pickers under each box. "Time zone for picked times" sets the zone of the pickers: this computer's zone (the default), UTC, or any named zone. The form shows what Earliest and Latest are in UTC. Picked times are sent to Splunk as exact epoch times, so the user's Splunk time-zone preference does not shift them. Changing the zone keeps the picked clock time.

**New in 1.14.0.** Rarely changed settings are folded into "More search options", "More output options" and the Azure set-up. A section opens by itself when it holds a setting that differs from the default, and the app remembers which ones you opened.

**New in 1.13.0.** On a wide window (1360 px or more) the form is on the left and the start buttons, status and log stay in view on the right. Progress is drawn at most once per screen frame, and the log only follows the newest line while you are at its end.

**New in 1.12.0.** Page design: a header with the version, a "Start" card for the buttons, icons on the section headings, and a status card with a state badge (Searching, Downloading, Paused, Finished, Stopped with an error), the percentage, and figures for slices, rows, size, files, speed and time left.

**New in 1.11.0.** A new look: sections as cards, clearer fields and buttons, one highlighted start button, and warnings and errors marked in the log. A blocked folder window now gets its own explanation (1.10.4).

**New in 1.10.3.** While an export, estimate or verify runs, stripes move along the progress bar and a small ring spins before the status line (off when the system asks for reduced motion).

**PowerShell version.** `tools/Splunk-LargeExport.ps1` runs from PowerShell ISE (select all, Run Selection) with nothing to install; see [docs/POWERSHELL.md](docs/POWERSHELL.md). It has not been run yet.

**New in 1.10.2.** Four result pages are downloaded at once by default (was three); a job that vanishes mid-download is re-run as long as rows are saved in between. The 200M-row test now takes 32 min.

**New in 1.10.1.** About 25% faster in the browser: a 10-day export of 20 million events a day (200M rows, 88.6 GB) took 35 min instead of 44, every row checked. See [docs/STRESS_TEST.md](docs/STRESS_TEST.md).

**New in 1.10.0.**

| Feature | What it does |
|---|---|
| Upload to Azure Blob storage | Paste a container SAS URL (create and write permission) and the files go straight to the container, in 8 MB blocks, with retries. Pause and Resume work; the URL is not stored, so paste it again to resume. The storage account needs a CORS rule for the Splunk site. Not tried against real Azure. |
| Start at | Starts the export, or the queue, at a set time. The tab must stay open. |
| Max requests per second | Caps the requests sent to Splunk, to be gentle on a shared search head. |
| sh verify script | `prefix_verify.sh` does what `prefix_verify.ps1` does, on Linux, macOS (`shasum`) and Git Bash. |
| Summary file | `prefix_summary.txt`: who exported what, when, how many rows and files, and how to check them. |
| Re-export slices with warnings | After an export, each slice that had a warning (for example truncated) can be added to the queue as its own export. |
| Queue goes on after a failure | Optional: a failed export stays in the queue and the next one starts. |
| Settings to a file | Export the saved settings, the queue and the export history to a file, and import them in another browser. |
| Resume from a file | In browsers without folder access, Pause downloads `prefix_resume.json`; "Resume from a file" continues from it. |
| Saved-search filter | Lists all saved searches (not only the first 500), with a filter box. |
| Field sample | Taken from five points across the time range, not only the newest events. |
| Role check | Also counts limits inherited from other roles, and mentions a limit shared by everyone with the role. |
| Since the last export | Follows the saved settings that were selected, so editing the search text does not lose it. |
| Resume file | Written more often while that is cheap (every 1 to 30 seconds). |

**New in 1.9.0.**

| Feature | What it does |
|---|---|
| Quick ranges | Buttons for last 24 hours, today, yesterday, last 7 or 30 days, last month. |
| Range summary | Shows the length of the range and how many slices it makes, and says so if Earliest is not before Latest. |
| Splunk profile time zone | The time zone from your Splunk preferences is offered for the pickers. |
| Since the last export | One click sets Earliest to the exact end of the last finished export and Latest to `now`. |
| Load a saved search | Fills the search and time range from one of your reports. |
| Pick fields | Samples 1,000 events and lists their fields with tick boxes. |
| Saved settings | Save the form under a name and load it later (kept in this browser). |
| Queue | Add several exports, then run them one after another into one folder. |
| Resume from a folder | An unfinished export can be continued from its `prefix_resume.json`, on another computer or after browser data was cleared. |
| Role check | Before starting, reads your role's search limits, logs them, and lowers "Parallel jobs" if the role allows fewer. |
| Search limit | If Splunk refuses searches because too many are running, the export runs fewer at once for the rest of the run. |
| Page size | The first results page is small; later pages are sized from the rows seen (about 64 MB each). |

**How it works.**

![How Large Export works](docs/how_it_works.png)

The steps are explained in [docs/HOW_IT_WORKS.md](docs/HOW_IT_WORKS.md).

**Verify script.** Every export includes a PowerShell script (`<prefix>_verify.ps1`; `verify.ps1` from the command-line tool) that checks, without the app or Splunk, that every file is present and has the recorded size and SHA-256 checksum. Run it from a PowerShell window in the export folder: `powershell -ExecutionPolicy Bypass -File .\<prefix>_verify.ps1`. It prints each missing or different file and exits with 0 (all match) or 1. With checksums off it checks presence and size only. The script has not been run in PowerShell during development (PowerShell is not available in the build environment); its file list is tested against the files on disk.

**When Splunk misbehaves.** The export waits out a lost connection or a Splunk restart (up to 10 minutes), a full search queue (up to 30 minutes) and `Retry-After`; it re-runs searches that fail or disappear; and it never treats a sign-in page or a cut-off answer as "no data". See [FIXES.md](FIXES.md).

**Limits.** Tested to 230 million rows (80 GB) in one export. A single event over about 500 MB cannot be read by a browser; a results page that large is fetched again in smaller pieces automatically. With checksums on, the browser's own checkpoint fills at about 63,000 files; from 1.9.0 the resume file in the folder still allows a resume beyond that. See [docs/STRESS_TEST.md](docs/STRESS_TEST.md#limits-app-161).

**Links.** The form can be prefilled from a URL, for example from a dashboard or a bookmark: `.../app/large_export/large_export?search=index%3Dweb&earliest=-7d%40d&latest=%40d` (also `slice`, `format`, `order`, `fields`, `prefix`, `app`), or `?sid=<job id>` to export an existing job. The last settings used are remembered in the browser.

### What it does for you
- **Automatic slice sizing (optional).** One counting search over the whole range, then slices of about the target number of rows each. Busy periods get short slices and quiet ones long slices, and periods too dense to export are reported before the export starts.
- **Adaptive slicing.** If a slice's job is truncated (hit `max_count` or the disk quota and got auto-finalized), it's split in half and re-run, down to 1-minute slices.
- **Parallelism.** Up to *N* slice jobs are dispatched ahead while the current one downloads, and up to 4 result pages of the current job are requested at once. Files are still written in time order.
- **Retries** with exponential backoff on 5xx and 429. A lost connection (Wi-Fi or VPN drop, the computer slept) is waited out for up to 10 minutes, and for as long as the browser reports it is offline, then the export carries on by itself.
- **Session expiry.** If the Splunk login ends mid-export, the export stops with a message to sign in again and click Resume.
- **Progress you can see from another tab.** The tab title shows the percentage and the outcome, the status line shows the time left, and a desktop notification (optional) appears when the export finishes or stops in the background.
- **Memory guard.** For very wide rows, fewer result pages are downloaded at once.
- **Clean-up.** Each slice's job is deleted as soon as it has been downloaded, which frees your disk quota. Every job the app starts is tagged, and at the end (or on Discard) any tagged job still around is removed, for example one whose start request succeeded but whose reply was lost. Jobs from the "existing SID" mode are never deleted. While an export is paused and the page is open, its job is kept alive.
- **Count check (optional).** Runs `| stats count` for every slice and warns if it differs from the rows exported.
- **Consistent row order.** Newest first across all files (free), or oldest first (adds `| reverse` to each slice, slower).
- **Schema safety.** A CSV file's header never changes. New fields start a new file. Internal fields (`_bkt`, `_cd`, `_si`, …) are dropped by default.
- **Background worker.** The export runs off the page's main thread, so the page stays responsive and a background tab is throttled less. While it runs, the app holds a lock that marks the tab as busy and a wake lock that stops the computer idling to sleep while the tab is visible.
- **Warnings** when the SPL looks transforming (`stats`, `sort`, `dedup`, …), because time slicing would compute those per slice.

Searches run as the logged-in user, so normal role permissions and quotas apply.

### For admins

- **Who can export.** The app adds no capability of its own, because a check in the browser would not be a real control. Restrict it the standard way: set the read permission of the app or of the *Large Export* view to the roles that may use it.
- **Audit.** Every search the app runs ends with a comment, ` ```large_export:<export id>``` `, so exports can be found in `index=_audit`. The **Large Export audit** dashboard (admins only) lists who exported what and when. Users can untick the tag; searches are still in the audit log, just not marked. The dashboard's query has not been run on a real stack yet.

## 2. The CLI: `splunk-export` (`tools/splunk_export.py`)

For anyone with REST API access (port 8089). It's faster than the app (each slice is streamed by its own worker process) and has no browser in the loop. Python 3.9+ standard library only. Run the file directly or `pip install .` for the `splunk-export` command. Full guide: [docs/CLI.md](docs/CLI.md).

```bash
export SPLUNK_URL=https://<stack>.splunkcloud.com:8089 SPLUNK_TOKEN=...
splunk-export estimate --search 'index=web' --earliest -5d@d --latest @d --slice 15m   # pilot + extrapolate
splunk-export export   --search 'index=web' --earliest -5d@d --latest @d --slice 15m \
                       --parallel 4 --format csv --split-size 1GB --out ./web_export
splunk-export verify ./web_export                                                       # SHA-256 + sizes (+ --rows)
```
- **Resume** after Ctrl-C, a crash or failed slices: run the same command again.
- `--sid <id>` exports an existing job; `--dry-run` lists the slices; `--fields a,b,c`, `--format tsv|jsonl`, `--time-format epoch`, `--bom`, `--no-gzip`, `--gzip-level 1-9`, `--split-rows N`.
- A finished export also has `verify.ps1`, `verify.sh`, `sha256.txt` and `summary.txt`.
- Exit codes: `0` complete, `1` verify found problems, `2` some slices failed, `130` interrupted.

## Tests

The tests run both tools against `tests/mock_splunkd.py`, a small fake of the splunkd REST and Splunk Web proxy endpoints (including CSRF checks, `maxresultrows` paging, auto-finalized jobs, dropped streams and 503s).

```bash
python3 -m unittest tests.test_cli -v      # CLI: splitting, gzip, hashes, retry, resume
node --test tests/test_engine.mjs          # app engine: slicing, adaptive split, pause/resume
node tests/e2e_browser.mjs                 # real dashboard UI in Chromium (needs Playwright)
```

Stress tests (fault injection, pause storms, schema extremes, adaptive splitting, GB-scale volume with memory sampling) are in `tests/stress/`. Results are in [docs/STRESS_TEST.md](docs/STRESS_TEST.md).

```bash
python3 tests/stress/stress_cli.py                          # CLI: faults, Ctrl-C, kill -9, verify, estimate
python3 tests/stress/stress_cli.py scale                    # CLI: 115M rows
node tests/stress/stress_engine.mjs                         # 25 scenarios, every row validated; SEED=n varies fault timing
node tests/stress/stress_azure.mjs                          # upload to the mock blob store with faults and pauses
node tests/stress/volume_browser.mjs 2000000 jsonl 1        # rows, format, gzip
python3 tests/bench/bench_cli.py                            # client-only throughput, no server
node tests/bench/bench_engine.mjs
```

### Splunk Cloud vetting

The package passes Splunk AppInspect 4.4.0 with no errors, failures or warnings, both with the default checks and with the `cloud`, `private_app`, `private_victoria`, `private_classic` and `future` tags:

```bash
pip install splunk-appinspect
splunk-appinspect inspect dist/large_export-1.12.0.spl --mode precert --included-tags cloud --included-tags private_app
```

This is the same static check Splunk Cloud runs when you upload a private app. It is not a substitute for installing it on your stack.

None of this has been run against a real Splunk instance yet. Before relying on it, do a small export against your stack and compare the row counts with `| stats count` over the same range.
