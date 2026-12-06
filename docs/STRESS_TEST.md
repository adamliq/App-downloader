# Stress test: Large Export app

What was tested, what broke, what was fixed. Everything ran against `tests/mock_splunkd.py`, a fake splunkd that also emulates Splunk Web's REST proxy, **not a real Splunk stack**. The browser tests drive the real dashboard JavaScript in headless Chromium.

## How to run

```bash
node tests/stress/stress_engine.mjs            # 14 scenarios; SEED=n to vary fault timing
node tests/stress/volume_browser.mjs 5000000 jsonl 1   # rows, csv|jsonl, gzip 1|0
```

`stress_engine.mjs` runs the app's export engine, writing to real disk through a sink that behaves like Chrome's File System Access API: writes go to a `.crswap` file that only becomes the real file on `close()`. It then has `tests/stress/validate.py` check **every row against the generator**: each expected event exactly once, every field value byte-identical, nothing extra, manifest counts and sizes correct, no orphaned swap files.

## Results

### Fault injection and edge cases: 14 scenarios × 5 seeds, 70/70 pass (re-run after the optimisation pass)

| Scenario | What it throws at the app | Result |
|---|---|---|
| chaos-csv / chaos-jsonl | 21,600 rows of hostile values (emoji, RTL, CR/LF, quotes, commas, leading spaces, `=cmd` formulas); 8% 503/429, 4% dropped connections, 1% jobs vanish mid-download, slow jobs, 4 parallel | Exact. 13–31 errors and 7–13 resets injected per run, all absorbed by retries. |
| vanishing-jobs | 5% of result requests find the job deleted (TTL expiry / admin / search head restart) | Exact. Recovered in-run with no user action, and a warning recorded. |
| crash-storm | 8 hard crashes (writes hang forever, nothing is closed or cleaned up), resumed from the last checkpoint each time | Exact, no duplicates. |
| stalled-disk | 4 disk writes that never return | Each one fails after the watchdog timeout, resume is exact. |
| pause-storm | 16–23 random pauses; 40% of the time the jobs expire while paused | Exact. |
| wide-drift (CSV, JSONL) | 300 extra fields per event + 40 rotating field names | Exact. |
| huge-values | 1 MB field every 300th event, 2 KB padding on all, 4 MB split size | Exact. No file over the limit unless a single row is bigger. |
| deep-split-exact | Server caps every job at 50 results; a 1 h slice at 1 event/s must split ~7 levels deep | Exact (255 jobs). |
| deep-split-floor | Same cap, but even the 60 s minimum slice has 60 results | Rows are lost (unavoidable), with **32 truncation warnings** in the log and manifest. |
| burst | 5,000 events in one second, job cap 1,000 | Lost rows are unavoidable and **flagged with a warning**. |
| gaps | Every other hour has no data; 15-minute slices | Exact. |
| long-range-checkpoint | 1 year in 1-minute slices (525,600 slices) | Checkpoint stays about 750 characters (was 23M). |

### Volume and memory: real dashboard UI, headless Chromium, File System Access API

| Run | Data | Time | Throughput | JS heap | Live heap after GC | Verified |
|---|---|---|---|---|---|---|
| 2M rows JSONL, gzip | 1.08 GB → 35 MB on disk | 34 s | 58k rows/s, 32 MB/s | 40–62 MB | n/a | 2,000,000 exact |
| 5M rows CSV, gzip | 2.43 GB → 82 MB | 79 s | 63k rows/s | 29–80 MB | n/a | 5,000,000 exact |
| 2M rows CSV, **no gzip** | 994 MB written to disk | 32 s | 62k rows/s | 27–68 MB | n/a | 2,000,000 exact |
| 5M rows JSONL, gzip (final code) | 2.7 GB → 88 MB | 84 s | 60k rows/s | 21–96 MB | **31 MB → 27 MB** (first vs last quarter), max 36 MB | 5,000,000 exact |

Memory does not grow with export size: the live heap after garbage collection is flat (no leak), and peaks are short-lived page buffers (one 50,000-row results page). These four runs predate the optimisation pass (see below) and were limited by the single-process Python mock, which generates about 30 MB/s of JSON. Against real Splunk, expect search time and network to dominate instead.

## Scale test: 5 days at 23M events/day

114,912,000 events (5 days × 266 events/s) through the real dashboard in headless Chromium. Settings: 15-minute slices, 2 parallel jobs, gzipped CSV split at 1 GB. Every job was capped at 300,000 results (finalized), to imitate a role's search disk quota. **Pause** was pressed halfway, then **Resume into folder** from the banner, as a user would.

| | |
|---|---|
| Rows exported | **114,912,000**, verified in the browser: 0 missing, 0 duplicated |
| Slices / search jobs | 480 slices (5 × 96), 0 truncated, 0 warnings |
| Data | **40.0 GB** uncompressed CSV in **41 files** |
| Time | **18.0 min** including the pause, ~106,600 rows/s (before the optimisation pass: 29.2 min, 65,600 rows/s) |
| Pause / resume | Paused at 57.5M rows; the banner offered resume with 21 files saved; resumed into the remembered folder and finished exactly |
| Browser memory | Export worker: live heap after GC 61 MB in the first quarter, 67 MB in the last (max 109 MB), peak 247 MB. Page heap 2 MB. Renderer RSS 448 MB in the first quarter, 450 MB in the last. |

Memory stayed flat for the whole 40 GB. It is higher than before the optimisation pass (28 MB live, 123 MB peak) because up to three result pages are now held at once. This is the latest run, with the export in a background worker (see the Edge section below). A 1-hour pilot with 1-hour slices showed the other path: those slices (~958k events) hit the 300k cap and were split automatically to 15 minutes. That works, but it re-runs searches, so 15m is the recommended starting slice for this volume (see [SIZING.md](SIZING.md)).

Reproduce:

```bash
DENSITY=266 PAD=250 SLICE=15m JOB_CAP=300000 PAUSE_AT=0.5 SPLIT=1GB \
  node tests/stress/volume_browser.mjs 114912000 csv 1
```

## Problems found and fixed

1. **Long time ranges crashed the export.** The checkpoint stored the full slice list. A year in 1-minute slices made a 23M-character checkpoint, above the browser's localStorage quota (about 5M), so the first save threw. *Fix:* slices are generated lazily from a time grid, keeping only a small window plus split halves. The checkpoint no longer grows with the number of slices (under 7K characters in every scenario); it holds one short entry per finished file (rows, sizes and, since 1.4, its SHA-256). A failed checkpoint save now gives a warning instead of killing the export.
2. **A vanished search job stopped the export.** A 404 from `/results` mid-slice (job TTL expired, deleted by an admin, search head restarted) failed the run and needed a manual Resume. *Fix:* the slice is re-dispatched automatically and continues from the same row (up to 3 times per slice), with a warning.
3. **Jobs dispatched ahead were left running after an error or pause.** Their deletion was fire-and-forget. *Fix:* deletion is awaited (bounded to 5 s) before the error surfaces. **Discard** and starting a new export now also delete the job that was kept alive for resuming.
4. **A stalled disk write hung the app forever**, still showing "searching", with no error. Found during the uncompressed volume run (see the note below). *Fix:* a 2-minute watchdog on every write and file close. A stall becomes a clear error, and the progress already saved stays resumable.
5. **A failure before the first file was saved couldn't be resumed.** *Fix:* a checkpoint is saved as soon as the export is planned.

Note on #4: the stall itself came from the test setup. Playwright's default browser context is incognito-like, which keeps the origin-private file system in memory, and it stopped accepting writes at about 860 MB. With a normal on-disk profile (now used by the volume test) the same export finishes. Real folders chosen with the folder picker are on disk, but a stalled network drive or a full disk could cause the same symptom, which is why the watchdog was added.

## Not covered / limits

- **Real Splunk behaviour**: queueing at the concurrent-search quota, real `isFinalized` semantics, Splunk Web proxy limits and SHC load-balancer stickiness all need a test on an actual stack.
- **Download (fallback) mode** holds each file in memory until it's complete, so keep the split size at 250 MB or less in browsers without the File System Access API. Not stress-tested beyond the end-to-end test.
- **Unsplittable dense data** (more events in one second than the job can hold) can't be exported completely by time slicing. The app warns and records it in the manifest. Raising `max_count` (if the cap is ours, not Splunk's) or narrowing the search is the fix.
- Re-running a slice after its job vanished skips the rows already written. That's exact only if the search returns rows in a stable order. Raw event searches do in practice. Add `| sort 0 _time` for strict guarantees.

## Command-line exporter

`tests/stress/stress_cli.py` runs `tools/splunk_export.py` as a real subprocess (with its worker processes) against the mock splunkd, also in its own process, so signals and kills behave like the real thing. Every exported row is checked against the generator.

| Scenario | What it throws at the CLI | Result |
|---|---|---|
| chaos | 144 slices; 503/429, connection resets, and streams cut part-way (52 faults); hostile values | Exact |
| stalls | 15% of streams stop sending but keep the connection open | Detected by `--timeout`, retried, exact |
| ctrl-c | SIGINT to the process group 3 times, then the same command again | Exit 130 each time, resume exact, `verify --rows` OK |
| kill-9 | SIGKILL to the **main process only**, 3 times | 0 orphaned workers (they exit when the parent dies), resume exact, `verify --rows` OK |
| schema | 300 extra fields, 40 rotating field names, 1 MB values; CSV and JSONL | Exact |
| sid | `--sid` on a job that is still running, paged at 1,000 rows | Waits for it, exports exactly, leaves the job alone |
| verify | Flipped byte, deleted file, stray leftover file | All three reported, exit 1; a good export passes |
| estimate | 1 h pilot extrapolated to 12 h vs. the real 12 h export | Rows, size and file count exact (uniform data) |

**Scale: 5 days at 23M events/day.** 114,912,000 events, `--slice 15m --parallel 4`, gzipped CSV, mock forking one process per request:

| | |
|---|---|
| Time | **6 min 53 s**, ~278,300 rows/s (before the optimisation pass: 9 min 6 s, 210,500 rows/s) |
| Output | 40.0 GB uncompressed → 395 MB on disk (mock data is very compressible), 480 files |
| Check | `verify` OK; every one of the 114,912,000 rows present exactly once |

### Found and fixed

1. **Parallelism did not help.** With threads, `--parallel 4` was no faster than `--parallel 1` (~87k rows/s), because JSON parsing and CSV writing are CPU-bound and Python threads share one interpreter lock. *Fix:* each slice runs in its own worker process: 89k → 173k → 210k rows/s at 1 → 2 → 4 workers on a 4-core machine.
2. **Workers could outlive a killed main process** and race a resumed run on the same files. *Fix:* workers exit within a second when their parent disappears. Verified with `kill -9`.
3. **`--sid` would silently export 0 rows from real Splunk.** A helper forced `output_mode=json`, overriding the `json_rows` the paging code asked for, and an empty page ended the export "successfully". *Fix:* the requested format is kept, and an unexpected format or an early empty page is now an error.
4. **`estimate` undercounted files**: it ignored that every slice writes its own files. Fixed: it predicted 24 against an actual 24.

## Optimisation pass

Both tools were profiled with client-only benchmarks (`tests/bench/`, no server in the loop) on more realistic data: ~350-byte events with a random 96-character token each, so gzip gets about 14× instead of the 100× of the plain mock data. Then every suite above was re-run.

### What changed

| Tool | Change | Effect |
|---|---|---|
| CLI | CSV/JSON row formatting rewritten: no `csv` module or per-cell function calls, one set comparison per row for the schema check, rows handed to gzip in 256 KB batches | Writer 1.8× faster |
| CLI | New `--gzip-level` (default still 6) | Level 1: about 15% faster, files about 15% larger |
| App | Rows are buffered as text and encoded once per 4 MB, instead of one `TextEncoder` call and one array per row | Writer 1.6–1.9× faster uncompressed, 1.1–1.3× with gzip (the browser's gzip is now the larger share) |
| App | Up to 3 result pages of a job are requested at once and written in order (new **Requests in flight** setting). Adapts if the server returns smaller pages than asked for. | Download no longer waits on one request at a time |

### Measured

| | Before | After |
|---|---|---|
| CLI, one worker, client only: CSV | 101,600 rows/s | 185,700 rows/s |
| CLI, one worker, client only: CSV + gzip | 83,000 rows/s | 145,200 rows/s |
| CLI, one worker, client only: JSONL + gzip | 105,000 rows/s | 123,000 rows/s |
| CLI, 115M rows, 4 workers, forking mock | 9 min 6 s (210k rows/s) | **6 min 53 s (278k rows/s)** |
| App, 9.6M rows CSV + gzip in Chromium, forking mock, realistic data | 157 s (61k rows/s) | **102 s (94k rows/s)** |
| App, 115M rows with pause/resume | 29.2 min (66k rows/s) | **18.8 min (102k rows/s)**; 18.0 min with the worker |

The app's 115M "before" run used the single-process mock, so part of that gain is the test server. The 9.6M row is the like-for-like comparison (same mock, same data): +54%.

The cost in the app is memory: the live heap went from about 28 MB to about 75 MB and the peak from 123 MB to 265 MB, because pages wait in memory to be written in order. It does not grow with export size. Set **Requests in flight** to 1 to get the old behaviour.

These numbers say how fast the tools are when the server is not the limit. Against real Splunk, search time and the network will usually decide the total.

### Found while re-testing

- The `vanishing-jobs` scenario could pass or fail on luck: with a 5% fault rate, about one seed in twenty injected no fault at all, and the scenario then failed for lack of a warning. The mock now always injects the first one.
- No correctness problems in either tool: 70/70 engine scenarios, 8/8 CLI scenarios, both 115M runs exact.

## Edge (Chromium) changes

Made for long exports in Microsoft Edge. Tested in headless Chromium, the engine Edge is built on, **not in Edge itself**.

| Change | Why | How it was checked |
|---|---|---|
| The export runs in a background worker. The page falls back to running it itself if a worker cannot start. | The page stays responsive; a worker is throttled less than a background tab. | End-to-end test asserts the worker is used in folder and download mode. 9.6M and 115M-row runs exact, with pause and resume. |
| A Web Lock is held while exporting. | Marks the tab as busy, which Chromium's tab freezing respects, and stops a second tab from running an export on the same checkpoint. | End-to-end test: a second tab is refused, before it can touch the running export's checkpoint or jobs. |
| A screen wake lock is held while the tab is visible. | Stops the computer idling to sleep mid-export. | Not checked automatically (headless has no screen). |
| The folder is remembered, so Resume does not ask for it again. | Fewer steps, and no chance of resuming into the wrong folder. | End-to-end test: pause, reload, resume with the folder picker disabled; every row present. |
| A test file is written and removed before the export starts. | A read-only or blocked folder fails at once instead of part-way through. | End-to-end and volume runs leave no test file behind. |
| Clear message when the browser refuses folder access. | Managed Edge can disable it by policy; Downloads, Documents and Desktop themselves are refused. | End-to-end test with a picker that throws `SecurityError`. |

115M-row run with these changes: 18.0 min, 106,600 rows/s, every row verified; worker memory flat (table above).

Not verified: that Edge's sleeping tabs feature leaves the tab alone. The lock and the worker are what Chromium documents as keeping a tab active, but only a run in Edge with the tab in the background for an hour or more will show it. The on-page hint tells users how to exempt the site. Also unverified: whether a real Splunk Web page allows the worker to start (if not, the app runs on the page as before and says so in the log).

### Second Edge pass (app 1.3.0)

Measured first: with gzip switched off the 9.6M-row browser run is only about 10% faster (107k vs 96k rows/s), so the browser side is not limited by compression and moving it to its own thread was not worth the added risk. The work went into surviving a long unattended run instead.

| Change | How it was checked |
|---|---|
| A lost connection is waited out (up to 10 minutes of failed requests; unlimited while the browser reports it is offline) instead of failing after about 15 seconds. | Browser test cuts the network for 6 s mid-export: the export finishes by itself, exact. Unit test for the time window and the offline wait. |
| HTTP 401 stops the export with "sign in again, then Resume" and is not retried. | Unit test. |
| Tab title shows the percentage, then Done / Paused / Stopped. Status line shows the time left. | Browser test checks the title during and after a run. |
| Optional desktop notification when the export ends while the tab is hidden. | Not checked automatically (headless Chromium denies notifications). |
| A warning in the log if the export was suspended for more than a minute (tab put to sleep, computer slept). | Not checked automatically. |
| Fewer result pages in flight when rows are large (400 MB budget). | Unit test with 2 KB rows. |
| The browser is asked to keep the checkpoint and remembered folder under storage pressure. | Not checked automatically. |

AppInspect 4.4.0: 0 errors, 0 failures, 0 warnings (it had 2 warnings before: `app.conf` lacked an `[id]` stanza).

## App 1.4.0: review items

All of the following are covered by `tests/test_engine.mjs` (26 tests) and `tests/e2e_browser.mjs` unless noted. Against the mock only.

| Change | How it was checked |
|---|---|
| Every job the app starts carries a tag; tagged leftovers are deleted at the end and on Discard. | The mock creates a job and drops the reply; the retry starts a second job; after the export no job is left. |
| Row order is consistent: newest first (default, free) or oldest first (`\| reverse` per slice). | Sequence numbers strictly descending / ascending across slices and files, including after truncation splits and a pause/resume. |
| The job of a paused export is kept alive while the page is open (touched every 10 minutes). | API call tested; the page timer is not. |
| A log file per run is saved with the export. | Unit and browser tests. |
| One "network is offline" message instead of one per request. | Seen in the browser test log; not asserted. |
| SHA-256 and size of every file in the manifest. | Compared with Node's implementation for random data and chunking, and for every exported file. |
| **Verify a folder**: missing files, wrong size, wrong checksum, leftovers. | Unit test with a flipped byte, a deleted file and a `.crswap` leftover; browser test before and after changing a file. |
| Count check (optional): `\| stats count` per slice. | Runs once per slice, agrees, leaves no jobs behind. |
| Automatic slice sizing (optional) from one counting search. | With a 200-row job cap, fixed 1 h slices need truncation splits; auto-sized slices need none and the export is exact. |
| **Estimate**: rows, size, files, jobs, busiest period. | Rows exact, size within 5% of the real export. |
| Raw-events format. | One `_raw` per line; clear error if the results have no `_raw`. |
| Search mode option; searches tagged for the audit log; audit dashboard. | Parameters and search text checked against the mock. **The dashboard's query has never run on a real Splunk.** |
| Form prefilled from a link; last settings remembered. | Browser test. |

Cost of checksums in the 9.6M-row browser run: none measurable with gzip (93k rows/s); about 18% without gzip (88k vs 107k rows/s), because 3.3 GB instead of 223 MB is hashed. Verify read the 3.3 GB back in 20 s.

115M-row run on 1.4.0 (newest-first order, checksums on, pause and resume): 17.7 min, 108,400 rows/s, every row present once, 41 files, 0 warnings; the app's own Verify then passed all 41 files. Worker memory: 39 MB live in the first quarter, 45 MB in the last.

AppInspect 4.4.0 on 1.4.0: 0 errors, 0 failures, 0 warnings.

## App 1.5.0: date and time pickers

Earliest and Latest each have a date and time picker. A picked time is written into the text box as
local time with its UTC offset and sent to Splunk as epoch seconds. Tested: unit test of the conversion
under five time zones (including +12:45 and daylight saving zones); browser test in a Sydney-time browser
that picks a two-hour range, exports it and checks the rows, the slice boundaries and the manifest;
the full unit, CLI, browser and 14-scenario stress suites; AppInspect. Not tested on real Splunk or real Edge.

## App 1.6.0: time zone choice and UTC equivalents

The pickers have a time zone selector (this computer, UTC, or any named zone) and the form shows Earliest
and Latest in UTC. Tested: unit test of zone conversion (Sydney, New York in winter and summer and across
both daylight-saving changes, Kolkata, Chatham) run under four process time zones; browser test that
switches zones, checks the UTC lines, exports a range picked in New York time from a Sydney-time browser
and checks the manifest. Not tested on real Splunk or real Edge.

## Limits (app 1.6.1)

Each limit was pushed until something changed or broke. All against the mock server; browser runs in headless Chromium.

| Limit | Tested up to | Result |
|---|---|---|
| Volume | 229,824,000 rows (10 days × 23M/day), 79.9 GB uncompressed, 80 files, with a pause and resume halfway | Exact: 0 missing, 0 duplicated; Verify passed. 37.1 min, 103,000 rows/s. Worker live heap 42 MB in the first quarter, 49 MB in the last. |
| Files in one export | 80,000 | Works. With checksums the resume checkpoint outgrows the browser's localStorage at about 63,000 files (79 characters per file): the export warns, continues and finishes, but cannot be resumed after that point. Without checksums 80,000 files use 13% of the space. Saving the checkpoint also gets slow at this size (80,000 files: 575 s with checksums, 156 s without; 20,000 files: 38 s). Keep exports under about 50,000 files: use a larger split size. |
| One event | 32 MB, 128 MB, 300 MB | Works. |
| One event | 600 MB | Cannot work: a browser cannot hold a string over about 512 MB. Before 1.6.1 the export retried for 10 minutes and failed with a cryptic error. Now it stops in under a minute and says which row, and how to exclude the field. |
| One page of results | over 512 MB (for example 50,000 rows averaging over 10 KB) | **Bug found and fixed.** Chromium returns an empty body with no error for a response this large. The app treated that as "no rows", warned, and skipped the rest of the slice. Now the page is requested again at half the size until it fits, the smaller size is kept for the rest of the run, and no rows are lost. |
| Columns | 5,000 and 30,000 | Works (30,000 columns × 60 rows took 176 s). |
| Changing field names | 20,000 different names over 21,600 rows | Works, exact (24 files). |
| Parallelism | 32 jobs, 16 requests in flight | Works. |
| One job, no slicing | 2,000,000 rows | Works, 16 s. |
| Slices | 10,080 one-minute slices (7 days), nearly all empty | Works, 39 searches/s against the mock. On real Splunk each search costs far more: avoid slices much smaller than the data needs. 525,600 slices (1 year) is covered by the existing checkpoint test. |
| Time zones | all 418 zones, 4.1 million conversions, 1,031 clock changes checked to the minute | 0 failures. A time typed inside a spring-forward gap is moved forward by the size of the gap; a time that occurs twice (clocks going back) resolves to one of the two, and the UTC line shows which. |
| Dates | 1970, 2038, 9999, 29 February, UTC+14, UTC-12, 45- and 30-minute offsets, 21 kinds of non-date text | Correct; non-dates are passed to Splunk unchanged. |

Also found: time-zone conversion rebuilt a formatter on every call, which made the all-zones test take more than 10 minutes. With one formatter kept per zone a conversion takes 0.007 ms and the test takes 48 s.

Reproduce: `node tests/stress/limits_time.mjs`, `LIMITS=1 node tests/stress/stress_engine.mjs` (about 20 minutes), and
`DENSITY=266 PAD=250 SLICE=15m JOB_CAP=300000 PAUSE_AT=0.5 SPLIT=1GB node tests/stress/volume_browser.mjs 229824000 csv 1`.

## Stress iterations (app 1.7.0)

Five iterations of new fault scenarios, each followed by fixes: bad answers with status 200, the concurrent
search limit, failed and vanishing jobs, `Retry-After`, load balancer outages, a full disk, and the cost of the
resume checkpoint. What was found and fixed is listed in [FIXES.md](../FIXES.md). The engine stress suite now
has 22 scenarios (all pass on 5 seeds). With the checkpoint stored in blocks, 80,000 files take 19.5 s instead
of 575 s.

### Not implemented, on purpose

- **Requesting CSV from Splunk and streaming it to disk.** Splitting files, dropping internal fields and keeping headers stable all depend on the exact CSV Splunk returns (multivalue columns, quoting), which the mock would only imitate. The browser is also not the limit in these tests. This needs a real stack first.
- **Parallel slice downloads into per-slice files.** Jobs already run ahead in parallel and three result pages download at once, so the remaining gain is small and it would change the output layout.
- **A custom capability.** A check made in the browser can be bypassed, so it would look like a control without being one. Use the view's read permission (see the README).

## Upload to Azure Blob storage (app 1.10.0)

`tests/stress/stress_azure.mjs` exports into the mock's blob store (Put Blob, Put Block, Put Block List,
Delete Blob, with a container SAS check), pausing and resuming at random points, then downloads every part
file and checks its SHA-256 against the manifest and every row for loss or duplication.

| Scenario | Faults | Result (seeds 1–5) |
|---|---|---|
| `blob-faults` | 15% of storage requests answer 503 ServerBusy, 5% of Splunk requests fail, 4 pauses | 21,600 of 21,600 rows, no duplicates |
| `big-files-in-blocks` | 20 MB files sent as 8 MB blocks, 10% storage faults, 3 pauses | 27,000 of 27,000 rows |
| `resume-after-restart` | 5 pauses, the sink rebuilt from the SAS URL each time, 12% storage faults | 10,800 of 10,800 rows |

In every run no resume file or write-test file was left in the container. Real Azure has not been used.

## 10 days × 20 million events per day (app 1.10.1, CLI 2.4.0)

200,448,000 events (10 days at 232 events/s, about 440 bytes a row with 96 noise fields), CSV with gzip,
15-minute slices (960 jobs), 1 GB files, against the forking mock. The browser run pauses halfway and resumes.

```bash
DENSITY=232 PAD=250 NOISE=96 SLICE=15m JOB_CAP=300000 PAUSE_AT=0.5 SPLIT=1GB \
  node tests/stress/volume_browser.mjs 200448000 csv 1
DAYS=10 DENSITY=232 PAD=250 NOISE=96 PARALLEL=4 python3 tests/stress/stress_cli.py scale
```

| | App 1.10.0 | **App 1.10.1** | CLI 2.4.0, 4 workers |
|---|---|---|---|
| Time | 44.2 min | **35.3 min** | 13.9 min |
| Throughput | 75,600 rows/s | **94,700 rows/s** | 241,000 rows/s |
| Rows | 200,448,000 exact: 0 missing, 0 duplicated | same | same |
| Size | 88.6 GB → 5,022 MB, 90 files | same | 5,246 MB, 960 files (one per slice) |
| Memory | worker live heap 34 → 31 MB, renderer RSS ≤ 474 MB | worker live heap 40 → 35 MB, renderer RSS ≤ 443 MB | n/a |
| Verify | app Verify 29.6 s | app Verify 30.2 s | `verify` 4 s; row check 323 s |

What changed between 1.10.0 and 1.10.1 (see FIXES.md 8.1–8.3): a CPU profile of the worker showed it idle
52% of the time, waiting between slices and on each 4 MB write. The next slice's first pages are now requested
while the current slice finishes, and one block can be written while the next is encoded. In the 10M-row
profile run the worker is now idle 42% of the time: the rest of the gap to the CLI is the single browser
thread doing JSON parsing, CSV, gzip and SHA-256, against four CLI processes.

### Second round (app 1.10.2)

Engine stress on new seeds (6–17) found one failure: seed 9 of `vanishing-jobs` stopped after a slice's job
vanished a fourth time, although rows were saved in between (FIXES.md 9.1). After the fix seeds 6–17 and 31–38
pass, as do the Azure scenarios (seeds 6–8) and the CLI stress suite.

Requests in flight: measured on the 10M-row run, a waiting page costs about 2.5 times its output size, not 6.
With the estimate at 4 and a default of 4 pages in flight (FIXES.md 9.2), the same 200,448,000-row export:

| | App 1.10.1 | **App 1.10.2** |
|---|---|---|
| Time | 35.3 min | **31.8 min** |
| Throughput | 94,700 rows/s | **105,200 rows/s** |
| Rows | exact | exact: 0 missing, 0 duplicated, 0 warnings |
| Worker live heap (first → last quarter) | 40 → 35 MB | 81 → 70 MB (peak 295 MB) |
| Renderer RSS | ≤ 443 MB | ≤ 514 MB |
| App Verify | passed, 30.2 s | passed, 31.8 s |
