# Fixes from stress testing

Each stress-test iteration added new fault scenarios, ran them, and fixed what broke.
All testing is against `tests/mock_splunkd.py` (the engine under Node, the dashboard in headless
Chromium). Nothing here has been run against a real Splunk or real Edge.

Reproduce a scenario: `SEED=1 node tests/stress/stress_engine.mjs <scenario>`.
Results and measurements are in [docs/STRESS_TEST.md](docs/STRESS_TEST.md).

## Iteration 0 — limits (app 1.6.1)

| # | Found | Effect before | Fix | Test |
|---|---|---|---|---|
| 0.1 | Chromium returns an empty body, with no error, for a response over about 512 MB (for example 50,000 rows averaging over 10 KB). | The app read it as "no rows", warned, and skipped the rest of the slice: rows lost. | The page is requested again at half the size until it fits; the smaller size is kept for the rest of the run. | `limit-page-too-big`, unit test |
| 0.2 | A single event over about 500 MB cannot be held by a browser. | Retried for 10 minutes, then a cryptic "Cannot create a string longer than…" error. | Stops in under a minute and names the row and how to exclude the field. | `limit-row-600mb` |
| 0.3 | Time-zone conversion built a new formatter on every call. | The all-zones test took more than 10 minutes. | One formatter kept per zone: 0.007 ms per conversion. | `tests/stress/limits_time.mjs` |

## Iteration 1 — bad answers from Splunk or what sits in front of it (app 1.7.0)

| # | Found | Effect before | Fix | Test |
|---|---|---|---|---|
| 1.1 | A call answered 200 with an HTML page (single sign-on page after the session ends, proxy error page). | Read as "no data". On a results call: warning, rest of the slice skipped (1,200 of 7,200 rows lost in the test). On other calls: confusing errors such as "Dispatch returned no sid". | A 200 that is not JSON is an error and is retried. If it persists the message says the sign-in has probably ended and to sign in again and Resume. | `sso-html-pages`, unit test |
| 1.2 | A 200 answer with cut-off JSON. | Same as 1.1: rows skipped with only a warning. | Same: treated as an error and retried. | `cut-off-json`, unit test |
| 1.3 | Splunk refuses a search because the concurrent search limit is reached (HTTP 503 "maximum number of concurrent historical searches"). | Five tries in about 15 seconds, then the export stopped. Common on a busy search head. | Recognised and waited out for up to 30 minutes, with one log line; the export continues by itself. | `search-quota-busy`, unit test |
| 1.4 | A search job ends FAILED (search process died). | The export stopped; the user had to press Resume. | The slice is run again, up to 5 attempts, before stopping. | `failed-jobs` |
| 1.5 | `Retry-After` on 429/503 answers was ignored. | The app came back sooner than asked, and kept its other requests going. | The wait is honoured (capped at 5 minutes) and every request of the export stays away until then. | `retry-after`, unit test |

## Iteration 2 — outages, vanishing jobs, full disk (app 1.7.0)

| # | Found | Effect before | Fix | Test |
|---|---|---|---|---|
| 2.1 | Splunk unreachable behind its load balancer for a few seconds or minutes (502/503/504 pages), for example during a rolling restart. | Five tries in about 15 seconds, then the export stopped. | Gateway errors without a Splunk message are waited out like a lost connection (up to 10 minutes). | `outage-restart`, unit test |
| 2.2 | Error messages contained the raw HTML of the error page. | Unreadable log lines. | HTML is stripped from error text. | unit test |
| 2.3 | A job disappears while the app is still waiting for it (search head restarted, job deleted). | HTTP 404 stopped the export. (A job disappearing during download was already handled.) | The slice is run again, up to 5 attempts. | `status-vanish`, `outage-restart` |
| 2.4 | The disk fills up, or the browser's storage limit is reached. | Bare browser error: "The operation failed because it would cause the application to exceed its storage quota." | Message says the disk is full, to free space or choose another drive, and that Resume continues with the saved files. Resume was already exact. | `disk-full` |

## Iteration 3 — checkpoint cost (app 1.7.0)

| # | Found | Effect before | Fix | Test |
|---|---|---|---|---|
| 3.1 | The resume checkpoint (which lists every finished file) was rewritten in full after every file. | Cost grew with the square of the file count: 20,000 files took 38 s, 80,000 files 575 s (measured while another test was running). | Files are stored in blocks of 500 under their own keys; a save rewrites one block and a small head. 20,000 files: 4.5 s. 80,000 files: 19.5 s. Checkpoints written by earlier versions still load. | `limit-files-20k`, `limit-files-80k`, unit test |
| 3.2 | Once browser storage was full the app tried, and failed, to save the checkpoint after every file. | Wasted time for the rest of the export. | After the first failure (which is logged as a warning) it stops trying. | `limit-files-80k` |

## Iteration 4 — the same faults through the real dashboard

Sign-in pages, cut-off answers, the concurrent search limit, failed jobs and a 3-second outage, all in one
export run from the dashboard in headless Chromium (`tests/e2e_browser.mjs`, section 10). Result: 1,440 of
1,440 rows, Verify passed. No new problems found. A 9.6M-row browser run after all the changes ran at
90,000 rows/s, the same as before.

## Iteration 5 — the same faults against the command-line exporter

New scenario `bad-weather` in `tests/stress/stress_cli.py`: sign-in pages and cut-off JSON with status 200,
and a 3-second outage. Result: 21,600 of 21,600 rows. The CLI already retried each of these per slice, so
nothing needed fixing. All 9 CLI stress scenarios pass.

## Regression after all fixes

- Engine stress: 22 scenarios × 5 seeds, all pass (14 earlier scenarios plus the 8 added here).
- Unit tests: 31 pass. CLI unit tests: 12 pass. Browser tests: all 10 sections pass.
- AppInspect on the 1.7.0 package: no errors, failures or warnings.

## Version 1.9.0 (app) and 2.3.0 (command line)

| # | Found | Fix | Test |
|---|---|---|---|
| 6.1 | Wide rows made the first results page far larger than needed (see 0.1). | The first page asks for at most 1,000 rows; later pages are sized to about 64 MB from the rows seen. | `large-rows-page-size`, unit test |
| 6.2 | At the concurrent search limit the app kept asking for as many jobs as before. | After a refusal it runs one job fewer at a time for the rest of the run. | `busy-lowers-parallel` |
| 6.3 | The resume checkpoint lived only in browser storage (5 MB, one browser). | A resume file is also kept in the export folder and removed when the export finishes. "Resume from a folder" reads it. | `resume-from-folder`, browser test section 11 |
| 6.4 | The command-line exporter gave up after `--retries` tries at the concurrent search limit or during an outage, ignored `Retry-After`, and logged raw HTML. | Same behaviour as the app: wait up to 30 and 10 minutes, honour `Retry-After`, strip HTML. | `busy` in `stress_cli.py`, unit tests |
| 6.5 | The test harness let a stopped run keep writing after its replacement had started. | Harness only: writes from a stopped run are refused, as a closed browser tab would. | `crash-storm`, `stalled-disk` |

## Version 1.10.0 (app) and 2.4.0 (command line)

| # | Found | Fix | Test |
|---|---|---|---|
| 7.1 | The saved-search list stopped at 500 entries. | All are listed, with a filter box. | browser test section 12 |
| 7.2 | The field sample only saw the newest 1,000 events, so fields of older data were missed. | 200 events from each fifth of the range. | unit test |
| 7.3 | With several roles, limits inherited from other roles (`imported_srchJobsQuota`) were not counted. | The larger of the role's own and inherited limit is used. Not checked against a real Splunk. | unit test |
| 7.4 | The resume file was rewritten at most every 30 seconds, so up to 30 seconds of files were redone after a resume from it. | The gap is 20 times what the last write took, between 1 and 30 seconds. | stress `resume-from-folder` |
| 7.5 | In download mode an unfinished export could only be resumed in the same browser. | Pause and stop download `prefix_resume.json`; "Resume from a file" continues from it. | browser test section 12 |
| 7.6 | A queue stopped at the first failed export. | Optional: the failed export stays in the queue and the next one runs. | browser test section 12 |
| 7.7 | "Since the last export" was keyed on the search text only. | Also kept per saved-settings name. | browser test section 12 |
| 7.8 | An empty field list box showed on the page: a CSS rule overrode `hidden`. | `hidden` always wins inside the app. | screenshot |
| 7.9 | Test harness: a browser test waited for "Done:" and could match the previous run's line. | The log is cleared first and the wait matches the full line. | browser test |

## Version 1.10.1 (app): 10 days × 20 million events per day

Found with a 200,448,000-row export (10 days at 20M/day, about 440 bytes a row, 88.6 GB before compression), run through both exporters against the forking mock. See [docs/STRESS_TEST.md](docs/STRESS_TEST.md#10-days--20-million-events-per-day-app-1101-cli-240).

| # | Found | Fix | Test |
|---|---|---|---|
| 8.1 | Between slices the worker sat idle: the next slice's first pages were requested only after the last page of the previous slice had been written. A CPU profile of the worker showed 52% idle. | While the last pages of a slice download, the first pages of the next finished slice are requested. The memory-based limit on pages in flight still applies across both. | 10M-row browser run: 74,300 → 88,600 rows/s, exact |
| 8.2 | Each 4 MB block was compressed, hashed and written before the next one was prepared, so encoding and compression never overlapped. | One block may be in progress while the next is encoded; the gzip stream waits only for back-pressure. Blocks stay in order, and a failed write still stops the file at the next block or at close. | 10M-row run: 88,600 → 93,100 rows/s; unit, engine, Azure and browser tests |
| 8.3 | Rows with non-ASCII text were encoded twice: once to measure their size and again when written. | The UTF-8 size is counted without encoding. | unit tests; checked against `TextEncoder` for surrogate pairs and lone surrogates |
| 8.x | Result | The whole 200M-row export: 44.2 → **35.3 min** (75,600 → 94,700 rows/s), exact, app Verify passed. | `volume_browser.mjs` |
| 8.5 | Test harness: the field-sample unit test checked for leftover jobs before the (deliberately unawaited) delete request landed, failing about 1 run in 5. | It waits up to 2 s for the delete. | 8 runs in a row |
| 8.4 | Test harness: the Azure `resume-after-restart` scenario sometimes drew no storage faults at a 12% fault rate, so its own "a fault was injected" check failed although every row arrived. | Fault rate raised to 20%. | 3 runs in a row and seeds 1–5 |

## Version 1.10.2 (app): second stress round

| # | Found | Fix | Test |
|---|---|---|---|
| 9.1 | A slice stopped the export after its search job vanished 3 times, even when rows had been saved between the vanishings. Engine stress seed 9 hit this (jobs gone at rows 200, 600, 600 and again). The same happened on 1.10.0. | Only vanishings in a row with no row saved in between count towards the 3; at most 20 re-runs per slice. | stress `vanishing-jobs` seed 9 (failed before) and seeds 31–38 |
| 9.2 | The memory estimate for result pages in flight was 6 times their output size; measured, a page costs about 2.5 times. So 50,000-row pages of 440-byte rows were held to 3 in flight whatever the setting. | The estimate is 4 times, and "Requests in flight" defaults to 4. | 10M-row browser run: 92,800 → 105,000 rows/s, worker heap peak 154 → 217–273 MB. Six in flight was no faster and peaked at 349 MB. |

## Known limits, not fixed

- With checksums on, the checkpoint outgrows browser storage (about 5 million characters) at about 63,000 files. From 1.9.0 the resume file in the export folder still allows a resume (folder mode only); it is rewritten at most every 30 seconds, so up to 30 seconds of files are redone.
- A single event over about 500 MB cannot be exported through a browser.
- The Azure upload is tested only against the mock blob store. Real Azure, its CORS rules, and a content security policy on a Splunk Cloud site that may block the storage host, are untested.
- A scheduled start needs the tab open and the computer awake at that time.
- A slice stops the export when its job fails 5 times in a row, or vanishes 3 times in a row with no row saved in between; Resume continues from the last saved file.
