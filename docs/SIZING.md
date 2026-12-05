# Sizing guide: 5 days at 23 million events/day

115 million events. These settings work with the Large Export app; the numbers below show how to check them against your own data first.

## The arithmetic

| | Per day | Per hour | Per 15 min | Per minute |
|---|---|---|---|---|
| Events | 23,000,000 | ~958,000 | ~240,000 | ~16,000 |

**Output size = events × average event size.** Measure it on a small sample with the *same SPL you will export*:

```spl
<your search> earliest=-15m@m latest=@m
| eval bytes=len(_raw) | stats count avg(bytes) as avg_raw_bytes
```

| Avg row size | Uncompressed (115M rows) | gzip (typically 5–10× smaller) | Files at 1 GB split |
|---|---|---|---|
| 300 B | ~32 GB | ~3–6 GB | ~32 |
| 500 B | ~54 GB | ~5–11 GB | ~54 |
| 1 KB | ~107 GB | ~11–21 GB | ~107 |

If you don't need `_raw`, end the search with `| fields _time host source <the fields you need>` (or set the **Fields** box). That is usually the biggest single saving, often 5–20×.

## Recommended settings

| Setting | Value | Why |
|---|---|---|
| Earliest / Latest | e.g. `-5d@d` / `@d` | Snap to whole days so slices line up |
| **Slice size** | **`15m`** | ~240k events per job. 1-hour slices (~958k events) are likely to hit a role's search disk quota or result limit. The app would detect that and split them in half automatically, but each split re-runs the search. Starting at 15m avoids the waste. |
| Size slices automatically | optional | Counts the events first (one extra search over the 5 days), then cuts slices of about 200,000 rows. Use it when the event rate varies a lot through the day; with a steady rate a fixed `15m` is just as good. |
| Parallel jobs | `2`–`3` | Stays inside a typical role's concurrent search quota. More rarely helps through Splunk Web. |
| max_count per job | `5000000` (default) | Well above 240k |
| Format | CSV (or JSON Lines) | CSV for spreadsheets/BI; JSONL keeps multivalue fields as arrays |
| gzip | on | 5–10× smaller files |
| Split every | `1GB` | About 30–110 files for this volume; each opens comfortably in most tools |
| Rows per request | `50000` | Splunk's default `maxresultrows`; larger values are silently capped |
| Requests in flight | `3` (default) | Result pages of a job downloaded at once. Each one is held in memory until written, so lower it to 1–2 for very wide events (several KB per row). |
| Browser | **Edge or Chrome**, "Choose folder & start" | Streams to disk with flat memory. The download-per-file fallback holds each file in memory, so don't use it at this volume. In Edge, add the Splunk site to *Never put these sites to sleep* for a run of several hours. |

That's 480 search jobs (5 days × 96 slices), each paged in about 5 requests of 50,000 rows (up to 3 at a time), so roughly 2,400 result requests in total.

## How long will it take?

On real Splunk the time is dominated by **how fast your stack runs each 15-minute search and serves its results**, not by the browser. In testing, the browser side handled about 90k rows/s against a mock server. Estimate from a pilot:

0. Click **Estimate** for the row count, size and file count (it runs one counting search over the whole range).
1. Export **one hour** with the settings above (4 slices, ~958k events).
2. Multiply that time by **120** (5 days × 24 h).

For example, a pilot hour that takes 1 minute means about 2 hours for the full run. Keep the tab open (a background tab is fine; the export runs in a worker). If the laptop sleeps or the network drops, the app retries, and if it stops you can **Resume** into the same folder. It keeps every finished file and continues where it left off.

## Before the big run

- **Pilot first** (one hour of data) and compare the row count with `| stats count` over the same hour.
- Check your role's limits with your Splunk admin: concurrent searches and the search disk quota. The app copes with both (it waits or splits slices), but generous quotas make it faster.
- Make sure the destination drive has room for the *compressed* total, plus some headroom.
- Check the **manifest** file at the end: total rows, per-file counts, and any warnings (e.g. a slice that couldn't be split small enough). A clean run has `"warningCount": 0`.
- After copying the files anywhere, **Verify a folder** checks them against the manifest's SHA-256 checksums.

## If you have REST API access

The CLI is faster for this volume: each slice is streamed by its own worker process, without storing it as a job first. It also estimates for you:

```bash
splunk-export estimate --search '<your SPL>' --earliest -5d@d --latest @d --slice 15m --parallel 4
splunk-export export   --search '<your SPL>' --earliest -5d@d --latest @d --slice 15m --parallel 4 \
                       --format csv --split-size 1GB --out ./export
splunk-export verify ./export
```

The CLI writes files per slice, so expect at least one file per slice (480 here). See [CLI.md](CLI.md).

## Tested at this scale

**CLI:** 114,912,000 events in 6 min 53 s (278k rows/s, 4 worker processes, against the mock), 480 files, every row checked. See [STRESS_TEST.md](STRESS_TEST.md#command-line-exporter).

**App:** the whole run was reproduced against the mock server: 114,912,000 events (5 days × 266/s), with each job capped at 300,000 results to imitate a role's disk quota, and a Pause → Resume halfway through. Results are in [STRESS_TEST.md](STRESS_TEST.md#scale-test-5-days-at-23m-eventsday).
