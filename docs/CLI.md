# splunk-export: command-line exporter

Export very large Splunk search results (hundreds of millions of events) to split, gzip-compressed, checksummed files. It resumes after any interruption and verifies the result.

It uses only the Python standard library (3.9+) and runs on Linux, macOS and Windows.

## Install

Either run the single file directly:

```bash
python3 tools/splunk_export.py --help
```

or install the `splunk-export` command from the repository root:

```bash
pip install .
splunk-export --help
```

## Access

The CLI talks to the Splunk REST API (port 8089).

- **Splunk Cloud:** ask your admin to allow your IP for the `search-api` feature (Admin Config Service), and create an authentication token under *Settings → Tokens*.
- **Splunk Enterprise:** use a token, or `--username`/`--password`.

Put the connection in environment variables so it stays out of your shell history:

```bash
export SPLUNK_URL=https://<stack>.splunkcloud.com:8089
export SPLUNK_TOKEN=<token>
```

If you only have Splunk Web, use the **Large Export** app instead (see the main README).

## Worked example: 5 days at 23M events/day

**1. Estimate.** This pilot-exports one hour with your exact settings and extrapolates:

```bash
splunk-export estimate --search 'index=web sourcetype=access_combined' \
  --earliest -5d@d --latest @d --slice 15m --parallel 4 --split-size 1GB
```
```
Estimate for 2024-06-01T00:00:00Z -> 2024-06-06T00:00:00Z (120h00m of data, extrapolated from a 1h00m pilot):
  rows              ~115,000,000
  size              ~53.6 GB uncompressed, ~6.1 GB on disk (csv, gzip)
  slices            480 x 15m00s, ~239,583 rows each
  files             ~480 at --split-size 1.0 GB
  time              ~2h05m with --parallel 4 (pilot took 1m03s)
```
(Illustrative output: your numbers come from your own data and stack.)

**2. Export:**

```bash
splunk-export export --search 'index=web sourcetype=access_combined' \
  --earliest -5d@d --latest @d --slice 15m --parallel 4 \
  --format csv --split-size 1GB --out ./web_export
```

Progress is printed every 10 seconds, with an ETA once the first slice is done. **Ctrl-C** stops cleanly. Re-running the *same command* resumes: finished slices are kept and unfinished ones are redone.

**3. Verify:**

```bash
splunk-export verify ./web_export          # sizes + SHA-256 of every file against the manifest
splunk-export verify ./web_export --rows   # also decompress and re-count every row (slower)
```

## Output

```
web_export/
  manifest.json                 settings, slice status, and per file: rows, sizes, SHA-256
  export_s00001_p001.csv.gz     slice 1, part 1
  export_s00001_p002.csv.gz     (only if slice 1 exceeded --split-size)
  export_s00002_p001.csv.gz
  ...
```

Files are named per slice, because slices finish out of order when run in parallel. Sorting the names gives time order. Each slice has at least one file, so the **number of files ≥ number of slices**: 480 for 5 days of 15-minute slices. For fewer, larger files, use bigger slices (e.g. `--slice 1h`) if your role's search limits allow.

## Choosing settings

| Option | Guidance |
|---|---|
| `--slice` | Aim for well under 1M events per slice. At 23M/day, `15m` gives ~240k. Each slice is one search, and one unit of retry and resume. |
| `--parallel` | Number of slices exported at once, each in its own process. 4 is a good start. Keep it within your role's concurrent search quota. |
| `--format` | `csv` (multivalue fields newline-joined, like Splunk's own export) or `jsonl` (multivalues as arrays). |
| `--split-size` / `--split-rows` | Roll to a new file after this many *uncompressed* bytes / rows. |
| `--gzip-level 1-9` | Default 6. Level 1 writes roughly 15% faster for files about 15% larger; worth it only when the CLI itself, not Splunk, is the bottleneck. |
| `--fields a,b,c` | Fixed columns, everything else dropped. Or trim in SPL with `\| fields ...`, usually the biggest size saving. |
| `--timeout` | Seconds without data before a stream counts as stalled and is retried (default 300). |
| `--sid <id>` | Export the results of an existing job instead. It waits if the job is still running. |
| `--dry-run` | Print the slices and exit. |

## Output options

| Option | Effect |
|---|---|
| `--format csv\|tsv\|jsonl` | TSV writes tab, newline, carriage return and backslash inside values as `\t`, `\n`, `\r`, `\\`, like the Splunk app. |
| `--time-format epoch` | `_time` as epoch seconds with milliseconds (`1700000000.000`) instead of Splunk's ISO text. |
| `--bom` | CSV/TSV files start with a UTF-8 byte order mark, so Excel reads them as UTF-8. |

A finished export also contains `verify.ps1` (Windows PowerShell), `verify.sh` (Linux, macOS, Git Bash), `sha256.txt`
(for `sha256sum -c`) and `summary.txt` (who exported what and when). They are removed if the export finishes with failed slices.

## Behaviour under failure

| Situation | What happens |
|---|---|
| 5xx / 429 / connection reset | The slice is retried with exponential backoff (`--retries`, default 4). Its partial files are discarded first. |
| Splunk is at its concurrent search limit (503) | Waited out for up to 30 minutes; does not use up `--retries`. |
| A gateway answers 502/503/504 for an unreachable Splunk | Waited out for up to 10 minutes; does not use up `--retries`. |
| `Retry-After` on an answer | Honoured, up to 5 minutes. |
| Stream cut part-way or stalled | Detected (incomplete data / `--timeout`), then retried as above. |
| A slice still fails after the retries | It's marked `failed` in the manifest, other slices continue, and the exit code is 2. Re-run to retry just the failed slices. |
| Ctrl-C / SIGTERM | Workers stop, finished slices are kept, and the exit code is 130. Re-run to resume. |
| `kill -9`, terminal closed, crash | Workers notice the main process is gone and exit within a second. Re-running removes the unfinished slices' leftovers and redoes them. |
| Search error (bad SPL) | Not retried: the slice fails with Splunk's message. |

Exit codes: `0` complete, `1` verify found problems, `2` some slices failed, `130` interrupted.

## Tested

See [STRESS_TEST.md](STRESS_TEST.md#command-line-exporter) for the fault-injection, kill/resume and 115M-row scale results.

## verify.ps1

A finished export also contains `verify.ps1`, a PowerShell script listing every part file with its size and
SHA-256. On Windows, `powershell -ExecutionPolicy Bypass -File .\verify.ps1` checks the folder without Python.
`splunk-export verify` does the same and also checks row counts.
