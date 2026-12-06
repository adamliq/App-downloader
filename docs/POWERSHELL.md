# PowerShell version

`tools/Splunk-LargeExport.ps1` is a single script for Windows PowerShell 5.1 or later, with nothing to install.
It is made to be pasted into PowerShell ISE and run with select all (Ctrl+A) and Run Selection (F8); it also
runs as a normal script file.

**Status: written but not run.** There is no PowerShell in the environment it was written in, so it has not
been executed, not even against the mock server. Try it first on a short range (an hour) and check the row
count against Splunk before relying on it.

## Use

1. Open the file in PowerShell ISE (or paste it into the script pane).
2. Edit the `SETTINGS` block at the top: `SplunkUrl`, `Search`, `Earliest`, `Latest`, `OutputFolder`.
3. Ctrl+A, then F8. You are asked for the token (or user name and password); it is not stored.
4. To stop, press Ctrl+Break. Run it again with the same settings to continue: finished slices are kept.
5. To check a finished export, set `VerifyOnly = $true` and run again.

## What it does

- Cuts the time range into slices (`SliceMinutes`) and streams each slice from Splunk's export endpoint
  (`search/v2/jobs/export`) straight into one file, `Parallel` slices at a time. Splunk produces the CSV or
  JSON; the script does not parse it, it compresses, counts rows and computes SHA-256 while copying.
- Output: `<Prefix>_<slice start, UTC>.csv.gz` per slice with results, `<Prefix>_manifest.json` (rows, size
  and SHA-256 per file) and `<Prefix>_sha256.txt` (for `sha256sum -c`).
- A failed or stalled slice is retried up to `MaxTries` times with growing waits. If it still fails the
  script stops, keeps the finished slices in `<Prefix>_state.json`, and continues from there on the next run.

## Differences from the app and the Python CLI

| | App | Python CLI | PowerShell script |
|---|---|---|---|
| Connects through | Splunk Web (your browser session) | REST API, port 8089 | REST API, port 8089 |
| Sign-in | already signed in | token or password | token or password |
| Files | split by size | per slice, split by size | one per slice, not split |
| Formats | CSV, TSV, JSONL, raw | CSV, TSV, JSONL | CSV, or JSON lines as Splunk streams them (`{"preview":false,"result":{...}}`) |
| Slices over the result limit | split automatically | not needed (streaming) | not needed (streaming) |
| Verify | button | `verify` command | `VerifyOnly = $true` |

On Splunk Cloud the REST API port must be opened for your IP address (Admin Config Service, `search-api`
allow list) and you need an authentication token (Settings > Tokens). With single sign-on, user name and
password do not work; use a token.

## Known limits

- For plain events, end the search with `| table ...` or `| fields ...`. Without it Splunk decides the CSV
  columns per slice, so files can have different headers.
- The CSV row count assumes one header line per file.
- A slice is one file whatever its size; use shorter slices for smaller files.
- If the fast row counter cannot be compiled (locked-down computers that block `Add-Type`), files, sizes and
  checksums are still recorded but rows are not counted. `SkipCertificateCheck` needs it too.
