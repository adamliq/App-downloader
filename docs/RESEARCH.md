# Exporting large result sets from Splunk Cloud: options and trade-offs

## Why large exports are hard on Splunk Cloud

Several limits stack up:

| Limit | Where it bites |
|---|---|
| **Results stored per job.** A job keeps only a bounded number of results (`max_count` dispatch argument, role/`limits.conf` defaults). Over the limit the job is *finalized* (stopped early). | UI **Export** button, `/results` paging, any "run then download" flow. |
| **Rows per REST call.** `/search/jobs/<sid>/results` returns at most `maxresultrows` rows per request (50,000 by default). | Paging clients must loop on `offset`. |
| **Search disk quota.** Each role has a dispatch-directory quota (`srchDiskQuota`). A big job fills it and is auto-finalized. | Big single jobs; many parallel jobs. |
| **Concurrent search quota.** Per-role (`srchJobsQuota`) and cluster-wide limits. | Parallel exports; very large slices that run for a long time. |
| **Splunk Web timeouts.** One long HTTP request through Splunk Web (export button, single giant download) can be cut off by proxy/LB/browser timeouts, with nothing left to resume from. | UI export of multi-GB results. |
| **No filesystem access.** On Splunk Cloud you can't get at the search head's disk, so `outputcsv`, `dump` and scripted file writes are out of reach. | Any "write it server-side then fetch" approach. |
| **REST API (8089) closed by default.** You have to allow-list source IPs (Admin Config Service, `search-api` feature) and use tokens. | Scripts/CLIs; the browser app below avoids this. |
| **Browser memory.** A browser that builds one giant Blob will crash at a few GB. | Any naive JS downloader. |

Every workable approach comes down to: **(a)** split the work so no single job or request is large, **(b)** stream instead of buffering, **(c)** make progress resumable.

## Methods considered

### 1. Built-in UI "Export" button
Simple, but it exports what one job stored (subject to `max_count`/disk quota), as one file in one long request. With nothing to resume from, multi-GB exports fail or truncate quietly. **Fine below about 1M rows; not a solution at GB scale.**

### 2. `outputcsv` / `outputlookup` / `dump`
- `outputcsv` writes to `$SPLUNK_HOME/var/run/splunk/csv` on the search head. You can't reach that on Cloud.
- `outputlookup` makes a lookup file. Large lookups bloat the knowledge bundle replicated to indexers (bundle size limits), and you still need a way to download it.
- `dump` writes the results into the dispatch directory, split into chunks (`rollsize`, `compress`, `format`). It does the splitting you'd want, but the files sit on the search head, out of reach on Cloud.

**Not usable on Splunk Cloud for getting data out.**

### 3. REST streaming export: `/services/search/v2/jobs/export` (implemented: `tools/splunk_export.py`)
Streams results while the search runs, with no stored job, so `max_count` and `maxresultrows` don't apply. It's the most efficient pull method.
- Needs REST API access (ACS IP allow list plus a token).
- A dropped stream can't be resumed in the middle. **Fix: time-slice** the search and retry or resume per slice.
- Slices run in **parallel** for throughput (bounded by your search quota).
- Supports `output_mode=json|csv|raw`. JSON is safest for parsing (multivalue fields arrive as arrays).

**Best option when REST access is available.**

### 4. Job + paged results through Splunk Web (implemented: the `large_export` app)
Dispatch a job per time slice, then page `/results?offset=&count=` through Splunk Web's `/splunkd/__raw` proxy, which uses the user's normal browser session.
- **No REST port, no tokens, no server-side code.** It installs as a plain dashboard app, which keeps the Cloud vetting surface very small.
- Every request is short (≤ `maxresultrows` rows), so web timeouts don't matter.
- Hitting the job result cap is detectable (`isFinalized`, `resultCount >= max_count`). The app then **splits the slice in half and re-runs it** automatically.
- The browser **streams to disk** with the File System Access API (Chrome/Edge: `showDirectoryPicker` and `createWritable`), compressing with the native `CompressionStream('gzip')`. Memory stays flat no matter how big the export gets.
- In other browsers it falls back to one download per part, with each part held in memory. Keep parts small there.
- Checkpoints after every finished file. Resume reuses the still-living job (exact), or re-runs the slice and skips the rows already written.

**Best option for Splunk Cloud users who only have Splunk Web.**

### 5. Splunk SDKs (Python `splunklib`, JS, Java)
Wrappers around the same REST endpoints as #3 and #4 (`JSONResultsReader` over `jobs.export`). They're handy for custom pipelines, but slicing, splitting and resume are still yours to build. The CLI here uses only the standard library to avoid the dependency.

### 6. Push-based exports (Splunk sends the data out)
- **Custom search command / alert action** that uploads results to S3/Blob/HTTP in chunks. It scales, but needs Python code passing Cloud vetting, outbound network access from Splunk Cloud, and secret management. Worth considering if exports are recurring and automated. The slicing/splitting design in this repo carries over directly.
- **Splunk DB Connect `dbxoutput`**: pushes search results into an external database. Good for recurring tabular extracts, if DB Connect is approved in your stack.
- **HEC/forwarding to another system**: not an export of historical results.

### 7. Getting data out without searching
- **Dynamic Data Self Storage (DDSS)**: Splunk Cloud moves data to *your* S3/GCS bucket when it ages out of an index. You get whole index buckets, which a Splunk instance has to read back. Good for archival and compliance, not for "export the results of this search".
- **Ingest Actions / Edge Processor / Ingest Processor routing to S3** (forward-looking): copies *new* data to object storage as it arrives, so later bulk analysis happens outside Splunk. The right long-term answer if large extracts are routine. Doesn't help with existing data.
- **Federated Search for Amazon S3**: searching data in S3 *from* Splunk. The reverse direction.

### 8. Shrink before you export
Often the cheapest win:
- `| fields` / `| table` to only the needed columns (and skip `_raw` if possible). This is often 5-20× smaller.
- Aggregate in Splunk (`stats`, `tstats`, accelerated data models, summary indexes) if the consumer only needs aggregates.
- gzip CSV/JSON. Machine data typically compresses 5-15×.

## File splitting design (used by both tools)

- **Roll by size and/or rows.** The size limit counts *uncompressed* bytes, which bounds the compressed file size too. A single row is never split.
- **Stable schema per file (CSV).** A file's header never changes. If new fields show up, a new file starts with the wider header. Specify a field list (or `| table`) for one fixed schema across all files.
- **Multivalue fields**: newline-joined in CSV (the way Splunk's own CSV export does it), arrays in JSON Lines.
- **Manifest**: every export writes a JSON manifest with file names, row counts and sizes (the CLI also records SHA-256 hashes), so the consumer can check completeness.
- **Naming**: `prefix_part00001.csv.gz` (browser, one ordered sequence) and `prefix_s00001_p001.csv.gz` (CLI, per slice, because slices finish out of order in parallel).

## Caveats of time slicing

Time slicing changes what **transforming** searches mean: `stats`, `dedup`, `sort`, `head`, `transaction`, etc. run separately in each slice. Both tools warn when the SPL looks transforming. Use slice size `0` for those, or aggregate per slice and re-aggregate afterwards. Event and streaming searches (`search`, `where`, `eval`, `rex`, `fields`, `table`, `lookup`) are unaffected.

Splunk treats `earliest` as inclusive and `latest` as exclusive, so adjacent slices neither overlap nor leave gaps.

## Recommendation

| Situation | Use |
|---|---|
| Splunk Cloud user, Splunk Web only | **`large_export` app** (Chrome/Edge for direct-to-disk) |
| Have REST API access / automation | **`tools/splunk_export.py`** (parallel streaming, resumable) |
| Large extracts are routine | Route data to object storage at ingest (Ingest Actions / Edge Processor), or build a push-to-S3 command on the same slicing design |
| Archive of aged-out data | DDSS |
