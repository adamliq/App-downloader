# Large Export (Splunk app)

Exports very large search results as split, optionally gzip-compressed files.
It runs in the browser through Splunk Web, so it works on Splunk Cloud without
REST API (port 8089) access. The app contains no server-side code.

Open the "Large Export" dashboard, enter a search and a time range, choose a
slice size and the output options, and start. In Chrome/Edge the files are
written straight into a local folder you choose; in other browsers each part
file is downloaded.

Searches run as the logged-in user with that user's permissions and quotas.
Each time slice is a separate search job, deleted once it has been downloaded.

Microsoft Edge and Chrome are the supported browsers for large exports:

- The export runs in a background worker and holds a lock while it runs, so
  the tab can be in the background. If Edge still puts the tab to sleep, add
  the Splunk site under Settings > System and performance > "Never put these
  sites to sleep".
- Choose or create a normal folder. Edge refuses Downloads, Documents and
  Desktop themselves, and system folders. On a managed computer, folder access
  can be disabled by policy; "Start (download parts)" still works.
- Resume continues in the same folder without choosing it again.
- Only one tab per Splunk site can run an export at a time.

Earliest and Latest accept relative times (-7d@d, now) or a date and time
chosen with the pickers. The time zone of the pickers can be chosen (default:
the computer's), and the form shows Earliest and Latest in UTC.

Other features: Estimate (rows, size, files) before starting; automatic slice
sizing from an event count; newest-first or oldest-first row order; CSV, TSV,
JSON Lines or raw events; _time as ISO text or epoch; Excel-friendly CSV; SHA-256 checksums in the manifest and "Verify a folder";
a log file saved with the export; the form can be prefilled from a link
(?search=...&earliest=...&latest=... or ?sid=...).

Every export also contains <prefix>_verify.ps1, a PowerShell script that checks
that all files are present and match their SHA-256 checksums. Run it with:
powershell -ExecutionPolicy Bypass -File .\<prefix>_verify.ps1

The folder also gets <prefix>_sha256.txt for "sha256sum -c", and, while an
export is unfinished, <prefix>_resume.json. "Resume from a folder" continues
an export from that file, also on another computer.

Also on the form: quick time ranges, the range length and slice count, the
Splunk profile time zone, "Since the last export", loading a saved search,
picking fields from a sample, saved settings, and a queue of exports that run
one after another into one folder. Before an export starts the app reads your
role's search limits and lowers "Parallel jobs" if needed.

New in 1.10.0: upload to Azure Blob storage with a container SAS URL (the
storage account needs a CORS rule for the Splunk site); start at a set time;
a cap on requests per second; <prefix>_verify.sh (Linux, macOS, Git Bash) and
<prefix>_summary.txt; re-export of slices that had warnings; a queue that goes
on after a failure; settings export and import; "Resume from a file" in
browsers without folder access.

Admins: restrict who can export with the app's or view's read permission.
The "Large Export audit" dashboard (admins only) lists exports found in the
audit log; the app tags its searches with a ```large_export:<id>``` comment.

See README.md and docs/RESEARCH.md in the source repository for details.
