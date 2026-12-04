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

See README.md and docs/RESEARCH.md in the source repository for details.
