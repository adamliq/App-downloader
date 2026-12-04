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

See README.md and docs/RESEARCH.md in the source repository for details.
