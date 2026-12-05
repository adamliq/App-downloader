# How Large Export works

```mermaid
flowchart TB
  subgraph PC["Your computer: Edge or Chrome"]
    direction TB
    form["Large Export dashboard<br/>search, time range, slice size,<br/>format, split size"]
    subgraph worker["Background worker (the export engine)"]
      direction TB
      plan["1. Resolve the time range<br/>and cut it into time slices"]
      dispatch["2. Start one search job per slice<br/>(a few in parallel)"]
      page["3. Download each job's results<br/>in pages, in order"]
      write["4. Format rows (CSV / JSON Lines / raw),<br/>gzip, SHA-256, split by size"]
      done["5. Delete the job,<br/>move to the next slice"]
      plan --> dispatch --> page --> write --> done
      done -- "more slices" --> dispatch
    end
    cp[("Resume checkpoint<br/>browser storage")]
    form -- "Start / Resume" --> plan
    write -. "after every file" .-> cp
    cp -. "Pause, crash or reload:<br/>Resume continues here" .-> dispatch
  end

  subgraph SC["Splunk Cloud"]
    direction TB
    web["Splunk Web<br/>(your signed-in session)"]
    rest["Search REST API<br/>search/jobs"]
    idx[("Indexes")]
    web --> rest --> idx
  end

  subgraph OUT["Folder you chose"]
    direction TB
    parts["prefix_part00001.csv.gz<br/>prefix_part00002.csv.gz ..."]
    man["prefix_manifest.json<br/>rows, sizes, SHA-256 of every file"]
    ps["prefix_verify.ps1<br/>checks files and hashes"]
    logf["prefix_log_date_time.txt"]
  end

  dispatch -- "create job (as you,<br/>with your permissions)" --> web
  page -- "get results page" --> web
  web -- "rows as JSON" --> page
  write -- "written straight to disk" --> parts
  done -- "when all slices are done" --> man
  man --> ps
  man --> logf

  retry["If Splunk or the network misbehaves:<br/>wait and retry, re-run failed or lost jobs,<br/>split a slice that hits the result limit"]
  page -.- retry
  dispatch -.- retry
```

1. **Form.** You enter a search and a time range in the dashboard and choose a folder.
2. **Slices.** The engine, running in a background worker in the browser, cuts the time range into slices (for example 15 minutes each).
3. **Search jobs.** Each slice is its own search job, started through Splunk Web with your signed-in session, so your permissions and quotas apply. A few run in parallel.
4. **Pages.** The results of each finished job are downloaded in pages, in order.
5. **Files.** Rows are formatted, compressed, checksummed and written straight into the folder, starting a new file at the split size. Nothing large is held in memory.
6. **Checkpoint.** After every file the position is saved in the browser, so Pause, a crash or a reload can Resume from the last finished file.
7. **Finish.** When every slice is done, the manifest, the PowerShell verify script and the log are written.

If Splunk or the network misbehaves, the engine waits and retries, re-runs failed or lost jobs, and splits a slice that hits the result limit. See [FIXES.md](../FIXES.md).

The app has no server-side code: everything runs in the browser against Splunk's standard search REST API through Splunk Web.
