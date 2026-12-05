# Walkthrough: one export, step by step

Screenshots of each step a user goes through. They were taken in headless Chromium against the test mock (`node tests/screenshots.mjs`), so the page has no Splunk header or theme and the buttons are unstyled; the app area itself is the real thing. The example exports 6 hours (864,000 events) in 15-minute slices, split at 50 MB.

| # | Step | Screenshot |
|---|---|---|
| 1 | Open **Large Export** from the app menu. | [01_open_the_app.png](screenshots/01_open_the_app.png) |
| 2 | Enter the search, time range (type a relative time or use the date and time pickers), slice size, split size and a file name prefix. | [02_fill_in_the_form.png](screenshots/02_fill_in_the_form.png) |
| 3 | Optional: **Estimate** shows the expected rows, size, files and search jobs. | [03_estimate.png](screenshots/03_estimate.png) |
| 4 | **Choose folder & start**. The bar, the status line and the log show progress. | [04_export_running.png](screenshots/04_export_running.png) |
| 5 | **Pause** at any time. A Resume banner appears. | [05_paused_with_resume_banner.png](screenshots/05_paused_with_resume_banner.png) |
| 6 | The banner is still there after closing or reloading the page. | [06_after_reload_resume_offered.png](screenshots/06_after_reload_resume_offered.png) |
| 7 | **Resume into folder** continues in the same folder and finishes. | [07_export_finished.png](screenshots/07_export_finished.png) |
| 8 | **Verify a folder** checks every file against the manifest. | [08_verify_passed.png](screenshots/08_verify_passed.png) |
| 9 | If a file was changed or damaged afterwards, Verify says which one. | [09_verify_finds_a_damaged_file.png](screenshots/09_verify_finds_a_damaged_file.png) |
| 10 | Optional settings: raw events, oldest first, automatic slice sizing, count check. | [10_optional_settings.png](screenshots/10_optional_settings.png) |
| 11 | Exporting the results of an existing job instead (also reachable by link: `?sid=...`). | [11_export_an_existing_job.png](screenshots/11_export_an_existing_job.png) |

What ends up in the folder: [folder_contents.txt](screenshots/folder_contents.txt). The part files, the manifest, the checksum file, the verify script, and one log file per run (two here, because the export was paused and resumed).

Not shown, because they need a real Splunk or a real desktop: the Splunk page frame, the browser's folder picker and permission prompts, the desktop notification, and the **Large Export audit** dashboard.

## Time range

| | Screenshot |
|---|---|
| Times picked with the date and time pickers, in the computer's time zone, with the UTC equivalents. | [12_time_picked_in_computer_zone.png](screenshots/12_time_picked_in_computer_zone.png) |
| Relative times typed in the boxes. Splunk works these out when the export starts. | [13_time_relative.png](screenshots/13_time_relative.png) |
| Times picked in another time zone. | [14_time_picked_in_another_zone.png](screenshots/14_time_picked_in_another_zone.png) |

## Form features added in 1.9.0

| | Screenshot |
|---|---|
| Saved settings, a loaded saved search, quick ranges, the range summary, picked fields, TSV output and two queued exports. | [15_form_features.png](screenshots/15_form_features.png) |

## Features added in 1.10.0

| | Screenshot |
|---|---|
| Upload to Azure Blob storage, a start time, the request cap, and slices with warnings offered for re-export. | [16_upload_and_schedule.png](screenshots/16_upload_and_schedule.png) |

## Checking an export later, without the app

Each export folder contains `<prefix>_verify.ps1`. In a PowerShell window in that folder:

```powershell
powershell -ExecutionPolicy Bypass -File .\web_access_verify.ps1
```

It reports every missing file, wrong size or wrong SHA-256 checksum, then `RESULT: OK` or `RESULT: FAILED`.

On Linux, macOS or in Git Bash: `sh web_access_verify.sh` does the same check.
