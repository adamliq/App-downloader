# =====================================================================
#  Splunk Large Export for PowerShell                     version 1.0.0
#
#  Exports the results of a Splunk search to files, one time slice at a
#  time, for result sets too large for the Splunk Web export button.
#
#  HOW TO RUN IN POWERSHELL ISE
#    1. Paste this whole script into the script pane (or open the file).
#    2. Edit the SETTINGS block below.
#    3. Select all (Ctrl+A) and Run Selection (F8).
#  It also runs as a normal script:  .\Splunk-LargeExport.ps1
#
#  To stop it: Ctrl+Break in ISE (or the red Stop button). Run it again
#  with the same settings and it continues where it stopped.
#
#  Needs: Windows PowerShell 5.1 or later. Nothing to install.
#  Talks to the Splunk REST API (management port, normally 8089). On
#  Splunk Cloud that port must be opened for your IP address, and you
#  need an authentication token (Settings > Tokens).
# =====================================================================

# ----------------------------- SETTINGS ------------------------------
$LxSettings = @{
    # Splunk REST API address (the management port, not the web address).
    SplunkUrl     = 'https://yourstack.splunkcloud.com:8089'

    # 'token'    : an authentication token. Leave Token empty to be asked for it.
    # 'password' : you are asked for a user name and password.
    Auth          = 'token'
    Token         = ''

    # The app the search runs in (decides which lookups, macros etc. apply).
    App           = 'search'

    # The search. For plain events, end it with "| table ..." or "| fields ..."
    # so that every file has the same columns.
    Search        = 'index=main | table _time, host, source, sourcetype, _raw'

    # Time range: Splunk relative times (-10d@d, @d, now) or epoch seconds.
    Earliest      = '-1d@d'
    Latest        = '@d'

    # Each slice of this length is one search and one output file.
    SliceMinutes  = 15

    # How many slices are downloaded at the same time.
    Parallel      = 4

    # 'csv' or 'json' (one JSON object per line, as Splunk streams it).
    Format        = 'csv'
    Gzip          = $true

    # Files are written here as <Prefix>_<slice start, UTC>.csv.gz
    OutputFolder  = "$env:USERPROFILE\Documents\splunk_export"
    Prefix        = 'export'

    # Start again from the beginning although this folder holds a finished
    # or unfinished export with the same prefix (its files are replaced).
    Overwrite     = $false

    # $true: do not export. Re-read a finished export and check every file
    # against its manifest (size and SHA-256).
    VerifyOnly    = $false

    # A failed slice is tried this many times, waiting longer each time.
    MaxTries      = 8
    # Seconds without any data before a download counts as stalled.
    StallSeconds  = 300

    # Only for test servers with a self-signed certificate.
    SkipCertificateCheck = $false
}
# ------------------------- END OF SETTINGS ---------------------------


# ---------- helpers (also loaded into the download workers) ----------

function ConvertTo-LxForm {
    param($Fields)
    $pairs = New-Object System.Collections.ArrayList
    foreach ($k in $Fields.Keys) {
        [void]$pairs.Add(([uri]::EscapeDataString([string]$k)) + '=' + ([uri]::EscapeDataString([string]$Fields[$k])))
    }
    return ($pairs -join '&')
}

function New-LxRequest {
    param($Url, $Method, $AuthHeader, $TimeoutSec, $Body)
    $r = [System.Net.HttpWebRequest][System.Net.WebRequest]::Create($Url)
    $r.Method = $Method
    $r.Headers.Add('Authorization', $AuthHeader)
    $r.UserAgent = 'splunk-large-export-ps/1.0.0'
    $r.Timeout = $TimeoutSec * 1000
    $r.ReadWriteTimeout = $TimeoutSec * 1000
    $r.KeepAlive = $true
    $r.AllowAutoRedirect = $false
    $r.AutomaticDecompression = [System.Net.DecompressionMethods]'GZip, Deflate'
    $r.ServicePoint.Expect100Continue = $false
    if ($Body) {
        $bytes = [System.Text.Encoding]::UTF8.GetBytes($Body)
        $r.ContentType = 'application/x-www-form-urlencoded'
        $r.ContentLength = $bytes.Length
        $rs = $r.GetRequestStream()
        $rs.Write($bytes, 0, $bytes.Length)
        $rs.Close()
    }
    return $r
}

# Turns whatever was thrown into: Status (0 = no HTTP answer), Retryable, Message.
function Get-LxWebError {
    param($ErrorRecord)
    $e = $ErrorRecord.Exception
    while ($e -and -not ($e -is [System.Net.WebException])) { $e = $e.InnerException }
    if (-not $e) {
        return @{ Status = 0; Retryable = $true; Message = [string]$ErrorRecord.Exception.Message }
    }
    $status = 0
    $text = ''
    if ($e.Response) {
        try { $status = [int]$e.Response.StatusCode } catch { $status = 0 }
        try {
            $sr = New-Object System.IO.StreamReader($e.Response.GetResponseStream())
            $text = $sr.ReadToEnd()
            $sr.Close()
        } catch { $text = '' }
        try { $e.Response.Close() } catch { }
    }
    $msg = ''
    if ($text) {
        try {
            $parsed = $text | ConvertFrom-Json
            if ($parsed.messages) { $msg = (@($parsed.messages) | ForEach-Object { $_.text }) -join '; ' }
        } catch { $msg = '' }
        if (-not $msg) {
            $msg = ($text -replace '<[^>]+>', ' ' -replace '\s+', ' ').Trim()
            if ($msg.Length -gt 300) { $msg = $msg.Substring(0, 300) }
        }
    }
    if ($status -eq 0) { $full = 'Network error: ' + $e.Message }
    else { $full = 'HTTP ' + $status + ' ' + $msg }
    $retry = ($status -eq 0) -or ($status -eq 429) -or ($status -ge 500)
    return @{ Status = $status; Retryable = $retry; Message = $full }
}

# Copies a stream. Returns (records, bytes); records is -1 when the fast
# counter is not available.
function Copy-LxStream {
    param($From, $To, [bool]$Csv)
    if ('LargeExport.StreamCopy' -as [type]) {
        return [LargeExport.StreamCopy]::Copy($From, $To, $Csv)
    }
    $buf = New-Object byte[] 1048576
    [long]$total = 0
    while (($n = $From.Read($buf, 0, $buf.Length)) -gt 0) {
        $To.Write($buf, 0, $n)
        $total += $n
    }
    return @([long]-1, $total)
}

# Downloads one slice into one file. Returns a hashtable; never throws.
function Invoke-LxSlice {
    param($Job)
    $result = @{ Ok = $false; Earliest = $Job.Earliest; Latest = $Job.Latest; File = $null; Rows = 0
                 Bytes = 0; Uncompressed = 0; Sha256 = $null; Tries = 0; Error = $null }
    $part = $Job.Path + '.part'
    $paths = @('search/v2/jobs/export', 'search/jobs/export')
    $pathAt = 0
    $try = 0
    while ($true) {
        $try++
        $result.Tries = $try
        $resp = $null; $inStream = $null; $fs = $null; $cs = $null; $outStream = $null; $sha = $null
        $failure = $null
        try {
            $body = ConvertTo-LxForm @{ search = $Job.Search; output_mode = $Job.Format
                                        earliest_time = $Job.Earliest; latest_time = $Job.Latest }
            $req = New-LxRequest ($Job.Base + $paths[$pathAt]) 'POST' $Job.AuthHeader $Job.StallSeconds $body
            $resp = $req.GetResponse()
            $inStream = $resp.GetResponseStream()
            $fs = New-Object System.IO.FileStream($part, [System.IO.FileMode]::Create, [System.IO.FileAccess]::Write, [System.IO.FileShare]::None, 1048576)
            $sha = [System.Security.Cryptography.SHA256]::Create()
            $cs = New-Object System.Security.Cryptography.CryptoStream($fs, $sha, [System.Security.Cryptography.CryptoStreamMode]::Write)
            $outStream = $cs
            if ($Job.Gzip) {
                $outStream = New-Object System.IO.Compression.GZipStream($cs, [System.IO.Compression.CompressionLevel]::Optimal)
            }
            $counts = Copy-LxStream $inStream $outStream ($Job.Format -eq 'csv')
            $outStream.Dispose()
            $cs.Dispose()
            $fs.Dispose()
            $hash = ([System.BitConverter]::ToString($sha.Hash)).Replace('-', '').ToLower()
            [long]$records = $counts[0]
            [long]$uncompressed = $counts[1]
            if ($uncompressed -eq 0) {
                # No results in this slice: no file.
                [System.IO.File]::Delete($part)
                $result.Ok = $true
                return $result
            }
            if ([System.IO.File]::Exists($Job.Path)) { [System.IO.File]::Delete($Job.Path) }
            [System.IO.File]::Move($part, $Job.Path)
            if ($records -lt 0) { $result.Rows = -1 }
            elseif ($Job.Format -eq 'csv') { $result.Rows = [Math]::Max([long]0, $records - 1) }   # minus the header line
            else { $result.Rows = $records }
            $result.Ok = $true
            $result.File = [System.IO.Path]::GetFileName($Job.Path)
            $result.Bytes = (New-Object System.IO.FileInfo($Job.Path)).Length
            $result.Uncompressed = $uncompressed
            $result.Sha256 = $hash
            return $result
        } catch {
            $failure = Get-LxWebError $_
        } finally {
            foreach ($d in @($outStream, $cs, $fs, $inStream, $resp, $sha)) {
                if ($d) { try { $d.Dispose() } catch { } }
            }
        }
        try { if ([System.IO.File]::Exists($part)) { [System.IO.File]::Delete($part) } } catch { }
        if ($failure.Status -eq 404 -and $pathAt -eq 0) {
            # Older Splunk versions only have the first version of the endpoint.
            $pathAt = 1
            $try--
            continue
        }
        if (-not $failure.Retryable -or $try -ge $Job.MaxTries) {
            $result.Error = $failure.Message
            return $result
        }
        Start-Sleep -Seconds ([int][Math]::Min(60, [Math]::Pow(2, $try)))
    }
}


# ------------------------------ main ---------------------------------

function Start-LxExport {
    param($S)
    $ErrorActionPreference = 'Stop'
    $version = '1.0.0'
    $utf8 = New-Object System.Text.UTF8Encoding($false)
    $epoch0 = New-Object System.DateTime(1970, 1, 1, 0, 0, 0, [System.DateTimeKind]::Utc)
    function Say { param($Text) Write-Host ('[' + (Get-Date).ToString('HH:mm:ss') + '] ' + $Text) }
    function ToIso { param($Epoch) return $epoch0.AddSeconds([double]$Epoch).ToString('yyyy-MM-ddTHH:mm:ssZ') }

    # ---- check the settings ----
    $format = ([string]$S.Format).ToLower()
    if ($format -ne 'csv' -and $format -ne 'json') { throw "Format must be 'csv' or 'json'." }
    $prefix = [string]$S.Prefix
    if ($prefix -notmatch '^[A-Za-z0-9._-]+$') { throw 'Prefix may only contain letters, digits, dot, dash and underscore.' }
    $folder = [string]$S.OutputFolder
    if (-not $folder) { throw 'OutputFolder is empty.' }
    $ext = '.' + $format
    if ($S.Gzip) { $ext = $ext + '.gz' }
    $manifestPath = Join-Path $folder ($prefix + '_manifest.json')
    $statePath = Join-Path $folder ($prefix + '_state.json')
    $shaPath = Join-Path $folder ($prefix + '_sha256.txt')

    # ---- verify only ----
    if ($S.VerifyOnly) {
        if (-not (Test-Path -LiteralPath $manifestPath)) { throw "No finished export found: $manifestPath does not exist." }
        $m = [System.IO.File]::ReadAllText($manifestPath) | ConvertFrom-Json
        $bad = 0
        $n = 0
        foreach ($p in @($m.parts)) {
            $n++
            Write-Progress -Activity 'Verifying' -Status $p.file -PercentComplete (100 * $n / @($m.parts).Count)
            $f = Join-Path $folder $p.file
            if (-not (Test-Path -LiteralPath $f)) { Say ('MISSING  ' + $p.file); $bad++; continue }
            if ((Get-Item -LiteralPath $f).Length -ne [long]$p.bytes) { Say ('SIZE     ' + $p.file); $bad++; continue }
            if ((Get-FileHash -LiteralPath $f -Algorithm SHA256).Hash.ToLower() -ne $p.sha256) { Say ('CHANGED  ' + $p.file); $bad++ }
        }
        Write-Progress -Activity 'Verifying' -Completed
        $known = @{}
        foreach ($p in @($m.parts)) { $known[$p.file] = $true }
        foreach ($f in Get-ChildItem -LiteralPath $folder -Filter ($prefix + '_*' + $ext)) {
            if (-not $known.ContainsKey($f.Name)) { Say ('EXTRA    ' + $f.Name); $bad++ }
        }
        if ($bad) { Say ("Verify FAILED: $bad problem(s) in " + @($m.parts).Count + ' file(s).') }
        else { Say ('Verified: ' + @($m.parts).Count + ' file(s), ' + ('{0:N0}' -f [long]$m.rows) + ' rows. Everything matches the manifest.') }
        return
    }

    $base = ([string]$S.SplunkUrl).TrimEnd('/')
    if ($base -notmatch '^https?://') { throw 'SplunkUrl must start with https://' }
    if ($S.App) { $base = $base + '/servicesNS/-/' + [uri]::EscapeDataString([string]$S.App) + '/' }
    else { $base = $base + '/services/' }
    $search = ([string]$S.Search).Trim()
    if (-not $search) { throw 'Search is empty.' }
    if ($search -notmatch '^(\||search\s)') { $search = 'search ' + $search }
    $sliceSec = [long]([double]$S.SliceMinutes * 60)
    if ($sliceSec -lt 1) { throw 'SliceMinutes must be greater than 0.' }
    $parallel = [Math]::Max(1, [int]$S.Parallel)
    $maxTries = [Math]::Max(1, [int]$S.MaxTries)
    $stall = [Math]::Max(30, [int]$S.StallSeconds)

    # ---- network setup ----
    [System.Net.ServicePointManager]::SecurityProtocol = [System.Net.ServicePointManager]::SecurityProtocol -bor [System.Net.SecurityProtocolType]::Tls12
    if ([System.Net.ServicePointManager]::DefaultConnectionLimit -lt ($parallel + 4)) {
        [System.Net.ServicePointManager]::DefaultConnectionLimit = $parallel + 4
    }
    if (-not ('LargeExport.StreamCopy' -as [type])) {
        try {
            Add-Type -TypeDefinition @"
using System;
using System.IO;
using System.Net;
namespace LargeExport {
    public static class StreamCopy {
        // Copies input to output. Returns { records, bytes }. For CSV, line
        // breaks inside quoted values are not counted as records.
        public static long[] Copy(Stream input, Stream output, bool csv) {
            byte[] buf = new byte[1 << 20];
            long records = 0, total = 0;
            bool inQuotes = false;
            byte last = 10;
            int n;
            while ((n = input.Read(buf, 0, buf.Length)) > 0) {
                for (int i = 0; i < n; i++) {
                    byte b = buf[i];
                    if (b == 34) { if (csv) inQuotes = !inQuotes; }
                    else if (b == 10 && !inQuotes) records++;
                }
                last = buf[n - 1];
                total += n;
                output.Write(buf, 0, n);
            }
            if (total > 0 && last != 10) records++;
            return new long[] { records, total };
        }
    }
    public static class Trust {
        public static void IgnoreCertificateErrors() {
            ServicePointManager.ServerCertificateValidationCallback = delegate { return true; };
        }
    }
}
"@
        } catch {
            Say 'Note: the fast row counter could not be loaded, so rows are not counted (files, sizes and checksums are still recorded).'
        }
    }
    if ($S.SkipCertificateCheck) {
        if (-not ('LargeExport.Trust' -as [type])) { throw 'SkipCertificateCheck is not available on this computer.' }
        [LargeExport.Trust]::IgnoreCertificateErrors()
        Say 'Warning: the server certificate is not checked.'
    }

    # ---- sign-in ----
    if ($S.Auth -eq 'password') {
        $cred = Get-Credential -Message 'Splunk user name and password'
        if (-not $cred) { throw 'No user name and password given.' }
        $pair = $cred.UserName + ':' + $cred.GetNetworkCredential().Password
        $authHeader = 'Basic ' + [System.Convert]::ToBase64String([System.Text.Encoding]::UTF8.GetBytes($pair))
    } else {
        $token = [string]$S.Token
        if (-not $token) {
            $secure = Read-Host -Prompt 'Splunk authentication token' -AsSecureString
            $ptr = [System.Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure)
            try { $token = [System.Runtime.InteropServices.Marshal]::PtrToStringBSTR($ptr) }
            finally { [System.Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ptr) }
        }
        $token = $token.Trim()
        if (-not $token) { throw 'No token given.' }
        $authHeader = 'Bearer ' + $token
    }

    if (-not (Test-Path -LiteralPath $folder)) { [void](New-Item -ItemType Directory -Path $folder -Force) }

    # ---- an earlier run in this folder? ----
    $fingerprint = @{ search = $search; format = $format; gzip = [bool]$S.Gzip; sliceSec = $sliceSec; app = [string]$S.App }
    $done = @{}
    $state = $null
    if ($S.Overwrite) {
        foreach ($p in @($statePath, $manifestPath, $shaPath)) { if (Test-Path -LiteralPath $p) { Remove-Item -LiteralPath $p -Force } }
    }
    if (Test-Path -LiteralPath $statePath) {
        $old = [System.IO.File]::ReadAllText($statePath) | ConvertFrom-Json
        $same = $true
        foreach ($k in $fingerprint.Keys) { if ([string]$old.settings.$k -ne [string]$fingerprint[$k]) { $same = $false } }
        if (-not $same) {
            throw "This folder holds an unfinished export '$prefix' made with different settings (search, format, gzip, slice or app). Use another Prefix or OutputFolder, or set Overwrite = `$true."
        }
        $state = $old
        foreach ($sl in @($old.slices)) {
            if ($sl.file -and -not (Test-Path -LiteralPath (Join-Path $folder $sl.file))) { continue }   # file gone: redo
            $done[([string]$sl.earliest + '-' + [string]$sl.latest)] = @{
                Earliest = [long]$sl.earliest; Latest = [long]$sl.latest; File = $sl.file; Rows = [long]$sl.rows
                Bytes = [long]$sl.bytes; Uncompressed = [long]$sl.uncompressed; Sha256 = $sl.sha256 }
        }
    } elseif (Test-Path -LiteralPath $manifestPath) {
        throw "This folder already holds a finished export '$prefix'. Use another Prefix or OutputFolder, or set Overwrite = `$true."
    }

    # ---- time range ----
    if ($state) {
        [long]$min = $state.min
        [long]$max = $state.max
        Say ('Continuing the unfinished export: ' + $done.Count + ' slice(s) already saved.')
    } else {
        Say 'Asking Splunk for the time range ...'
        $form = @{ search = '| makeresults | addinfo | table info_min_time info_max_time'; exec_mode = 'oneshot'; output_mode = 'json' }
        if ($S.Earliest) { $form['earliest_time'] = [string]$S.Earliest }
        if ($S.Latest) { $form['latest_time'] = [string]$S.Latest }
        $resp = $null
        try {
            $req = New-LxRequest ($base + 'search/jobs') 'POST' $authHeader 120 (ConvertTo-LxForm $form)
            $resp = $req.GetResponse()
            $sr = New-Object System.IO.StreamReader($resp.GetResponseStream())
            $text = $sr.ReadToEnd()
            $sr.Close()
        } catch {
            $we = Get-LxWebError $_
            $hint = ''
            if ($we.Status -eq 401 -or $we.Status -eq 403) { $hint = ' Check the token or password.' }
            if ($we.Status -eq 0) { $hint = ' Check SplunkUrl, and that the REST API port is open for your IP address.' }
            throw ('Could not reach Splunk: ' + $we.Message + $hint)
        } finally {
            if ($resp) { try { $resp.Close() } catch { } }
        }
        $r = @(($text | ConvertFrom-Json).results)[0]
        if (-not $r) { throw 'Splunk did not return the time range.' }
        $lo = [double]$r.info_min_time
        if ([string]$r.info_max_time -match 'Infinity') { $hi = ((Get-Date).ToUniversalTime() - $epoch0).TotalSeconds }
        else { $hi = [double]$r.info_max_time }
        [long]$min = [Math]::Floor($lo)
        [long]$max = [Math]::Ceiling($hi)
        if ($min -le 0) { throw 'Earliest must be set: an export over all time cannot be sliced.' }
        if ($max -le $min) { throw 'Latest is not after Earliest.' }
    }

    # ---- slices still to do ----
    $pending = New-Object System.Collections.Queue
    $totalSlices = 0
    for ([long]$t = $min; $t -lt $max; $t += $sliceSec) {
        [long]$e = [Math]::Min($t + $sliceSec, $max)
        $totalSlices++
        if ($done.ContainsKey(([string]$t + '-' + [string]$e))) { continue }
        $name = $prefix + '_' + $epoch0.AddSeconds($t).ToString('yyyyMMdd_HHmmss') + 'Z' + $ext
        $pending.Enqueue(@{ Earliest = $t; Latest = $e; Path = (Join-Path $folder $name); Search = $search; Format = $format
                            Gzip = [bool]$S.Gzip; Base = $base; AuthHeader = $authHeader; StallSeconds = $stall; MaxTries = $maxTries })
    }
    Say ('Range ' + (ToIso $min) + ' to ' + (ToIso $max) + ': ' + $totalSlices + ' slice(s) of ' + $S.SliceMinutes + ' min, ' + $pending.Count + ' to do, ' + $parallel + ' at a time.')
    Say ('Writing to ' + $folder)
    Get-ChildItem -LiteralPath $folder -Filter ($prefix + '_*.part') | Remove-Item -Force

    function Save-State {
        $list = New-Object System.Collections.ArrayList
        foreach ($d in $done.Values) {
            [void]$list.Add(@{ earliest = $d.Earliest; latest = $d.Latest; file = $d.File; rows = $d.Rows
                               bytes = $d.Bytes; uncompressed = $d.Uncompressed; sha256 = $d.Sha256 })
        }
        $obj = @{ version = $version; settings = $fingerprint; min = $min; max = $max; slices = $list }
        $tmp = $statePath + '.tmp'
        [System.IO.File]::WriteAllText($tmp, ($obj | ConvertTo-Json -Depth 6 -Compress), $utf8)
        if ([System.IO.File]::Exists($statePath)) { [System.IO.File]::Delete($statePath) }
        [System.IO.File]::Move($tmp, $statePath)
    }

    # ---- download workers ----
    $iss = [System.Management.Automation.Runspaces.InitialSessionState]::CreateDefault()
    foreach ($fn in @('ConvertTo-LxForm', 'New-LxRequest', 'Get-LxWebError', 'Copy-LxStream', 'Invoke-LxSlice')) {
        $def = (Get-Item ('function:' + $fn)).Definition
        $iss.Commands.Add((New-Object System.Management.Automation.Runspaces.SessionStateFunctionEntry($fn, $def)))
    }
    $pool = [System.Management.Automation.Runspaces.RunspaceFactory]::CreateRunspacePool(1, $parallel, $iss, $Host)
    $pool.Open()
    $active = New-Object System.Collections.ArrayList
    $failed = $null
    $started = Get-Date
    $lastSave = Get-Date
    $lastSay = Get-Date
    [long]$rowsRun = 0
    [long]$bytesRun = 0
    $rowsKnown = $true
    try {
        while ($pending.Count -gt 0 -or $active.Count -gt 0) {
            while (-not $failed -and $pending.Count -gt 0 -and $active.Count -lt $parallel) {
                $job = $pending.Dequeue()
                $ps = [System.Management.Automation.PowerShell]::Create()
                $ps.RunspacePool = $pool
                [void]$ps.AddScript('param($Job) Invoke-LxSlice $Job').AddArgument($job)
                [void]$active.Add(@{ Ps = $ps; Handle = $ps.BeginInvoke(); Job = $job })
            }
            foreach ($a in @($active)) {
                if (-not $a.Handle.IsCompleted) { continue }
                $r = $null
                try { $r = @($a.Ps.EndInvoke($a.Handle)) | Select-Object -Last 1 }
                catch { $r = @{ Ok = $false; Error = [string]$_.Exception.Message; Tries = 0 } }
                $a.Ps.Dispose()
                $active.Remove($a)
                $label = (ToIso $a.Job.Earliest)
                if (-not $r -or -not $r.Ok) {
                    $why = 'no result'
                    if ($r -and $r.Error) { $why = $r.Error }
                    if (-not $failed) { $failed = 'Slice ' + $label + ' failed after ' + $r.Tries + ' attempt(s): ' + $why }
                    continue
                }
                if ($r.Tries -gt 1) { Say ('Slice ' + $label + ' needed ' + $r.Tries + ' attempts.') }
                $done[([string]$a.Job.Earliest + '-' + [string]$a.Job.Latest)] = $r
                if ($r.Rows -lt 0) { $rowsKnown = $false } else { $rowsRun += $r.Rows }
                $bytesRun += $r.Uncompressed
            }
            $now = Get-Date
            if (($now - $lastSave).TotalSeconds -ge 15) { Save-State; $lastSave = $now }
            if (($now - $lastSay).TotalSeconds -ge 30) {
                $lastSay = $now
                $secs = [Math]::Max(1, ($now - $started).TotalSeconds)
                $line = 'Slices ' + $done.Count + ' / ' + $totalSlices + ' done'
                if ($rowsKnown) { $line += ' | ' + ('{0:N0}' -f $rowsRun) + ' rows this run | ' + ('{0:N0}' -f ($rowsRun / $secs)) + ' rows/s' }
                $line += ' | ' + ('{0:N1}' -f ($bytesRun / 1048576 / $secs)) + ' MB/s'
                Say $line
                Write-Progress -Activity 'Splunk export' -Status $line -PercentComplete ([Math]::Min(100, 100 * $done.Count / $totalSlices))
            }
            Start-Sleep -Milliseconds 200
        }
    } finally {
        foreach ($a in @($active)) { try { [void]$a.Ps.BeginStop($null, $null) } catch { } }
        try { $pool.Close() } catch { }
        Write-Progress -Activity 'Splunk export' -Completed
        if ($done.Count -gt 0 -and $done.Count -lt $totalSlices) { try { Save-State } catch { } }
    }
    if ($failed) {
        Save-State
        throw ($failed + "`nThe finished slices are kept. Run the script again with the same settings to continue.")
    }

    # ---- manifest ----
    $parts = New-Object System.Collections.ArrayList
    [long]$rows = 0; [long]$bytes = 0; [long]$unc = 0
    $counted = $true
    $shaLines = New-Object System.Text.StringBuilder
    foreach ($d in ($done.Values | Sort-Object { [long]$_.Earliest })) {
        if (-not $d.File) { continue }
        $rowValue = $d.Rows
        if ($d.Rows -lt 0) { $counted = $false; $rowValue = $null } else { $rows += $d.Rows }
        $bytes += $d.Bytes
        $unc += $d.Uncompressed
        [void]$parts.Add([ordered]@{ file = $d.File; rows = $rowValue; bytes = $d.Bytes; bytesUncompressed = $d.Uncompressed
                                     sha256 = $d.Sha256; earliest = (ToIso $d.Earliest); latest = (ToIso $d.Latest) })
        [void]$shaLines.Append($d.Sha256 + '  ' + $d.File + "`n")
    }
    $rowsOut = $rows
    if (-not $counted) { $rowsOut = $null }
    $manifest = [ordered]@{
        tool = 'Splunk-LargeExport.ps1'; version = $version; finished = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
        search = $search; app = [string]$S.App; earliest = (ToIso $min); latest = (ToIso $max)
        earliestEpoch = $min; latestEpoch = $max; sliceMinutes = $S.SliceMinutes; slices = $totalSlices
        format = $format; gzip = [bool]$S.Gzip; rows = $rowsOut; bytes = $bytes; bytesUncompressed = $unc
        files = $parts.Count; parts = $parts
    }
    [System.IO.File]::WriteAllText($manifestPath, ($manifest | ConvertTo-Json -Depth 6), $utf8)
    [System.IO.File]::WriteAllText($shaPath, $shaLines.ToString(), $utf8)
    if (Test-Path -LiteralPath $statePath) { Remove-Item -LiteralPath $statePath -Force }
    $took = [int]((Get-Date) - $started).TotalSeconds
    $rowText = 'rows not counted'
    if ($counted) { $rowText = ('{0:N0}' -f $rows) + ' rows' }
    Say ('Done: ' + $rowText + ', ' + $parts.Count + ' file(s), ' + ('{0:N1}' -f ($bytes / 1048576)) + ' MB on disk (' + ('{0:N1}' -f ($unc / 1048576)) + ' MB uncompressed), ' + $took + ' s.')
    Say ('Manifest: ' + $manifestPath)
}

try {
    Start-LxExport $LxSettings
} catch {
    Write-Host ('ERROR: ' + $_.Exception.Message) -ForegroundColor Red
}
