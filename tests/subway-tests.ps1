# John Chester | CISC 5950 Big Data Computing | Phase 2 (subway) | 12/4/2026
#
# subway-tests.ps1: tests of the subway streaming job (SubwayDisruptions) on a frozen copy
# of the subway recording, comparing every output row (passages, gaps, incidents):
#
#   1. Batch size:    replay with 1 file per batch vs 60 per batch (in every query) -> identical?
#                     This tests the timer design: with 1 file per batch, flags come from
#                     event-time timers firing between batches, as live; with 60, the next
#                     train often arrives in the same batch as the overdue one, before the
#                     timer can fire, and the flag comes from the late-train path instead.
#   2. Replay = live: replay vs the live run (out\subway-live), for rows up to 20 minutes
#                     before the last frozen snapshot (later rows depend on snapshots the
#                     replay doesn't have, or on timers its final watermark hasn't reached)
#   3. Crash:         kill a replay after N batches of one query, restart from the checkpoint
#                     -> identical? Replay runs the queries one after another, so -CrashQuery
#                     picks which one is killed: gaps (default) recovers the gap tracker's
#                     state (pending passages, timers); passages recovers query 1's.
#
# Any FAILED replay, DIFFERENT comparison, missing RESULT or empty comparison is a failure:
# the script then says so at the end and exits with code 1.
#
# Usage (from final-project\, with the live job running in out\subway-live):
#   powershell -ExecutionPolicy Bypass -File tests\subway-tests.ps1 [-CrashAfterBatches 10] [-Jar <jar>]
#       [-CrashQuery gaps|passages] [-MaxSnapshots N] [-Tests 1,2,3]
#       [-Python <python with pyarrow, to count flags>]
#   -Tests 3 alone reuses the frozen input and the 1-file-per-batch replay of an earlier run.
# Results: out\subway-tests\results.txt, copied to results\subway\subway-tests.txt

param([int]$CrashAfterBatches = 10, [string]$Python = 'python', [int]$MaxSnapshots = 0,
      [ValidateSet('gaps', 'passages')][string]$CrashQuery = 'gaps', [int[]]$Tests = @(1, 2, 3),
      [string]$Jar = 'target\out\jvm\scala-2.13.18\stationalerts\stationalerts_2.13-0.1-SNAPSHOT.jar')

$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$env:PATH = "$env:HADOOP_HOME\bin;$env:PATH"
$submit = Join-Path $env:SPARK_HOME 'bin\spark-submit.cmd'
$sched = 'data\subway\schedule'
$T = 'out\subway-tests'
$results = "$T\results.txt"
$tables = 'passages', 'gaps', 'incidents'

$script:failures = @()

function Write-Result([string]$line) {
    Write-Host $line
    Add-Content -Path $results -Value $line
}

function Invoke-Spark([string]$log, [string]$sparkArgs) {
    cmd /c "$submit --master local[*] $sparkArgs > $log 2>&1"
    return $LASTEXITCODE
}

function Invoke-Replay([string]$in, [string]$out, [string]$extra) {
    $code = Invoke-Spark "$out.log" "--class SubwayDisruptions $Jar replay $in $sched $out $extra"
    if ($code -ne 0) {
        Write-Result "  replay $out FAILED (exit $code), see $out.log"
        $script:failures += "replay $out"
    }
}

function Compare-Runs([string]$name, [string]$a, [string]$b, [string]$until) {
    foreach ($table in $tables) {
        # (Not $t: PowerShell names are case-insensitive, so $t would overwrite $T)
        $log = "$T\compare-$name-$table.log"
        $null = Invoke-Spark $log "--class CompareOutputs $Jar $a $b $until $table"
        $lines = Select-String -Path $log -Pattern '^(A:|B:|Only in|RESULT)' | ForEach-Object { $_.Line }
        Write-Result ("  {0,-10} {1}" -f $table, ($lines -join ' | '))
        $res = @($lines | Where-Object { $_ -like 'RESULT*' })
        if ($res.Count -eq 0 -or $res[0] -ne 'RESULT: IDENTICAL') {
            $script:failures += "$name $table ($(if ($res.Count) { $res[0] } else { 'no RESULT, see ' + $log }))"
        }
    }
}

function Get-Progress([string]$out, [string]$name) {
    Get-Content "$out\progress.jsonl" | ForEach-Object { $_ | ConvertFrom-Json } | Where-Object { $_.name -eq $name }
}

$fresh = $Tests -contains 1
if (-not $fresh) {
    if (-not (Test-Path "$T\fpb1\passages")) { throw "-Tests without 1 needs an earlier run's $T\fpb1" }
    $frozen = Get-ChildItem "$T\input" -Filter 'trips-*.jsonl.gz' | Sort-Object Name
} else {
if (Test-Path $T) { Remove-Item -Recurse -Force $T }
New-Item -ItemType Directory "$T\input" | Out-Null

# Snapshots at least 3 minutes old, so the live job (30 s trigger) has processed them
$cut = (Get-Date).ToUniversalTime().AddMinutes(-3).ToString('yyyyMMddTHHmmss')
$frozen = Get-ChildItem data\subway\trips -Filter 'trips-*.jsonl.gz' |
    Where-Object { $_.Name.Substring(6, 15) -le $cut } | Sort-Object Name
# -MaxSnapshots N: only the first N (the 1-file-per-batch replay takes ~30 s per snapshot)
if ($MaxSnapshots -gt 0) { $frozen = @($frozen | Select-Object -First $MaxSnapshots) }
$frozen | Copy-Item -Destination "$T\input"
python recorder\prepare_replay.py "$T\input" | Out-Null
}

# Compare rows up to 20 minutes before the last frozen snapshot's file time (NYC local)
$stamp = [datetime]::ParseExact($frozen[-1].Name.Substring(6, 15), 'yyyyMMddTHHmmss', $null)
$ny = [TimeZoneInfo]::FindSystemTimeZoneById('Eastern Standard Time')
$until = [TimeZoneInfo]::ConvertTimeFromUtc($stamp.AddMinutes(-20), $ny).ToString('yyyy-MM-ddTHH:mm:ss')

if ($fresh) {
Write-Result "Subway streaming tests, $(Get-Date -Format 'yyyy-MM-dd HH:mm')"
Write-Result "Frozen input: $($frozen.Count) snapshots, $($frozen[0].Name) to $($frozen[-1].Name)"
} else {
Write-Result ""
Write-Result "Rerun $(Get-Date -Format 'yyyy-MM-dd HH:mm'), tests $($Tests -join ','), same frozen input ($($frozen.Count) snapshots)"
}

if ($Tests -contains 1) {
Write-Result ""
Write-Result "Test 1: 1 file per batch vs 60 files per batch"
Invoke-Replay "$T\input" "$T\fpb1" "filesPerBatch=1"
Invoke-Replay "$T\input" "$T\fpb60" "filesPerBatch=60"
Write-Result "  passages batches: $(@(Get-Progress "$T\fpb1" 'passages').Count) vs $(@(Get-Progress "$T\fpb60" 'passages').Count); gaps batches: $(@(Get-Progress "$T\fpb1" 'gaps').Count) vs $(@(Get-Progress "$T\fpb60" 'gaps').Count)"
$py = "import pyarrow.parquet as pq, sys; t = pq.read_table(sys.argv[1]).to_pandas(); print((t['kind'] == 'flag').sum())"
Write-Result "  overdue flags: $(& $Python -c $py "$T\fpb1\gaps") vs $(& $Python -c $py "$T\fpb60\gaps")"
Compare-Runs "batch-size" "$T\fpb1" "$T\fpb60" "-"
}

if ($Tests -contains 2) {
Write-Result ""
Write-Result "Test 2: replay vs the live run (rows up to $until)"
Compare-Runs "replay-vs-live" "$T\fpb1" "out\subway-live" $until
}

if ($Tests -contains 3) {
Write-Result ""
Write-Result "Test 3: kill the replay after $CrashAfterBatches $CrashQuery batches, restart from the checkpoint"
$crash = "$T\crash-$CrashQuery"
if (Test-Path $crash) { Remove-Item -Recurse -Force $crash }
$p = Start-Process cmd.exe -WindowStyle Hidden -PassThru -ArgumentList '/c',
    "$submit --master local[*] --class SubwayDisruptions $Jar replay $T\input $sched $crash filesPerBatch=1 > $crash-run1.log 2>&1"
while (-not (Test-Path "$crash\progress.jsonl") -or @(Get-Progress $crash $CrashQuery).Count -lt $CrashAfterBatches) {
    if ($p.HasExited) { throw "replay ended before it could be killed" }
    Start-Sleep -Milliseconds 500
}
# Kill the JVM writing $crash (spark-submit's java is a grandchild of cmd), then make sure it is gone
$jvms = @(Get-CimInstance Win32_Process -Filter "name='java.exe'" | Where-Object { $_.CommandLine -like "*$crash*" })
taskkill /PID $p.Id /T /F 2>$null | Out-Null
foreach ($j in $jvms) { Stop-Process -Id $j.ProcessId -Force -ErrorAction SilentlyContinue }
Start-Sleep -Seconds 2
$alive = @(Get-CimInstance Win32_Process -Filter "name='java.exe'" | Where-Object { $_.CommandLine -like "*$crash*" })
$before = @(Get-Progress $crash $CrashQuery)
if ($alive.Count -gt 0 -or $jvms.Count -eq 0) {
    Write-Result "  kill NOT confirmed ($($jvms.Count) JVM found, $($alive.Count) still running)"
    $script:failures += "crash kill"
    $alive | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
} else {
    Write-Result "  killed during $CrashQuery batch $($before[-1].batchId + 1) (JVM $($jvms[0].ProcessId) force-killed, confirmed gone)"
}
$null = Invoke-Spark "$crash-run2.log" "--class SubwayDisruptions $Jar replay $T\input $sched $crash filesPerBatch=1"
$after = @(Get-Progress $crash $CrashQuery) | Select-Object -Skip $before.Count
if ($after.Count -eq 0) {
    Write-Result "  restart ran no $CrashQuery batch"
    $script:failures += "crash restart"
} else {
    Write-Result "  restart resumed $CrashQuery at batch $($after[0].batchId), finished at batch $($after[-1].batchId)"
}
Compare-Runs "crash-$CrashQuery" "$T\fpb1" $crash "-"
}

Write-Result ""
if ($script:failures.Count -eq 0) { Write-Result "ALL PASSED" }
else { Write-Result "FAILED: $($script:failures -join '; ')" }

New-Item -ItemType Directory results\subway -Force | Out-Null
Copy-Item $results results\subway\subway-tests.txt
Write-Host "`nSaved to results\subway\subway-tests.txt"
if ($script:failures.Count -gt 0) { exit 1 }
