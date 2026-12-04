# John Chester | CISC 5950 Big Data Computing | Practical project | 12/4/2026
#
# streaming-tests.ps1: four tests of Spark Structured Streaming itself, run on a frozen
# copy of the recording so every run sees exactly the same input.
#
#   1. Batch size:   replay with 1 file per batch vs 60 files per batch -> identical events?
#   2. Replay = live: replay vs the live run (out\live), up to the last frozen snapshot
#   3. Crash:        kill a replay after N batches, restart it from its checkpoint -> identical?
#   4. Late data:    add snapshots 20 min and 5 min in the past -> dropped / ignored, events identical?
#
# Usage (from final-project\, with the live job running in out\live):
#   powershell -ExecutionPolicy Bypass -File tests\streaming-tests.ps1 [-CrashAfterBatches 10]
# Results: out\tests\results.txt, copied to results\streaming-tests.txt
# Needs Java 21, sbt, Spark 4.3.0 (SPARK_HOME), HADOOP_HOME with winutils.exe and hadoop.dll, Python 3.

param([int]$CrashAfterBatches = 10)

$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$env:PATH = "$env:HADOOP_HOME\bin;$env:PATH"
$submit = Join-Path $env:SPARK_HOME 'bin\spark-submit.cmd'
$jar = 'target\out\jvm\scala-2.13.18\stationalerts\stationalerts_2.13-0.1-SNAPSHOT.jar'
$info = (Get-ChildItem data\station_information\station_information-*.json | Sort-Object Name | Select-Object -First 1).FullName
$T = 'out\tests'
$results = "$T\results.txt"

function Write-Result([string]$line) {
    Write-Host $line
    Add-Content -Path $results -Value $line
}

function Invoke-Spark([string]$log, [string]$sparkArgs) {
    cmd /c "$submit --master local[*] $sparkArgs > $log 2>&1"
    return $LASTEXITCODE
}

function Invoke-Replay([string]$in, [string]$out, [string]$extra) {
    $code = Invoke-Spark "$out.log" "--class StationAlerts $jar replay $in $info $out $extra"
    if ($code -ne 0) { Write-Result "  replay $out FAILED (exit $code), see $out.log" }
}

function Compare-Runs([string]$name, [string]$a, [string]$b, [string]$until) {
    $log = "$T\compare-$name.log"
    $null = Invoke-Spark $log "--class CompareOutputs $jar $a $b $until"
    Select-String -Path $log -Pattern '^(A:|B:|\(events|Only in|RESULT)' | ForEach-Object { Write-Result "  $($_.Line)" }
}

function Get-EventProgress([string]$out) {
    Get-Content "$out\progress.jsonl" | ForEach-Object { $_ | ConvertFrom-Json } | Where-Object { $_.name -eq 'events' }
}

# ---- Setup: build, freeze the input ----
if (Test-Path $T) { Remove-Item -Recurse -Force $T }
New-Item -ItemType Directory "$T\input" | Out-Null
cmd /c "sbt -batch package > $T\build.log 2>&1"
if ($LASTEXITCODE -ne 0) { throw "sbt build failed, see $T\build.log" }

# Snapshots at least 3 minutes old, so the live job (1-minute trigger) has processed them
$cut = (Get-Date).ToUniversalTime().AddMinutes(-3).ToString('yyyyMMddTHHmmss')
$frozen = Get-ChildItem data\status -Filter 'status-*.jsonl.gz' |
    Where-Object { $_.Name.Substring(7, 15) -le $cut } | Sort-Object Name
$frozen | Copy-Item -Destination "$T\input"
python recorder\prepare_replay.py "$T\input" | Out-Null

# Event time of the last frozen snapshot, in NYC local time, for comparing with the live run
$lastFeed = [long](python -c "import gzip,json,sys; print(json.loads(gzip.open(sys.argv[1],'rt').readline())['feed_last_updated'])" $frozen[-1].FullName)
$ny = [TimeZoneInfo]::FindSystemTimeZoneById('Eastern Standard Time')
$until = [TimeZoneInfo]::ConvertTimeFromUtc([DateTimeOffset]::FromUnixTimeSeconds($lastFeed).UtcDateTime, $ny).ToString('yyyy-MM-ddTHH:mm:ss')

Write-Result "Streaming tests, $(Get-Date -Format 'yyyy-MM-dd HH:mm')"
Write-Result "Frozen input: $($frozen.Count) snapshots, $($frozen[0].Name) to $($frozen[-1].Name) (last snapshot event time $until)"

# ---- Test 1: batch size ----
Write-Result ""
Write-Result "Test 1: 1 file per batch vs 60 files per batch"
Invoke-Replay "$T\input" "$T\fpb1" "filesPerBatch=1"
Invoke-Replay "$T\input" "$T\fpb60" "filesPerBatch=60"
Write-Result "  batches: $((Get-EventProgress "$T\fpb1").Count) vs $((Get-EventProgress "$T\fpb60").Count)"
Compare-Runs "batch-size" "$T\fpb1" "$T\fpb60" ""

# ---- Test 2: replay = live ----
Write-Result ""
Write-Result "Test 2: replay vs the live run (events up to the last frozen snapshot)"
Compare-Runs "replay-vs-live" "$T\fpb1" "out\live" $until

# ---- Test 3: crash and restart ----
Write-Result ""
Write-Result "Test 3: kill the replay after $CrashAfterBatches batches, restart from the checkpoint"
$crash = "$T\crash"
$p = Start-Process cmd.exe -WindowStyle Hidden -PassThru -ArgumentList '/c',
    "$submit --master local[*] --class StationAlerts $jar replay $T\input $info $crash filesPerBatch=1 > $crash-run1.log 2>&1"
while (-not (Test-Path "$crash\progress.jsonl") -or @(Get-EventProgress $crash).Count -lt $CrashAfterBatches) {
    if ($p.HasExited) { throw "replay ended before it could be killed" }
    Start-Sleep -Milliseconds 500
}
taskkill /PID $p.Id /T /F | Out-Null
$before = @(Get-EventProgress $crash)
Write-Result "  killed after batch $($before[-1].batchId) (process tree force-killed mid-run)"
Start-Sleep -Seconds 2
$null = Invoke-Spark "$crash-run2.log" "--class StationAlerts $jar replay $T\input $info $crash filesPerBatch=1"
$after = @(Get-EventProgress $crash) | Select-Object -Skip $before.Count
Write-Result "  restart resumed at batch $($after[0].batchId), finished at batch $($after[-1].batchId)"
Compare-Runs "crash-recovery" "$T\fpb1" $crash ""

# ---- Test 4: late data ----
Write-Result ""
Write-Result "Test 4: two late snapshots added after the newest (20 min and 5 min in the past, all bikes 0)"
New-Item -ItemType Directory "$T\input-late" | Out-Null
Copy-Item "$T\input\*.gz" "$T\input-late"
python tests\make_late_snapshots.py "$T\input" "$T\input-late" | ForEach-Object { Write-Result "  $_" }
python recorder\prepare_replay.py "$T\input-late" | Out-Null
Invoke-Replay "$T\input-late" "$T\late" "filesPerBatch=1"
$lateBatches = @(Get-EventProgress "$T\late") | Where-Object { $_.numInputRows -gt 0 } | Select-Object -Last 2
foreach ($b in $lateBatches) {
    $dropped = ($b.stateOperators | Measure-Object -Property numRowsDroppedByWatermark -Sum).Sum
    Write-Result "  batch $($b.batchId): $($b.numInputRows) rows in, $dropped dropped by the watermark"
}
Compare-Runs "late-data" "$T\fpb1" "$T\late" ""

New-Item -ItemType Directory results -Force | Out-Null
Copy-Item $results results\streaming-tests.txt
Write-Host "`nSaved to results\streaming-tests.txt"
