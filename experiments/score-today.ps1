# John Chester | CISC 5950 Big Data Computing | After the holdout | 12/9/2026
#
# Scores part of a day from the server's recording (data\server, pulled by deploy\pull_recordings.py)
# with the retrained models (out\retrain, experiments\retrain.ps1) and, for comparison, the paper's
# models (results\). Citi Bike: the day from midnight to -Until. Subway: replayed from midnight the
# day before (state warm-up), scored from midnight to 30 min before -Until (labels need 30 min).
#
# Usage (from final-project\):
#   powershell -ExecutionPolicy Bypass -File experiments\score-today.ps1 -Day 2026-12-09 -Until 16:00 `
#     -BikeModel gbt -BikeThreshold 0.2 -SubwayModel gbt -SubwayThreshold 0.3
param([Parameter(Mandatory)][string]$Day, [Parameter(Mandatory)][string]$Until,
      [Parameter(Mandatory)][string]$BikeModel, [Parameter(Mandatory)][string]$BikeThreshold,
      [Parameter(Mandatory)][string]$SubwayModel, [Parameter(Mandatory)][string]$SubwayThreshold,
      [string]$Jar = "out\model\stationalerts-5c.jar", [string]$Out = "out\today")
if ($env:HADOOP_HOME) { $env:PATH = "$env:HADOOP_HOME\bin;" + $env:PATH }
$submit = if ($env:SPARK_HOME) { "$env:SPARK_HOME\bin\spark-submit.cmd" } else { "spark-submit.cmd" }
$info = (Get-ChildItem data\station_information\station_information-*.json | Select-Object -First 1).FullName
function Invoke-Spark([string]$log, [string[]]$a) {
  & $submit --master "local[*]" --driver-memory 6g @a *> $log
  if ($LASTEXITCODE -ne 0) { throw "spark-submit failed, see $log" }
}
function Remove-IfThere([string[]]$paths) {
  foreach ($p in $paths) { if (Test-Path $p) { Remove-Item -Recurse -Force $p } }
}
function Say([string]$s) { "{0} {1}" -f (Get-Date -Format T), $s }
$prev = ([datetime]::ParseExact($Day, "yyyy-MM-dd", $null)).AddDays(-1).ToString("yyyy-MM-dd")
$subwayUntil = ([datetime]::ParseExact("${Day}T$Until", "yyyy-MM-ddTHH:mm", $null)).AddMinutes(-30).ToString("yyyy-MM-ddTHH:mm:ss")
New-Item -ItemType Directory -Force $Out | Out-Null

py -3 deploy\pull_recordings.py
if ($LASTEXITCODE -ne 0) { throw "pull_recordings.py failed" }

# ---- Citi Bike ----
$b = "$Out\bikes"
python experiments\freeze_span.py "${Day}T00:00" "${Day}T$Until" $b data\server\status status-
if ($LASTEXITCODE -ne 0) { throw "freeze_span.py failed (bikes)" }
$runs = @(@("new", "out\retrain\citibike\final\$BikeModel", $BikeThreshold),
          @("old", "results\citibike\model\gbt", "0.2"))
foreach ($r in $runs) {
  $o = "$b\$($r[0])"
  Remove-IfThere @($o)
  Invoke-Spark "$o-replay.log" @("--class", "StationAlerts", $Jar, "replay", "$b\input", $info, $o, "filesPerBatch=60",
    "windowMin=20", "horizonMin=10", "low=1", "model=$($r[1])", "threshold=$($r[2])")
  Invoke-Spark "$o-eval.log" @("--class", "EvaluateAlerts", $Jar, $o, "$o\results")
  Remove-IfThere @("$o\checkpoint", "$o\citywide")
  Say "bikes $($r[0]) scored"
}
$f = "$b\features"
Remove-IfThere @($f)
Invoke-Spark "$f-replay.log" @("--class", "StationAlerts", $Jar, "replay", "$b\input", $info, $f, "filesPerBatch=60", "emitFeatures=true")
Invoke-Spark "$b\auc-new.log" @("--class", "TrainModel", $Jar, "auc", $f, "out\retrain\citibike\final", "$b\auc-new.txt")
Invoke-Spark "$b\auc-old.log" @("--class", "TrainModel", $Jar, "auc", $f, "results\citibike\model", "$b\auc-old.txt")
Remove-IfThere @("$f\checkpoint", "$f\citywide")
Say "bikes ranking done"

# ---- Subway ----
$s = "$Out\subway"
python experiments\freeze_span.py "${prev}T00:00" "${Day}T$Until" $s data\server\subway\trips trips-
if ($LASTEXITCODE -ne 0) { throw "freeze_span.py failed (subway)" }
Remove-IfThere @("$s\run")
Invoke-Spark "$s\run.log" @("--class", "SubwayDisruptions", $Jar, "replay", "$s\input",
  "data\subway\schedule-days", "$s\run", "filesPerBatch=60", "routeModel=out\retrain\subway\final\$SubwayModel")
foreach ($r in @(@("new", "out\retrain\subway\final", $SubwayThreshold), @("old", "results\subway\route-model", "0.3"))) {
  Invoke-Spark "$s\eval-$($r[0]).log" @("--class", "SubwayRouteModel", $Jar, "evaluate", "$s\run\routes",
    "data\server\subway\alerts", $r[1], "$s\$($r[0])", "from=${Day}T00:00:00", "until=$subwayUntil", "thresholds=$($r[2])")
}
Say "subway scored"
Get-Content "$b\new\results\summary.csv", "$b\old\results\summary.csv", "$b\auc-new.txt", "$b\auc-old.txt", "$s\new\summary.txt", "$s\old\summary.txt"
