# John Chester | CISC 5950 Big Data Computing | After the holdout | 12/9/2026
#
# Retrains both models on every full recorded day (Sat 12/5 to Tue 12/8), walk-forward style:
#   1. train on Sat-Mon and choose the model and threshold on Tuesday, which that model has not seen;
#   2. retrain the same settings on Sat-Tue; that model is scored on the following days.
# Outputs go to out\retrain\ ; the paper's models in results\ are not touched.
#
# Usage (from final-project\):  powershell -ExecutionPolicy Bypass -File experiments\retrain.ps1
param([string]$Jar = "out\model\stationalerts-5c.jar", [string]$Out = "out\retrain")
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
New-Item -ItemType Directory -Force $Out | Out-Null

# ---- Subway: route features Fri-Tue already exist from the holdout replay (same jar) ----
$routes = "out\subway-holdout\run\routes"
$sw = "$Out\subway"
Invoke-Spark "$Out\subway-satmon.log" @("--class", "SubwayRouteModel", $Jar, "train", $routes,
  "data\subway\alerts", "$sw\satmon", "from=2026-12-05T00:00:00", "until=2026-12-08T00:00:00")
Invoke-Spark "$Out\subway-tue.log" @("--class", "SubwayRouteModel", $Jar, "evaluate", $routes,
  "data\subway\alerts", "$sw\satmon", "$sw\satmon\tuesday",
  "from=2026-12-08T00:00:00", "until=2026-12-09T00:00:00")
Invoke-Spark "$Out\subway-final.log" @("--class", "SubwayRouteModel", $Jar, "train", $routes,
  "data\subway\alerts", "$sw\final", "from=2026-12-05T00:00:00", "until=2026-12-09T00:00:00")
Say "subway trained"

# ---- Citi Bike: per-reading features for each full day ----
foreach ($d in @(@("2026-12-07", "mon"), @("2026-12-08", "tue"))) {
  python experiments\freeze_day.py $d[0] 1 "$Out\$($d[1])"
  if ($LASTEXITCODE -ne 0) { throw "freeze_day.py failed" }
}
$f = "$Out\mon\features"
Remove-IfThere @($f)
Invoke-Spark "$f-replay.log" @("--class", "StationAlerts", $Jar, "replay", "$Out\mon\input", $info, $f, "filesPerBatch=60", "emitFeatures=true")
Remove-IfThere @("$f\checkpoint", "$f\citywide")
Say "monday features"

$bk = "$Out\citibike"
Invoke-Spark "$Out\citibike-satmon.log" @("--class", "TrainModel", $Jar, "train",
  "out\model\sat\features,out\model\sun\features,$Out\mon\features", "$bk\satmon")
Say "bikes trained on Sat-Mon"

# Choice on Tuesday: every model and threshold, with the tuned rules beside them (also writes tue\features)
powershell -ExecutionPolicy Bypass -File experiments\model-select.ps1 -Day "$Out\tue" -Models "$bk\satmon" -Jar $Jar
if ($LASTEXITCODE -ne 0) { throw "model-select.ps1 failed" }
Say "Tuesday choice done"

Invoke-Spark "$Out\citibike-final.log" @("--class", "TrainModel", $Jar, "train",
  "out\model\sat\features,out\model\sun\features,$Out\mon\features,$Out\tue\features", "$bk\final")
Say "bikes trained on Sat-Tue"
