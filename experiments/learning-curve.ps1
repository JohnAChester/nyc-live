# John Chester | CISC 5950 Big Data Computing | After the holdout | 12/18/2026
#
# Learning curve: does more training data make the models better?
# Test days: Wed 12/16 and Thu 12/17, which no model trains on, each model scored on them once.
# Training windows, all ending Tue 12/15 (so only the amount of data changes):
#   w4  = Sat 12/12 - Tue 12/15   (4 days)
#   w7  = Wed 12/9  - Tue 12/15   (7 days)
#   w11 = Sat 12/5  - Tue 12/15   (11 days)
#   dec9 = the models retrained on 12/9 (Sat 12/5 - Tue 12/8), as deployed
# Same settings as the 12/9 retrain: bikes gbt t=0.3 (plus logistic), subway logistic t=0.10
# (plus gbt); same jar. The rules are scored on the same days for reference.
# Outputs go to out\learning\ ; nothing in results\ or out\retrain\ is changed.
# Each step is skipped when its output already exists, so the script can be re-run after a stop.
#
# Usage (from final-project\):  powershell -ExecutionPolicy Bypass -File experiments\learning-curve.ps1
param([string]$Jar = "out\model\stationalerts-5c.jar", [string]$Out = "out\learning")
$ErrorActionPreference = "Stop"
if ($env:HADOOP_HOME) { $env:PATH = "$env:HADOOP_HOME\bin;" + $env:PATH }
$submit = if ($env:SPARK_HOME) { "$env:SPARK_HOME\bin\spark-submit.cmd" } else { "spark-submit.cmd" }
$info = (Get-ChildItem data\station_information\station_information-*.json | Select-Object -First 1).FullName
function Invoke-Spark([string]$log, [string[]]$a, [string]$mem = "6g") {
  $ErrorActionPreference = "Continue"
  & $submit --master "local[*]" --driver-memory $mem @a *> $log
  if ($LASTEXITCODE -ne 0) { throw "spark-submit failed, see $log" }
}
function Remove-IfThere([string[]]$paths) {
  foreach ($p in $paths) { if (Test-Path $p) { Remove-Item -Recurse -Force $p } }
}
function Say([string]$s) { "{0} {1}" -f (Get-Date -Format T), $s }
function Invoke-Py([string[]]$a) {
  $ErrorActionPreference = "Continue"
  & python @a
  if ($LASTEXITCODE -ne 0) { throw "python $($a[0]) failed" }
}
New-Item -ItemType Directory -Force $Out | Out-Null

# ======================= Citi Bike =======================
$days = "$Out\bikes\days"
# Per-reading features for each new training day (12/5-12/8 already exist from earlier runs)
$have = @{ "2026-12-05" = "out\model\sat\features"; "2026-12-06" = "out\model\sun\features";
           "2026-12-07" = "out\retrain\mon\features"; "2026-12-08" = "out\retrain\tue\features" }
$feat = @{}
foreach ($k in $have.Keys) { $feat[$k] = $have[$k] }
foreach ($i in 9..15) {
  $d = "2026-12-{0:D2}" -f $i
  $dir = "$days\$d"
  $f = "$dir\features"
  $feat[$d] = $f
  if (Test-Path "$f\_SUCCESS_LC") { continue }
  Invoke-Py @("experiments\freeze_day.py", $d, "1", $dir, "data\server\status", "status-")
  Remove-IfThere @($f)
  Invoke-Spark "$f-replay.log" @("--class", "StationAlerts", $Jar, "replay", "$dir\input", $info, $f,
    "filesPerBatch=60", "emitFeatures=true")
  Remove-IfThere @("$f\checkpoint", "$f\citywide", "$dir\input")
  New-Item -ItemType File "$f\_SUCCESS_LC" | Out-Null
  Say "bike features $d"
}

# Train each window (both logistic and gbt)
$windows = [ordered]@{ "w4" = 12..15; "w7" = 9..15; "w11" = 5..15 }
$models = [ordered]@{}
foreach ($w in $windows.Keys) {
  $m = "$Out\bikes\models\$w"
  $models[$w] = $m
  if (Test-Path "$m\gbt") { continue }
  $dirs = ($windows[$w] | ForEach-Object { $feat["2026-12-{0:D2}" -f $_] }) -join ","
  Invoke-Spark "$Out\bikes\train-$w.log" @("--class", "TrainModel", $Jar, "train", $dirs, $m) "14g"
  Say "bikes trained $w"
}
$models["dec9"] = "out\retrain\citibike\final"

# Test days: freeze Wed-Thu once, features for the ranking, then one replay per model
$t = "$Out\bikes\test"
if (-not (Test-Path "$t\input")) {
  Invoke-Py @("experiments\freeze_day.py", "2026-12-16", "2", $t, "data\server\status", "status-")
}
$tf = "$t\features"
if (-not (Test-Path "$tf\_SUCCESS_LC")) {
  Remove-IfThere @($tf)
  Invoke-Spark "$tf-replay.log" @("--class", "StationAlerts", $Jar, "replay", "$t\input", $info, $tf,
    "filesPerBatch=60", "emitFeatures=true")
  Remove-IfThere @("$tf\checkpoint", "$tf\citywide")
  New-Item -ItemType File "$tf\_SUCCESS_LC" | Out-Null
}
foreach ($w in $models.Keys) {
  if (-not (Test-Path "$t\auc-$w.txt")) {
    Invoke-Spark "$t\auc-$w.log" @("--class", "TrainModel", $Jar, "auc", $tf, $models[$w], "$t\auc-$w.txt") "10g"
  }
  $o = "$t\$w"
  if (Test-Path "$o\results\summary.csv") { continue }
  Remove-IfThere @($o)
  Invoke-Spark "$o-replay.log" @("--class", "StationAlerts", $Jar, "replay", "$t\input", $info, $o, "filesPerBatch=60",
    "windowMin=20", "horizonMin=10", "low=1", "model=$($models[$w])\gbt", "threshold=0.3")
  Invoke-Spark "$o-eval.log" @("--class", "EvaluateAlerts", $Jar, $o, "$o\results")
  Remove-IfThere @("$o\checkpoint", "$o\citywide")
  Say "bikes scored $w"
}

# ======================= Subway =======================
$s = "$Out\subway"
New-Item -ItemType Directory -Force $s | Out-Null
# One continuous replay, Fri 12/4 to Thu 12/17: the laptop's recording up to Tue 12/8 midnight
# (05:00Z), the server's after it (the two overlap 12/7-12/9; no snapshot is taken from both)
if (-not (Test-Path "$s\run\routes")) {
  Invoke-Py @("experiments\merge_recordings.py", "20261208T050000",
    "data\subway\trips", "data\server\subway\trips", "trips-", "$s\trips-src")
  Invoke-Py @("experiments\merge_recordings.py", "20261208T050000",
    "data\subway\alerts", "data\server\subway\alerts", "alerts-", "$s\alerts")
  Invoke-Py @("experiments\freeze_span.py", "2026-12-04T00:00", "2026-12-18T00:00", $s, "$s\trips-src", "trips-")
  Remove-IfThere @("$s\trips-src")
  Invoke-Spark "$s\run.log" @("--class", "SubwayDisruptions", $Jar, "replay", "$s\input",
    "data\subway\schedule-days", "$s\run", "filesPerBatch=60", "routeFeatures=true") "10g"
  Remove-IfThere @("$s\input")
  Say "subway replayed"
}
$sw = [ordered]@{ "w4" = "2026-12-12"; "w7" = "2026-12-09"; "w11" = "2026-12-05" }
$smodels = [ordered]@{}
foreach ($w in $sw.Keys) {
  $m = "$s\models\$w"
  $smodels[$w] = $m
  if (Test-Path "$m\logistic") { continue }
  Invoke-Spark "$s\train-$w.log" @("--class", "SubwayRouteModel", $Jar, "train", "$s\run\routes", "$s\alerts", $m,
    "from=$($sw[$w])T00:00:00", "until=2026-12-16T00:00:00")
  Say "subway trained $w"
}
$smodels["dec9"] = "out\retrain\subway\final"
foreach ($w in $smodels.Keys) {
  if (Test-Path "$s\test\$w\summary.txt") { continue }
  Invoke-Spark "$s\test-$w.log" @("--class", "SubwayRouteModel", $Jar, "evaluate", "$s\run\routes", "$s\alerts",
    $smodels[$w], "$s\test\$w", "from=2026-12-16T00:00:00", "until=2026-12-18T00:00:00")
  Say "subway scored $w"
}

Invoke-Py @("experiments\learning_table.py", $Out)
Say "learning curve done"
