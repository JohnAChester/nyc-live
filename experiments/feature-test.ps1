# John Chester | CISC 5950 Big Data Computing | nyc-live | 12/18/2026
#
# The final test of the chosen input groups: Fri 12/18 - Sun 12/20, scored ONCE, after
# experiments\feature-select.ps1 has fixed the variant, model and threshold
# (out\features\select\thresholds.json) and deploy\pull_recordings.py has the three days.
# Trains on 12/5 - 12/17 first, then reads the test days. A task whose gate says STOP is
# left out. Refuses to run again once RESULTS.md exists.
#
# Usage (from final-project\):
#   powershell -ExecutionPolicy Bypass -File experiments\feature-test.ps1 -DryRun    (prints the commands)
#   powershell -ExecutionPolicy Bypass -File experiments\feature-test.ps1
param([string]$Jar = "out\features\features.jar", [string]$Select = "out\features\select",
      [string]$Out = "out\features\test", [switch]$DryRun)
$ErrorActionPreference = "Stop"
if (Test-Path "$Out\RESULTS.md") { throw "the test was already scored: $Out\RESULTS.md" }
if ($env:HADOOP_HOME) { $env:PATH = "$env:HADOOP_HOME\bin;" + $env:PATH }
$submit = if ($env:SPARK_HOME) { "$env:SPARK_HOME\bin\spark-submit.cmd" } else { "spark-submit.cmd" }
$info = (Get-ChildItem data\station_information\station_information-*.json | Select-Object -First 1).FullName
function Invoke-Spark([string]$log, [string[]]$a, [string]$mem = "6g") {
  if ($DryRun) { "spark  $($a -join ' ')"; return }
  $ErrorActionPreference = "Continue"
  New-Item -ItemType Directory -Force (Split-Path $log) | Out-Null
  & $submit --master "local[*]" --driver-memory $mem @a *> $log
  if ($LASTEXITCODE -ne 0) { throw "spark-submit failed, see $log" }
}
function Invoke-Py([string[]]$a) {
  if ($DryRun) { "python $($a -join ' ')"; return }
  $ErrorActionPreference = "Continue"
  & python @a
  if ($LASTEXITCODE -ne 0) { throw "python $($a[0]) failed" }
}
function Remove-IfThere([string[]]$paths) {
  if ($DryRun) { return }
  foreach ($p in $paths) { if (Test-Path $p) { Remove-Item -Recurse -Force $p } }
}
if (-not $DryRun) {
  # The same frozen choice on every attempt, also when an earlier one stopped half way
  New-Item -ItemType Directory -Force $Out | Out-Null
  if (-not (Test-Path "$Out\thresholds.json")) { Copy-Item "$Select\thresholds.json" "$Out\thresholds.json" }
  elseif ((Get-FileHash "$Out\thresholds.json").Hash -ne (Get-FileHash "$Select\thresholds.json").Hash) {
    throw "an earlier attempt used another choice: $Out\thresholds.json"
  }
}
$choice = Get-Content "$Select\thresholds.json" -Raw | ConvertFrom-Json
$b = $choice.bikes
$s = $choice.subway
if (($choice.folds -join ",") -ne "2026-12-12,2026-12-13,2026-12-14,2026-12-15,2026-12-16,2026-12-17" -or
    $choice.variants.Count -ne 5) { throw "not the choice of a full selection run: $Select\thresholds.json" }
if ((Get-FileHash $Jar -Algorithm SHA256).Hash -ne $choice.jar) { throw "$Jar is not the jar the choice was made with" }

# ---- Train on 12/5 - 12/17 ----
if ($b.gate -eq "PASS") {
  $dirs = @("out\model\sat\features", "out\model\sun\features", "out\retrain\mon\features", "out\retrain\tue\features") +
    (9..15 | ForEach-Object { "out\learning\bikes\days\2026-12-{0:D2}\features" -f $_ }) +
    (16..17 | ForEach-Object { "out\features\days\2026-12-$_\features" })
  Invoke-Spark "$Out\bikes-train.log" @("--class", "TrainModel", $Jar, "train", ($dirs -join ","), "$Out\models\bikes",
    ("groups=" + $b.variant.Replace("-", "+"))) "16g"
}
if ($s.gate -eq "PASS") {
  Invoke-Spark "$Out\subway-train.log" @("--class", "SubwayRouteModel", $Jar, "train", "out\learning\subway\run\routes",
    "out\features\alerts", "$Out\models\subway", "from=2026-12-05T00:00:00", "until=2026-12-18T00:00:00",
    ("groups=" + $s.variant.Replace("-", "+")))
}

# ---- Citi Bike, 12/18 - 12/20: the model inside the stream, and the rules ----
if ($b.gate -eq "PASS") {
  Invoke-Py @("experiments\freeze_day.py", "2026-12-18", "3", "$Out\bikes", "data\server\status", "status-")
  $o = "$Out\bikes\run"
  Remove-IfThere @($o)
  Invoke-Spark "$Out\bikes-replay.log" @("--class", "StationAlerts", $Jar, "replay", "$Out\bikes\input", $info, $o,
    "filesPerBatch=60", "windowMin=20", "horizonMin=10", "low=1", "emitFeatures=true",
    "model=$Out\models\bikes\$($b.model)", "threshold=$($b.threshold)")
  Invoke-Spark "$Out\bikes-eval.log" @("--class", "EvaluateAlerts", $Jar, $o, "$o\results")
  Invoke-Spark "$Out\bikes-auc.log" @("--class", "TrainModel", $Jar, "auc", $o, "$Out\models\bikes", "$Out\bikes\auc.txt") "10g"
  Remove-IfThere @("$o\checkpoint", "$o\citywide")
}

# ---- Subway: 12/17 fills the state, 12/18 - 12/20 is scored ----
if ($s.gate -eq "PASS") {
  Invoke-Py @("experiments\freeze_span.py", "2026-12-17T00:00", "2026-12-21T00:00", "$Out\subway",
    "data\server\subway\trips", "trips-")
  Remove-IfThere @("$Out\subway\run")
  Invoke-Spark "$Out\subway-replay.log" @("--class", "SubwayDisruptions", $Jar, "replay", "$Out\subway\input",
    "data\subway\schedule-days", "$Out\subway\run", "filesPerBatch=60", "routeModel=$Out\models\subway\$($s.model)") "10g"
  Invoke-Spark "$Out\subway-eval.log" @("--class", "SubwayRouteModel", $Jar, "evaluate", "$Out\subway\run\routes",
    "data\server\subway\alerts", "$Out\models\subway", "$Out\subway\results",
    "from=2026-12-18T00:00:00", "until=2026-12-21T00:00:00", "thresholds=$($s.threshold)")
}
Invoke-Py @("experiments\feature_table.py", "test", $Select, $Out)
