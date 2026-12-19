# John Chester | CISC 5950 Big Data Computing | nyc-live | 12/18/2026
#
# Which input groups help the models (docs\superpowers\specs\2026-12-18-...-design.md).
# Walk-forward: for each validation day D, train on every full day from Sat 12/5 to the day
# before D and score D. Every variant is scored on the same days; the choice rule is in
# feature_table.py. Then, for the chosen variant only, the alert thresholds: each day again
# with its own fold's model (inside the stream for bikes), next to the rules.
# Never reads Fri 12/18 or later: those are the test days.
# Each step is skipped when its output already exists, so it can be re-run after a stop; an
# output folder made with another jar is refused. The largest fold runs first.
#
# Usage (from final-project\, after sbt package and copying the jar):
#   powershell -ExecutionPolicy Bypass -File experiments\feature-select.ps1
#   ... -Folds 12 -Variants base,time -Out out\features\dry    (a small trial)
param([string]$Jar = "out\features\features.jar", [string]$Out = "out\features\select",
      [string]$Folds = "17,16,15,14,13,12",
      [string]$Variants = "time-dow-history,time-history,time-dow,time,base",
      [string]$Thresholds = "0.05,0.1,0.15,0.2,0.3,0.4,0.5")
$ErrorActionPreference = "Stop"
if ($env:HADOOP_HOME) { $env:PATH = "$env:HADOOP_HOME\bin;" + $env:PATH }
$submit = if ($env:SPARK_HOME) { "$env:SPARK_HOME\bin\spark-submit.cmd" } else { "spark-submit.cmd" }
$info = (Get-ChildItem data\station_information\station_information-*.json | Select-Object -First 1).FullName
$foldDays = $Folds.Split(",") | ForEach-Object { [int]$_ }
$variantList = $Variants.Split(",")
if (($foldDays | Measure-Object -Maximum).Maximum -gt 17) { throw "12/18 and later are test days" }
function Invoke-Spark([string]$log, [string[]]$a, [string]$mem = "6g") {
  $ErrorActionPreference = "Continue"
  New-Item -ItemType Directory -Force (Split-Path $log) | Out-Null
  & $submit --master "local[*]" --driver-memory $mem @a *> $log
  if ($LASTEXITCODE -ne 0) { throw "spark-submit failed, see $log" }
}
function Invoke-Py([string[]]$a) {
  $ErrorActionPreference = "Continue"
  & python @a
  if ($LASTEXITCODE -ne 0) { throw "python $($a[0]) failed" }
}
function Remove-IfThere([string[]]$paths) {
  foreach ($p in $paths) { if (Test-Path $p) { Remove-Item -Recurse -Force $p } }
}
function Say([string]$s) { "{0} {1}" -f (Get-Date -Format T), $s }
function Day([int]$i) { "2026-12-{0:D2}" -f $i }
New-Item -ItemType Directory -Force $Out | Out-Null
$sha = (Get-FileHash $Jar -Algorithm SHA256).Hash
if (-not (Test-Path "$Out\jar.sha256")) { Set-Content "$Out\jar.sha256" $sha }
elseif ((Get-Content "$Out\jar.sha256") -ne $sha) { throw "$Out was made with another jar: use a new -Out, or delete it" }
Remove-IfThere @("$Out\choice.json", "$Out\thresholds.json", "$Out\SELECTION.md")   # never a half-finished run's

# ---- Citi Bike: recorded readings per day; 12/5-12/15 exist from earlier runs ----
$feat = @{ 5 = "out\model\sat\features"; 6 = "out\model\sun\features";
           7 = "out\retrain\mon\features"; 8 = "out\retrain\tue\features" }
foreach ($i in 9..15) { $feat[$i] = "out\learning\bikes\days\$(Day $i)\features" }
foreach ($i in 16..17) {
  $dir = "out\features\days\$(Day $i)"
  $feat[$i] = "$dir\features"
  if ($foldDays -notcontains $i -or (Test-Path "$dir\done")) { continue }
  Invoke-Py @("experiments\freeze_day.py", (Day $i), "1", $dir, "data\server\status", "status-")
  Remove-IfThere @("$dir\features")
  Invoke-Spark "$dir\features-replay.log" @("--class", "StationAlerts", $Jar, "replay", "$dir\input", $info,
    "$dir\features", "filesPerBatch=60", "emitFeatures=true")
  Remove-IfThere @("$dir\features\checkpoint", "$dir\features\citywide", "$dir\input")
  New-Item -ItemType File "$dir\done" | Out-Null
  Say "bike features $(Day $i)"
}
$routes = "out\learning\subway\run\routes"      # 12/4-12/17
# The alerts saved up to 12/17 midnight (05:00Z): that folder also has files from the first test day
$alerts = "out\features\alerts"
if (-not (Test-Path "$alerts\done")) {
  Remove-IfThere @($alerts)
  New-Item -ItemType Directory $alerts | Out-Null
  Get-ChildItem out\learning\subway\alerts -Filter "alerts-*" | Where-Object { $_.Name -lt "alerts-20261218T050000" } |
    Copy-Item -Destination $alerts
  New-Item -ItemType Directory "$alerts\done" | Out-Null
}

# ---- Every variant on every fold ----
foreach ($i in $foldDays) {
  $d = Day $i
  $next = Day ($i + 1)
  $trainDirs = (5..($i - 1) | ForEach-Object { $feat[$_] }) -join ","
  foreach ($v in $variantList) {
    $groups = "groups=" + $v.Replace("-", "+")
    $m = "$Out\models\bikes\$v\$d"
    if (-not (Test-Path "$Out\scored\bikes\$v\$d\_SUCCESS")) {
      Invoke-Spark "$Out\logs\bikes-$v-$d-train.log" @("--class", "TrainModel", $Jar, "train", $trainDirs, $m, $groups) "16g"
      Invoke-Spark "$Out\logs\bikes-$v-$d-auc.log" @("--class", "TrainModel", $Jar, "auc", $feat[$i], $m, "$m\auc.txt",
        "scored=$Out\scored\bikes\$v\$d") "8g"
      Say "bikes $v $d"
    }
    $m = "$Out\models\subway\$v\$d"
    if (-not (Test-Path "$Out\scored\subway\$v\$d\_SUCCESS")) {
      Invoke-Spark "$Out\logs\subway-$v-$d-train.log" @("--class", "SubwayRouteModel", $Jar, "train", $routes, $alerts, $m,
        "from=2026-12-05T00:00:00", "until=${d}T00:00:00", $groups)
      Invoke-Spark "$Out\logs\subway-$v-$d-eval.log" @("--class", "SubwayRouteModel", $Jar, "evaluate", $routes, $alerts, $m,
        "$Out\eval\subway\$v\$d", "from=${d}T00:00:00", "until=${next}T00:00:00", "scored=$Out\scored\subway\$v\$d")
      Say "subway $v $d"
    }
  }
  if (-not (Test-Path "$Out\lasso-subway-$d.txt")) {
    Invoke-Spark "$Out\logs\subway-lasso-$d.log" @("--class", "SubwayRouteModel", $Jar, "lasso", $routes, $alerts,
      "$Out\lasso-subway-$d.txt", "from=2026-12-05T00:00:00", "until=${d}T00:00:00",
      "validFrom=${d}T00:00:00", "validUntil=${next}T00:00:00", "groups=time+dow+history")
  }
}

# ---- Scores over all folds together, and the choice ----
foreach ($task in "bikes", "subway") {
  $sets = $variantList | ForEach-Object {
    $v = $_
    "${v}:" + (($foldDays | ForEach-Object { "$Out\scored\$task\$v\$(Day $_)" }) -join "+")
  }
  Invoke-Spark "$Out\logs\pool-$task.log" (@("--class", "PoolScores", $Jar, "$Out\pooled-$task.csv") + $sets) "8g"
}
Invoke-Py @("experiments\feature_table.py", "choose", $Out, $sha)
$choice = Get-Content "$Out\choice.json" -Raw | ConvertFrom-Json

# ---- Bike thresholds: the chosen variant's fold models inside the stream ----
foreach ($i in $foldDays) {
  $d = Day $i
  $t = "$Out\thresholds\bikes\$($choice.bikes.variant)-$($choice.bikes.model)\$d"
  $in = "$Out\input\$d"
  foreach ($th in $Thresholds.Split(",")) {
    $o = "$t\t$th"
    if (Test-Path "$o\results\summary.csv") { continue }
    if (-not (Test-Path "$in\input")) {
      Invoke-Py @("experiments\freeze_day.py", $d, "1", $in, "data\server\status", "status-")
    }
    Remove-IfThere @($o)
    Invoke-Spark "$Out\logs\bikes-threshold-$d-$th.log" @("--class", "StationAlerts", $Jar, "replay", "$in\input", $info, $o,
      "filesPerBatch=60", "windowMin=20", "horizonMin=10", "low=1",
      "model=$Out\models\bikes\$($choice.bikes.variant)\$d\$($choice.bikes.model)", "threshold=$th")
    Invoke-Spark "$Out\logs\bikes-threshold-$d-$th-eval.log" @("--class", "EvaluateAlerts", $Jar, $o, "$o\results")
    Remove-IfThere @("$o\checkpoint", "$o\citywide", "$o\events")
  }
  Remove-IfThere @("$in\input")
  Say "bike thresholds $d"
}
Invoke-Py @("experiments\feature_table.py", "report", $Out)

# ---- Bike lasso, on the fold with the most training days (slow, and only a diagnostic) ----
$i = [int]($foldDays | Measure-Object -Maximum).Maximum
if (-not (Test-Path "$Out\lasso-bikes-$(Day $i).txt")) {
  Invoke-Spark "$Out\logs\bikes-lasso-$(Day $i).log" @("--class", "TrainModel", $Jar, "lasso",
    ((5..($i - 1) | ForEach-Object { $feat[$_] }) -join ","), $feat[$i], "$Out\lasso-bikes-$(Day $i).txt",
    "groups=time+dow+history") "16g"
}
Say "selection done"
