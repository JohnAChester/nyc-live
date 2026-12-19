# John Chester | CISC 5950 Big Data Computing | nyc-live | 12/19/2026
#
# Ways to turn scores into alerts (AlertPolicy.scala), for the inputs feature-select.ps1 chose:
# each day of 12/12-12/17 with its own fold's model, next to the rules with the same options.
# policy_table.py compares them. Never reads Fri 12/18 or later: those are the test days.
param([string]$Jar = "out\features\policies.jar", [string]$Select = "out\features\select",
      [string]$Out = "out\features\policies")
$ErrorActionPreference = "Stop"
if ($env:HADOOP_HOME) { $env:PATH = "$env:HADOOP_HOME\bin;" + $env:PATH }
$submit = if ($env:SPARK_HOME) { "$env:SPARK_HOME\bin\spark-submit.cmd" } else { "spark-submit.cmd" }
function Invoke-Spark([string]$log, [string[]]$a) {
  $ErrorActionPreference = "Continue"
  & $submit --master "local[*]" --driver-memory 6g @a *> $log
  if ($LASTEXITCODE -ne 0) { throw "spark-submit failed, see $log" }
}
New-Item -ItemType Directory -Force "$Out\logs" | Out-Null
$c = Get-Content "$Select\thresholds.json" -Raw | ConvertFrom-Json
foreach ($i in 12..17) {
  $d = "2026-12-$i"
  $feat = if ($i -le 15) { "out\learning\bikes\days\$d\features" } else { "out\features\days\$d\features" }
  if (-not (Test-Path "$Out\bikes-$d.csv")) {
    Invoke-Spark "$Out\logs\bikes-$d.log" @("--class", "BikePolicies", $Jar, $feat,
      "$Select\models\bikes\$($c.bikes.variant)\$d\$($c.bikes.model)", "$Out\bikes-$d.csv")
  }
  if (-not (Test-Path "$Out\subway-$d.csv")) {
    Invoke-Spark "$Out\logs\subway-$d.log" @("--class", "SubwayRouteModel", $Jar, "evaluate", "out\learning\subway\run\routes",
      "out\features\alerts", "$Select\models\subway\$($c.subway.variant)\$d", "$Out\eval\$d", "from=${d}T00:00:00",
      "until=2026-12-$($i + 1)T00:00:00", "policies=$Out\subway-$d.csv")
  }
  "{0} {1}" -f (Get-Date -Format T), $d
}
& python experiments\policy_table.py $Select $Out
if ($LASTEXITCODE -ne 0) { throw "policy_table.py failed" }
