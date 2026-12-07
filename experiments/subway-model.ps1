# John Chester | CISC 5950 Big Data Computing | Phase 2b | 12/7/2026
#
# The learned subway route-alert model (PLAN.md phase 2b), step by step. From final-project\:
#
#   powershell -ExecutionPolicy Bypass -File experiments\subway-model.ps1 -Step schedule
#       calendar-day timetable -> data\subway\schedule-days
#   ... -Step develop
#       freezes Fri 12/4 to Sun 12/6 (out\subway-model\input), replays it with route features,
#       trains on Friday 7 pm to Sunday midnight, and scores both models at every threshold on
#       Sunday -> results\subway\route-model\ (train-summary.txt, sunday\summary.txt, rules.csv)
#   ... -Step holdout -Model gbt|logistic -Threshold <t>        (after Tuesday 12/8 is recorded)
#       freezes Fri 12/4 to Tue 12/8, replays it with the chosen model scored inside the
#       stream, and scores it once on Monday and Tuesday -> results\subway\route-model\holdout\
param([Parameter(Mandatory)][ValidateSet("schedule", "develop", "holdout")][string]$Step,
      [string]$Model = "", [string]$Threshold = "",
      [string]$Jar = "target\out\jvm\scala-2.13.18\stationalerts\stationalerts_2.13-0.1-SNAPSHOT.jar")
# winutils.exe and hadoop.dll must be in %HADOOP_HOME%\bin, and that folder on PATH (as in run.cmd)
if ($env:HADOOP_HOME) { $env:PATH = "$env:HADOOP_HOME\bin;" + $env:PATH }
$submit = if ($env:SPARK_HOME) { "$env:SPARK_HOME\bin\spark-submit.cmd" } else { "spark-submit.cmd" }
$results = "results\subway\route-model"
function Invoke-Spark([string]$log, [string[]]$a) {
  & $submit --master "local[*]" --driver-memory 6g @a *> $log
  if ($LASTEXITCODE -ne 0) { throw "spark-submit failed, see $log" }
}
function Invoke-Replay([string]$dir, [string[]]$extra) {
  if (Test-Path "$dir\run") { Remove-Item -Recurse -Force "$dir\run" }
  Invoke-Spark "$dir\run.log" (@("--class", "SubwayDisruptions", $Jar, "replay", "$dir\input",
    "data\subway\schedule-days", "$dir\run", "filesPerBatch=60") + $extra)
}

if ($Step -eq "schedule") {
  Invoke-Spark "out\subway-schedule-days.log" @("--class", "SubwaySchedule", $Jar,
    "data\subway\static\gtfs", "data\subway\schedule-days", "days=true")
}

if ($Step -eq "develop") {
  python experiments\freeze_day.py 2026-12-04 3 out\subway-model data\subway\trips trips-
  if ($LASTEXITCODE -ne 0) { throw "freeze_day.py failed" }
  Invoke-Replay "out\subway-model" @("routeFeatures=true")
  Invoke-Spark "out\subway-model\train.log" @("--class", "SubwayRouteModel", $Jar, "train",
    "out\subway-model\run\routes", "data\subway\alerts", $results,
    "from=2026-12-04T19:00:00", "until=2026-12-06T00:00:00")
  Get-Content "$results\train-summary.txt"
  Invoke-Spark "out\subway-model\sunday.log" @("--class", "SubwayRouteModel", $Jar, "evaluate",
    "out\subway-model\run\routes", "data\subway\alerts", $results, "$results\sunday",
    "from=2026-12-06T00:00:00", "until=2026-12-07T00:00:00")
  Get-Content "$results\sunday\summary.txt"
}

if ($Step -eq "holdout") {
  if (-not $Model -or -not $Threshold) { throw "-Model and -Threshold (the Sunday choice) are required" }
  python experiments\freeze_day.py 2026-12-04 5 out\subway-holdout data\subway\trips trips-
  if ($LASTEXITCODE -ne 0) { throw "freeze_day.py failed" }
  Invoke-Replay "out\subway-holdout" @("routeModel=$results\$Model")
  Invoke-Spark "out\subway-holdout\holdout.log" @("--class", "SubwayRouteModel", $Jar, "evaluate",
    "out\subway-holdout\run\routes", "data\subway\alerts", $results, "$results\holdout",
    "from=2026-12-07T00:00:00", "until=2026-12-09T00:00:00", "thresholds=$Threshold")
  Get-Content "$results\holdout\summary.txt"
}
