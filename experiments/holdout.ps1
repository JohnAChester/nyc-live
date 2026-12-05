# John Chester | CISC 5950 Big Data Computing | Practical project | 12/5/2026
#
# The holdout, Monday 12/7 and Tuesday 12/8, scored once (PLAN.md sections 5b and 5c):
#   run "chosen":  the drain-rate and baseline settings chosen in 5b, and the model chosen in 5c
#   run "default": drain rate window 15 / horizon 20 (fixed rule), baseline at 2 bikes
#   features:      every reading, for the area under the precision-recall curve (TrainModel auc)
# Scoring always uses a 20-minute horizon; -DrainHorizon only changes when the drain rule alerts.
#
# Usage (from final-project\, after Tuesday is complete):
#   python experiments\freeze_day.py 2026-12-07 2 out\holdout
#   powershell -ExecutionPolicy Bypass -File experiments\holdout.ps1 -Model gbt -Threshold 0.2 -Jar <jar>
param([Parameter(Mandatory = $true)][string]$Model, [Parameter(Mandatory = $true)][string]$Threshold,
      [string]$DrainWindow = "20", [string]$DrainHorizon = "10", [string]$Low = "1",
      [string]$Day = "out\holdout", [string]$Models = "results\citibike\model",
      [string]$Jar = "target\out\jvm\scala-2.13.18\stationalerts\stationalerts_2.13-0.1-SNAPSHOT.jar")
# winutils.exe and hadoop.dll must be in %HADOOP_HOME%\bin, and that folder on PATH (as in run.cmd)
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
function Invoke-ReplayEval([string]$out, [string[]]$extra) {
  Remove-IfThere @($out)
  Invoke-Spark "$out-replay.log" (@("--class", "StationAlerts", $Jar, "replay", "$Day\input", $info, $out, "filesPerBatch=60") + $extra)
  Invoke-Spark "$out-eval.log" @("--class", "EvaluateAlerts", $Jar, $out, "$out\results")
}

Invoke-ReplayEval "$Day\chosen" @("windowMin=$DrainWindow", "horizonMin=$DrainHorizon", "low=$Low",
  "model=$Models\$Model", "threshold=$Threshold")
Invoke-ReplayEval "$Day\default" @()
$f = "$Day\features"
Remove-IfThere @($f)
Invoke-Spark "$f-replay.log" @("--class", "StationAlerts", $Jar, "replay", "$Day\input", $info, $f, "filesPerBatch=60", "emitFeatures=true")
Invoke-Spark "$Day\auc.log" @("--class", "TrainModel", $Jar, "auc", $f, $Models, "$Day\auc.txt")
Get-Content "$Day\chosen\results\summary.csv", "$Day\default\results\summary.csv", "$Day\auc.txt"
