# John Chester | CISC 5950 Big Data Computing | Practical project | 12/5/2026
#
# Trains the learned model on Friday 12/4 and Saturday 12/5 (PLAN.md section 5c):
#   1. freezes Saturday's snapshots into out\model\sat\input (Friday's are out\final\input)
#   2. replays both days with emitFeatures=true (every reading with its features)
#   3. TrainModel train on both -> results\citibike\model\logistic, ...\gbt, train-summary.txt
#
# Usage (from final-project\, after Saturday is complete, i.e. after midnight):
#   powershell -ExecutionPolicy Bypass -File experiments\train.ps1 -Jar <jar>
param([string]$Models = "results\citibike\model",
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

python experiments\freeze_day.py 2026-12-05 1 out\model\sat
if ($LASTEXITCODE -ne 0) { throw "freeze_day.py failed" }

$days = @(@("out\final\input", "out\model\fri"), @("out\model\sat\input", "out\model\sat\features"))
foreach ($d in $days) {
  $in, $out = $d
  Remove-IfThere @($out)
  Invoke-Spark "$out-replay.log" @("--class", "StationAlerts", $Jar, "replay", $in, $info, $out, "filesPerBatch=60", "emitFeatures=true")
  Remove-IfThere @("$out\checkpoint", "$out\citywide")
  "{0} replayed {1}" -f (Get-Date -Format T), $in
}
Invoke-Spark "out\model\train.log" @("--class", "TrainModel", $Jar, "train", "out\model\fri,out\model\sat\features", $Models)
Get-Content "$Models\train-summary.txt"
