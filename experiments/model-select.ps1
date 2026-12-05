# John Chester | CISC 5950 Big Data Computing | Practical project | 12/5/2026
#
# Choice of the learned model and its threshold on Sunday 12/6 (PLAN.md section 5c).
# Replays the frozen day once per model (logistic, gbt) and threshold, with the MLlib model
# running inside the streaming job, scores each with EvaluateAlerts, and ranks them
# (experiments/model_table.py). Also writes the area under the precision-recall curve of
# both models' per-reading probabilities (TrainModel auc).
#
# Usage (from final-project\, after the day is complete):
#   python experiments\freeze_day.py 2026-12-06 1 out\model\sun
#   powershell -ExecutionPolicy Bypass -File experiments\model-select.ps1 -Day out\model\sun -Jar <jar>
# Needs the trained MLlib models in results\citibike\model\logistic and ...\gbt (TrainModel train).
param([string]$Day = "out\model\sun", [string]$Models = "results\citibike\model",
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
  Remove-IfThere @("$out\checkpoint", "$out\events", "$out\citywide")
}

# Per-reading probabilities: one replay that writes every reading with its features
$f = "$Day\features"
Remove-IfThere @($f)
Invoke-Spark "$f-replay.log" @("--class", "StationAlerts", $Jar, "replay", "$Day\input", $info, $f, "filesPerBatch=60", "emitFeatures=true")
Invoke-Spark "$Day\auc.log" @("--class", "TrainModel", $Jar, "auc", $f, $Models, "$Day\auc.txt")
Remove-IfThere @("$f\checkpoint", "$f\citywide")

foreach ($m in "logistic", "gbt") {
  foreach ($t in "0.05", "0.1", "0.15", "0.2", "0.3", "0.4", "0.5") {
    Invoke-ReplayEval "$Day\$m-t$t" @("model=$Models\$m", "threshold=$t")
    "{0} {1} {2}" -f (Get-Date -Format T), $m, $t
  }
}
python experiments\model_table.py $Day
if ($LASTEXITCODE -ne 0) { throw "model_table.py failed" }
