# Early Warning from Live NYC Transit Feeds with Spark Structured Streaming

John Chester | CISC 5950 Big Data Computing | Practical Project | December 2026

The report is [`paper/main.pdf`](paper/main.pdf) (source `paper/main.tex`). This README is enough on its own to reproduce every number in it.

## Summary

New York's transit systems publish live feeds that describe only the present. We use **Spark Structured Streaming** (Scala) to ask the same question of two of them: can a model scored inside the stream warn earlier or more accurately than a simple rule?

| | Citi Bike | Subway |
|---|---|---|
| Predict | a station reaches 0 bikes within 20 min | a new unplanned MTA alert on a route (one direction) within 30 min |
| Scored | every station, every minute | every route and direction, every 5 min |
| Simple rule | 2 or fewer bikes left; also a drain-rate projection | 3 or more distinct platforms of the route flagged in 15 min (a platform is flagged when no train has come for twice the scheduled gap) |
| Models | logistic regression and gradient-boosted trees (MLlib), trained in batch, scored inside the streaming operator | the same |

Structured Streaming is the one tool. MLlib is only a library the streaming job calls. Both pipelines read recorded feed files with the file source and keep per-station or per-route state with `transformWithState` (RocksDB). The subway job uses event-time timers to flag platforms where no train arrives. The same jar runs live or as an exact replay of a recording, and every number in the report comes from a replay.

**Result.** Each task is trained on Friday evening and Saturday (Dec 4–5, 2026), the model and threshold are chosen on Sunday, and the choice is scored once on Monday and Tuesday (Dec 7–8). Each choice was written down before the next step ran. On that holdout the simple rule beat the model on both tasks: for Citi Bike, the one-bike rule over boosted trees (F1 0.49 against 0.42); for the subway, three flagged platforms over boosted trees (0.23 against 0.16). The bike model still ranks risk far better (area under the precision-recall curve 0.23 against 0.03) and warns slightly earlier (median 7 minutes against 5).

## 1. Software

| | Version used |
|---|---|
| OS | Windows 11 (the scripts are PowerShell; Linux/macOS commands are given where they differ) |
| Java | 21 |
| Spark | 4.3.0, pre-built for Hadoop 3 (`SPARK_HOME` set, or `spark-submit` on `PATH`) |
| Scala / sbt | 2.13.18 / 2.0.12 (`build.sbt`, `project/build.properties`) |
| Python | 3.6 or later, standard library only, for the recorders and helper scripts (charts: 3.8+ with pandas, matplotlib, pyarrow) |
| Windows only | `winutils.exe` and `hadoop.dll` (Hadoop 3) in `%HADOOP_HOME%\bin`; the scripts put that folder on `PATH`. Streaming checkpoints fail without them |
| Memory | every job runs in local mode with `--driver-memory 6g` |

Build and test, from `final-project/`:
```powershell
sbt package      # -> target\out\jvm\scala-2.13.18\stationalerts\stationalerts_2.13-0.1-SNAPSHOT.jar
sbt test         # 15 unit tests (re-arm rule, bike features, route features)
```

## 2. Data

Neither source publishes a history of its live feed, so the data is a recording we made ourselves.

| | Citi Bike | Subway |
|---|---|---|
| Source | GBFS 2.3 `station_status.json` and `station_information.json`, `https://gbfs.lyft.com/gbfs/2.3/bkn/en/`, no key | the 8 MTA GTFS-realtime subway trip feeds and the subway alerts feed (JSON), no key; the static timetable `https://rrgtfsfeeds.s3.amazonaws.com/gtfs_subway.zip` |
| Recorder | `recorder/record_gbfs.py`: one gzipped JSON-lines snapshot of every station every 60 s, plus station information once a day | `recorder/record_subway.py`: one file per fetch of the trip feeds every 30 s; the alerts every 60 s, saved when they change |
| Output | `data/status/status-<UTC time>.jsonl.gz`, `data/station_information/` | `data/subway/trips/trips-<UTC time>.jsonl.gz`, `data/subway/alerts/` |
| Stop with | `data/STOP` or Ctrl+C | `data/STOP_SUBWAY` or Ctrl+C |
| Used here | Fri Dec 4, 2026, 2:44 pm ET to Tue Dec 8 midnight | Fri Dec 4, 5:58 pm ET to Tue Dec 8 midnight |
| License | Citi Bike Data Sharing Policy (`https://citibikenyc.com/data-sharing-policy`): usable as source material in non-commercial reports, not as a stand-alone dataset | MTA terms for data feeds (`https://www.mta.info/developers/terms-and-conditions`, updated Mar 13, 2024): free to use, and may be redistributed from a non-MTA server; item 5: do not modify or delete the data (an app may use some but not all of it) |

Both recorders write each file under a temporary name and rename it when complete, so Spark never reads a half-written file.

**Getting the recordings.** `data/` is not in git. Both recordings used in the report are shared at:

https://drive.google.com/drive/folders/1-QkFM2vC37LzmI0YgAKIYWwnoZDc8jpi

The Drive folder holds two folders, `JohnChester_CitiBike_Recording` and `JohnChester_Subway_Recording`. Download it (in Google Drive, the folder's menu → Download; Drive sends it as one or more zips, so extract those first). Below, `<bikes>` and `<subway>` are those two folders on your machine. Each has a `README.txt` with the same information as this section.

| Folder | File | Contents |
|---|---|---|
| `<bikes>` | `citibike-status-2026-12-04-Fri.zip` | 557 snapshots, from 2:44 pm ET (recording start) to midnight |
| | `citibike-status-2026-12-05-Sat.zip` … `-08-Tue.zip` | 1,432, 1,438, 1,413 and 1,425 snapshots |
| | `station_information/` | station names, locations and capacity, one file per day |
| | `SHA256SUMS.txt` | SHA-256 of every snapshot and station file |
| `<subway>` | `subway-trips-2026-12-04-Fri.zip` | 724 trip snapshots, from 5:58 pm ET (recording start) to midnight |
| | `subway-trips-2026-12-05-Sat.zip` … `-08-Tue.zip` | 2,874, 2,879, 2,879 and 2,855 trip snapshots |
| | `subway-alerts.zip` | 840 alert files, Fri 5:58 pm to Wed Dec 9 1:15 am (the folder as it stood when the holdout was scored) |
| | `subway-timetable.zip` | the MTA static timetable used (`gtfs_subway.zip`, downloaded Dec 4, unchanged) |
| | `SHA256SUMS.txt` | SHA-256 of every file inside the zips |

Each day zip holds one New York day (midnight to midnight, EST = UTC-5). Both recordings have the same two gaps over 2 minutes: about 3 minutes after 1:14 am on Sat Dec 5, and 13 minutes on Tue Dec 8 from about 7:15 to 7:28 pm.

1. From `final-project/`, unzip every zip into `data/`. This creates `data/status/`, `data/subway/trips/`, `data/subway/alerts/` and `data/subway/static/`. Then copy the station files and unpack the timetable:
   ```powershell
   Get-ChildItem <bikes>\*.zip, <subway>\*.zip | ForEach-Object { Expand-Archive $_.FullName data -Force }
   Copy-Item <bikes>\station_information data\station_information -Recurse
   Expand-Archive data\subway\static\gtfs_subway.zip data\subway\static\gtfs -Force
   ```
   On Linux/macOS: `for z in <bikes>/*.zip <subway>/*.zip; do unzip -o "$z" -d data; done; cp -r <bikes>/station_information data/; unzip -o data/subway/static/gtfs_subway.zip -d data/subway/static/gtfs`
2. Optional: check the files against the checksums (paths in each `SHA256SUMS.txt` are relative to `data/`):
   ```powershell
   cd data
   Get-Content <bikes>\SHA256SUMS.txt, <subway>\SHA256SUMS.txt | ForEach-Object { $h, $f = $_ -split '  ', 2; if ((Get-FileHash $f).Hash -ne $h.ToUpper()) { "MISMATCH $f" } }
   cd ..
   ```
   On Linux/macOS: `cd data && sha256sum -c <bikes>/SHA256SUMS.txt <subway>/SHA256SUMS.txt`. No output (PowerShell) or all `OK` means the copy is exact.

You should then have `data/status/` with 6,265 files, `data/station_information/` with 5, `data/subway/trips/` with 12,211 and `data/subway/alerts/` with 840. Sections 3 and 4 run on them with no changes. Each freeze step also writes a `MANIFEST.txt` of what it copied; Friday's bike manifest should match `results/citibike/MANIFEST-final-input.txt`.

**About the subway data.** It comes from the MTA's public feeds and is redistributed under the MTA's terms for data feeds; this project is not licensed or endorsed by the MTA, and the data is not claimed to be accurate, complete or timely. The recorder decodes each binary feed and keeps only the fields the project uses, with values as the feed gave them. The timetable is the MTA's file, unchanged.

**Recording your own.** To run on other days, record both feeds (for the subway task, only `record_subway.py` and the timetable are needed):
```powershell
python recorder\record_gbfs.py          # leave running
python recorder\record_subway.py        # leave running, in a second terminal
mkdir data\subway\static -Force
curl.exe -L -o data\subway\static\gtfs_subway.zip https://rrgtfsfeeds.s3.amazonaws.com/gtfs_subway.zip
Expand-Archive data\subway\static\gtfs_subway.zip data\subway\static\gtfs -Force
```

**Your own dates.** The scripts below use the report's dates (Fri Dec 4 to Tue Dec 8, 2026), which match the shared recordings. For a new recording, start on a Friday and change the dates in the `freeze_day.py` commands, the `from=`/`until=` arguments in `experiments\subway-model.ps1`, and the Saturday date in `experiments\train.ps1`.

**Freezing days for replay.** `experiments/freeze_day.py <first day> <days> <out dir> [<source dir> <prefix>]` copies whole New York days (midnight to midnight) into `<out dir>\input`. It sets each file's modification time from the time in its name, because Spark's file source reads files in modification-time order and copying resets those times. It then writes `<out dir>\MANIFEST.txt` with a SHA-256 per file, so you can check you replay the same files.

## 3. Reproducing the Citi Bike task

From `final-project/`. Each `.ps1` runs as `powershell -ExecutionPolicy Bypass -File <script>`; a step can run once the days it needs are recorded.

| Step | Command | Output |
|---|---|---|
| 1. Freeze Friday (557 snapshots; matches `results/citibike/MANIFEST-final-input.txt`) | `python experiments\freeze_day.py 2026-12-04 1 out\final` | `out\final\input` |
| 2. Train on Friday + Saturday (freezes Saturday, replays both with features, trains both models) | `experiments\train.ps1` | `results\citibike\model\{logistic,gbt}`, `train-summary.txt` |
| 3. Freeze Sunday | `python experiments\freeze_day.py 2026-12-06 1 out\model\sun` | `out\model\sun\input` |
| 4. Choose model and threshold on Sunday (14 replays with the model inside the stream, each scored) | `experiments\model-select.ps1` | ranked table printed; `out\model\sun\auc.txt` |
| 5. Freeze Monday + Tuesday | `python experiments\freeze_day.py 2026-12-07 2 out\holdout` | `out\holdout\input` |
| 6. Holdout, scored once: chosen rules and model, and default rules | `experiments\holdout.ps1 -Model gbt -Threshold 0.2` | `out\holdout\{chosen,default}\results\summary.csv`, `out\holdout\auc.txt` |

The single replay that steps 2–6 repeat, shown for Friday (Linux/macOS form; on Windows, `run.cmd replay` and `run.cmd evaluate` replay and score the whole `data\status` recording into `out\replay`):
```bash
JAR=target/out/jvm/scala-2.13.18/stationalerts/stationalerts_2.13-0.1-SNAPSHOT.jar
INFO=data/station_information/station_information-2026-12-04.json
spark-submit --class StationAlerts --master 'local[*]' --driver-memory 6g $JAR replay out/final/input $INFO out/replay
spark-submit --class EvaluateAlerts --master 'local[*]' --driver-memory 6g $JAR out/replay out/replay/results
```
`StationAlerts` takes `key=value` options after the out dir: `windowMin`, `horizonMin`, `minReadings`, `minSpanMin`, `low`, `rearm`, `watermarkMin`, `maxStaleMin`, `filesPerBatch`, `emitFeatures=true` (write every reading with its features, for training), and `model=<folder> threshold=<p>` (score an MLlib model inside the stream). Replace `replay <input>` with `live data/status` to run on the live recording, picking up a new snapshot every minute.

## 4. Reproducing the subway task

From `final-project/`, with `experiments\subway-model.ps1`:

| Step | Command | Output |
|---|---|---|
| 1. Scheduled gaps from the timetable, per route, platform, hour and day type (Mon, Tue–Fri, Sat, Sun) | `experiments\subway-model.ps1 -Step schedule` | `data\subway\schedule-days` |
| 2. Freeze Fri–Sun, replay with route features, train on Fri 7 pm to Sun 0:00, score every model and threshold on Sunday | `experiments\subway-model.ps1 -Step develop` | `results\subway\route-model\{logistic,gbt}`, `train-summary.txt`, `sunday\summary.txt` |
| 3. Holdout, scored once: freeze Fri–Tue, replay with the chosen model inside the stream, score Mon–Tue | `experiments\subway-model.ps1 -Step holdout -Model gbt -Threshold 0.3` | `results\subway\route-model\holdout\summary.txt` |

The replay is `SubwayDisruptions replay <trips dir> <schedule dir> <out dir>` with `routeFeatures=true` (write the 13 route features every 5 minutes) or `routeModel=<folder>` (also score the model). `SubwayRouteModel train|evaluate` labels the ticks from the alerts and fits or scores the models.

## 5. Settings that change a result

All are command-line arguments with these defaults, fixed before the results they affect were seen.

| Setting | Value |
|---|---|
| Watermark | 10 min (subway passages: 5 min) |
| Horizon | bikes 20 min, subway 30 min |
| Drain-rate rule | slope over the last 15 min, at least 3 readings over 5 min; fires if empty within 20 min (tuned on Friday: 20-min fit, 10-min horizon) |
| Low-count rule / re-arm | 2 or fewer bikes (tuned: 1) / station back to 4 or more bikes |
| Ignore stations | not installed or not renting; last report over 30 min old |
| Platform flag | gap of at least 2× the scheduled gap and at least 10 min |
| Subway rule | 3 distinct platforms of the route and direction flagged in 15 min (also scored at 8) |
| Subway labels | a new unplanned MTA alert on the route within 30 min; times with one already up are left out |
| Logistic regression | regParam 0.01, elastic net 0, standardized, 100 iterations |
| Boosted trees | 50 trees, depth 4, step 0.1, subsample 0.8, seed 42 |
| Thresholds tried | 0.05, 0.1, 0.15, 0.2, 0.3, 0.4, 0.5 |
| Periods (ET) | train Fri Dec 4 (bikes from 2:44 pm, subway from 7 pm) to Sun 0:00; choose on Sun Dec 6; holdout Mon–Tue Dec 7–8 |

**Metrics** (`EvaluateAlerts`, `SubwayRouteModel evaluate`):
- Each rule fires once per episode and re-arms when its signal clears. An alert is correct if the event follows within the horizon.
- Precision is the share of correct alerts. Recall is the share of events with an alert in the horizon before them.
- Precision and recall come with 95% Wilson intervals. Lead time is the median number of minutes from a correct alert to its event.
- Alerts too close to the end of the period to be judged are not scored for precision. Events in the first horizon of a period are not scored for recall.

**Run times** on a laptop: a one-day replay takes a few minutes, and the bike choice step (14 replays) about 30 minutes.

## 6. Checks of Structured Streaming itself

`tests\streaming-tests.ps1` (needs the live job running: `run.cmd live`) compares every output row of:
- a replay with 1 file per batch against one with 60 files per batch;
- a replay against the live run;
- a run killed after batch 9 and restarted from its checkpoint against an uninterrupted run;
- a run with snapshots injected 5 and 20 minutes late against one without them.

All four are identical (`results/streaming-tests.txt`). The first version failed three of them because `dropDuplicatesWithinWatermark` keeps an arbitrary row, not the earliest; the fix de-duplicates only repeats of the same snapshot. `tests\subway-tests.ps1` runs similar row-for-row checks on the subway job, including batch size and replay against live (`results/subway/subway-tests.txt`).

## Files

| Path | What it is |
|---|---|
| `paper/` | The report (LaTeX, `make` builds `main.pdf`) |
| `recorder/record_gbfs.py`, `recorder/record_subway.py` | The two recorders |
| `recorder/prepare_replay.py`, `experiments/freeze_day.py` | Prepare a recording for replay; write its manifest |
| `src/main/scala/StationAlerts.scala`, `Features.scala` | Citi Bike streaming job and its features |
| `src/main/scala/SubwaySchedule.scala` | Scheduled gaps from the static timetable (batch) |
| `src/main/scala/SubwayDisruptions.scala`, `SubwayRoutes.scala` | Subway streaming job: platform flags (timers) and route features |
| `src/main/scala/TrainModel.scala`, `SubwayRouteModel.scala` | MLlib training and scoring, per task |
| `src/main/scala/EvaluateAlerts.scala`, `EvaluateSubway.scala` | Batch evaluation |
| `src/main/scala/CompareOutputs.scala` | Row-for-row comparison of two runs |
| `src/test/scala/` | Unit tests |
| `experiments/` | Training, choice and holdout scripts |
| `tests/` | The streaming checks in section 6 |
| `run.cmd` | Build and run single jobs on Windows |
| `results/` | Outputs used in the report, including the trained models |
| `deploy/` | The live deployment on a small server (not needed for reproduction) |
