# NYC Live: Plan

John Chester | Planned 12/4/2026

A live view of NYC transit problems, built in three phases. Phase 1 is the CISC 5950 Big Data Computing practical project (presentation 12/9/2026) and stands on its own. Phases 2 and 3 build on it afterwards.

| Phase | What | When | Done means |
|---|---|---|---|
| **1. Citi Bike early warning** (course project) | Spark Structured Streaming predicts which stations will run empty in the next 20 minutes, from a recording of the live feed | 12/4 (today) | Report in `README.md`, results reproduced by replay |
| **2. Subway delays + bikes** | Detect subway disruptions as they form, check against MTA alerts, and measure their effect on nearby bike docks | First version 12/4 (report: `SUBWAY.md`); more weekdays after 12/9 | Detector scored against MTA alerts; disruption → dock-drain effect measured |
| **3. Personal site** | The hero map shows live disruptions and draining docks | After phase 2 | Live overlay on the deployed site, with a graceful fallback |

Phases 2 and 3 are summarized at the end of this file. Sections 1–9 are phase 1.

# Phase 1: Early Warning for Empty Citi Bike Stations

## The assignment, and where each part is covered

| Requirement | How this project meets it | Section |
|---|---|---|
| Choose one Spark tool | **Spark Structured Streaming** (Spark 4.3.0, Scala 2.13) | 1 |
| A use case of the type the tool is for, with a dataset that has no permission issues | Warn rebalancing crews about stations about to run out of bikes, from the live Citi Bike GBFS feed, recorded by us | 2, 3 |
| Complete analysis in Scala | One Structured Streaming job (Scala), plus a small batch evaluation job (Scala) | 4, 5 |
| Report detailed enough to reproduce | `final-project/README.md` with versions, recording, commands and every parameter | 7 |
| Conclusion and first-hand evaluation of the tool | Report sections "Conclusion" and "Experience with Structured Streaming" | 7 |
| (Optional) cluster run | Same jar on the HW4 GCloud cluster under YARN | 6 |

## 1. Tool

**Spark Structured Streaming.** It is part of `spark-sql`, so `build.sbt` is the same as HW3/HW4 (Spark 4.3.0, Scala 2.13.18, `provided`).

Why this tool fits: the question can only be answered while it is happening. A warning that a station will be empty in 15 minutes is useless an hour later. The job needs event-time windows, per-station state, late-data handling and crash recovery, which are what Structured Streaming provides. The data volume is small (about 40 station updates per second), so the report will say plainly that Spark's scale-out is unused here; the streaming semantics are the reason to use it.

## 2. Use case

Citi Bike stations run empty (no bikes to rent) or full (no docks to return to). Crews drive trucks to rebalance them, and they need warning before a station empties, not after. On a weekday afternoon about 270 of the ~2,500 stations are empty at once, so this is a frequent, real problem.

**Question:** from the live station feed, can we predict which stations will run empty in the next 20 minutes, early enough to act, and more accurately than a simple "2 or fewer bikes left" rule?

## 3. Dataset

**Source:** Citi Bike's public GBFS feeds (no key, no signup):
- `https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json`: bikes, e-bikes, free docks, disabled bikes/docks, renting/returning flags and `last_reported` for each station. Refreshed every 60 s (`ttl: 60`), about 1 MB.
- `https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_information.json`: name, latitude/longitude and capacity per station. Fetched once at the start.

Checked 12/4/2026: 2,519 stations, feed 5 s old when fetched, half of the stations had reported within the last 57 s.

**Permission (checked 12/4/2026, https://citibikenyc.com/data-sharing-policy):** the Citi Bike Data License Agreement (Lyft Bikes and Scooters, LLC) grants a license to access, analyze, copy, modify and distribute the data "for any lawful purpose". Two limits apply to us:
- **(b)** the data may not be published or distributed "as a stand-alone dataset", but may be included "as source material ... in analyses, reports, or studies published or distributed for non-commercial purposes".
- **(g)/(h)** we may not state or imply that Citi Bike, Lyft or Citigroup endorses or is affiliated with the project, or use their logos.

We access the data only through the public GBFS feed, the interface Citi Bike provides (clause (c)). The report quotes clause (b) and says it is not affiliated with or endorsed by Citi Bike.

**Recording (we make the dataset):** Citi Bike publishes no history of station status, so we record it ourselves.

`recorder/record_gbfs.py` (Python 3, standard library only):
- Every 60 s, fetch `station_status.json`.
- Keep only the fields we use: `station_id`, `num_bikes_available`, `num_ebikes_available`, `num_docks_available`, `is_installed`, `is_renting`, `is_returning`, `last_reported`, plus `fetched_at` (when we fetched it).
- Write one gzipped JSON-lines file per fetch, named by fetch time: `data/status/status-20261204T194432Z.jsonl.gz`. Write it under a name starting with "." and rename it when complete, so Spark never reads a half-written file. Skip a fetch whose feed `last_updated` is unchanged.
- Log failures and keep going. Gaps are recorded in a log the report can cite.
- Size (measured): about 62 KB per gzipped snapshot, so about 90 MB per day.

Where it runs: on the laptop by default. It can run on the always-on Lightsail box instead (a few MB of memory, no effect on Lumbr), so recording continues if the laptop sleeps.

**Target recording window:** start by early afternoon 12/4 and record through at least 9 pm, covering the 5–7 pm evening rush. Keep it running overnight and through Monday 12/7's rush if possible, for a second weekday to test on.

**Published dataset:** the recording is shared only as source material for this non-commercial report: in the project repo (or a release attached to it) together with the code and report, never as a separate dataset. Also published: `station_information.json` as fetched, with its date, and `MANIFEST.txt` (file count, gaps, SHA-256 per file).

## 4. Analysis: the Streaming job (`src/main/scala/StationAlerts.scala`)

Input: a folder of recorded files, read as a **file stream source** (`spark.readStream.schema(...).json(dir)`). The same job runs:
- **Live:** pointed at the folder the recorder writes to, with a 1-minute trigger.
- **Replay:** pointed at a finished recording, with `Trigger.AvailableNow`. It processes everything there and then stops. Every result in the report comes from replay, so it can be reproduced exactly.

Steps:
1. **Parse.** Event time = the snapshot's time (`feed_last_updated`). Not `last_reported`: the feed changes bike counts without changing it (see REVIEW.md #1). Drop stations that are not installed, not renting, or have not reported in over 30 minutes (some dead stations report timestamps from years ago).
2. **Remove repeats.** A station that has not sent a new report appears unchanged in the next fetch. `dropDuplicatesWithinWatermark("station_id", "last_reported", "bikes", "ebikes", "docks")` with a 10-minute watermark on snapshot time.
3. **Track each station's drain rate.** Per-station state with `transformWithState` (Spark 4 API; fall back to `flatMapGroupsWithState` if it fights us). Keep the last 15 minutes of (time, bikes available). On each update compute:
   - drain rate in bikes per minute, from the oldest to the newest reading in the window
   - projected minutes until empty = bikes now ÷ drain rate
4. **Alert.** If the station has at least 1 bike, is draining, and is projected to empty within **20 minutes**, emit an alert: station, time, bikes left, rate, projected minutes. Emit one alert per episode; the station must climb back above 3 bikes before it can alert again.
5. **Citywide activity over a sliding window.** Bikes taken out and bikes returned across the city (from decreases and increases between consecutive readings), in 15-minute windows moving every 5 minutes. This shows the rush hour.
6. **Outputs** (Parquet): `out/<mode>/events/` (changes and alerts) and `out/<mode>/citywide/`, checkpoints in `out/<mode>/checkpoint/`. `EvaluateAlerts` writes the CSVs for the report.

Settings used for `transformWithState`: RocksDB state store (`spark.sql.streaming.stateStore.providerClass` = RocksDB provider), which this API requires.

All parameters (15-minute window, 20-minute threshold, 3-bike re-arm, 10-minute watermark) are command-line arguments with these defaults, and the report lists them.

## 5. Evaluation (`src/main/scala/EvaluateAlerts.scala`, batch)

After a replay, check the alerts against what actually happened in the recorded readings.

- **Empty-out event:** a station goes from at least 1 bike to 0.
- **Hit:** an alert followed by that station emptying within 20 minutes.
- **Precision:** hits ÷ all alerts.
- **Recall:** empty-outs that had an alert in the 20 minutes before ÷ all empty-outs.
- **Lead time:** minutes from alert to empty-out, for hits (median and distribution).
- **Baseline to beat:** "alert when 2 or fewer bikes are left", scored the same way.
- **Breakdown:** by hour of day, to show whether it does better at rush hour.

Also report: number of stations, readings, empty-outs, and alerts in the recording.

**Causes of changes and refills (added 12/4/2026 ~4:30 pm, before any evening results).** Each change in a station's bike count is labeled by what else changed in the same minute (`refillMin = 5`):

| Cause | Bikes available | Other fields |
|---|---|---|
| `reactivated` | up | disabled bikes down by at least half as many |
| `disabled` | down | disabled bikes up by at least half as many |
| `van_refill` | up by `refillMin`+ | free docks down by at least half as many |
| `van_pickup` | down by `refillMin`+ | free docks up by at least half as many |
| `large_other` | up or down by `refillMin`+ | neither of the above |
| `riders` | anything smaller | (rider pickups and returns, docked or not) |

Uses:
- The main scoring is repeated on **rider-caused empty-outs** only (cause `riders`): a station emptied because its bikes were disabled, or by a van, is not a demand problem the rule can foresee.
- **Rescued alerts:** an alert that didn't come true, but where a **van refill** followed within 20 minutes. A crew acted, so it isn't plainly a false alarm. Reported separately, never added into the headline precision. Reactivations in that time are counted separately as context only (changed ~5 pm: reactivations turned out to be frequent status flips, about 1,200 in 2.5 hours, versus 7 van refills).
- **Time stations stay empty,** and what ended it (riders, refill, reactivation).
- **Refills per hour** and bikes moved by vans vs riders, citywide (also in the streaming window query).
- Later check: December 2026 trip data (published early January) shows which increases trips can't explain.

**Tests of the tool itself** (results go in the experience section):
- **Replay = live:** the alerts from the live run on 12/4 match a replay of the same recording.
- **Crash recovery:** stop the replay partway, restart from the checkpoint, and confirm the outputs equal an uninterrupted run (no lost or duplicated alerts).
- **Late data:** add a file with readings older than the watermark and confirm they are dropped.
- **Speed:** processing time per batch and rows per second, from `StreamingQueryProgress`.

## 5b. Parameter sweep with a holdout (fixed 12/5/2026 ~1:30 am, before any sweep run)

The main results use the parameters fixed above. The sweep asks whether other settings would have done better, without choosing them on the data they are scored on.

**Swept, the drain-rate rule (32 settings):**

| Parameter | Values | Default |
|---|---|---|
| `windowMin`: minutes of history the drain rate is fitted over | 10, 15, 20, 30 | 15 |
| `horizonMin` (StationAlerts): alert when projected to empty within this many minutes | 10, 15, 20, 30 | 20 |
| `minReadings` / `minSpanMin`: data needed to fit a rate | 3 / 5, 5 / 10 | 3 / 5 |

**Swept, the baseline (3 settings):** `low`, alert at this many bikes or fewer: 1, 2, 3 (default 2). Both rules get tuned, so the comparison stays fair.

**Not swept:**
- The **task**: EvaluateAlerts' `horizonMin` stays 20, so a hit is still an empty-out within 20 minutes whatever the alert threshold.
- `rearm` 4, `watermarkMin` 10, `maxStaleMin` 30 and `refillMin` 5.

**Amended 12/5/2026 ~3 am, before any sweep run:** the drain-rate rule re-armed whenever its station had `rearm` bikes, so it fired again at every reading while its projection held (found after the main results; README section 6). It now also waits for its projection to clear (`Armed.next`, tested in `src/test/scala/ArmedTest.scala`). The sweep, the default drain-rate setting it is compared with, and the holdout all use the fixed rule. The baseline is unchanged.

**Periods:**
- **Development: Friday 12/4**, scored 3:04 pm (after the 20-minute warm-up) to midnight, on the frozen copy in `out/final/input`.
- **Holdout: Monday 12/7 and Tuesday 12/8**, whole days, if the recording runs through them; weekday against weekday.
- If Monday and Tuesday aren't recorded, the fallback holdout is Saturday 12/5. It would be reported as a weekend, which is a harder test.

**Choice:**
- On development, for each rule, the setting with the highest **F1** (precision and recall over all empty-outs), ties broken by the higher median lead.
- The chosen drain-rate setting, the default drain-rate setting and the chosen baseline are then scored **once** on the holdout: precision, recall, F1, median lead and the share of alerts with 10+ minutes of warning, with Wilson intervals.

**Running it:** replays use `filesPerBatch=60`. The streaming tests showed identical output at 1 and 60 files per batch, and 60 is about 20 times faster.

## 5c. A learned model (12/5/2026; final form ~1 pm, before Saturday's or the holdout's data was looked at)

The rules' thresholds were chosen by hand. This asks whether a model trained with Spark MLlib on the same signals does better, judged on the same holdout as 5b. The course is about the tool, so the model is kept simple; the Spark side is that MLlib trains it in batch and the trained model then runs inside the streaming job's stateful operator.

**Periods:**
- **Development: Friday 12/4 to Sunday 12/6.** Training on Friday and Saturday; the model type and threshold are chosen on Sunday. Anything may be changed while developing.
- **Holdout: Monday 12/7 and Tuesday 12/8** (as in 5b), scored once, after everything is frozen and committed.

**Task (unchanged):** at each station reading with 1 or more bikes, will the station have an empty-out within the next 20 minutes? Alerts are scored by `EvaluateAlerts` exactly like the two rules.

**Features**, computed by the streaming job (`StationTracker`) at every reading from the station's last 30 minutes of readings, the same way live and in replay (`Features.scala`, unit-tested in `FeaturesTest.scala`):

| # | Feature | # | Feature |
|---|---|---|---|
| 1 | bikes | 9 | change in bikes over the last 5 min |
| 2 | e-bikes | 10 | ...over the last 15 min |
| 3 | free docks | 11 | ...over the last 30 min |
| 4 | disabled bikes | 12 | projected minutes to empty (15-min fit), capped at 120 |
| 5 | share of the station's spaces holding an available bike | 13 | number of bike-count changes in the last 15 min |
| 6 | drain rate fitted over 5 min | 14 | minutes since the last bike-count change (30 if none in the history) |
| 7 | ...over 15 min | 15 | fewest bikes in the last 30 min |
| 8 | ...over 30 min | | |

Fits need 3 readings covering at least half the window, otherwise the rate is 0. No time of day, neighbor or subway features.

**Label:** 1 if the station has an empty-out within the next 20 minutes, counted as `EvaluateAlerts` counts them: a drop to 0 after the station has had 4+ bikes since its previous empty-out. A 0 → 1 → 0 bounce right after an empty-out is not a new one, so readings in it are negatives.

**Training (batch, `TrainModel`):** readings from 20 minutes after each replay's first snapshot to 20 minutes before its last, Friday and Saturday together. Two MLlib models, settings fixed here: logistic regression (`regParam` 0.01, standardized features, 100 iterations) and gradient-boosted trees (50 trees of depth 4, step 0.1, subsampling 0.8, seed 42). No class weights; the alert threshold handles the imbalance.

**Scoring in the stream:** `StationAlerts model=<MLlib model folder>` loads the saved model on the driver; the stateful processor calls MLlib's `predictProbability` at each reading. `TrainModel auc` checks that these probabilities equal MLlib's batch `transform`. Rule `model` alerts when the probability reaches threshold *t* and re-arms like the fixed drain-rate rule: 4+ bikes and the probability below *t*.

**Choice, on Sunday 12/6:** replay Sunday with each model at *t* = 0.05, 0.1, 0.15, 0.2, 0.3, 0.4, 0.5 (`experiments/model-select.ps1`); pick the model and *t* with the highest alert F1, ties broken by the higher median lead.

**Choice, made 12/7/2026 ~12:35 pm** (`out/model/sun`, `sun-select.log`): gradient-boosted trees at *t* = 0.2: F1 0.334 (precision 0.28, recall 0.42, median lead 7 min), tied on F1 with *t* = 0.3 (median lead 5 min). Area under the precision-recall curve on Sunday: 0.152 for the trees, 0.078 for logistic regression, 0.025 for fewer bikes. Holdout: `experiments\holdout.ps1 -Model gbt -Threshold 0.2`, after Tuesday is recorded.

**Holdout:** the chosen model, the three 5b settings and the default rules, scored once on Monday and Tuesday (`experiments/holdout.ps1`):
- **Primary:** F1, precision and recall with Wilson intervals, as for the rules; the main comparison is the model against the tuned baseline (alert at 1 bike, if 5b still picks it).
- **Secondary, for every rule:** `recall_10min`, the share of empty-outs warned of 10+ minutes ahead (F1 alone favors late alerts); median lead; results by hour (the model has seen mornings only on Saturday); the area under the precision–recall curve of the per-reading probabilities, next to two simple scores (fewer bikes now, fewest bikes in 30 minutes).
- **Paired check:** for each empty-out, which of model and baseline caught it (McNemar's test).

**Corrections made while developing (12/5/2026), each applying to every rule:**
- The label first counted any 0 within 20 minutes, including 0 → 1 → 0 bounces the scorer doesn't count; two thirds of the positives were such bounces.
- `EvaluateAlerts` started every station armed, while the rules arm a station only if it starts with 4+ bikes. Empty-outs at stations that started low and never got back to 4 counted as misses no rule could catch (239 of 694 on Friday). The scorer now arms stations the same way; the Friday results and the 5b sweep are rescored with it.
- The first version exported each model to a text file evaluated by hand-written code; the processor now calls the MLlib model itself.

## 6. Optional: run on the HW4 cluster under YARN

Only if the professor wants a cluster run. It is quick because HW4 already has the scripts: `create-vms.sh`, `setup-cluster.sh` and `deploy-cluster.sh` build a 3-node GCloud cluster (c4a-standard-2, ARM, Ubuntu 24.04) with Hadoop 3.4.2 (HDFS + YARN) and Spark 4.3.0. `run-job.sh` puts the data and jar in HDFS and runs `spark-submit --master yarn --deploy-mode cluster`.

Changes from HW4:
1. Copy `hw4/scripts/` to `final-project/scripts/` and change the jar, class name and HDFS folder (`/user/<you>/final`).
2. **Upload** the recording (the gzipped files) instead of the retail CSV. `hdfs dfs -put` the folder.
3. **Paths** for input, outputs and the checkpoint all become `hdfs://<master>:9000/...`, because under YARN the driver runs on a worker and must reach them from there. The job already takes them as arguments.
4. Run in **replay** mode (`Trigger.AvailableNow`), so the job finishes and `spark-submit` returns, like a batch job.
5. **Check:** copy the alerts back from HDFS and compare them with the laptop run. They should be identical.
6. Delete the VMs afterwards (`gcloud compute instances delete`) so they don't keep costing money.

Things to watch:
- Spark's file source reads `.gz` files directly; no unzipping needed.
- RocksDB state store ships native libraries for Linux ARM (aarch64), so it should work on the c4a VMs. Check this first if the YARN run fails.
- If the HW4 VMs were deleted, `deploy-cluster.sh 2` rebuilds the cluster in about 15–20 minutes.

Estimate: about 1 hour, most of it cluster setup.

## 7. Report (`final-project/README.md`)

Short and complete, in the same style as HW3/HW4.

1. **Summary:** the question, the answer, one headline number (precision/recall/lead time against the baseline).
2. **Setup to reproduce:** Java, Spark, Scala, sbt and Python versions; how to run the recorder; the recording's date range, file count and gaps; exact `sbt package` and `spark-submit` commands for replay; every parameter.
3. **Data:** source URLs, license, fields used, the cleaning rules and counts after each.
4. **Method:** the steps in section 4, briefly, with the key code fragments.
5. **Results:**
   - precision / recall / lead time table, model against baseline
   - chart: citywide bikes out and returned per 15 minutes over the recording (rush hour)
   - chart: one station's bike count over time with its alert and empty-out marked
   - by-hour breakdown
6. **Conclusion:** does tracking the drain rate warn crews early enough to matter?
7. **Experience with Structured Streaming:** what worked well (windows, watermarks, checkpoints, same code live and replay), what was awkward (per-station state API, file-source quirks, weight and startup cost for ~40 rows/s), the tests in section 5, and how it would scale to every bike-share system that publishes GBFS.
8. **(Optional) YARN run:** the commands and confirmation that the output matched.

Charts are made in Python from the CSV outputs; Spark doesn't draw charts.

## 8. Folder layout

```
final-project/
  PLAN.md                  this file
  README.md                the report
  build.sbt, project/      sbt project (copied from hw4)
  src/main/scala/
    StationAlerts.scala    streaming job
    EvaluateAlerts.scala   batch evaluation
  recorder/record_gbfs.py  feed recorder
  data/                    the recording (gzipped) and station_information.json
  scripts/                 run scripts; cluster scripts if the YARN run happens
  charts/make_charts.py    charts from the CSV outputs
  results/                 outputs, logs, charts
```

## 9. Schedule for today (12/4)

| When | Work |
|---|---|
| First, ASAP | Write and start the recorder (about 30 min). It must be running before the 5–7 pm rush. |
| Early afternoon | sbt project; parsing, de-duplication, citywide windows, tested on the first hour of recording |
| Afternoon | Per-station state and alerts; run it live during the rush |
| Evening, after the rush | Replay the full recording; evaluation job; tool tests (recovery, late data) |
| Evening | Charts and report |
| If wanted | YARN run (about 1 hour) |

Before 12/9: slides (5–7) and a dry run.

## Open questions

- Does the professor want a cluster run? (Email sent; section 6 is ready either way.)

## Phase 1 choices that make phases 2 and 3 easier

Small decisions now so later phases add to phase 1 instead of rewriting it:
- **Recorder stays generic:** one file per fetch, written atomically, gzipped JSON lines with `fetched_at`. The subway recorder in phase 2 uses the same layout in its own folder.
- **Input and output paths are arguments,** so the same job reads a recording, a live folder or HDFS.
- **Alerts have a stable, simple schema** (station, time, bikes left, rate, projected minutes). Phase 3 publishes exactly these to the site.
- **Outputs are written through one function,** so phase 3 can add a `foreachBatch` sink that writes to Redis without touching the analysis.
- **Station coordinates are kept** with each alert (from `station_information`), which phase 2 needs to match docks to subway stations.

---

# Phase 2: Subway delays and their effect on bikes (started 12/4)

**Question:** can we see a subway disruption forming from the live feeds before the MTA announces it, and when one happens, do the bike docks near the affected stations empty faster than usual?

**Data:**
- MTA GTFS-realtime subway feeds (8 feeds by line group, protobuf, no key), every 30 s: trip updates with predicted arrival times per station.
- MTA subway service alerts feed (GTFS-realtime alerts, JSON version available): the official announcements, used as ground truth.
- Static subway GTFS and the station-complex coordinates, already used by `personal_site/scripts/build-subway-graph.py`.
- The phase 1 Citi Bike recording and job.

**Work:**
1. **Recorder:** add the subway feeds to the recorder. Decode protobuf to JSON lines with the `gtfs-realtime-bindings` library (Python, or Java from Scala). Same file layout as phase 1.
2. **Normal gaps between trains:** from a few days of recording, the typical gap between trains for each station, direction and hour. A batch job, saved as a lookup table.
3. **Disruption detector (Streaming):** per station and direction, track the gap since the last train. Flag a disruption when it passes about 2× normal, and group neighboring flagged stations into one incident per line segment.
4. **Check against MTA alerts:** match incidents to official alerts by line and time. Report precision, recall, and how many minutes before the official alert the detector noticed.
5. **Link to bikes:** docks within about 400 m of each subway station (computed once from coordinates). During an incident, compare those docks' drain rate with their normal rate for that hour (phase 1's state, plus `personal_site/src/data/citibike-activity.json` as the baseline). A stream-stream join of incidents and dock readings in event time.

**Risks:** protobuf decoding (allow an hour); the MTA's trip IDs don't always match the schedule, which is why the detector uses gaps between trains instead of delay against the timetable; a real disruption has to happen during the recording (several weekdays of recording makes that near certain).

**Done when:** the detector is scored against MTA alerts on at least 3 weekdays of recording, and the bike effect is measured with a comparison to normal hours.

## Phase 2 status (started early, 12/4/2026 ~6 pm)

Built end to end on 12/4; the report is `SUBWAY.md`. What changed from the plan above:
- **Recorder** (`recorder/record_subway.py`): a ~100-line standard-library protobuf decoder instead of `gtfs-realtime-bindings`, so the recorder still needs nothing installed. 8 feeds every 30 s (~48 KB per snapshot, ~140 MB/day) and the alerts feed every 60 s (only when changed). Recording since 5:58 pm ET on 12/4.
- **Normal gaps** come from the **static schedule** (`SubwaySchedule`, weekday service: median scheduled gap per route, platform and hour), not from days of recording, so the detector works from the first day. Days of recording can replace it later.
- **Train passages** are inferred from each train's list of upcoming stops: a stop that drops off the front has been passed (time clamped between the two snapshots, so within ~30 s).
- **Overdue detection uses event-time timers** (`transformWithState`, `TimeMode.EventTime`): a disruption is the absence of trains, so there is no input row to react to.
- **Bike link:** a stream-stream join of flags with Citi Bike changes at docks within 400 m (query 4, live), plus a batch comparison against the hour before and against all docks citywide (`EvaluateSubway`). The site's monthly hourly profile (`citibike-activity.json`) was not used: the city-wide control at the same minutes is a fairer baseline for one evening.
- **License (MTA, checked 12/4/2026, https://www.mta.info/developers/terms-and-conditions, updated Mar 13 2024):** free to use. Item 5 says not to modify the data, and our recording is a decoded subset, so **the subway recording is not published**; the repo has the recorder to make one. No implied MTA endorsement (item 2), no MTA logos or map artwork.

**Pre-registered parameters (fixed 12/4 ~6:15 pm, before any episode was seen):**

| Parameter | Value | Meaning |
|---|---|---|
| `factor`, `minGapMin` | 2.0, 10 | a platform is overdue when the gap since the last train reaches 2x the scheduled headway, and at least 10 min |
| `minStations` | 3 | an incident window needs overdue flags at 3+ platforms of one route and direction |
| windows | 15 min, sliding 5 | incident windows |
| `mergeGapMin` | 15 | incident windows less than 15 min apart are one episode |
| `matchBeforeMin`, `matchAfterMin` | 30, 30 | an episode matches an alert on its route if it ends after 30 min before the alert is created and is detected before the alert ends (+15 min, added later); an alert counts as detected if an episode overlaps 30 min either side of its creation |
| `warmupMin` | 30 | the first 30 min are not scored (no previous train to measure from) |
| `radiusM`, `preMin` | 400, 60 | docks within 400 m; compared with the 60 min before detection |

Ground truth: MTA alerts whose type does not start with "Planned" and is not informational (Boarding Change, Station Notice, Extra Service, Special Schedule). Planned-work alerts explain episodes but are not counted as detections.

**Added after the table above** (details and times in `SUBWAY.md`, "What was fixed in advance and what wasn't"):
- Alerts with a `:planned_work:` id are planned work, whatever their type.
- Precision also allows an episode detected up to 15 min after an alert ended, in either direction.
- Recall drops alerts created in the last 30 min of a scored period.
- `passageWatermarkMin=5`: passages are processed in event-time order (ordering fix, 12/4 ~9:20 pm).

**Pre-registered holdout (fixed 12/4 21:15 New York time, before any episode starting after 20:27 was scored):**
- **Rule:** `minPlatforms=8`. An episode counts once its 8th distinct platform becomes overdue, and is detected then.
- **Periods** (`strictStart=true`: an episode belongs to the period it starts in): development is episodes starting 18:28:20–20:26:58; holdout is episodes starting from 20:27:00.
- **Comparison:** the rule against the baseline (`minPlatforms=1`), on precision, recall and lead time, scored once on the holdout.
- **Result:** the rule's development gain did not replicate, so the baseline stays.
- **Scoring corrections of 12/5:** the corrections changed how the holdout was scored after it was first scored, and were applied to both rules alike. `SUBWAY.md` gives both scorings.

## Phase 2b: A learned route-alert model (fixed 12/7/2026 ~11:45 am, before any route features were computed)

The detector's rule (3+ platforms overdue in 15 minutes) is a hand-picked threshold, like the bike rules. Phase 1's model (5c) was not repeated for the subway because one evening had about 15 unplanned incidents. The recording now covers Friday 6 pm to Monday, with 148 unplanned incidents created in it (counted 12/7 from the alert files only; no route features or episodes were looked at).

**Question:** every 5 minutes, for each route and direction, how likely is the MTA to post a new unplanned alert on that route within 30 minutes? Does a model trained with MLlib on features of the feed beat the detector's rule, scored the same way?

**Weekend timetable (a fix needed first).** `SubwaySchedule` used the weekday timetable for every day, so normal weekend gaps would look like disruptions. With `days=true` it writes headways for four calendar-day profiles: Monday (Weekday service, plus Sunday's trips after midnight), Tuesday–Friday (Weekday, plus Weekday's after midnight), Saturday (Saturday, plus Weekday's after midnight) and Sunday (Sunday, plus Saturday's after midnight). The stream joins each passage to its day's profile. `trains_next_hour` for 11 pm reads hour 0 of the same profile. Friday evening's hours are unchanged, so the phase 2 results stand.

**Query 5, routes (`SubwayDisruptions routeFeatures=true`):** a `transformWithState` operator keyed by route and direction reads the gap events (query 2) as a stream. An event-time timer fires at every 5-minute boundary (a *tick*) and computes 13 features from the events up to that time:

| # | Feature | # | Feature |
|---|---|---|---|
| 1 | platforms overdue now (flagged, no train since) | 8 | trains-seen ratio, last 15 min minus the 15 before |
| 2 | platforms flagged in the last 15 min (the detector's count) | 9 | minutes since the first flag of the current run of flags (no 15-min break), 0 if none, capped at 120 |
| 3 | ...in the last 30 min | 10 | change in feature 2 over 15 min |
| 4 | feature 2 ÷ active platforms (a train in the last 60 min) | 11 | median scheduled gap at active platforms (30 if none) |
| 5 | largest open gap ÷ scheduled gap at an active platform, capped at 10 (1 if none) | 12 | sin of the hour of day (New York) |
| 6 | median of the same | 13 | cos of the hour of day |
| 7 | trains seen ÷ trains scheduled at active platforms, last 30 min, capped at 3 (1 if none expected) | | |

No feature names a route or a day, so the model can't memorize which lines had trouble this weekend. Ticks stop 3 hours after a route-direction's last event and restart with the next.

**Label:** 1 if an unplanned MTA incident (alert entries grouped as in `EvaluateSubway`) listing the route, either direction, is *created* in the 30 minutes after the tick. Ticks when an unplanned alert on the route is already up are left out of training and scoring: the question is new alerts.

**Periods (New York time):** training, Friday 12/4 7 pm (an hour of warm-up) to Sunday 12/6 midnight; choice, Sunday 12/6; holdout, Monday 12/7 and Tuesday 12/8, scored once.

**Models:** the same MLlib settings as 5c, fixed here: logistic regression (`regParam` 0.01, standardized, 100 iterations) and gradient-boosted trees (50 trees of depth 4, step 0.1, subsampling 0.8, seed 42).

**Alerts and scoring (`SubwayRouteModel evaluate`):** a rule alerts at a tick when its score reaches the threshold, and re-arms at the first tick below it. Scores: the model's probability, or feature 2 for the detector's rule (threshold 3, and 8 as in phase 2). It does not fire at left-out ticks.
- **Precision:** alerts followed by a new unplanned incident on the route within 30 minutes. Alerts in the last 30 minutes of a period are not scored for precision.
- **Recall:** incidents created in the period, from 30 minutes after its start, that are new on at least one of their routes (no other unplanned alert up there), with an alert on one of their routes in the 30 minutes before creation. **Lead:** creation minus the earliest such alert.
- Wilson intervals; F1.

**Choice, on Sunday:** each model at *t* = 0.05, 0.1, 0.15, 0.2, 0.3, 0.4, 0.5; the highest F1, ties broken by the higher median lead.

**Choice, made 12/7/2026 ~12:30 pm** (`results/subway/route-model/sunday/summary.txt`): gradient-boosted trees at *t* = 0.3, F1 0.206 on Sunday (precision 0.22, recall 7 of 36, median lead 22 min), against 0.148 for the detector's rule at 3 platforms. Trained in sample, the trees lean on hour of day and the scheduled gap (`train-summary.txt`), which may not carry over to weekdays; the holdout decides. Holdout command: `experiments\subway-model.ps1 -Step holdout -Model gbt -Threshold 0.3`, after Tuesday is recorded.

**Holdout:** replay through Tuesday with the chosen model scored inside the stream (`routeModel=`, MLlib's `predictProbability` in the operator, checked equal to batch `transform`); score the model and the detector's rule (3 and 8) once on Monday and Tuesday.


---

# Phase 3: On the personal site (after phase 2)

The hero's NYC Pulse map (`personal_site/src/components/nyc-pulse.tsx`) already draws the subway network and Citi Bike docks. Phase 3 adds what is happening right now.

**How it fits together:**
```
GBFS + MTA feeds ─► recorder ─► Spark Structured Streaming ─► Upstash Redis ─► /api/nyc-live ─► hero
                                 (always-on server)             (site already uses it)
```

**Work:**
1. **Always-on host for Spark.** Vercel can't run Spark. Options: the Lightsail box that runs Lumbr if it has ≥ 4 GB of memory (cap Spark at `--driver-memory 1g`, 2 cores, so it can't push Lumbr out), otherwise a separate small instance (~$12/month, 2 GB). Run the recorder and Spark as services that restart on failure.
2. **Redis sink:** a `foreachBatch` sink writes one small JSON summary every minute: disrupted segments, draining docks, counts, and an `updatedAt` time. Keep it small (a few KB) so the site can poll it cheaply.
3. **API route:** `personal_site/src/app/api/nyc-live/route.ts` reads the Redis key, cached for about 30 s, like `/api/citibike`.
4. **Hero overlay:** disrupted track segments flicker red, draining docks pulse, plus a caption such as "Right now: A/C delayed at Jay St, 9 nearby docks emptying 3× faster than usual."
5. **Fallback:** if the summary is missing or more than 5 minutes old, the hero looks exactly as it does today.
6. **Ops:** a health check (alert if no new summary for 10 minutes) and recording rotation so the disk doesn't fill.

**Done when:** the live overlay is on the deployed site, turning Spark off falls back cleanly, and the services restart by themselves after a reboot.
