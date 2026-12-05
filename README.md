# Early Warning for Empty Citi Bike Stations with Spark Structured Streaming

John Chester | CISC 5950 Big Data Computing | Practical Project | December 2026

> Results are from the final replay of Friday 12/4/2026, 2:44 pm to midnight. The subway extension is in `SUBWAY.md`.

## Summary

Citi Bike stations regularly run out of bikes, and crews drive vans to rebalance them. A warning only helps if it arrives before the station is empty, so this is a streaming problem. Using **Spark Structured Streaming** (Scala), I built a job that reads the live Citi Bike station feed, tracks every station's bike count, and alerts when a station is projected to run empty within 20 minutes. I compare it with a simple baseline ("2 or fewer bikes left"), using a recording of the live feed I made myself.

**Result.** On Friday afternoon and evening the simple baseline was better: its alerts were right 19% of the time vs 9%, and it caught 45% of empty-outs vs 40%. The drain-rate rule's only advantage was earlier warning when it was right: a median of 10 minutes vs 7. A boosted-tree model trained with Spark MLlib, and run inside the streaming job, is being tested on held-out weekdays (Monday and Tuesday, 12/7–8).

## What this project measures, and why

### The main question
**Can a streaming job warn Citi Bike's rebalancing crews early enough that a station is about to run out of bikes, and does it beat the obvious simple rule?**

The second question, required by the assignment: **what was Spark Structured Streaming like to use?**

### The two warning rules
Both run on every station every minute and are scored the same way.

| Rule | Fires when | Intuition |
|---|---|---|
| **Drain rate** (this project) | The station has at least 1 bike and, at its current pace, will reach 0 within **20 minutes**. The pace is fitted over the last 15 minutes of bike counts. | "12 bikes, losing 1 a minute: empty in about 12 minutes." It can warn while a station still looks fine. |
| **Low count** (baseline) | The station has **1 or 2 bikes** left | What a dispatcher looking at a map would do |

Each rule warns once per episode. It can fire again only after the station has 4 or more bikes again, so a station sitting at 2 bikes doesn't alert every minute.

**What counts as "it really happened":** an **empty-out**, meaning a station going from at least 1 bike to 0. A station that goes 0 → 1 → 0 counts once.

### The metrics, and the question each answers

| Metric | Question | Definition | Example |
|---|---|---|---|
| **Precision** | When it warns, is it right? | Share of alerts where the station emptied within 20 minutes | 100 alerts, 40 emptied in time: 40%. Low precision = vans sent on false alarms. |
| **Recall** | Does it catch the empty-outs? | Share of empty-outs that had an alert in the 20 minutes before | 200 empty-outs, 120 warned about: 60%. Low recall = riders find empty stations nobody saw coming. |
| **Lead time** | How much warning do crews get? | For correct alerts: minutes from alert to empty-out (median and range), plus the share with at least 10 minutes, roughly what a van needs | This is where the drain rule should win: the baseline only fires at 1–2 bikes, often leaving a few minutes. |
| **F1** | One number for both | Combines precision and recall (harmonic mean) | For a quick comparison of the two rules |
| **95% confidence ranges** | Is a difference real or luck? | Wilson intervals around precision and recall | With one evening of data, "40%" might really be anywhere from 32% to 48% |

### Follow-up questions (the breakdowns)

| Question | How it's answered |
|---|---|
| Does it work at rush hour, when it matters most? | Every metric by hour of day |
| Does the drain rule add anything beyond "few bikes left"? | Its alerts split by bikes at alert time. At 1–2 bikes it mostly repeats the baseline; at **3+ bikes** it predicts something the baseline can't see. |
| Which empty-outs did each rule catch? | Each empty-out marked as caught by both, drain only, low-count only, or neither, plus the extra minutes of warning the drain rule gave when both caught it |
| Was the station emptied by riders at all? | Every change in bikes is labeled with its likely cause (below). The main scores are repeated on **rider-caused** empty-outs only, leaving out stations that hit 0 because their last bikes became disabled or a van took them, and also without quiet stations (fewer than 3 reports in the window) |
| Did a crew act on the warning? | **Rescued alerts:** alerts that didn't come true, but where a **van refilled** the station within 20 minutes, so a crew may have prevented the empty-out. Reported separately, never added into precision. Disabled bikes coming back into service in that time are counted apart, as context only: they happen constantly and mostly have nothing to do with the station running low |
| How long do stations stay empty, and what ends it? | Minutes from each empty-out to the next bike, by what brought it: riders, a van, or reactivated bikes |
| How much do vans move, compared with riders? | Changes and bikes moved per hour by cause; citywide windows split by cause |

### Telling refills from rider returns

The feed reports, for each station, bikes available, **free docks** and **disabled bikes**. A change in bikes available is labeled by what else changed in the same minute (`refillMin = 5`, fixed before any evening results):

| Cause | Bikes available | Other fields | Usually means |
|---|---|---|---|
| `riders` | small change (under 5) | | Rider pickups and returns |
| `van_refill` | up 5+ at once | free docks down by about as many | Rebalancing van dropped bikes off |
| `van_pickup` | down 5+ at once | free docks up by about as many | Rebalancing van took bikes away |
| `reactivated` | up | disabled bikes down by about as many | Repaired / battery-swapped bikes back in service |
| `disabled` | down | disabled bikes up by about as many | Bikes taken out of service (not rented) |
| `large_other` | 5+ at once | neither | Unclear |

In the first 89 minutes, 73 of the 86 jumps of 5+ bikes were disabled bikes being reactivated, not deliveries. Without this label they would look like van refills.

**Supporting picture:** citywide net bikes taken and returned in sliding 15-minute windows. It shows the evening rush building and fading, and it is the project's example of Spark's event-time windows.

### The tool questions

| Question | Evidence (section 5) |
|---|---|
| Are results reproducible? | A replay gives output identical to the live run |
| Does output depend on how data is batched? | 1 vs 60 files per batch: identical |
| Does it survive a crash? | Killed mid-run, restarted from its checkpoint: identical |
| Does it handle late data? | Late snapshots dropped (watermark) or ignored (state) |
| Is it fast enough? | About 2.5 s per one-minute batch |
| What was hard? | Section 8 |

**The sentence the results fill in:** *"Tracking how fast each station is draining gives crews X more minutes of warning than waiting until only 1–2 bikes are left, at Y% precision versus Z%."*

## 1. Tool and use case

- **Tool:** Spark Structured Streaming, part of Apache Spark 4.3.0, written in Scala 2.13.
- **Use case:** predict, minute by minute, which of NYC's ~2,500 Citi Bike stations will have no bikes in the next 20 minutes.
- **Why streaming:**
  - The answer only has value while it is still in the future.
  - The job needs event time, per-station state kept across updates, handling of late or duplicate data, and recovery after a crash. Those are the problems Structured Streaming is built for.
- **What it does not need:** the data rate is small (about 40 station updates per second), so Spark's ability to spread work over a cluster goes unused. It runs in local mode on a laptop (see section 8).

## 2. Data

**Source:** Citi Bike's public GBFS feeds, no key needed:
- `https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json`: for each station, bikes and e-bikes available, docks available, whether it is installed / renting / returning, and when it last reported. Refreshed every 60 seconds.
- `https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_information.json`: name, location and capacity of each station.

**Recording.** Citi Bike publishes no history of station status, so I recorded the feed myself with `recorder/record_gbfs.py` (Python, standard library only):
- every 60 s it saves one gzipped JSON-lines file with every station's status (about 62 KB per file)
- it writes under a temporary name and renames when done, so Spark never reads a half-written file

**Recording used:** Friday 12/4/2026, 2:44 pm to 11:59 pm ET: 557 snapshot files, none more than 90 s apart (`out/final/input`, prepared by `recorder/prepare_replay.py`; its manifest with every file's SHA-256 is copied to `results/citibike/MANIFEST-final-input.txt`). The recorder kept running after that; the later days are held out for the parameter sweep (`PLAN.md` section 5b).

**License.** The data is used under the Citi Bike Data License Agreement (https://citibikenyc.com/data-sharing-policy, checked 12/4/2026):
- It allows use, analysis and distribution of the data for any lawful purpose.
- It forbids publishing the data "as a stand-alone dataset", but allows including it as source material in non-commercial analyses and reports. The recording is therefore included here only as the source material for this report.
- This project is not affiliated with, or endorsed by, Citi Bike, Lyft or Citigroup.

**Cleaning**, in the streaming job:

| Step | Rule | Why |
|---|---|---|
| 1 | Keep stations with `is_installed = 1` and `is_renting = 1` | A station that isn't renting can't be emptied by riders |
| 2 | Drop stations whose last report is more than 30 min older than the fetch | Some decommissioned stations report timestamps from years ago |
| 3 | Event time = the snapshot's time (`last_updated` of the feed) | The feed often changes a station's bike count without changing its `last_reported`: 12% of changes in the first 16 minutes |
| 4 | Drop a station's reading if the same snapshot is seen twice; drop snapshots more than 10 min late (watermark) | Protects against duplicated or late files |

**Row counts** (final replay): 1,403,640 station readings in 557 snapshots; 1,356,128 (2,460 stations) after steps 1–2; no repeats or late snapshots dropped in step 4. They contain 113,996 changes in a station's bike count.

## 3. Method

### 3.1 The streaming job (`src/main/scala/StationAlerts.scala`)

Two streaming queries:

**Query 1, station events:**
1. **Read snapshot files.** Use the file source on the recording folder.
2. **Clean** as in the table above.
3. **Track each station** with `transformWithState`, Spark 4's arbitrary per-key state API, backed by the RocksDB state store. For each station it keeps the last 15 minutes of readings, plus whether each alert rule may fire. For each new reading it:
   - emits a **change** event if the bike count changed, labeled with its likely cause (riders, van refill or pickup, bikes disabled or reactivated) from the change in free docks and disabled bikes over the same minute;
   - fits a **drain rate**: the least-squares slope of bikes over time in the 15-minute window, at least 3 readings over at least 5 minutes;
   - emits a **`drain_rate` alert** if the station has at least 1 bike, is draining, and bikes ÷ rate ≤ 20 minutes;
   - emits a **`low_count` alert** (the baseline) if the station has 1 or 2 bikes.

   Each rule fires once per episode. It can fire again only after the station is back to 4 or more bikes, so a station hovering at 1–2 bikes doesn't alert every minute.
4. **Add station details.** Join with the station table (name, location, capacity), a stream–static join. Write to Parquet.

**Query 2, citywide activity:** reads query 1's output folder *as a stream* and sums net bikes removed and added across the city, split by cause (riders, vans, disabled, reactivated), in 15-minute windows sliding every 5 minutes, using event time and a watermark. These are net changes between snapshots, so they undercount trips (one bike out and one in within a minute cancel out) and include rebalancing vans.

**Two modes, same code:**
- **live:** picks up new snapshot files every minute (`Trigger.ProcessingTime`).
- **replay:** processes a finished recording one file per batch and stops (`Trigger.AvailableNow`).

Every number in this report comes from a replay, so it can be reproduced exactly. Section 5 shows that replay and live give identical output.

**Parameters**, all command-line arguments, fixed in `PLAN.md` before any results were seen:

| Parameter | Default | Meaning |
|---|---|---|
| `windowMin` | 15 | Minutes of history used to fit the drain rate |
| `horizonMin` | 20 | Alert if projected to be empty within this many minutes |
| `minReadings` / `minSpanMin` | 3 / 5 | Minimum readings and minutes needed to fit a rate |
| `low` | 2 | Baseline: alert at this many bikes or fewer |
| `rearm` | 4 | A rule can fire again once the station has this many bikes |
| `watermarkMin` | 10 | Snapshots this late are dropped |
| `maxStaleMin` | 30 | Ignore stations whose report is this old |
| `refillMin` | 5 | A change of this many bikes in one minute can be a van (added 12/4 ~4:30 pm, before the evening results) |

### 3.2 Evaluation (`src/main/scala/EvaluateAlerts.scala`, batch)

Alerts are checked against what then happened in the same recording.

- **Empty-out:** a station going from at least 1 bike to 0. Counted as episodes with the same re-arm rule as the alerts, so 0 → 1 → 0 counts once. As for the alerts, a station is armed at its first reading only if it then has 4 or more bikes.
- **Precision:** share of alerts followed by an empty-out at that station within 20 minutes.
- **Recall:** share of empty-outs preceded by an alert of that rule within the 20 minutes before.
- **Lead time:** minutes from alert to empty-out, for alerts that came true.
- **Warned 10+ minutes ahead** (`recall_10min`): share of empty-outs whose first alert came at least 10 minutes before. Each rule fires once per episode, so F1 favors late alerts; this guards against that.
- **95% Wilson intervals** for precision and recall.
- **Scored period:** the first 20 minutes are skipped (stations have no history yet). Alerts in the last 20 minutes are not scored for precision, since their outcome isn't in the recording.
- **Sensitivity:** every result is also computed on rider-caused empty-outs only (the last drop was riders, not bikes being disabled or a van pickup), and also without quiet stations (fewer than 3 reports in the window).
- **Refills:** rescued alerts (no empty-out, but a van refilled the station within 20 minutes; reactivations counted separately as context); how long stations stayed empty and what ended it; changes and bikes moved per hour by cause.
- **Breakdowns:** by hour of day, by bikes at alert time (1–2 vs 3+, where the drain rule can add something over the baseline), and which empty-outs each rule caught.

### 3.3 A learned model (`src/main/scala/Features.scala`, `TrainModel.scala`)

The two rules use thresholds I chose. To test whether learning them does better, a model is trained with Spark MLlib on the same task (`PLAN.md` section 5c). Friday to Sunday are for development; Monday and Tuesday are the holdout, scored once.

- **Features:** at every reading, `StationTracker` computes 15 numbers from the station's last 30 minutes: bikes, e-bikes, free docks, disabled bikes, the share of spaces holding a bike, drain rates fitted over 5, 15 and 30 minutes, the change in bikes over the same spans, the projected minutes to empty, how many times the count changed in 15 minutes, minutes since it last changed, and the fewest bikes in 30 minutes.
- **Label:** whether the station has an empty-out within 20 minutes, counted exactly as `EvaluateAlerts` counts them. A 0 → 1 → 0 bounce right after an empty-out is not a new one.
- **Training (batch):** replays with `emitFeatures=true` write every reading with its features; `TrainModel` labels them and fits a logistic regression and gradient-boosted trees (50 trees of depth 4) with MLlib, on Friday and Saturday.
- **Scoring (streaming):** `StationAlerts model=<folder>` loads the saved MLlib model on the driver, and the stateful processor calls its `predictProbability` at every reading, next to the two rules. On Friday the probabilities the stream computed equal MLlib's batch `transform` exactly. Rule `model` alerts when the probability reaches a threshold and re-arms like the fixed drain-rate rule.
- **Choice and test:** the model type and threshold are chosen on Sunday (`experiments/model-select.ps1`), then scored once on Monday and Tuesday next to the tuned and default rules (`experiments/holdout.ps1`).

## 4. How to reproduce

**Software used:** Windows 11; Java 21.0.13 (Eclipse Adoptium); Spark 4.3.0 (pre-built for Hadoop 3); Scala 2.13.18; sbt 2.0.12; Python 3.6+ for the recorder and helper scripts. On Windows, Spark needs `winutils.exe` and `hadoop.dll` in `%HADOOP_HOME%\bin`, with that folder on `PATH`. `run.cmd` sets `PATH`.

**1. Get the recording.** Either use the one in `data/` (see section 2), or record your own, which gives different numbers:
```
python recorder/record_gbfs.py          # every 60 s until data/STOP exists or Ctrl+C
```

**2. Build, replay, evaluate.**

Windows:
```
run.cmd replay                 # prepares data\status (file times, MANIFEST.txt), then replays into out\replay
run.cmd evaluate               # scores the alerts, writes CSVs to out\replay\results
```

Linux / macOS:
```
sbt package
JAR=target/out/jvm/scala-2.13.18/stationalerts/stationalerts_2.13-0.1-SNAPSHOT.jar
python3 recorder/prepare_replay.py data/status
spark-submit --class StationAlerts --master 'local[*]' $JAR replay data/status \
    data/station_information/station_information-2026-12-04.json out/replay
spark-submit --class EvaluateAlerts --master 'local[*]' $JAR out/replay out/replay/results
```

`prepare_replay.py` matters. Spark's file source reads files in order of modification time, and copying or cloning a recording can reset those times. The script sets each file's time from the time in its name, stops with an error if the order is still wrong, and writes `MANIFEST.txt` with SHA-256 checksums, so you can confirm you have the same recording.

**3. Charts:** `python charts/make_charts.py out/replay results/charts` (Python 3.8+ with pandas, matplotlib and pyarrow). Reads `out/replay/results/*.csv` and `out/replay/events`.

**4. The learned model (section 3.3)**, Windows, each step after the days it needs are complete:
```
powershell -ExecutionPolicy Bypass -File experiments\train.ps1          # Fri + Sat -> results\citibike\model
python experiments\freeze_day.py 2026-12-06 1 out\model\sun
powershell -ExecutionPolicy Bypass -File experiments\model-select.ps1   # choice on Sunday
python experiments\freeze_day.py 2026-12-07 2 out\holdout
powershell -ExecutionPolicy Bypass -File experiments\holdout.ps1 -Model <chosen> -Threshold <chosen>
```

**5. Optional, the tool tests in section 5:** `powershell -ExecutionPolicy Bypass -File tests\streaming-tests.ps1` (Windows; needs the live job running in `out\live`, started with `run.cmd live`).

## 5. Tests of Structured Streaming itself

Run on a frozen copy of the first 154 snapshots (2:44 to 5:16 pm), comparing every event row (`CompareOutputs`, `exceptAll` in both directions). Full output: `results/streaming-tests.txt`.

| Test | What it checks | Result |
|---|---|---|
| 1. Batch size | Replay with 1 file per batch (155 batches) vs 60 files per batch (4 batches) | **Identical** (45,252 events each) |
| 2. Replay = live | Replay vs the live run, which caught up on a backlog of snapshots in its first batches and then ran one per minute | **Identical** |
| 3. Crash recovery | Replay force-killed after batch 9, restarted from its checkpoint (resumed at batch 10) | **Identical** |
| 4. Late data | Two extra snapshots 20 and 5 minutes in the past, all bikes set to 0 | **Identical.** The watermark dropped all 2,435 rows of the 20-minute-late snapshot; the 5-minute-late one got past the watermark but the per-station state ignored it as older than what it had seen |

The first run of these tests failed tests 1, 2 and 4, which was the most useful thing they did:
- I had de-duplicated unchanged station reports *across* snapshots.
- When a batch held several snapshots, Spark kept an arbitrary copy of each duplicate, not the earliest, so event times depended on how files happened to be batched.
- The per-station state also missed snapshots, so a 5-minute-late reading could look new.

Fix: de-duplicate only repeats of the *same* snapshot. Every test then passed. Without these tests I would have reported results that silently depended on batch boundaries.

## 6. Results

Final replay of Friday 12/4, 2:44 pm to midnight (`out/final/input`, 557 snapshots; replayed at 60 files per batch). Empty-outs are scored from 3:05 pm (after 20 minutes of warm-up), alerts until 11:39 pm. All numbers are in `results/citibike/` (`summary.csv`, `by_hour.csv`, `by_bikes_at_alert.csv`, `overlap.csv`); charts are made by `charts/make_charts.py` (section 4).

**Scoring correction (12/5).** The rules arm a station only once it has 4 or more bikes, but the first version of `EvaluateAlerts` started every station armed. So 239 of the 694 empty-outs it counted were at stations that started low and never got back to 4: misses no rule could have caught. The scorer now arms stations the way the rules do, leaving 455 empty-outs. The alerts are unchanged, so precision and lead time are too; recall rises for both rules and the ranking holds. All numbers here use the corrected scorer.

| | Drain-rate rule | Baseline: 2 or fewer bikes |
|---|---|---|
| Alerts | 3,698 | 1,115 |
| Precision (95% interval) | **0.09** (0.08–0.10) | **0.19** (0.17–0.21) |
| Recall (95% interval), of 455 empty-outs | 0.40 (0.36–0.45) | 0.45 (0.40–0.49) |
| F1 | 0.14 | 0.26 |
| Lead time of correct alerts, median (middle half) | **10 min** (6–14) | 7 min (3–12) |
| Correct alerts with 10+ min warning | 54% | 32% |
| Empty-outs warned of 10+ min ahead | 19% | 15% |

**Which rule warns better?** The baseline. It catches slightly more empty-outs (0.45 vs 0.40, intervals overlap), and its alerts are right twice as often (0.19 vs 0.09).

![Precision and recall of the two rules, with 95% intervals](results/charts/rules_precision_recall.png)

**How much warning?** When the drain-rate rule is right, it warns earlier: median 10 minutes vs 7, and it warns 10 or more minutes ahead of 19% of empty-outs vs 15%. Of the 455 empty-outs, both rules caught 164, only the drain-rate rule 19, only the baseline 40, and neither 232 (51%). On the 164 caught by both, the drain-rate rule's first alert was no earlier in the median case: its longer median lead comes from which empty-outs it catches, not from earlier warnings on the same ones.

![Lead time of correct alerts, median and middle half](results/charts/rules_lead_time.png)

**Where the drain-rate rule loses precision.** At 1–2 bikes left, the rules are equally precise (0.18 vs 0.19). The drain-rate rule's other 2,990 alerts, at 3 or more bikes, are right only 6.5% of the time.

![Precision by bikes left when the alert fired](results/charts/precision_by_bikes.png)

**Repeated alerts (found after the results).** A rule re-arms once its station has 4 or more bikes (`rearm`). That works for the baseline, which fires at 2 or fewer. But the drain-rate rule usually fires above 4 bikes, so it re-arms at once and fires again at the next reading while the projection holds: its 3,698 alerts are 1,607 separate warnings (runs with no gap over 2 minutes). This only affects precision; recall and lead time look at whether and when an empty-out was first warned of. Scored per warning from its first alert (a check chosen after seeing the results), the drain-rate rule's precision is 0.13 (0.11–0.14) vs 0.19, so the ranking holds. The 20-minute horizon isn't what hurts it either: only 8.6% of its alerts are followed by an empty-out 20–40 minutes later (10% for the baseline), and 76% by none within an hour. I then fixed the rule so it also waits for its projection to clear before re-arming (`Armed.next`, unit-tested in `src/test/scala/ArmedTest.scala`) and replayed Friday with it: 1,582 alerts, precision 0.12 (0.11–0.14), recall 0.40, F1 0.19, median lead 8 minutes. The table above keeps the rule as it was fixed in advance; the sweep and the learned model below use the fixed rule.

**Parameter sweep (development).** `PLAN.md` section 5b fixed the sweep and its holdout before it ran. All 32 drain-rate settings and 3 baseline settings were replayed on Friday (`results/citibike/sweep/sweep-friday.csv`), and the best of each by F1 is chosen:

| | Drain rate, default (fixed rule) | Drain rate, chosen | Baseline, default | Baseline, chosen |
|---|---|---|---|---|
| Setting | window 15, horizon 20 | **window 20, horizon 10** | 2 or fewer bikes | **1 bike** |
| Alerts | 1,582 | 591 | 1,115 | 665 |
| Precision | 0.12 (0.11–0.14) | 0.28 (0.25–0.32) | 0.19 (0.17–0.21) | **0.38** (0.34–0.41) |
| Recall | 0.40 (0.36–0.45) | 0.37 (0.32–0.41) | 0.45 (0.40–0.49) | **0.56** (0.51–0.60) |
| F1 | 0.19 | 0.32 | 0.26 | **0.45** |
| Median lead | 8 min | 7 min | 7 min | 4.5 min |
| Empty-outs warned 10+ min ahead | 18% | 13% | 15% | 16% |

A shorter horizon more than doubles the drain-rate rule's precision at about the same recall. The window matters little: window 15 with horizon 10 scores F1 0.315, within noise of the winner, and the minimum data needed to fit a rate (`minReadings`/`minSpanMin` 3/5 vs 5/10) ties exactly, so the default 3/5 is kept. The baseline does best alerting at 1 bike, and catches more empty-outs that way, not fewer: each rule fires once per episode, so a station that sits at 2 bikes for more than 20 minutes before emptying uses up its one alert too early. That is also why F1 favors late alerts, and why the share of empty-outs warned 10+ minutes ahead is reported next to it. Even tuned, the drain-rate rule trails the tuned baseline on Friday. These are choices on development data, so they flatter both rules; the test is the holdout (Monday 12/7 and Tuesday 12/8), scored once. **[TBD after Tuesday's recording.]**

**Learned model (section 3.3), Friday only so far.** Trained on Friday's 1.18 million readings (0.68% followed by an empty-out within 20 minutes), the boosted trees separate the classes far better than simple scores: area under the precision–recall curve 0.22, against 0.09 for logistic regression and 0.03 for "fewer bikes = riskier" (in sample). They lean on the fewest bikes in 30 minutes, the change over 30 minutes, the projected minutes to empty and how often the count changes. Run inside the streaming job at threshold 0.2, on Friday itself, the model's alerts reach F1 0.38 (precision 0.34, recall 0.43, median lead 6 minutes), short of the tuned 1-bike rule's 0.45 on the same day. The final model is trained on Friday and Saturday and its threshold chosen on Sunday. **[TBD: Sunday choice, then the holdout.]**

**By hour and by cause.** Both rules do best in the afternoon and evening rush. From 5 to 7 pm the drain-rate rule's recall is 0.47 and 0.53 by hour vs 0.53 and 0.60 for the baseline, at precision 0.07–0.11 vs 0.18–0.29. After 10 pm few stations run empty (30 empty-outs) and recall falls to 0.17 or less for both. Counting only the 348 empty-outs whose last drop was riders (not bikes marked disabled) raises recall to 0.47 and 0.52; the ranking is unchanged. Leaving out quiet stations changes nothing.

**One warning, start to finish.** 9 Ave & W 33 St drains steadily from 5:45 pm. The drain-rate rule first fires at 5:58 pm with 19 bikes (projecting 18 minutes) and fires again at most readings after that. The station runs empty at 6:45 pm, so every alert before 6:25 counts as a false alarm under the 20-minute horizon. The first alert inside it, at 5 bikes with about 11 minutes projected, gives 20 minutes of warning. The baseline fires at 6:36 pm, 9 minutes ahead.

![Bike count at 9 Ave & W 33 St with the alert and the empty-out marked](results/charts/station_example.png)

**Citywide activity**, from the streaming window query (section 3.1). Per 15 minutes, riders returned about 1,670 bikes and took about 1,430 on average.

![Bikes taken and returned by riders per 15 minutes](results/charts/citywide_riders.png)

**Operator activity.** About 400 bikes per 15 minutes are marked disabled and 210 come back into service, while vans refilled stations only 16 times all evening. No false alarm of either rule is explained by a van refill (0 "rescued" alerts).

![Bikes marked disabled, back in service, and added by vans per 15 minutes](results/charts/citywide_operator.png)

**Processing time.** In the live run on Friday evening (`out/live/progress.jsonl`), a one-minute batch of about 2,400 rows took a median of 5.2 s (90th percentile 7.4 s); the windowed query took another 4.3 s in the same JVM. Scoring the boosted trees at every reading inside the stateful operator kept replay batches of 60 snapshots at a median of 4.5 s.

## 7. Conclusion

Tracking how fast each station is draining gave crews about **3 more minutes of warning** (median 10 vs 7) than waiting until only 1–2 bikes are left, at **9% precision versus 19%**, and it caught no more empty-outs (40% vs 45%). On this Friday the simple rule is the better default; the drain rate is worth adding only where a few extra minutes matter more than false alarms. Half of the empty-outs were caught by neither rule: many stations empty in a burst that no 15-minute trend foresees.

Tuning narrows the gap on Friday but doesn't close it: tuned, the drain-rate rule reaches F1 0.32 against 0.45 for the tuned baseline, and a boosted-tree model trained with MLlib and run inside the streaming job reaches 0.38 on its own training day. The weekday holdout decides whether any of that holds.

## 8. Experience with Spark Structured Streaming

**What worked well**
- **One code path for live and replay.** Switching `Trigger.ProcessingTime` to `Trigger.AvailableNow` turns the live job into a reproducible batch-like replay. The tests show the outputs are identical.
- **Checkpoints and exactly-once file output.** A force-killed job restarted at the next batch and produced exactly the same output (test 3), with no code of mine for recovery.
- **Watermarks.** One `withWatermark` line made Spark drop a whole late snapshot (test 4) and bound the de-duplication state.
- **`transformWithState`** (new in Spark 4) handled per-station history and alert hysteresis cleanly, with typed list and value state.
- **Composability.** A stream–static join, a stateful operator and a second query that reads the first query's output as a stream all fit together with little code.

**What was awkward**
- **Stateful operators and the watermark.** `transformWithState` needs the RocksDB state store (one config line, but an error if you forget). Without event-time mode it doesn't pass the watermark on, so the windowed query had to be a separate query with its own watermark.
- **De-duplication within a batch is not ordered.** `dropDuplicatesWithinWatermark` keeps *some* row, not the earliest, so results can depend on batch boundaries. The documentation doesn't warn about this, and it took a test to find it (section 5).
- **The file source orders files by modification time,** not by name. That's fine live, but a trap for replaying a copied recording.
- **Windows:** checkpoints need `hadoop.dll` and `winutils.exe`. Every run ends with a harmless "failed to delete temp dir" error. `cmd` splits `key=value` arguments at the `=`.
- **Spark 4 turns ANSI SQL on by default:** a division by zero (a rule with no alerts yet) is an error, not `NULL`. Use `try_divide`.
- **Weight:** about 5 s to start and a median 5.2 s per one-minute batch of about 2,400 rows in the live run (section 6). That's fine for a one-minute feed, but it's far more machinery than 40 rows/second needs. The same code would only start to pay off at the scale of every GBFS bike-share system in the world.

**Verdict.** The tool fit the problem: the same code ran live and as a replay, the tests compared outputs row for row, and checkpoints made crash recovery free. Its costs were weight and a few ordering traps that only the tests exposed. The method fit less well than I hoped (section 7).

## 9. Limitations

- One Friday afternoon and evening in December: weather, season and day of week all affect demand.
- "Empty" means no rentable bike of any kind; e-bikes count as bikes (they make up about 43% of available bikes). Stations with only e-bikes are not empty here, even for a rider who wants a classic bike.
- Snapshot time lags real changes by up to about 60 s, which is small against a 20-minute horizon.
- Net bike changes undercount trips. The cause labels are inferred from one-minute changes, not observed: a van that drops bikes over several minutes, or a very busy station, can be mislabeled. Citi Bike's December trip data (published in early January) could check them: increases that trip ends don't explain are rebalancing.
- State for stations that disappear is never cleaned up. That's fine for 2,500 stations; a long-running deployment should add state TTL.

## Files

| Path | What it is |
|---|---|
| `recorder/record_gbfs.py` | Records the live feed |
| `recorder/prepare_replay.py` | Fixes file order for replay, writes `MANIFEST.txt` |
| `src/main/scala/StationAlerts.scala` | The streaming job |
| `src/main/scala/EvaluateAlerts.scala` | Batch evaluation |
| `src/main/scala/CompareOutputs.scala` | Checks two runs give identical events |
| `src/main/scala/Features.scala`, `src/main/scala/TrainModel.scala` | Learned model: features computed in the streaming job, MLlib training and scoring (section 3.3) |
| `src/test/scala/` | Unit tests (re-arm rule, features) |
| `experiments/` | Sweep, training, model choice and holdout scripts (`PLAN.md` 5b and 5c) |
| `tests/streaming-tests.ps1`, `tests/make_late_snapshots.py` | The tests in section 5 |
| `run.cmd` | Build and run on Windows |
| `charts/make_charts.py` | The charts in section 6 |
| `results/` | Outputs used in this report |
| `data/` | The recording and `MANIFEST.txt` |
| `PLAN.md`, `REVIEW.md` | Project plan and design review |
| `SUBWAY.md` and the `Subway*` / `EvaluateSubway` sources, `recorder/record_subway.py`, `tests/subway-tests.ps1`, `charts/make_subway_charts.py`, `results/subway/` | Phase 2 (subway disruptions and bikes), beyond the course project |
