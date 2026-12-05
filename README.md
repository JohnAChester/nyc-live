# Early Warning for Empty Citi Bike Stations with Spark Structured Streaming

John Chester | CISC 5950 Big Data Computing | Practical Project | December 2026

> **Draft.** Sections marked **[TBD]** are filled in after the full recording (through the 12/4 evening rush) is replayed.

## Summary

Citi Bike stations regularly run out of bikes, and crews drive vans to rebalance them. A warning only helps if it arrives before the station is empty, so this is a streaming problem. Using **Spark Structured Streaming** (Scala), I built a job that reads the live Citi Bike station feed, tracks every station's bike count, and alerts when a station is projected to run empty within 20 minutes. I compare it with a simple baseline ("2 or fewer bikes left"), using a recording of the live feed I made myself.

**[TBD]** Headline result: precision / recall / median warning time for the drain-rate rule vs the baseline.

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

**[TBD]** Recording used: Friday 12/4/2026, 2:44 pm to __ pm ET, __ snapshot files, __ gaps (`data/MANIFEST.txt` lists every file with its SHA-256).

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

**[TBD]** Row counts after each step.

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

- **Empty-out:** a station going from at least 1 bike to 0. Counted as episodes with the same re-arm rule as the alerts, so 0 → 1 → 0 counts once.
- **Precision:** share of alerts followed by an empty-out at that station within 20 minutes.
- **Recall:** share of empty-outs preceded by an alert of that rule within the 20 minutes before.
- **Lead time:** minutes from alert to empty-out, for alerts that came true.
- **95% Wilson intervals** for precision and recall.
- **Scored period:** the first 20 minutes are skipped (stations have no history yet). Alerts in the last 20 minutes are not scored for precision, since their outcome isn't in the recording.
- **Sensitivity:** every result is also computed on rider-caused empty-outs only (the last drop was riders, not bikes being disabled or a van pickup), and also without quiet stations (fewer than 3 reports in the window).
- **Refills:** rescued alerts (no empty-out, but a van refilled the station within 20 minutes; reactivations counted separately as context); how long stations stayed empty and what ended it; changes and bikes moved per hour by cause.
- **Breakdowns:** by hour of day, by bikes at alert time (1–2 vs 3+, where the drain rule can add something over the baseline), and which empty-outs each rule caught.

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

**4. Optional, the tool tests in section 5:** `powershell -ExecutionPolicy Bypass -File tests\streaming-tests.ps1` (Windows; needs the live job running in `out\live`, started with `run.cmd live`).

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

## 6. Results [TBD]

- Precision / recall / F1 / lead time, drain rate vs baseline, with 95% intervals (`results/summary.csv`)
- The same without van-like drops and quiet stations
- By hour of day (`results/by_hour.csv`), especially 5–7 pm
- By bikes at alert time (`results/by_bikes_at_alert.csv`) and which rule caught which empty-outs (`results/overlap.csv`)
- Processing time per batch (`progress.jsonl`)

### Charts (preliminary: 2:45 to about 5:15 pm only)

These charts come from a replay of the first 153 snapshots, before the evening rush. They show what the final charts will look like; the numbers change when the full recording is replayed. Made by `charts/make_charts.py` (section 4).

**Which rule warns better?** Both rules catch about the same share of empty-outs (recall 0.21 vs 0.23, intervals overlap). The baseline's alerts are right more often (precision 0.18 vs 0.11).

![Precision and recall of the two rules, with 95% intervals](results/charts/rules_precision_recall.png)

**How much warning?** When the drain-rate rule is right, it warns earlier: median 11 minutes vs 8.

![Lead time of correct alerts, median and middle half](results/charts/rules_lead_time.png)

**Where the drain-rate rule loses precision.** At 1–2 bikes left, both rules score 0.18. The drain-rate rule's extra alerts at 3 or more bikes are right only 9% of the time. That is the price of the earlier warning.

![Precision by bikes left when the alert fired](results/charts/precision_by_bikes.png)

**One warning, start to finish.** A station near Hudson Yards drains steadily from 4 pm. The drain-rate rule fires at 11 bikes with about 19 minutes to go; the station runs empty 20 minutes later. The low-count rule could not have fired until about 4:47 pm.

![Bike count at W 34 St & Hudson Blvd E with the alert and the empty-out marked](results/charts/station_example.png)

**Citywide activity**, from the streaming window query (section 3.1). Riders return slightly more bikes than they take all afternoon.

![Bikes taken and returned by riders per 15 minutes](results/charts/citywide_riders.png)

**Operator activity.** Hundreds of bikes per 15 minutes are marked disabled or come back into service; vans add only a handful. So far no false alarm is explained by a van refill (0 "rescued" alerts for either rule); the alerts followed by a bike coming back into service are counted separately.

![Bikes marked disabled, back in service, and added by vans per 15 minutes](results/charts/citywide_operator.png)

## 7. Conclusion [TBD]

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
- **Weight:** about 5 s to start and about 2 s per one-minute batch for about 2,500 rows. That's fine for a one-minute feed, but it's far more machinery than 40 rows/second needs. The same code would only start to pay off at the scale of every GBFS bike-share system in the world.

**[TBD]** Overall verdict.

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
| `tests/streaming-tests.ps1`, `tests/make_late_snapshots.py` | The tests in section 5 |
| `run.cmd` | Build and run on Windows |
| `charts/make_charts.py` | The charts in section 6 |
| `results/` | Outputs used in this report |
| `data/` | The recording and `MANIFEST.txt` |
| `PLAN.md`, `REVIEW.md` | Project plan and design review |
| `SUBWAY.md` and the `Subway*` / `EvaluateSubway` sources, `recorder/record_subway.py`, `tests/subway-tests.ps1`, `charts/make_subway_charts.py`, `results/subway/` | Phase 2 (subway disruptions and bikes), beyond the course project |
