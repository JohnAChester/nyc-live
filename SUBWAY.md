# Phase 2: Spotting Subway Disruptions from the Live Feeds, and Their Effect on Citi Bike

John Chester | NYC Live, phase 2 | First version 12/4/2026

> **Draft.** Results are from the live run's output, scored on 12/4–12/5; Later weekdays are still being recorded. This builds on phase 1 (`README.md`) and uses the same tool, Spark Structured Streaming. It is not affiliated with or endorsed by the MTA or Citi Bike.

## Summary

Scored on the hours after 20:27 (a holdout), the detector caught **8 of the 9** unplanned incidents the MTA posted, all 8 before the MTA posted them. The median lead was 20 to 31 minutes, depending on which episode gets the credit; see *Lead time* below. **61%** of its episodes overlapped an unplanned MTA alert on their route (73% leaving out planned work). That figure leans on long-lived alerts: only 34% overlapped an alert first posted during the recording. A rule added after looking at the first two hours (count an episode only once 8 platforms are overdue) raised precision there from 0.51 to 0.64. On the holdout it gave nothing: 0.62 against 0.61, with later detection. So the baseline stays. Bike docks near a disruption did **not** get busier. In the first two hours they got about 10% quieter than the city; in the holdout, about 3–5% quieter, an interval that includes no change.

## The question

Can we see a subway disruption from the live train feeds before the MTA announces it? And when one happens, do Citi Bike docks near the affected stations get busier than usual, as riders switch to bikes?

The idea is simple. A disruption shows up as **trains that should have come and didn't**. If the schedule says a train every 5 minutes and none has come for 15, something is wrong. If that happens at several stations on the same line at once, it is an incident.

## What this measures

| Measure | Question it answers |
|---|---|
| **Precision** | Of the episodes the detector found, how many overlap an unplanned MTA alert on that route? |
| **Explained by planned work** | How many "incidents" are scheduled work the MTA announced in advance (not false alarms, but not news either)? |
| **Recall** | Of the unplanned incidents the MTA posted during the scored period, how many did the detector catch? |
| **Lead time** | Minutes between the detector's detection and the MTA posting the alert. Positive: the detector was first. |
| **Headway check** | Does the passage logic see trains correctly? Observed gaps between trains vs the schedule. |
| **Bike lift** | At docks within 400 m of the affected platforms: rider pickups during the incident vs the hour before, divided by the same ratio for all docks in the city. 1.0 = no effect. |

## Data

| Source | What | How often | Use |
|---|---|---|---|
| MTA GTFS-realtime subway feeds (8 feeds by line group) | Every train's next stops with predicted times; vehicle positions | every 30 s | When trains pass stations |
| MTA subway alerts (JSON) | The MTA's own service alerts: type, routes, created time, text | every 60 s, saved when changed | Ground truth |
| MTA static GTFS (`gtfs_subway.zip`, from `rrgtfsfeeds.s3.amazonaws.com`) | The timetable and station coordinates | once | Normal gaps between trains; station locations |
| Phase 1 Citi Bike recording and job | Bike-count changes per dock, with cause | every 60 s | The bike effect |

**License.** The MTA's data feed terms (https://www.mta.info/developers/terms-and-conditions, updated March 13, 2024, read 12/4/2026) make the feeds free to use. Item 5 says not to modify the data, and our recording is a decoded subset, so the subway recording is **not** published. The repo has the recorder that makes one. No MTA endorsement is implied (item 2), and no MTA logos or map artwork are used.

**Recording.** `recorder/record_subway.py` (Python standard library only) fetches the 8 protobuf feeds every 30 s. It decodes them with a small protobuf reader written for the few GTFS-realtime fields we use, so nothing has to be installed. It writes one gzipped JSON-lines file per fetch, one row per train, the same way as phase 1: temporary name, then an atomic rename. About 850 trains per snapshot, 48 KB per file, about 140 MB per day.

**Recording used:** 12/4/2026 5:58 pm to 12:15 am ET (scored through 11:55 pm): 754 snapshot files, none more than 60 s apart (`data/subway/MANIFEST.txt`, not published). The recorder kept running; a computer restart left a 3-minute gap at 1:14 am on 12/5, after this window.

## Method

### Normal gaps between trains (`SubwaySchedule`, batch)

From the weekday timetable: for every route, platform (stop ID with direction, e.g. `A32S`) and hour, the median scheduled gap between consecutive departures. Express variants share their base route's tracks and are merged with it (6X → 6, 7X → 7, FX → F), in the schedule and in the live feed alike. At 6 pm the median platform sees a train every 3 min on the 7, 3.5 on the L and 6, about 10 on the C and B, and 15 on Staten Island.

### The streaming job (`SubwayDisruptions`)

Four queries. Each reads the previous one's Parquet output as a stream, as in phase 1.

1. **Passages** (per train, `transformWithState`). Each snapshot lists every train's upcoming stops. When a stop drops off the front of a train's list, the train has passed it. Its time is the last predicted time for that stop, clamped between the two snapshots (so accurate to about 30 s). Trains are keyed by their trip ID up to the direction (`104250_6..N`), which stays the same when the feed adds a path suffix on assignment (see the check below). Event time is the feed's timestamp, with a 10-minute watermark and de-duplication of repeated snapshots. A train's state is dropped by an **event-time timer** 3 hours after its last snapshot. State TTL would have needed processing time, which would make a replay depend on the wall clock.
2. **Gaps and overdue flags** (per route and platform, `transformWithState` with **event-time timers**). After each train, a timer is set for when the next one would be overdue: 2× the scheduled headway for that hour, and at least 10 minutes. If the watermark passes the timer before another train arrives, the platform is **flagged**. This is the part only timers can do: a disruption is the absence of input, so there is no row to react to. No timer is set when the schedule has no trains in the next hour, so the end of a route's service day is not a disruption. The query also emits every observed gap and each "recovered" platform. The schedule is joined to the stream (stream-static join, by route, platform and hour).
3. **Incidents** (sliding windows). Flags in 15-minute windows sliding every 5 minutes, per route and direction. A window with flags at 3 or more platforms is an incident.
4. **Bikes near flags** (stream-stream join, optional). Flags joined with phase 1's bike-count changes at docks within 400 m of the flagged platform, from 15 minutes before the flag to 30 after. Both sides have watermarks, and the time-range condition lets Spark drop old join state. This is the live feed phase 3 needs ("docks near the A at Jay St are emptying").

**Checking the passage logic (12/4, ~7 pm, on the first hour).** The first live hour gave 637 overdue flags and incidents on almost every route. A Friday rush with a track fire on the 3 explains some of that. But a missed passage would also do it: miss one train at a 5-minute headway and the gap doubles to the 10-minute threshold. So I checked every flag against the raw feed:
- **The decoder.** Predicted times increase along every trip (100%), and 97.5% of first predictions are within −10 to +60 min of the feed time. Vehicle positions (a separate message) agree with the trip update's first stop 87% of the time. Almost all of the rest are trains "stopped at" a station that the B-division feeds have already dropped from the trip's list, which is a feed convention, not a decoding error.
- **Trains seen vs the timetable, 6–6:55 pm:** 0.87 overall. The 3 is at 0.28 and the 2 at 0.75 (the real disruption); D, M, N and SIR are at about 1.0. Part of the rest is terminals: a train vanishes from the feed when it arrives, so its last stop is never "passed".
- **Two bugs found, and fixed** (bug fixes to the passage rule, not tuning against MTA alerts; the detector's parameters were not touched):
  1. Trains had been keyed by the NYCT `train_id`, whose first character is a status marker that changes mid-trip (`06 1722+` → `/6 1722+`). That split one train into two and lost its passages. Now trains are keyed by the trip ID up to its direction (`104250_6..N`), which survives the suffix the feed adds on assignment (`104250_6..N03R`).
  2. A train arriving exactly at the threshold was flagged in a replay but not live (live, the train is processed before the timer can fire). Predicted times are often whole minutes, so this hit about 10% of flags. "Overdue" now means strictly more than the threshold, on both paths.
  Also, passages are now found from the first *previous* stop still listed, not only the first new one, which follows a few more list changes (a stop put back in front, a new stop inserted).
- **What remains is real.** For 92% of flags, no train in the feed went past that platform during the gap: trains were listed as coming but didn't arrive. About 2–3% of passages are lost to trains that vanish from the feed mid-route (about 120 an hour), which can't be recovered.

So the flags mostly describe real gaps in service, as the feed reports it. Whether a gap of 2× the headway is worth an MTA alert is what the scoring below answers.

**Making flags independent of batch size.** In a replay with large batches, the next train often arrives in the same micro-batch as the overdue one, before the timer can fire. The timer is then deleted and the flag is lost. So the job emits the same flag, with the same event time, when the late train arrives. Live, the timer fires first. In a replay, the late train triggers the flag. The output rows are the same either way. Test 1 below checks this.

**Processing passages in event-time order (fixed 12/4, ~9:20 pm, after the first test run).** The first run of Tests 1 and 2 showed identical passages and flags, but 18 of 16,800 gap rows differed between batch sizes, and so did one incident window between replay and live. The cause: passages don't reach the gaps query in event-time order. Passages are inferred from snapshots, so a train's passage can be written after a later train's passage at the same platform. The gap tracker then dropped the earlier passage as stale, but only when the two landed in different micro-batches. Now each passage waits in `transformWithState` list state until the watermark passes it (a timer at its own time). The buffered passages are then processed in time order, and the overdue check comes after them. On the frozen test input, gap rows are now identical at 60 and 7 files per batch. Before the last 5 minutes, the output differs from the old version only in those reordered rows. The cost: gap rows and flags come out up to 5 minutes (`passageWatermarkMin`) later, and the last 5 minutes of a replay are never processed. Passages more than 5 minutes late are still dropped, and whether a passage counts as late depends on batching, so a few differences can remain.

### Evaluation (`EvaluateSubway`, batch)

- **Episodes.** Incident windows on the same route and direction less than 15 minutes apart are merged. Detection time is when the 3rd distinct platform became overdue: the flag's *event time*. The live job writes a flag up to about 5½ minutes after that (5-minute passage buffer plus a 30 s trigger), so a live reader learns of it later than the detection time says.
- **Alerts.** Classified as *planned* (type starts with "Planned", or the id contains `:planned_work:`, since planned work also posts types like "Reduced Service"), *info* (Boarding Change, Station Notice, Extra Service, Special Schedule) or *unplanned* (everything else: Delays, Severe Delays, Stops Skipped, Reduced Service, Part Suspended, ...). An alert ends at the first saved alert file it is missing from. The recorder saves only when the feed changes (a median of 3 min apart), so the last file that lists it is too early, by a median of 7 minutes.
- **Incidents.** The MTA posts one incident as several entries (`lmm:alert:279277:26` Delays and `:29` Stops Skipped, same time). Recall and lead time count incidents: entries grouped by the id before the last colon.
- **Precision.** An episode is *matched* if an unplanned alert on its route, in either direction, overlaps it: the episode ends after 30 minutes before the alert's creation, and is detected no later than 15 minutes after the alert ended. Episodes matching only planned work (an active period overlapping the episode) are counted separately. Some unplanned alerts stay up for hours: a 2/4/5 alert posted at 10:55 am was still up at midnight and matches every 4 and 5 episode. So the summary also gives precision counting only alerts created during the recording.
- **Recall and lead time.** Over unplanned incidents *created* in the scored period, up to 30 minutes before its end: later ones have no full window to be detected in, so alerts created 19:57–20:27 are scored in neither period. An incident is detected if an episode on one of its routes overlaps 30 minutes either side of its creation. Lead = creation time − detection time, reported two ways:
  - from the **earliest** such episode, as planned. This can credit an older, unrelated episode on the route; for example, the A/C/E incident at 19:38 gets 48 minutes from an E episode that started at 18:46 and had already matched an earlier E alert.
  - from the **nearest** such episode: the latest detection at or before the alert's creation, or else the earliest after it.
- **Bikes.** For each episode: rider pickups and returns at docks within 400 m of its platforms during the episode (detection to end + 15 min) vs the 60 minutes before detection, divided by the same ratio for all docks. Pooled over episodes using per-minute rates.

**What was fixed in advance and what wasn't.** `PLAN.md` fixed the detector's parameters (2× headway, at least 10 min, 3 platforms, 15/5-minute windows, 15-minute merge, ±30 min matching, 400 m, 60 min) before any episode was seen. Added later, each disclosed here:
- the `:planned_work:` rule for alerts (evening of 12/4, a bug fix after seeing the alert types; it moves about 25 alerts out of the ground truth, the conservative direction);
- the 15-minute grace after an alert ends;
- `passageWatermarkMin=5`, from the ordering fix (21:20);
- `minPlatforms` and `strictStart` (21:15, below);
- the scoring corrections of 12/5 (below).

### A rule added after looking: minimum episode size (pre-registered holdout)

**Fixed at 2026-12-04 21:15 New York time, before any episode starting after 20:27 was scored.** The development period's episodes and matching did use data recorded after 20:27: episodes still running at 20:27, and alerts posted later. Nothing was committed to git at the time, so this time rests on this document's own record.

On the first 2 hours (episodes starting 18:28 to 20:27), episodes with no MTA alert looked small. In the output as of 21:15, they had a median of 14.5 minutes and 6 platforms, against 27 minutes and 15 platforms for episodes that matched an alert, and 9 of the 16 were on the N, Q, R and W. In the final output for the same period: 18 unmatched episodes, a median of 18.5 minutes and 8 platforms, against 48 minutes and 16 platforms for the 19 matched; 11 of the 18 on the N, Q, R and W. The feeds were not the cause: no feed went stale (data at most 12 s old), and N/Q/R/W train counts fell smoothly through the evening.

Because the rule was chosen after seeing that data, its score there is not evidence. It is tested only on episodes starting after the cutoff:

- **Rule:** `minPlatforms=8`. An episode counts once the 8th distinct platform since it began becomes overdue (not 8 at the same moment), and it is detected at that moment. A live system can apply this, since it does not need the episode's final size. The baseline, `minPlatforms=1`, detects at the 3rd platform (`minStations=3`); the paper calls the two "3 platforms" and "8 platforms".
- **Development period:** episodes starting 18:28:20 to 20:26:58. **Holdout:** episodes starting 20:27:00 to 23:55:02, when the holdout was first scored.
- **`strictStart=true`:** an episode belongs to the period it *starts* in, whenever it is detected, so the two periods share no episode. A side effect: an alert after 20:27 for a disruption that began before it cannot be detected in the holdout, which lowers holdout recall.
- **Compared:** the rule against the baseline, on precision, recall and lead time.

**Scoring corrections, 12/5 ~01:00, after the holdout was first scored.** A review found five problems in `EvaluateSubway`. All five are fixed, and both periods were rescored with both rules:
1. With `strictStart`, an episode also had to be *detected* in its period, so an episode starting before 20:27 whose 8th platform came after it fell in neither period. That removed 2 unmatched episodes from the rule's development score (0.70 → 0.64 when fixed). Now an episode belongs to the period it starts in.
2. Recall counted alert entries, not incidents.
3. The median of an even count took the upper middle value.
4. Alert end times were too early (see above).
5. `from=`/`until=` were read in the computer's time zone. That was correct here (Eastern), but would have been wrong elsewhere.

The first holdout scoring also came too early: at 23:55, the live output was about 20 minutes behind. Six of the rule's episodes (detected 23:36–23:53) and two of the baseline's weren't written yet, and because the rule detects later, this hurt the rule more. The table gives both scorings; the first is in `results/subway/holdout-first-scoring/`.

| | Episodes | Precision | Precision, alerts created during recording | Recall (incidents) | Median lead: earliest / nearest | Before the alert |
|---|---|---|---|---|---|---|
| **Development** (not evidence) | | | | | | |
| Baseline | 37 | 0.51 (19/37, CI 0.36–0.67) | 0.35 | 4/6 | 28.2 / 23.5 min | 4 of 4 |
| Rule | 25 | 0.64 (16/25, CI 0.45–0.80) | 0.48 | 4/6 | 16.5 / 16.5 min | 3 of 4 |
| **Holdout, corrected** | | | | | | |
| Baseline | 59 | **0.61** (36/59, CI 0.48–0.72) | 0.34 | **8/9** (CI 0.57–0.98) | 31.0 / 19.8 min | 8 of 8 |
| Rule | 39 | **0.62** (24/39, CI 0.46–0.75) | 0.36 | 8/9 | 26.0 / 26.0 min | 7 of 8 |
| *Holdout, first scoring (23:55)* | | | | | | |
| *Baseline* | *57* | *0.60* | | *11/12 entries* | *28.2 min* | *11 of 11* |
| *Rule* | *33* | *0.55* | | *11/12 entries* | *23.2 min* | *9 of 11* |

- **The rule's gain did not replicate.** On the development data it raised precision by 13 points; on the holdout, by 0.5 points (0.62 vs 0.61), while detecting later and catching one incident fewer before the MTA posted it. The first scoring had it *losing* precision (0.55 vs 0.60), but that was mostly the scoring cutoff. Either way, the baseline (`minPlatforms=1`) stays the detector.
- **The pattern behind the rule didn't repeat.** In the holdout, episodes with no alert are not smaller: a median of 12 platforms, against 11 for matched episodes.
- **The baseline on the holdout:** it caught 8 of the 9 unplanned incidents, all 8 before the MTA posted them. The median lead is 31 minutes from the earliest episode and 20 minutes from the nearest; the nearest is the fairer number. Leaving out episodes explained by planned work, precision is 0.73. Only 34% of episodes overlapped an alert first posted during the recording, so long-lived alerts carry much of the precision.
- **Small numbers.** Nine incidents. The recall interval runs from 0.57 to 0.98.

Files: `results/subway/dev-mp1/`, `dev-mp8/`, `holdout-mp1/`, `holdout-mp8/` (each with `summary.csv`, `episodes.csv` and `recall.csv`, per incident with both leads; no alert text).

Holdout commands (Windows):
```
spark-submit --class EvaluateSubway --master local[*] <jar> out\subway-live data\subway\alerts data\subway\schedule out\holdout-base from=2026-12-04T20:27:00 until=2026-12-04T23:55:02 strictStart=true
spark-submit --class EvaluateSubway --master local[*] <jar> out\subway-live data\subway\alerts data\subway\schedule out\holdout-rule from=2026-12-04T20:27:00 until=2026-12-04T23:55:02 strictStart=true minPlatforms=8
```
For the development period, use `until=2026-12-04T20:26:58` and no `from=`. Add `bikeEvents=out\live\events stationInfo=data\station_information\station_information-2026-12-04.json` for the bike effect.

## How to reproduce

Windows (after the phase 1 steps in `README.md`, section 4):
```
python recorder/record_subway.py      # record; stop with data\STOP_SUBWAY or Ctrl+C
curl -L -o data/subway/static/gtfs_subway.zip https://rrgtfsfeeds.s3.amazonaws.com/gtfs_subway.zip
run.cmd subway-schedule               # normal gaps from the timetable -> data\subway\schedule
run.cmd replay                        # phase 1 replay (the bike side)
run.cmd subway-replay                 # the four queries -> out\subway-replay
run.cmd subway-evaluate               # scores -> out\subway-replay\results
```

Linux / macOS:
```
JAR=target/out/jvm/scala-2.13.18/stationalerts/stationalerts_2.13-0.1-SNAPSHOT.jar
INFO=data/station_information/station_information-2026-12-04.json
unzip -o data/subway/static/gtfs_subway.zip -d data/subway/static/gtfs
spark-submit --class SubwaySchedule --master 'local[*]' $JAR data/subway/static/gtfs data/subway/schedule
python3 recorder/prepare_replay.py data/subway/trips
spark-submit --class SubwayDisruptions --master 'local[*]' $JAR replay data/subway/trips data/subway/schedule \
    out/subway-replay bikeEvents=out/replay/events stationInfo=$INFO
spark-submit --class EvaluateSubway --master 'local[*]' $JAR out/subway-replay data/subway/alerts \
    data/subway/schedule out/subway-replay/results bikeEvents=out/replay/events stationInfo=$INFO
```

The static timetable changes over time: use the one from the recording's dates (the MTA updates it a few times a year; this one was last modified October 28, 2026).

## Tests of the streaming job

`tests/subway-tests.ps1` compares every output row (passages, gaps, incidents) between runs:

Run 12/4 21:36 to 12/5 00:10 on the fixed jar, 172 snapshots (17:58 to 19:23), `-MaxSnapshots 172 -CrashAfterBatches 40` (`results/subway/subway-tests.txt`).

| Test | What it checks | Result |
|---|---|---|
| 1. Batch size | 1 file per batch (173 batches) vs 60 (4 batches); the timer design above | **Identical**: 16,965 passages, 15,906 gap rows, 233 incident windows; 948 vs 948 flags |
| 2. Replay = live | Replay vs `out\subway-live`, rows up to 19:03 | **Identical**: 13,172 passages, 12,663 gap rows, 210 incident windows |
| 3. Crash recovery | Replay killed after passages batch 39, restarted from its checkpoint | **Identical**; resumed at batch 40 |
| 3b. Crash in the gap tracker | Replay killed during gaps batch 200 (JVM force-killed, confirmed gone), restarted from its checkpoint | **Identical**; gaps resumed at batch 200 and finished at 685 |

Caveats, from the review:
- **Test 2 is really a second batch-size test.** The live job restarted at 21:25 with the fixed jar and processed everything before then in one large catch-up batch. The truly live run (19:24–21:25, `out\subway-live-v3`) used the pre-fix code.
- **Test 3 above recovers only query 1.** Replay runs the queries one after another, so a kill counted in `passages` batches lands while query 1 is running, and the gap tracker's state is never restored from a checkpoint. The script now takes `-CrashQuery gaps` (the default) to kill it during the gaps query instead. Rerun on 12/5 (row 3b): the JVM was killed during gaps batch 200, the restart resumed the gap tracker from its checkpoint at batch 200, and passages, gaps and incidents were identical to the uninterrupted run (`results/subway/subway-tests.txt`).
- **The kill is now checked.** The script used to print "killed" without checking. It now finds the JVM writing the crash folder, kills it, confirms it is gone, and fails otherwise. In the run above, the first run did stop: its log ends at batch 39, and only the restart's JVM was alive.
- **The script now fails loudly.** Any failed replay, missing or non-identical comparison, or empty comparison is listed at the end and makes it exit with code 1.

The first run of these tests, on the pre-fix jar, found the ordering bug described above: 18 of 16,800 gap rows differed in Test 1, and one incident window in Test 2.

## Results

Precision, recall and lead time are in the pre-registration section above. Episodes by route and what explained them are in `results/subway/*/episodes_by_route.csv`.

### Headway check (whole recording, 18:28 to 00:17)

`results/subway/headway_check.csv`: observed gaps between trains at each platform vs the timetable's. On 21 of the 26 routes, the median ratio of observed to scheduled gap is within 10% of 1. The 3 is at 2.35 (the evening's real disruption). C, Q and W are at 1.12 to 1.15, and the Z had 5 gaps.

The passage checks earlier in this report (637 flags, 0.87 of the timetable's trains seen, 92% of flags with no train passing, about 120 trains an hour vanishing) come from a one-off check of the first hour at about 7 pm, before the bug fixes. Its scripts weren't kept, so those numbers can't be reproduced from `results/`.

### Bike effect

Rider pickups and returns from the live phase 1 job (`out/live/events`), at docks within 400 m of each episode's platforms. Files: `bike_effect*.csv` and `bike_effect_subway_control.txt` in each `results/subway/` folder.

| Episodes | Docks near (median) | Pickups during ÷ before, near docks | Same, all docks | **Pickup lift** | **Return lift** |
|---|---|---|---|---|---|
| Development, all 37 | 55 | 0.722 | 0.804 | **0.90** | **0.92** |
| Development, the rule's 25 | 105 | 0.715 | 0.768 | **0.93** | **0.92** |
| Holdout, all 59 | | 0.586 | 0.607 | **0.97** | **0.91** |
| Holdout, the rule's 39 | | 0.575 | 0.585 | **0.98** | **0.95** |

Rates are per minute, pooled over episodes. "Before" is the hour before detection; "during" is detection to the end + 15 min, which can last up to 3¾ hours. The evening is winding down, so both ratios are below 1.

**No sign that riders switched to bikes.** In the development period, docks near a disruption got about 10% *quieter* than the city, for pickups and returns alike. Returns falling as much as pickups doesn't fit riders leaving the subway for bikes. In the holdout the drop is smaller (3–9%).

**A second control, added after seeing the result (not pre-registered).** Docks near the subway are mostly in Manhattan, whose evening may wind down differently from the city's. So the check compares against docks within 400 m of *other* subway platforms (1,407 of 2,520 docks). These can include docks near other platforms flagged at the same time.

| Pickup lift vs other subway docks | All episodes (bootstrap 95%) | Matched an alert | Not matched |
|---|---|---|---|
| Development, 37 | 0.89 (0.84–0.93) | 0.89 | 0.92 |
| Development, rule's 25 | 0.92 (0.86–0.98) | 0.90 | 0.98 |
| Holdout, 59 | 0.95 (0.85–1.06) | 0.87 | 1.11 |
| Holdout, rule's 39 | 0.97 (0.87–1.07) | 0.91 | 1.09 |

The overall lift barely moves against this control. Episodes that matched an MTA alert are consistently a little quieter (0.87–0.91) than ones that didn't (0.92–1.11), so the drop may be tied to real disruptions; but the two groups overlap, and the holdout intervals include no change. Episodes overlap in time and docks, so the bootstrap intervals are too narrow. Script: `charts/subway_bike_control.py`.

A possible reading, not tested here: fewer trains means fewer riders getting off at those stations, so fewer of them pick up a bike for the last mile. With one evening, this is a description, not a causal estimate.

## Limitations

- **One evening.** The MTA posts only a few unplanned alerts per evening, so recall rests on a handful of alerts. The plan asks for at least 3 weekdays; this is a first version.
- **Planned work and weekday schedule.** Friday evening uses the weekday timetable. Planned work that reroutes trains shows up as gaps; it is reported separately, not counted as a detection.
- **Passages are inferred,** not observed: a train whose stop list changes in a way we can't follow (rerouted, or a feed outage of several minutes) gives no passages, which can look like a gap. Feed outages are in the recorder log.
- **Late passages.** A passage more than 5 minutes behind the newest one (`passageWatermarkMin`) is dropped. Passages are inferred from snapshots, so an earlier train's passage can be written after a later train's; whether it is then late can depend on batching. On the test input, no output differed.
- **Trains that share a key.** Trains are keyed by trip ID up to the direction. In a sample of snapshots, about 0.3% of train rows shared that key with a different train (`109550_F..N54R` and `..N55R`), and one of the two is dropped for that snapshot, which can hide its passages. Keying by trip and train ID together would fix it; this wasn't changed, because the live run and the tests would have to be redone.
- **Lead time is an upper bound.** Detection is the flag's event time. The live job writes a flag up to about 5½ minutes later, and crediting the earliest episode on a route can count an older, unrelated one (see *Evaluation*).
- **Alerts are a noisy ground truth.** The MTA doesn't post every delay, and posts some with a lag, so "unexplained" episodes are not all false alarms. Some alerts stay up for hours and match many episodes, so precision counting only alerts created during the recording is much lower (about 0.35).
- **Bike effect:** observational, one evening, no control for why riders pick bikes at that time. The citywide ratio removes the evening's overall trend but not local events.

## Files

| Path | What it is |
|---|---|
| `recorder/record_subway.py` | Records the 8 subway feeds and the alerts |
| `src/main/scala/SubwaySchedule.scala` | Normal gaps between trains from the timetable |
| `src/main/scala/SubwayDisruptions.scala` | The streaming job (4 queries) |
| `src/main/scala/EvaluateSubway.scala` | Scores against MTA alerts; bike effect |
| `tests/subway-tests.ps1` | The tests above |
| `charts/subway_bike_control.py` | The bike effect against other subway docks |
| `results/subway/` | Outputs used in this report (no MTA alert text) |
