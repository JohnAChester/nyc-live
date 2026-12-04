# Design Review, 12/4/2026

Two independent reviewers looked at the work done so far (recorder, `StationAlerts`, `EvaluateAlerts`, `run.cmd`, logs, the first ~16 minutes of recording):
- **Reviewer A:** Spark / streaming engineering correctness
- **Reviewer B:** methodology, evaluation validity, fit to the assignment

Each then responded to the other's findings. Data claims were re-checked against the recording. Nothing below has been changed in the code yet.

## Verdict on the overall approach: keep

All three agree:
- **Structured Streaming fits the problem.** Per-station state, event time, watermarks and checkpoint recovery are what the tool is for. A grader will accept it, and the honest note that scale-out is unused reads well.
- **Recording the feed ourselves and reporting every result from a replay** of the same code is a sound reproducibility design.
- **The baseline rule is scored exactly like the model**, which makes the comparison fair.

The recording itself is raw and unaffected by any of the bugs below. Fixing the job and replaying costs no data.

## Decisions

| # | Issue | Raised by | Discussion | Decision |
|---|---|---|---|---|
| 1 | **Event time / dedupe loses real changes.** 447 of 3,736 bike-count changes (12%) happen while `last_reported` stays the same. Dedupe on (station, last_reported) plus the tracker's "time must move forward" check (`StationAlerts.scala:118`) discards them. That's about 29% of empty-outs. | B, confirmed by A and by recount | **A:** event time = `feed_last_updated` (the snapshot time). It is strictly increasing per station, identical live and replay, and line 118 works unchanged. Cost: times are up to ~60 s late. **B:** keep `last_reported`, add `fetched_at` as a tie-breaker and special-case equal timestamps in the tracker. More code; B worried the snapshot time would "break ordering". | **A's fix.** The snapshot time increases for every station, so it cannot break ordering. `last_reported` evidently isn't "time of last change" in this feed anyway, and 60 s doesn't matter against a 20-minute horizon. Dedupe key becomes (station, last_reported, bikes, ebikes, docks). State the 60 s in the report. |
| 2 | **Changes lost after a quiet spell.** `hist.size > 1` is checked after the 15-minute trim, so the first change after 15+ quiet minutes isn't emitted (`StationAlerts.scala:121–127`). | A, confirmed by B and code check | Both agree. B notes the fix adds *hard* cases (no fitted rate possible), so recall drops, which is honest. | **Fix** (`prev.isDefined && delta != 0`). Also report recall on "stations with at least 3 reports in the prior 15 min". |
| 3 | **Not-renting stations** count as empty-outs (6 of 87 so far). | B, A agrees | A: filter in the job, so we never alert on a station that can't rent. | **Filter `is_renting = 0` in the job.** |
| 4 | **Truck pickups:** drops of 5+ bikes in one report (4 of 87) are rebalancing, not demand. | B | A: don't silently exclude; ≥5 is arbitrary and could be a group ride. | **Report both ways:** all empty-outs, and excluding single drops of 5 or more. |
| 5 | **Flicker:** 0→1→0 makes two empty-outs; one alert can count twice. | B, A agrees | Score empty-outs as episodes with the same re-arm-at-4 rule as alerts. | **Fix** (symmetric with alerts). |
| 6 | **Recall at the start of the scored window:** early empty-outs lose warnings that came before `scoreFrom`. Warm-up starts from the earliest event, not the first fetch. | B, A agrees | Both agree. | **Fix:** recall looks back to `scoreFrom − horizon`; warm-up from the first `fetched_at`. |
| 7 | **Replay order follows file modification time,** which `git clone`, `hdfs put` and unzip can scramble. Results would silently change. | A and B independently | Both: set each file's time from its name (`os.utime`) and fail the replay if the order is still wrong. | **Fix:** a prepare/check step, and publish the file count and SHA-256 checksums. |
| 8 | **Staleness limit 30 min vs 10-min watermark:** the effective limit is 10 min after batch 0. Measured 0 real readings lost. | A, B agrees | Low impact, especially after fix 1. | **Make them consistent** (both 10 min) and state it. |
| 9 | **Is replay really equal to live?** | A | A: in practice yes for events. Prove it, don't claim it. | **Add two tests:** diff live vs replay events (`exceptAll` both ways), and replay with 60 vs 1 files per batch. Both go in the tool-experience section. |
| 10 | **Citywide window query:** in replay it runs as one batch, the last 10–15 min of windows are never emitted (append mode), and the first window covers only part of its 15 minutes. | A | **A** first suggested batch; **B** said keep it, as it's the only window + watermark aggregation. A agreed on reflection. | **Keep as streaming.** Relabel it "net change in available bikes" (it undercounts and includes trucks). Drop the partial first window. Note the unemitted tail; show the live run's output in the report. |
| 11 | **Baseline isn't compared at equal alert volume.** At 1–2 bikes, the drain rule nearly duplicates the low-count rule. | B | Not disputed by A. | **Do:** sweep `low` 1–5 and `horizonMin` 10–30 for a precision–recall chart. Split drain alerts by bikes at alert time (1–2 vs ≥3, where the model adds value). Count empty-outs only the drain rule caught. |
| 12 | **Tuning on test data** (one Friday evening). | B | Parameters were fixed in PLAN.md before any results, which helps. | **Main results use the pre-registered parameters.** The sweep picks on 3–5 pm and is reported on 5–9 pm (or Monday 12/7 if recorded). Note "one Friday in December" as a limitation. |
| 13 | **Late-data test** as planned would test the staleness filter, not the watermark. | A, B agrees | Injected readings must be behind the watermark but inside the staleness limit. | **Fix the test design.** |
| 14 | **Dataset license wording** in PLAN.md may be wrong: B recalls the Citi Bike license may forbid redistributing the data *as a standalone dataset*. | B (unverified) | Must be checked before publishing the recording. | **To do:** read and quote the current license; if needed, publish the recording only as part of the project. |
| 15 | Reproducibility: `run.cmd` is Windows-only; PLAN promises CSV outputs the job doesn't write; report cleaning counts. | B | — | **Add** plain `spark-submit` commands for Linux/macOS, write CSV copies, count rows after each cleaning step. |
| 16 | Smaller: `ProgressLog` uses a local path (breaks on YARN); no state TTL (fine at 2,500 stations, note it); `numInputRows` counts rows before filtering; a redundant `Armed` line. | A | — | Make `ProgressLog` local-only/skip on YARN; note the rest. |

## Status after applying fixes (12/4, ~3:15 pm)

| # | Status |
|---|---|
| 1 | Done. Event time = snapshot time; dedupe on (station, last_reported, bikes, ebikes, docks). First replay keeps 6,452 changes in 23 min (before: ~3,700 in 16 min). |
| 2 | Done. A change is compared with the previous reading even after it leaves the fit window. Events now carry `readings_in_window`. |
| 3 | Done. Stations with `is_renting = 0` are filtered in the job. |
| 4, 5, 6 | Done in `EvaluateAlerts`: empty-outs are episodes (re-arm at 4). Every result is reported for `all` / `excl_truck_drops` / `excl_truck_quiet`. Recall counts alerts up to one horizon before the scored period. The warm-up starts at the first snapshot. Precision and recall get 95% Wilson intervals. |
| 7 | Done. `recorder/prepare_replay.py` sets file times from names, fails if the order is still wrong, and writes `data/MANIFEST.txt` (count, gaps, SHA-256). `run.cmd replay` runs it first. |
| 8 | Resolved by #1: the watermark is now on snapshot time, so it only drops whole snapshots that arrive out of order. `maxStaleMin = 30` is purely the dead-station filter. |
| 10 | Done. Columns renamed `net_bikes_removed` / `net_bikes_added`; `EvaluateAlerts` writes `citywide.csv` without partial first windows. |
| 11 | Partly done: `by_bikes_at_alert.csv` and `overlap.csv`. **To do:** precision–recall sweep over `low` and `horizonMin` (several replays; `filesPerBatch=60` makes them fast, once test 9 shows it gives identical output). |
| 12 | `from=` / `until=` options added to `EvaluateAlerts` for choosing settings on one period and reporting on another. Main results stay on the PLAN.md parameters. |
| 15 | Partly done: CSVs are written by `EvaluateAlerts`. **To do:** Linux/macOS commands in the report; cleaning counts. |
| 16 | Done: `ProgressLog` only writes for local output folders; redundant arming line removed. |
| 14 | Done. B's recollection was right: clause (b) forbids publishing the data "as a stand-alone dataset" but allows it "as source material" in non-commercial analyses and reports. PLAN.md updated: the recording ships only with the project, plus a no-affiliation note (clauses g/h). |
| 9, 13 | Done: `tests/streaming-tests.ps1` (batch size 1 vs 60, replay vs live, crash and restart, late snapshots 20 and 5 min behind). The first run failed 3 of 4 tests and exposed a new bug: de-duplicating unchanged reports across snapshots kept an arbitrary copy per batch, so results depended on batch boundaries, and quiet stations accepted late readings. Fixed by de-duplicating only repeats of the same snapshot; all 4 tests now pass (`results/streaming-tests.txt`). |

**Added after the review (user request, ~4:30 pm): cause of each change.** Every change is labeled `riders`, `van_refill`, `van_pickup`, `reactivated`, `disabled` or `large_other` from the change in free docks and disabled bikes in the same minute (`refillMin = 5`, recorded in PLAN.md before evening results). This replaces review item 4's "drop of 5+ bikes" proxy: in the first 89 minutes, 73 of 86 such jumps were reactivations, not vans. The evaluator now scores rider-caused empty-outs separately, counts rescued alerts, measures how long stations stay empty, and tallies changes by cause.

Also fixed while testing: Spark 4 runs with ANSI SQL on by default, so a division by zero (a rule with no alerts yet) failed the evaluation. All ratios now use `try_divide`. That's a first-hand note for the experience section.

**Early signal, not a result:** a test evaluation on the first 23 minutes (10-minute horizon, 5-minute warm-up) gave the drain rule 101 alerts at stations with 3+ bikes and 0 hits. It may be too trigger-happy on short dips. Too little data to judge, and the parameters stay as pre-registered; the rush-hour data will tell.

## Done well (both reviewers)

- The recorder hands files to Spark safely (dot-prefixed temp file, atomic rename, glob filter).
- Layered deduplication, one code path for live and replay, every parameter on the command line, and progress metrics captured.
- The planned tests of the tool itself (recovery, late data, replay = live, speed) map directly onto "evaluate the first-hand experience".
