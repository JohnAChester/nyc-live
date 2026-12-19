# Time, date and station-history features for the alert models

Date: 2026-12-18. Repo: nyc-live (`final-project/`). Status: draft for approval.

## Intent

The course project is over; nyc-live is now a production system on the Lightsail server.
The goal is a Citi Bike model and a subway model that **beat the rules on held-out days**,
then run live, and keep improving as more days are recorded. The learning-curve run
(`out/learning/RESULTS.md`, 12/18) showed that more training days do not help: on Wed-Thu
12/16-17 the bike gbt scores PR-AUC 0.184-0.187 and F1 0.37-0.38 for 4, 7 and 11 training
days, below the low-count rule (F1 0.433). The subway logistic model reaches F1 0.22 at
best, tying the 3-platform rule (0.216). The limit is the inputs, not the amount of data.

What the models see today:
- Bikes (`Features.names`, 15 inputs): only the station's last 30 minutes (bikes, docks,
  fill, drain slopes, deltas, time to empty, changes, minutes since change, min bikes).
  Nothing about the hour, the day, or which station it is.
- Subway (`RouteFeatures.names`, 13 inputs): route gaps and flags over the last 15-120
  minutes, scheduled headway, and hour of day (`hour_sin`, `hour_cos`). No day type, no
  route identity.

**Neither live job runs a model today.** The server runs `StationAlerts live ...` and
`SubwayDisruptions live ...` with no `model=` / `routeModel=`; the site shows rule alerts.

## Goals

1. Add three candidate input groups to both models: time of day plus weekend; day of week;
   station (route) history.
2. Choose which groups to keep with a grouped walk-forward comparison, with an L1
   (lasso) logistic regression as a side diagnostic.
3. Test the chosen models once on fresh days against the rules.
4. For each task where the model beats the best rule on that test, make it able to run in
   the live job (go-live is a separate, gated step; see below).
5. Leave behind a repeatable procedure (scripts and model folders that carry their own
   feature list) that a later scheduled retrain can reuse.

## Non-goals

- A scheduled, automatic retrain-and-deploy loop. Designed later, once this round shows the
  inputs work. This round only keeps it possible.
- New data sources (weather, events, neighbouring stations). Candidates for a later round.
- Changing the rules or their tuned settings.
- Changing the paper or its results; the 12/7-8 holdout stays as scored.

## Anti-goals (a failure even if it "works")

- **Leakage:** any station/route history computed from a day the model is scored on.
- **Peeking at the test days** (Fri 12/18 - Sun 12/20) before the variant, model type and
  threshold are fixed.
- **Stream/batch mismatch:** the live job computing an input differently from training.
- **Slowing the server:** the live jobs must stay well under the 30% CPU baseline, and
  Lumbr's search speed must not suffer. Training stays on the laptop.
- Picking a variant by many small comparisons (single-feature stepwise) on a few days.

## Constraints

- Spark 4.3, Scala 2.13, sbt 2; MLlib `LogisticRegression` and `GBTClassifier` as today.
- Data: laptop recording 12/4-12/9 plus server recording 12/7 onward (pulled nightly to
  `data/server`). About 13 full days; each weekday seen about twice.
- All times New York local (EST in December), as the existing code uses.
- The deployed jar is `b2426bd` plus the retention and citywide patches (built in a
  scratch folder), not `main`; the live branch is `live-hourly-gap` (PR #2, open).
- Commit and push only when the user asks.

## Approaches considered

1. **Grouped comparison with walk-forward validation, lasso as a diagnostic (chosen by
   the user).** A few cumulative groups, each scored on the same walk-forward folds. Few
   comparisons, so little room for luck; works for both gbt and logistic.
2. **Lasso path as the method.** One L1 logistic fit per penalty selects inputs. Cheap, but
   it only tunes logistic regression, the weaker bike model. Kept as the diagnostic.
3. **Forward stepwise by single input.** Most granular, most prone to luck with few
   validation days, and slow (about 10 min per gbt fit, times every input, every step).

## Design

### Key idea: derive the new inputs from (key, time), not from the stream's history

All three new groups depend only on the station or route, the reading's time, and (for
history) a lookup table. So they do **not** need new replays: the existing feature
replays already record `station_id` / `route_id`, `direction` and `time` with every row.
One shared function computes the extra inputs from those, and is called both by training
(a UDF over the recorded rows) and by the live scorer, so stream and batch use the same
code (same pattern as `Features.compute` today).

- Bikes: `ExtraFeatures.bikes(stationId, timeMs, groups, history): Array[Double]`.
- Subway: `ExtraFeatures.route(routeId, direction, timeMs, groups, history): Array[Double]`.
- The model input is the base inputs followed by the extra inputs, in a fixed order.

### Input groups (cumulative variants)

| Group | Bikes | Subway |
|---|---|---|
| base | the 15 inputs as today | the 13 inputs as today (already has hour sin/cos) |
| time | `hour_sin`, `hour_cos` (minute of day), `weekend` (Sat/Sun = 1) | `weekend` |
| dow | 7 one-hot day-of-week flags | 7 one-hot day-of-week flags |
| history | see below | see below |

Variants compared: `base`, `+time`, `+time+dow`, `+time+history`, `+time+dow+history`.

**Station history (bikes).** From the training days only: for each station, hour of day
(0-23) and day type (weekday / weekend), the share of readings with an empty-out within 20
minutes (the training label), shrunk toward the station's overall rate and then toward the
citywide rate for that hour and day type (empirical-Bayes / additive smoothing; weight =
readings in the cell, prior strength k chosen once, e.g. k = 60 readings ~ one hour).
Inputs: `hist_rate` (the smoothed rate) and `hist_n` (log of readings behind it). Stations
not in the table get the citywide rate and `hist_n = 0`.

**Route history (subway).** Same, per route, direction, hour and day type: the share of
ticks followed by a new unplanned incident within 30 minutes (the subway label), smoothed
toward the route's overall rate and the system rate. Inputs `hist_rate`, `hist_n`.

The table is rebuilt for every training run from that run's training days, saved inside
the model folder, and loaded by the scorer. It is never built from a validation or test day.

### Model folder

`<model dir>/` holds `gbt/`, `logistic/`, `features.json` (variant name, groups, the full
ordered input names, history prior k, training days), `history.parquet` (when the variant
uses history) and `train-summary.txt` as today. `Scorer.load` reads `features.json` instead
of assuming `Features.names.size`; a folder without it is read as `base` (today's models
keep working).

### Training and scoring code

- `TrainModel` / `SubwayRouteModel` take `groups=time,dow,history` (default: none = base).
  They build the history table from the training rows, append the extra inputs, train,
  and write the folder above. `auc` / `evaluate` read `features.json` and rebuild the same
  inputs for the scored rows using the saved history table.
- New option `lasso=true`: fits L1 logistic regression (`elasticNetParam=1`) at
  `regParam` in {1e-4, 3e-4, 1e-3, 3e-3, 1e-2} on the full input set and reports, per
  penalty, validation PR-AUC and the non-zero coefficients grouped by input group.
  Diagnostic output only; it does not choose the variant.
- The stream: `StationTracker` calls `Features.compute(hist) ++ ExtraFeatures.bikes(...)`
  when the loaded model asks for extra groups; `RouteTracker` likewise. `emitFeatures` keeps
  writing only the base inputs (extras are derived later), so recorded features stay
  compatible.

### Selection protocol (validation)

- **Folds:** expanding window, walk-forward. For each validation day D in Sat 12/12 - Thu
  12/17 (6 days, both weekend days included): train on every full day from Sat 12/5 to the
  day before D, history table from those days, score D.
- **Per fold and variant:** train gbt and logistic (settings as today), record PR-AUC on D.
  Cheap: no replay, batch scoring of the recorded rows.
- **Choice:** per task, the variant and model type with the highest pooled validation
  PR-AUC; a smaller variant wins if it is within 0.005 (prefer fewer inputs).
- **Threshold:** for the chosen variant only, replay each validation day D with **its own
  fold model** (trained on 12/5 to D-1, with that fold's history table) inside the stream
  (the real alert path: `EvaluateAlerts` / `SubwayRouteModel evaluate`) at thresholds
  0.05-0.5, and take the best F1 pooled over the 6 days. Never one model trained on the
  validation days: that would leak them into the threshold and the gate. The rules are
  scored on the same days for comparison.
- **Gate to the test:** proceed only if the chosen model's pooled validation F1 beats the
  best rule's. Otherwise report and stop for that task.

### Final test (once)

- Days: Fri 12/18 - Sun 12/20 (three days, a weekend included; ready after the 12/21 pull).
- Model: the chosen variant, model type and threshold, retrained on 12/5-12/17 (history
  table from those days). Scored once with the stream replay, rules beside it. Result
  written to `out/features/RESULTS.md` with a chart, as for the learning curve.
- **Pass:** model F1 above the best rule's F1 on the test days, for that task.

### Go-live (gated, separate approval)

For a task that passes: retrain on every full day through 12/20, build the jar, and run
the live job with `model=` (`routeModel=`) and the threshold. Measure CPU before and after
on the server; roll back if the 1-hour average rises more than about 3 points or stays
above 20%. How model alerts appear on the site is decided at that point (see open
question). Deploying needs the user's approval, as every production change does.

### Outputs and where things go

- Code: `src/main/scala/ExtraFeatures.scala` (new), changes in `Features.scala`
  (Scorer), `TrainModel.scala`, `SubwayRouteModel.scala`, `SubwayRoutes.scala`,
  `StationAlerts.scala`.
- Scripts: `experiments/feature-select.ps1` (folds, variants, lasso, threshold replays),
  `experiments/feature-test.ps1` (final test), `experiments/feature_table.py`.
- Results: `out/features/` (validation table, lasso report, test RESULTS.md, chart).
- Inputs reused: bike feature replays per day (`out/model/{sat,sun}`, `out/retrain/{mon,tue}`,
  `out/learning/bikes/days/*`), the subway route ticks `out/learning/subway/run/routes`
  and alerts `out/learning/subway/alerts`. New: bike features for 12/16-12/20 and subway
  route ticks through 12/20.

## Left to the builder

- Exact smoothing formula and prior k, as long as it is fixed before the test.
- Holiday handling (none in the data before 12/24; note it as a known gap).
- Whether the lasso grid needs widening if every penalty keeps all or no inputs.
- Spark memory settings and how to parallelise folds on the laptop (12 cores, 31 GB).

## Open questions for the user

- When a model goes live, should its alerts replace the rule alerts on the site, appear
  beside them, or run in shadow (recorded, not shown) for a few days first?
