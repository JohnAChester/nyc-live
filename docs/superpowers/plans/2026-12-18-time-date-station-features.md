# Time, Date and Station-History Features Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add time, day-of-week and station/route-history inputs to the Citi Bike and subway models, choose input groups by walk-forward validation (lasso as a diagnostic), and test the chosen models once against the rules.

**Architecture:** The new inputs depend only on (key, time) and a history table, so one shared pure-Scala module computes them for training (UDF over recorded feature rows) and for the stream (inside `StationTracker` / `RouteTracker`). Each model folder carries `features.json` and `history.parquet`, so the scorer rebuilds the same inputs. PowerShell scripts run the folds, the threshold replays and the final test on the laptop.

**Tech Stack:** Scala 2.13.18, Spark 4.3.0 (SQL, Structured Streaming, MLlib), munit 1.1.1, sbt 2, PowerShell 5.1, Python 3 + matplotlib.

**Spec:** `docs/superpowers/specs/2026-12-18-time-date-station-features-design.md`

## Global Constraints

- All times New York local (`America/New_York`); hour of day 0-23; day type 0 = weekday, 1 = Sat/Sun.
- Bike label: empty-out within 20 minutes (`horizonMin` default). Subway label: new unplanned incident on the route within 30 minutes (as `SubwayRouteModel` today).
- History table built only from a run's training days; never from a validation or test day.
- Test days Fri 12/18 - Sun 12/20 are not read by any step before Task 7.
- Model settings as today: logistic `regParam 0.01`, `elasticNetParam 0`; gbt `maxIter 50, maxDepth 4, stepSize 0.1, subsamplingRate 0.8, seed 42`.
- A model folder without `features.json` is read as variant `base` (today's models keep working).
- Training and experiments run on the laptop only; nothing is deployed to the server in this plan.
- Commit only when the user has said to; work on branch `model-features` cut from `live-hourly-gap`.

## Review Focus

1. A station or route missing from the history table (new station, route with no training ticks) → citywide/system rate for that hour and day type, `hist_n = 0`, never a crash or NaN. (Task 1 test `unseenKeyFallsBackToHourRate`.)
2. Readings near midnight and on Sat/Sun → hour and day type from New York time, not UTC (a 23:30 EST reading is hour 23 of that day, not 04 of the next). (Task 1 test `usesNewYorkTime`.)
3. A model folder whose `features.json` names groups but lacks `history.parquet` → `Scorer.load` fails with a clear message instead of scoring with zeros. (Task 2 test `missingHistoryFails`.)
4. Stream and batch giving different probabilities for the same reading → the existing "Stream vs batch" lines must report a largest difference below 1e-6. (Task 5 Steps 4-5.)
5. A fold day with no positives (quiet weekend, no subway incidents) → PR-AUC reported as NaN for that day and the pooled number still computed from the pooled rows. (Task 6 Step 1, `feature_table.py --self-check`.)

---

### Task 1: Shared extra inputs and history lookup

**Files:**
- Create: `src/main/scala/ExtraFeatures.scala`
- Test: `src/test/scala/ExtraFeaturesTest.scala`

**Interfaces:**
- Produces:
  - `sealed trait Task; case object Bikes extends Task; case object Subway extends Task`
  - `case class FeatureSpec(task: Task, groups: Seq[String], historyK: Double = 60.0)` with `def extraNames: Seq[String]`, `def allNames: Seq[String]` (base names from `Features.names` / `RouteFeatures.names`, then extras), `def usesHistory: Boolean`. Valid groups: `time`, `dow`, `history`, always stored in that order.
  - `case class History(cells: Map[(String, Int, Int), (Double, Long)], fallback: Map[(Int, Int), Double])` — `(key, hour, dayType) -> (smoothed rate, readings)`, fallback `(hour, dayType) -> citywide rate`; `def lookup(key: String, hour: Int, dayType: Int): (Double, Long)`.
  - `object ExtraFeatures { def compute(spec: FeatureSpec, key: String, timeMs: Long, history: History): Array[Double]; def hourOf(timeMs: Long): Int; def dayTypeOf(timeMs: Long): Int }`
- Extra input names, in order:
  - Bikes `time`: `hour_sin`, `hour_cos` (from minute of day: 2π·min/1440), `weekend`. Subway `time`: `weekend` only (base already has hour).
  - `dow`: `dow_tue`, `dow_wed`, `dow_thu`, `dow_fri`, `dow_sat`, `dow_sun` (Monday is the baseline).
  - `history`: `hist_rate`, `hist_n` (= `log1p(readings)`).
- Keys: bikes `station_id`; subway `route_id + "|" + direction`.

- [ ] **Step 1: Write the failing tests** — `ExtraFeaturesTest` (munit):
  - `namesInOrder`: `FeatureSpec(Bikes, Seq("history","time")).extraNames == Seq("hour_sin","hour_cos","weekend","hist_rate","hist_n")`; `FeatureSpec(Subway, Seq("time","dow")).extraNames == Seq("weekend","dow_tue",...,"dow_sun")`.
  - `usesNewYorkTime`: for `2026-12-12T23:30:00-05:00` (Sat): `hourOf == 23`, `dayTypeOf == 1`; for `2026-12-14T00:10:00-05:00` (Mon): `hourOf == 0`, `dayTypeOf == 0`, dow flags all 0.
  - `timeValues`: at 06:00 New York, `hour_sin ≈ 1.0`, `hour_cos ≈ 0.0` (tolerance 1e-9).
  - `historyLookup`: a `History` with cell `("S1",8,0) -> (0.2, 120L)` gives `hist_rate 0.2`, `hist_n == math.log1p(120)`.
  - `unseenKeyFallsBackToHourRate`: unknown key at hour 8 weekday returns `(fallback((8,0)), 0)` → `hist_rate == fallback`, `hist_n == 0.0`; no NaN anywhere in `compute`'s output.

- [ ] **Step 2: Run to verify they fail** — `sbt "testOnly ExtraFeaturesTest"`; expected: compile error, `ExtraFeatures` not found.

- [ ] **Step 3: Implement `ExtraFeatures.scala`** — use `java.time.Instant.ofEpochMilli(t).atZone(ZoneId.of("America/New_York"))`; `FeatureSpec` rejects unknown groups with `IllegalArgumentException`.

- [ ] **Step 4: Run to verify they pass** — `sbt "testOnly ExtraFeaturesTest"`; expected: 5 passed. Also `sbt test`: FeaturesTest, RouteFeaturesTest, ArmedTest still pass.

- [ ] **Step 5: Commit** (if the user has said to) — `git add src/main/scala/ExtraFeatures.scala src/test/scala/ExtraFeaturesTest.scala; git commit -m "Shared time, day and history inputs for both models"`

### Task 2: History table and the model folder's `features.json`

**Files:**
- Create: `src/main/scala/ModelSpec.scala`
- Modify: `src/main/scala/Features.scala` (`Scorer`, `Scorer.load`)
- Test: `src/test/scala/ModelSpecTest.scala`

**Interfaces:**
- Consumes: `FeatureSpec`, `History`, `ExtraFeatures` (Task 1).
- Produces:
  - `object HistoryTable { def build(rows: DataFrame, k: Double): DataFrame; def toHistory(table: DataFrame): History }` — `rows` has columns `key: String`, `time: Timestamp`, `label: Double`; output columns `key, hour, day_type, rate, n` plus fallback rows with `key = "*"`.
  - `object ModelSpec { def write(dir: String, spec: FeatureSpec, history: Option[DataFrame], trainingDays: Seq[String]): Unit; def read(spark: SparkSession, dir: String, task: Task): (FeatureSpec, History) }` — `features.json` fields: `variant`, `task`, `groups`, `names`, `historyK`, `trainingDays`. No file → `(FeatureSpec(task, Nil), History.empty)`.
  - `class Scorer(model, spec: FeatureSpec, history: History)` with `def probability(base: Array[Double], key: String, timeMs: Long): Double`; `Scorer.load(spark, path, task)` checks `numFeatures == spec.allNames.size`.
- Smoothing (exact; computed per day type `d` and hour `h`):
  - `g` = overall positive rate of `rows`; `g_hd` = positive rate in hour `h`, day type `d` over all keys.
  - `r_key = (pos_key + k·g) / (n_key + k)` over all of the key's rows.
  - `prior = r_key · g_hd / g` (the key's propensity times the city's hour pattern; `g = 0` → `prior = g_hd`).
  - `rate = (pos_cell + k·prior) / (n_cell + k)`, `n = n_cell`. Fallback rows: `rate = g_hd`.

- [ ] **Step 1: Write the failing tests** — `ModelSpecTest` (munit, `SparkSession` `local[1]`):
  - `smoothingFormula`: 3 stations × 2 hours of hand-built rows; assert `rate` for one cell equals the formula above computed by hand (1e-12).
  - `roundTrip`: `ModelSpec.write` to a temp dir then `read` returns the same groups, names, k, and a `History` whose `lookup` matches the table.
  - `noSpecIsBase`: `read` on a dir without `features.json` gives `groups == Nil`.
  - `missingHistoryFails`: a `features.json` with `history` in groups and no `history.parquet` → `read` throws with a message naming the missing file.

- [ ] **Step 2: Run to verify they fail** — `sbt "testOnly ModelSpecTest"`; expected: compile error.

- [ ] **Step 3: Implement `ModelSpec.scala` and the `Scorer` changes** — JSON via Spark's own Jackson (`com.fasterxml.jackson.databind.ObjectMapper`, already on the classpath); `history.parquet` via `DataFrame.write.parquet`. Every current caller of `Scorer.load` / `probability` passes `Bikes` and `(base, stationId, timeMs)`.

- [ ] **Step 4: Run to verify they pass** — `sbt test`; expected: all suites pass.

- [ ] **Step 5: Commit** (if the user has said to) — `"Model folders carry their inputs and history table"`

### Task 3: Bike training with groups, and the lasso diagnostic

**Files:**
- Modify: `src/main/scala/TrainModel.scala`

**Interfaces:**
- Consumes: Task 1 and 2.
- Produces (command line):
  - `TrainModel train <replay dirs> <model dir> [groups=time,dow,history] [historyK=60]` — builds the history table from the training rows (`key = station_id`), appends extras via a UDF calling `ExtraFeatures.compute`, trains both models, writes the folder with `ModelSpec.write`, `train-summary.txt` lists coefficients/importances under `spec.allNames`.
  - `TrainModel auc <replay dirs> <model dir> <results file>` — reads the spec and history from the model folder; rebuilds the same inputs.
  - `TrainModel lasso <train dirs> <valid dirs> <results file> groups=...` — L1 logistic (`elasticNetParam 1`) at `regParam` ∈ {1e-4, 3e-4, 1e-3, 3e-3, 1e-2}; history from the train dirs only; per penalty: validation PR-AUC and non-zero coefficients listed by group (`base`, `time`, `dow`, `history`).
  - `reference(...)` keeps using base columns 0 (`bikes`) and 14 (`min_bikes_30`).

- [ ] **Step 1: Run a small check before the change** — `TrainModel train out\model\sat\features out\features\check-base` with the current jar; keep its `train-summary.txt` for comparison.
- [ ] **Step 2: Implement the options above.**
- [ ] **Step 3: Verify base is unchanged** — rerun Step 1 with the new jar and no `groups`; expected: the PR-AUC lines and coefficients in `train-summary.txt` match Step 1 exactly, and the folder has `features.json` with `groups: []`.
- [ ] **Step 4: Verify the groups path** — `train out\model\sat\features,out\model\sun\features out\features\check-all groups=time,dow,history`, then `auc out\retrain\mon\features out\features\check-all out\features\check-all-auc.txt`; expected: 26 names in `features.json` (15 + 3 + 6 + 2), `history.parquet` present, AUC file written, no NaN.
- [ ] **Step 5: Verify lasso** — `lasso out\model\sat\features out\model\sun\features out\features\check-lasso.txt groups=time,dow,history`; expected: 5 penalty rows, larger penalties keep fewer inputs.
- [ ] **Step 6: Commit** (if the user has said to) — `"Bike training: input groups and the lasso report"`

### Task 4: Subway training with groups, and the lasso diagnostic

**Files:**
- Modify: `src/main/scala/SubwayRouteModel.scala`

**Interfaces:**
- Consumes: Task 1 and 2 with `Subway`, key `route_id|direction`.
- Produces: `train` and `evaluate` accept `groups=` / `historyK=` exactly as Task 3 (history from the `trainable` rows in `from`-`until`); `evaluate` reads the spec and history from the model folder. New mode `SubwayRouteModel lasso <routes dirs> <alerts dir> <results file> trainFrom= trainUntil= validFrom= validUntil= groups=...` with the same penalty grid and report as Task 3. Alert scoring (rules, thresholds, `stream` rows) unchanged.

- [ ] **Step 1: Run the current jar** — `train out\learning\subway\run\routes out\learning\subway\alerts out\features\sw-base from=2026-12-05T00:00:00 until=2026-12-12T00:00:00`; keep `train-summary.txt`.
- [ ] **Step 2: Implement.**
- [ ] **Step 3: Verify base unchanged** — rerun Step 1 with the new jar; expected: identical PR-AUC lines and coefficients.
- [ ] **Step 4: Verify groups** — same window with `groups=time,dow,history`, then `evaluate ... from=2026-12-12T00:00:00 until=2026-12-13T00:00:00`; expected: 22 names (13 + 1 + 6 + 2), `summary.txt` with logistic/gbt rows and no NaN PR-AUC.
- [ ] **Step 5: Verify lasso** — trainFrom 12/5, trainUntil 12/12, validFrom 12/12, validUntil 12/13; expected: 5 penalty rows.
- [ ] **Step 6: Commit** (if the user has said to) — `"Subway training: input groups and the lasso report"`

### Task 5: The streams compute the extra inputs

**Files:**
- Modify: `src/main/scala/StationAlerts.scala` (`StationTracker`, model loading around line 338)
- Modify: `src/main/scala/SubwayRoutes.scala` (`RouteTracker`), `src/main/scala/SubwayDisruptions.scala` (route model loading)

**Interfaces:**
- Consumes: `Scorer.load(spark, path, task)` and `probability(base, key, timeMs)` (Task 2).
- Produces: `StationTracker` scores `scorer.probability(Features.compute(hist), r.station_id, r.time.getTime)`; `RouteTracker` likewise with `route_id|direction` and the tick time. `emitFeatures` / `routeFeatures` still write base inputs only. No change when no model is given.

- [ ] **Step 1: Implement.**
- [ ] **Step 2: Unit tests still pass** — `sbt test`.
- [ ] **Step 3: Base features unchanged** — build the jar (`sbt package`); replay `out\learning\bikes\days\2026-12-12\` input (refreeze with `freeze_day.py 2026-12-12 1 out\features\parity data\server\status status-`) with `emitFeatures=true`, and compare with `out\learning\bikes\days\2026-12-12\features` using `CompareOutputs`; expected: `RESULT: IDENTICAL`.
- [ ] **Step 4: Stream/batch parity, bikes** — replay the same day with `model=out\features\check-all\gbt threshold=0.3 emitFeatures=true`, then `TrainModel auc` on it with `out\features\check-all`; expected: `Stream vs batch (gbt): largest difference in probability` below 1e-6.
- [ ] **Step 5: Stream/batch parity, subway** — freeze trips 12/11-12/12 (`freeze_span.py 2026-12-11T00:00 2026-12-13T00:00 out\features\sw-parity data\server\subway\trips trips-`), replay with `routeModel=out\features\sw-all\logistic`, `evaluate` 12/12; expected: `Stream probability vs batch logistic: largest difference` below 1e-6. (`sw-all` = Task 4 Step 4's folder.)
- [ ] **Step 6: Run the streaming tests** — `powershell -File tests\streaming-tests.ps1` and `tests\subway-tests.ps1`; expected: every `RESULT: IDENTICAL`.
- [ ] **Step 7: Commit** (if the user has said to) — `"Streams score models that use the new inputs"`

### Task 6: Walk-forward selection script

**Files:**
- Create: `experiments/feature-select.ps1`, `experiments/feature_table.py`

**Interfaces:**
- Consumes: Tasks 3-5 commands; per-day bike features (`out\model\{sat,sun}\features`, `out\retrain\{mon,tue}\features`, `out\learning\bikes\days\2026-12-{09..15}\features`); new per-day features for 12/16 and 12/17 made by the script with `freeze_day.py ... data\server\status status-`; subway `out\learning\subway\run\routes` and `alerts`.
- Produces: `out\features\select\` with, per task, fold D ∈ {12-12 … 12-17} and variant ∈ {`base`, `time`, `time-dow`, `time-history`, `time-dow-history`}: model folders `models\<task>\<variant>\<D>\`, AUC files; `lasso-<task>-<D>.txt`; threshold runs for the chosen variant; `SELECTION.md`.

Order of work in the script (each step skipped when its output exists, as in `learning-curve.ps1`):
1. Per fold and variant: train on 12/05 … D-1, score D (`auc` / `evaluate`). Pool PR-AUC over the 6 days from the pooled rows (write each fold's scored rows' `label, probability` to parquet; `feature_table.py` pools them).
2. Lasso per fold with all groups.
3. Choose per task: highest pooled PR-AUC; a smaller variant within 0.005 wins; model type = the better of gbt / logistic.
4. Thresholds for the chosen variant only: bikes — replay each D with its fold's model at thresholds 0.05, 0.1, 0.15, 0.2, 0.3, 0.4, 0.5 (`windowMin=20 horizonMin=10 low=1`), `EvaluateAlerts`; subway — the fold's `evaluate` already scores thresholds. Pool F1 over days (sum alerts/hits/caught over days, then P, R, F1); the rules pooled the same way.
5. Gate: write `PASS`/`STOP` per task to `SELECTION.md` (model pooled F1 > best rule pooled F1).

- [ ] **Step 1: Write `feature_table.py` with a check** — `python experiments/feature_table.py --self-check` builds two fake folds, one with no positives; expected output: that fold's PR-AUC `nan`, pooled PR-AUC a number.
- [ ] **Step 2: Write `feature-select.ps1`.**
- [ ] **Step 3: Dry run** — `-Folds 2026-12-12 -Variants base,time` ; expected: 2 bike + 2 subway model folders, a `SELECTION.md` with both variants.
- [ ] **Step 4: Full run in the background** (hours) — then read `SELECTION.md`; report the table, the lasso summary and the gate to the user before Task 7.
- [ ] **Step 5: Commit** (if the user has said to) — `"Walk-forward selection of input groups"`

### Task 7: Final test, once (after the 12/21 pull)

**Files:**
- Create: `experiments/feature-test.ps1`; extend `experiments/feature_table.py` with a `test` report and chart.

**Interfaces:**
- Consumes: the chosen variant, model type and threshold per task from `out\features\select\SELECTION.md`; only tasks marked `PASS`.
- Produces: `out\features\test\RESULTS.md`, `out\features\test\features-test.png`.

Steps of the script: confirm `data\server\status` and `trips` are complete to 2026-12-21 05:00Z (`freeze_day.py` fails otherwise); train the chosen variant on 12/05-12/17 (bikes: per-day features through 12/17; subway: routes through 12/17); bikes — freeze 12/18 for 3 days, replay with the model at the chosen threshold, `EvaluateAlerts`, features replay and `auc`; subway — one new replay of 12/17-12/20 into `out\features\subway-test` (12/17 warms up the state, as in `score-today.ps1`), server trips and alerts only, `evaluate` 12/18-12/21 with the chosen threshold; table and chart with the rules beside each model.

- [ ] **Step 1: Write the script; run it with `-WhatIf`-style `-DryRun`** that prints the commands; check no command reads 12/18-12/20 before the train step finishes.
- [ ] **Step 2: Run it once** (after the 12/21 pull) and send `RESULTS.md` and the chart to the user.
- [ ] **Step 3: Commit** (if the user has said to) — `"Final test of the new inputs against the rules"`

Go-live is out of this plan: it needs its own approval after Task 7.
