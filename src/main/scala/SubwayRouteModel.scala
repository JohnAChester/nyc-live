// John Chester | CISC 5950 Big Data Computing | Phase 2b (subway route model) | 12/7/2026
//
// SubwayRouteModel: trains and scores the route-alert model, in batch.
//
// Input: the "routes" output of SubwayDisruptions run with routeFeatures=true (or
// routeModel=): one row per route, direction and 5-minute tick, with RouteFeatures' 13
// features and, when the stream ran a model, its probability in "score".
//
// Label: 1 if an unplanned MTA incident listing the route (either direction) is created in
// the horizonMin minutes after the tick. Incidents are alert entries grouped by the id before
// the last colon, classified by SubwayAlerts (the same ground truth as EvaluateSubway).
// Ticks when an unplanned alert on the route is already up are "left out": not trained or
// scored on, and no rule fires there.
//
// train: logistic regression and gradient-boosted trees, settings fixed in advance, on
//   the ticks in [from, until) -> <model dir>/logistic, <model dir>/gbt, train-summary.txt
// evaluate: scores each rule on the ticks in [from, until) -> <results dir>/rules.csv,
//   summary.txt. Rules: each model at each threshold (batch transform of the saved models,
//   or the stream's own probability as "stream"), and the detector's rule (flagged_15 >= 3,
//   and >= 8). A rule alerts at a tick when its score reaches the threshold and re-arms at
//   the first tick below it. Precision: alerts (up to horizonMin before the period's end)
//   followed by a new unplanned incident on the route within horizonMin. Recall: incidents
//   created from horizonMin after the period's start, new on at least one of their routes,
//   with an alert on one of them in the horizonMin before creation. Lead: creation minus the
//   earliest such alert.
//
// Usage:
//   spark-submit --class SubwayRouteModel --master local[*] <jar> train <routes dir>[,...] <alerts dir> \
//       <model dir> from=<NY local time> until=<NY local time> [horizonMin=30] \
//       [groups=time+dow+history] [historyK=60]
//   spark-submit --class SubwayRouteModel --master local[*] <jar> evaluate <routes dir>[,...] <alerts dir> \
//       <model dir> <results dir> from=... until=... [horizonMin=30] [thresholds=0.05,0.1,...] \
//       [scored=<folder>] [policies=<csv>: other ways to alert, see AlertPolicy]
//   spark-submit --class SubwayRouteModel --master local[*] <jar> lasso <routes dir>[,...] <alerts dir> \
//       <results file> from=... until=... validFrom=... validUntil=... groups=... [horizonMin=30]
// groups, historyK, scored and lasso work as in TrainModel.

import java.io.{File, PrintWriter}
import java.sql.Timestamp

import org.apache.spark.ml.classification.{GBTClassificationModel, GBTClassifier, LogisticRegression,
  LogisticRegressionModel}
import org.apache.spark.ml.functions.{array_to_vector, vector_to_array}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

object SubwayRouteModel {
  case class Tick(key: String, route: String, time: Long, leftOut: Boolean, scores: Map[String, Double])
  case class Incident(id: String, created: Long, routes: Set[String], isNew: Boolean)
  case class Result(rule: String, threshold: Double, alerts: Int, scoredAlerts: Int, correct: Int,
      incidents: Int, caught: Int, medianLead: Double) {
    def precision: Double = if (scoredAlerts > 0) correct.toDouble / scoredAlerts else Double.NaN
    def recall: Double = if (incidents > 0) caught.toDouble / incidents else Double.NaN
    def f1: Double = { val p = precision; val r = recall; if (p + r > 0) 2 * p * r / (p + r) else 0.0 }
  }

  /** The ticks to learn from or rank: no unplanned alert up yet, and a label that doesn't
   *  look past the period's end (it would read the next day's incidents). */
  def usable(ticks: DataFrame, until: Timestamp, horizonMs: Long): DataFrame =
    ticks.filter(!col("left_out") && col("time") <= lit(new Timestamp(until.getTime - horizonMs)))

  def main(args: Array[String]): Unit = {
    val usage = "Usage: SubwayRouteModel train <routes dir>[,...] <alerts dir> <model dir> from=... until=...\n" +
      "       SubwayRouteModel evaluate <routes dir>[,...] <alerts dir> <model dir> <results dir> from=... until=...\n" +
      "       SubwayRouteModel lasso <routes dir>[,...] <alerts dir> <results file> from=... until=... validFrom=... validUntil=... groups=..."
    if (args.length < 4 || !Set("train", "evaluate", "lasso").contains(args(0))) { System.err.println(usage); sys.exit(1) }
    val mode = args(0)
    val routeDirs = args(1).split(",").map(_.trim).filter(_.nonEmpty).toSeq
    val alertsDir = args(2)
    val modelDir = args(3)
    val nPos = if (mode == "evaluate") 5 else 4
    if (args.length < nPos) { System.err.println(usage); sys.exit(1) }
    val resultsDir = if (mode == "evaluate") args(4) else modelDir
    def pairs(rest: List[String]): List[String] = rest match {
      case k :: v :: tail if !k.contains("=") => s"$k=$v" :: pairs(tail)
      case x :: tail => x :: pairs(tail)
      case Nil => Nil
    }
    val kv = pairs(args.drop(nPos).toList).map(_.split("=", 2)).map(a => a(0) -> a(1)).toMap
    kv.keys.filterNot(Set("from", "until", "horizonMin", "thresholds", "groups", "historyK", "scored", "policies", "validFrom", "validUntil"))
      .foreach(k => throw new IllegalArgumentException(s"Unknown parameter: $k"))
    require(kv.contains("from") && kv.contains("until"), "from= and until= are required")
    require(mode == "evaluate" || !kv.contains("scored"), "scored= is for evaluate")
    require(mode != "evaluate" || !kv.contains("groups"), "evaluate takes the model's own groups (features.json)")
    require((mode == "lasso") == (kv.contains("validFrom") && kv.contains("validUntil")),
      "validFrom= and validUntil= are for lasso, which needs them")
    val asked = FeatureSpec(Subway, ModelInputs.parseGroups(kv.getOrElse("groups", "")),
      kv.get("historyK").map(_.toDouble).getOrElse(60.0))
    // from=/until= are New York local time on any machine
    java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("America/New_York"))
    def local(s: String) = Timestamp.valueOf(java.time.LocalDateTime.parse(s))
    val from = local(kv("from"))
    val until = local(kv("until"))
    val horizonMs = (kv.get("horizonMin").map(_.toDouble).getOrElse(30.0) * 60000).toLong
    val thresholds = kv.get("thresholds").map(_.split(",").map(_.toDouble).toSeq)
      .getOrElse(Seq(0.05, 0.1, 0.15, 0.2, 0.3, 0.4, 0.5))

    val spark = SparkSession.builder().appName("Subway route model")
      .config("spark.sql.session.timeZone", "America/New_York")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val ticksAll = routeDirs.map(spark.read.parquet(_)).reduce(_ unionByName _)
      .dropDuplicates("route_id", "direction", "time")
    val recEnd = ticksAll.agg(max("time")).head().getTimestamp(0)
    val alerts = SubwayAlerts.load(spark, alertsDir, recEnd).filter(col("category") === "unplanned").cache()
    val entries = alerts.select(col("incident_id"), col("created"), col("until"), explode(col("routes")).as("route_id"))
    val incidentRoutes = alerts.groupBy("incident_id").agg(min("created").as("created"))
      .join(entries.select("incident_id", "route_id").distinct(), "incident_id")

    // Label and left-out flag per tick in a period; "features" is the vector of base inputs
    def labeled(from: Timestamp, until: Timestamp): DataFrame = {
      val inPeriod = ticksAll.filter(col("time") >= lit(from) && col("time") < lit(until))
      val soon = col("i.route_id") === col("t.route_id") && col("i.created") > col("t.time") &&
        col("i.created") <= col("t.time") + expr(s"INTERVAL ${horizonMs / 1000} SECONDS")
      val inc = incidentRoutes.select(col("route_id"), col("created")).as("i")
      val ticks = inPeriod.as("t").join(inc, soon, "left_semi").withColumn("label", lit(1.0))
        .unionByName(inPeriod.as("t").join(inc, soon, "left_anti").withColumn("label", lit(0.0)))
      val leftOutKeys = ticks.as("l").join(entries.as("e"),
          col("e.route_id") === col("l.route_id") && col("e.created") <= col("l.time") && col("e.until") > col("l.time"),
          "left_semi")
        .select("route_id", "direction", "time").withColumn("left_out", lit(true))
      ticks.join(leftOutKeys, Seq("route_id", "direction", "time"), "left")
        .withColumn("left_out", coalesce(col("left_out"), lit(false)))
        .withColumn("key", concat_ws("|", col("route_id"), col("direction")))
        .withColumn("flagged_15", col("features").getItem(1))
        .withColumn("features", array_to_vector(col("features")))
    }

    if (mode == "lasso") {
      val validUntil = local(kv("validUntil"))
      val lines = ModelInputs.lassoReport(usable(labeled(from, until), until, horizonMs),
        usable(labeled(local(kv("validFrom")), validUntil), validUntil, horizonMs), asked)
      TrainModel.writeLines(args(3), lines)
      lines.foreach(println)
      spark.stop()
      return
    }

    val recorded = labeled(from, until).cache()
    // Every tick, for the rules (evaluate), and the ones to learn from or score
    val (spec, data, trainable, history) =
      if (mode == "train") {
        val (d, h) = ModelInputs.forTraining(usable(recorded, until, horizonMs), asked)
        (asked, recorded, d.cache(), h)
      } else {
        val (sp, h) = ModelSpec.read(spark, modelDir, Subway)
        val d = ModelInputs.forScoring(recorded, sp, h).cache()
        (sp, d, usable(d, until, horizonMs), None)
      }

    val report = Vector.newBuilder[String]
    val nTicks = data.count()
    val nUsed = trainable.count()
    val nLabel1 = trainable.filter(col("label") === 1.0).count()
    val nInc = incidentRoutes.filter(col("created") >= lit(from) && col("created") < lit(until))
      .select("incident_id").distinct().count()
    report += s"Ticks $from to $until (NYC time): $nTicks, of which ${nTicks - nUsed} left out (an unplanned alert already up)"
    report += f"Used: $nUsed, of which $nLabel1 (${100.0 * nLabel1 / math.max(nUsed, 1)}%.2f%%) are followed by a new unplanned incident within ${horizonMs / 60000}%d min"
    report += s"Unplanned incidents created in the period: $nInc"

    if (mode == "train") {
      val lr = new LogisticRegression().setRegParam(0.01).setElasticNetParam(0.0)
        .setStandardization(true).setMaxIter(100).fit(trainable)
      val gbt = new GBTClassifier().setMaxIter(50).setMaxDepth(4).setStepSize(0.1)
        .setSubsamplingRate(0.8).setSeed(42).fit(trainable)
      lr.write.overwrite().save(s"$modelDir/logistic")
      gbt.write.overwrite().save(s"$modelDir/gbt")
      ModelSpec.write(spark, modelDir, spec, history, ModelInputs.days(trainable))
      report += TrainModel.aucLine("reference, flagged_15 (training rows)", trainable, "flagged_15")
      report += TrainModel.aucLine("logistic (training rows)", lr.transform(trainable))
      report += TrainModel.aucLine("gbt (training rows)", gbt.transform(trainable))
      report += "Logistic regression coefficients (original feature units; correlated features):"
      spec.allNames.zip(lr.coefficients.toArray).foreach { case (f, c) => report += f"  $f%-21s $c%+.5f" }
      report += f"  intercept             ${lr.intercept}%+.5f"
      report += "Gradient-boosted trees, feature importance:"
      spec.allNames.zip(gbt.featureImportances.toArray).sortBy(-_._2)
        .foreach { case (f, v) => report += f"  $f%-21s $v%.3f" }
      TrainModel.writeLines(s"$modelDir/train-summary.txt", report.result())
    } else {
      val lr = LogisticRegressionModel.load(s"$modelDir/logistic")
      val gbt = GBTClassificationModel.load(s"$modelDir/gbt")
      ModelSpec.check(lr.numFeatures, spec, modelDir)
      ModelSpec.check(gbt.numFeatures, spec, modelDir)
      report += TrainModel.aucLine("reference, flagged_15", trainable, "flagged_15")
      report += TrainModel.aucLine("logistic", lr.transform(trainable))
      report += TrainModel.aucLine("gbt", gbt.transform(trainable))

      // Every tick in the period (left-out ones too: they re-arm rules), with each rule's score
      val p1 = vector_to_array(col("probability"))(1)
      val byLr = lr.transform(data)
        .select(col("route_id"), col("direction"), col("time"), p1.as("logistic"))
      val byGbt = gbt.transform(data)
        .select(col("route_id"), col("direction"), col("time"), p1.as("gbt"))
      val scored = data.select(col("route_id"), col("direction"), col("time"), col("left_out"), col("score"),
          col("flagged_15"))
        .join(byLr, Seq("route_id", "direction", "time")).join(byGbt, Seq("route_id", "direction", "time"))
        .cache()
      val streamed = scored.filter(col("score") >= 0)
      val hasStream = !streamed.isEmpty
      if (hasStream) for (m <- Seq("logistic", "gbt")) {
        val d = streamed.agg(max(abs(col(m) - col("score")))).head().getDouble(0)
        report += f"Stream probability vs batch $m: largest difference $d%.2e"
      }
      val ticks = scored.collect().map { r =>
        val base = Map("logistic" -> r.getAs[Double]("logistic"), "gbt" -> r.getAs[Double]("gbt"),
          "flagged_15" -> r.getAs[Double]("flagged_15"))
        Tick(s"${r.getAs[String]("route_id")}|${r.getAs[String]("direction")}", r.getAs[String]("route_id"),
          r.getAs[Timestamp]("time").getTime, r.getAs[Boolean]("left_out"),
          if (hasStream) base + ("stream" -> r.getAs[Double]("score")) else base)
      }.toVector

      // Incidents, and whether each is new on at least one of its routes
      val ent = entries.collect().map(r => (r.getAs[String]("incident_id"), r.getAs[String]("route_id"),
        r.getAs[Timestamp]("created").getTime, r.getAs[Timestamp]("until").getTime)).toVector
      val incidents = ent.groupBy(_._1).map { case (id, es) =>
        val c = es.map(_._3).min
        val routes = es.map(_._2).toSet
        val isNew = routes.exists(rt => !ent.exists(e => e._1 != id && e._2 == rt && e._3 <= c && e._4 > c))
        Incident(id, c, routes, isNew)
      }.toVector

      val rules = (for (m <- Seq("logistic", "gbt") ++ (if (hasStream) Seq("stream") else Nil); t <- thresholds)
        yield (m, t)) ++ Seq(("flagged_15", 3.0), ("flagged_15", 8.0))
      val results = rules.map { case (m, t) => score(m, t, ticks, incidents, from.getTime, until.getTime, horizonMs) }
      new File(resultsDir).mkdirs()
      val w = new PrintWriter(new File(s"$resultsDir/rules.csv"), "UTF-8")
      try {
        w.println("rule,threshold,alerts,scored_alerts,correct,precision,precision_lo,precision_hi," +
          "incidents,caught,recall,recall_lo,recall_hi,f1,median_lead_min")
        results.foreach { r =>
          val (plo, phi) = wilson(r.correct, r.scoredAlerts)
          val (rlo, rhi) = wilson(r.caught, r.incidents)
          w.println(Seq(r.rule, r.threshold, r.alerts, r.scoredAlerts, r.correct, f4(r.precision), f4(plo), f4(phi),
            r.incidents, r.caught, f4(r.recall), f4(rlo), f4(rhi), f4(r.f1), f4(r.medianLead)).mkString(","))
        }
      } finally w.close()
      kv.get("policies").foreach { path =>
        val flags = Seq(1, 2, 3, 5, 8)
        val rules: Seq[(String, Double, Tick => Boolean)] =
          flags.map(n => (s"flagged_15>=$n", 0.0, (k: Tick) => k.scores("flagged_15") >= n)) ++
            (for (m <- Seq("logistic", "gbt"); p <- thresholds; n <- 0 +: flags.init) yield
              (if (n == 0) m else s"$m&flagged_15>=$n", p,
                (k: Tick) => k.scores(m) >= p && k.scores("flagged_15") >= n))
        val lines = for ((name, p, holds) <- rules; repeat <- Seq(false, true)) yield {
          val x = score(name, p, holds, if (repeat) Some(horizonMs) else None, ticks, incidents,
            from.getTime, until.getTime, horizonMs)
          Seq(name, p, repeat, x.scoredAlerts, x.correct, x.incidents, x.caught).mkString(",")
        }
        TrainModel.writeLines(path, "rule,threshold,repeat,alerts,hits,events,caught" +: lines)
      }
      report += "Rule, threshold: alerts, precision (95% interval), recall (95% interval) of new incidents, F1, median lead"
      results.foreach { r =>
        val (plo, phi) = wilson(r.correct, r.scoredAlerts)
        val (rlo, rhi) = wilson(r.caught, r.incidents)
        report += f"  ${r.rule}%-10s ${r.threshold}%5.2f: ${r.alerts}%5d alerts, precision ${r.precision}%.3f ($plo%.2f-$phi%.2f), " +
          f"recall ${r.caught}/${r.incidents} = ${r.recall}%.3f ($rlo%.2f-$rhi%.2f), F1 ${r.f1}%.3f, lead ${r.medianLead}%.1f min"
      }
      val best = results.filter(r => Set("logistic", "gbt")(r.rule))
        .maxBy(r => (r.f1, if (r.medianLead.isNaN) Double.MinValue else r.medianLead))
      report += f"Best model by F1 (ties: longer median lead): ${best.rule} at ${best.threshold}%.2f (F1 ${best.f1}%.3f)"
      TrainModel.writeLines(s"$resultsDir/summary.txt", report.result())
      // Last: the experiment scripts take this folder as the sign that the rest is written
      kv.get("scored").foreach(path => ModelInputs.writeScored(trainable,
        Seq("gbt" -> (gbt.transform(_)), "logistic" -> (lr.transform(_))), path))
    }
    report.result().foreach(println)
    spark.stop()
  }

  /** Alerts of one rule, and their precision, recall and lead (see the header). */
  def score(rule: String, t: Double, ticks: Vector[Tick], incidents: Vector[Incident], from: Long, until: Long,
      horizonMs: Long): Result =
    score(rule, t, (k: Tick) => k.scores(rule) >= t, None, ticks, incidents, from, until, horizonMs)

  /** The same for any condition, alerting again every `repeatMs` while it holds (None: once). */
  def score(rule: String, t: Double, holds: Tick => Boolean, repeatMs: Option[Long], ticks: Vector[Tick],
      incidents: Vector[Incident], from: Long, until: Long, horizonMs: Long): Result = {
    val alerts = ticks.groupBy(_.key).values.flatMap { unsorted =>
      val ts = unsorted.sortBy(_.time)
      AlertPolicy.fires(ts.map(k => AlertPolicy.Step(k.time, holds(k), canFire = !k.leftOut)), repeatMs,
        armedAtStart = true).map(ts)
    }.toVector
    val scoredAlerts = alerts.filter(a => a.time >= from && a.time <= until - horizonMs)
    val correct = scoredAlerts.count(a => incidents.exists(i => i.routes(a.route) && i.created > a.time &&
      i.created <= a.time + horizonMs))
    val counted = incidents.filter(i => i.isNew && i.created >= from + horizonMs && i.created < until)
    val leads = counted.flatMap { i =>
      val before = alerts.filter(a => i.routes(a.route) && a.time >= i.created - horizonMs && a.time < i.created)
      if (before.isEmpty) None else Some((i.created - before.map(_.time).min) / 60000.0)
    }
    Result(rule, t, alerts.size, scoredAlerts.size, correct, counted.size, leads.size, median(leads))
  }

  def median(xs: Seq[Double]): Double = {
    val s = xs.sorted
    if (s.isEmpty) Double.NaN else if (s.size % 2 == 1) s(s.size / 2) else (s(s.size / 2 - 1) + s(s.size / 2)) / 2
  }

  /** 95% Wilson interval for k of n. */
  def wilson(k: Int, n: Int): (Double, Double) = {
    if (n == 0) return (Double.NaN, Double.NaN)
    val z = 1.959964
    val p = k.toDouble / n
    val d = 1 + z * z / n
    val c = (p + z * z / (2 * n)) / d
    val h = z * math.sqrt(p * (1 - p) / n + z * z / (4.0 * n * n)) / d
    (c - h, c + h)
  }

  private def f4(x: Double): String = if (x.isNaN) "" else f"$x%.4f"
}
