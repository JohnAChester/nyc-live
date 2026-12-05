// John Chester | CISC 5950 Big Data Computing | Practical project | 12/4/2026
//
// EvaluateAlerts: batch job that scores StationAlerts' alerts against what actually
// happened in the same recording.
//
//   empty-out  a station goes from at least 1 bike to 0. Counted as episodes with the same
//              hysteresis as the alerts: after an empty-out, the station must get back to
//              `rearm` bikes before another one counts (so 0 -> 1 -> 0 is one empty-out).
//   hit        an alert followed by an empty-out at that station within horizonMin minutes
//   precision  hits / alerts
//   recall     empty-outs with an alert of that rule in the horizonMin minutes before / empty-outs
//   lead time  minutes from the alert to the empty-out, for hits
//
// Every rule ("drain_rate" and the "low_count" baseline) is scored the same way, against
// three sets of empty-outs, by the cause StationAlerts gave the last drop (ChangeCause):
//   all                    every empty-out
//   rider_caused           only empty-outs whose last drop was riders (not bikes becoming
//                          disabled, not a van pickup): the demand the rules try to foresee
//   rider_caused_active    also without quiet stations: fewer than 3 distinct station reports
//                          in the fit window, so the fitted rate had little to go on
//
// Refills:
//   rescued alert   an alert that didn't come true, but a van refilled the station (van_refill)
//                   within horizonMin: a crew acted. Counted separately, never added into
//                   precision (precision_counting_rescues shows what it would be).
//   back in service an alert that didn't come true, with no van refill, but disabled bikes came
//                   back into service (reactivated) within horizonMin. Context only: these status
//                   flips are frequent and mostly unrelated to the alert.
//   time empty      minutes from an empty-out to the station's next bike, and what brought it
//
// Scored period: from the first snapshot + warmupMin (stations need history) to the last
// snapshot, optionally narrowed with from=/until= (to choose settings on one period and
// report on another). Alerts are scored for precision only up to horizonMin before the end
// (later ones can't be checked); for recall, any alert in the horizonMin before an empty-out
// counts, even one before the scored period.
//
// Usage:
//   spark-submit --class EvaluateAlerts --master local[*] <jar> <out dir> <results dir> \
//       [horizonMin=20] [warmupMin=20] [rearm=4] \
//       [from=2026-12-04T17:00] [until=2026-12-04T21:00]          (NYC local time)
// Reads <out dir>/events and <out dir>/citywide (written by StationAlerts).
// Writes to <results dir>: summary.csv, by_hour.csv, by_bikes_at_alert.csv, overlap.csv,
//   empty_durations.csv, changes_by_cause.csv, hits.csv, alerts.csv, citywide.csv, recording.txt

import java.io.{File, PrintWriter}
import java.sql.Timestamp

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._

case class Change(station_id: String, time: Timestamp, bikes: Int, delta: Int, reports_in_window: Int, cause: String)
case class EmptyOut(
    station_id: String, empty_time: Timestamp, cause: String, quiet: Boolean,
    recovered_time: Option[Timestamp], recovered_by: Option[String])

object EvaluateAlerts {
  def main(args: Array[String]): Unit = {
    if (args.length < 2) {
      System.err.println("Usage: EvaluateAlerts <out dir> <results dir> [key=value ...]")
      sys.exit(1)
    }
    val Array(outDir, resultsDir) = args.take(2)
    // key=value, or key value (Windows cmd splits arguments at "=")
    val opts = args.drop(2).mkString(" ").replace("=", " ").split("\\s+").filter(_.nonEmpty)
      .grouped(2).collect { case Array(k, v) => k -> v }.toMap
    val known = Set("horizonMin", "warmupMin", "rearm", "from", "until")
    opts.keys.filterNot(known).foreach(k => throw new IllegalArgumentException(s"Unknown parameter: $k"))
    val horizonMin = opts.get("horizonMin").map(_.toDouble).getOrElse(20.0)
    val warmupMin = opts.get("warmupMin").map(_.toDouble).getOrElse(20.0)
    val rearm = opts.get("rearm").map(_.toInt).getOrElse(4)

    val spark = SparkSession.builder()
      .appName("Citi Bike Alert Evaluation")
      .config("spark.sql.session.timeZone", "America/New_York") // hours of day in NYC time
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    val events = spark.read.parquet(s"$outDir/events").cache()
    // Event time is the snapshot time, so min/max are the first and last snapshots
    val Seq(start, end) = events.agg(min("time"), max("time")).head().toSeq.map(_.asInstanceOf[Timestamp])
    def local(s: String) = Timestamp.valueOf(java.time.LocalDateTime.parse(s))
    def later(a: Timestamp, b: Timestamp) = if (a.after(b)) a else b
    def earlier(a: Timestamp, b: Timestamp) = if (a.before(b)) a else b
    val scoreFrom = later(new Timestamp(start.getTime + (warmupMin * 60000).toLong),
      opts.get("from").map(local).getOrElse(start))
    val scoreUntil = earlier(end, opts.get("until").map(local).getOrElse(end))
    val alertsUntil = new Timestamp(scoreUntil.getTime - (horizonMin * 60000).toLong)
    val horizonSec = (horizonMin * 60).toLong
    if (!alertsUntil.after(scoreFrom))
      println(s"WARNING: no alerts can be scored for precision ($scoreFrom to $alertsUntil): recording too short")

    // ---- Ground truth: empty-out episodes ----
    val emptyOuts = events.filter(col("kind") === "change")
      .select("station_id", "time", "bikes", "delta", "reports_in_window", "cause").as[Change]
      .groupByKey(_.station_id)
      .flatMapGroups { (_, changes) =>
        // Armed like the alert rules (StationTracker): only if the station's first reading
        // had `rearm` bikes. (Before 12/5/2026 every station started armed, so a station that
        // started low and emptied counted as a miss no rule could have caught.)
        var armed: Option[Boolean] = None
        val found = scala.collection.mutable.ArrayBuffer.empty[EmptyOut]
        var open = -1 // index of an empty-out still waiting for its next bike
        for (c <- changes.toVector.sortBy(_.time.getTime)) {
          val before = c.bikes - c.delta
          if (armed.isEmpty) armed = Some(before >= rearm) // unchanged since the first reading
          if (open >= 0 && c.bikes > 0) {
            found(open) = found(open).copy(recovered_time = Some(c.time), recovered_by = Some(c.cause))
            open = -1
          }
          if (c.bikes >= rearm) armed = Some(true)
          if (c.bikes == 0 && before > 0 && armed.contains(true)) {
            armed = Some(false)
            found += EmptyOut(c.station_id, c.time, c.cause, quiet = c.reports_in_window < 3, None, None)
            open = found.size - 1
          }
        }
        found.iterator
      }
      .toDF().cache()

    // Bikes added other than by riders: van refills and disabled bikes put back into service
    val operatorAdds = events
      .filter(col("kind") === "change" && col("cause").isin("van_refill", "reactivated"))
      .select(col("station_id"), col("time").as("add_time"), col("cause").as("add_cause"))

    val allAlerts = events.filter(col("kind") === "alert")
      .select(col("rule"), col("station_id"), col("name"), col("time").as("alert_time"),
        col("bikes"), col("drain_per_min"), col("minutes_to_empty"))
      .cache()
    val scoredAlerts = allAlerts.filter(col("alert_time") >= scoreFrom && col("alert_time") <= alertsUntil)
    // The two rules are scored even if one never fired; "model" only when the replay had a model
    val ruleNames = Seq("drain_rate", "low_count") ++
      (if (allAlerts.filter(col("rule") === "model").isEmpty) Nil else Seq("model"))
    val rules = ruleNames.toDF("rule")
    val secs = (c: String) => unix_timestamp(col(c))

    /** For each scored alert: the first van refill, and the first reactivation, within the horizon. */
    val refillAfterAlert = scoredAlerts.as("a")
      .join(operatorAdds.as("o"),
        col("a.station_id") === col("o.station_id") &&
          secs("o.add_time") > secs("a.alert_time") &&
          secs("o.add_time") <= secs("a.alert_time") + horizonSec)
      .groupBy(col("a.rule"), col("a.station_id"), col("a.alert_time"))
      .agg(min(when(col("o.add_cause") === "van_refill", col("o.add_time"))).as("refill_time"),
        min(when(col("o.add_cause") === "reactivated", col("o.add_time"))).as("reactivated_time"))
      .cache()

    /** Each scored alert with its first empty-out within the horizon (null if none). */
    def alertOutcomes(empties: DataFrame): DataFrame = scoredAlerts.as("a")
      .join(empties.as("e"),
        col("a.station_id") === col("e.station_id") &&
          secs("e.empty_time") > secs("a.alert_time") &&
          secs("e.empty_time") <= secs("a.alert_time") + horizonSec,
        "left")
      .groupBy(col("a.rule"), col("a.station_id"), col("a.name"), col("a.alert_time"),
        col("a.bikes"), col("a.drain_per_min"), col("a.minutes_to_empty"))
      .agg(min(col("e.empty_time")).as("empty_time"))
      .withColumn("hit", col("empty_time").isNotNull)
      .withColumn("lead_min", (secs("empty_time") - secs("alert_time")) / 60.0)
      .join(refillAfterAlert, Seq("rule", "station_id", "alert_time"), "left")
      .withColumn("rescued", !col("hit") && col("refill_time").isNotNull)
      .withColumn("back_in_service", !col("hit") && col("refill_time").isNull && col("reactivated_time").isNotNull)

    /** Each scored empty-out and rule, with the earliest alert of that rule in the horizon before. */
    def emptyOutcomes(empties: DataFrame): DataFrame = empties
      .filter(col("empty_time") >= scoreFrom && col("empty_time") <= scoreUntil)
      .crossJoin(rules).as("e")
      .join(allAlerts.as("a"),
        col("a.rule") === col("e.rule") && col("a.station_id") === col("e.station_id") &&
          secs("a.alert_time") < secs("e.empty_time") &&
          secs("a.alert_time") >= secs("e.empty_time") - horizonSec,
        "left")
      .groupBy(col("e.rule"), col("e.station_id"), col("e.empty_time"))
      .agg(min(col("a.alert_time")).as("first_alert"))
      .withColumn("caught", col("first_alert").isNotNull)
      .withColumn("warning_min", (secs("empty_time") - secs("first_alert")) / 60.0)
      .withColumn("caught_10min", col("caught") && col("warning_min") >= 10)

    def summarize(label: String, empties: DataFrame): DataFrame = {
      val a = alertOutcomes(empties).groupBy("rule").agg(
        count(lit(1)).as("alerts"),
        sum(col("hit").cast("int")).as("hits"),
        expr("percentile(lead_min, array(0.25, 0.5, 0.75))").as("lead_q"),
        avg(when(col("hit"), (col("lead_min") >= 10).cast("int"))).as("hits_with_10min_warning"),
        sum(col("rescued").cast("int")).as("rescued_by_refill"),
        sum(col("back_in_service").cast("int")).as("back_in_service_no_empty"))
      val e = emptyOutcomes(empties).groupBy("rule").agg(
        count(lit(1)).as("empty_outs"),
        sum(col("caught").cast("int")).as("caught"),
        sum(col("caught_10min").cast("int")).as("caught_10min"))
      rules.join(a, Seq("rule"), "left").join(e, Seq("rule"), "left")
        .na.fill(0, Seq("alerts", "hits", "empty_outs", "caught", "caught_10min", "rescued_by_refill", "back_in_service_no_empty"))
        .select(
          lit(label).as("empty_outs_counted"), col("rule"), col("alerts"), col("hits"),
          round(try_divide(col("hits"), col("alerts")), 3).as("precision"),
          wilson(col("hits"), col("alerts"), lower = true).as("precision_lo95"),
          wilson(col("hits"), col("alerts"), lower = false).as("precision_hi95"),
          col("empty_outs"), col("caught"),
          round(try_divide(col("caught"), col("empty_outs")), 3).as("recall"),
          wilson(col("caught"), col("empty_outs"), lower = true).as("recall_lo95"),
          wilson(col("caught"), col("empty_outs"), lower = false).as("recall_hi95"),
          round(expr("try_divide(2 * try_divide(hits, alerts) * try_divide(caught, empty_outs), try_divide(hits, alerts) + try_divide(caught, empty_outs))"), 3).as("f1"),
          round(col("lead_q")(0), 1).as("lead_p25_min"),
          round(col("lead_q")(1), 1).as("lead_median_min"),
          round(col("lead_q")(2), 1).as("lead_p75_min"),
          round(col("hits_with_10min_warning"), 3).as("hits_with_10min_warning"),
          col("rescued_by_refill"),
          round(try_divide(col("hits") + col("rescued_by_refill"), col("alerts")), 3).as("precision_counting_rescues"),
          col("back_in_service_no_empty"),
          // Secondary (added 12/5/2026): share of empty-outs warned of 10+ minutes ahead,
          // the warning a crew needs; F1 alone favors late alerts
          round(try_divide(col("caught_10min"), col("empty_outs")), 3).as("recall_10min"))
    }

    val sets = Seq(
      "all" -> emptyOuts,
      "rider_caused" -> emptyOuts.filter(col("cause") === "riders"),
      "rider_caused_active" -> emptyOuts.filter(col("cause") === "riders" && !col("quiet")))
    val summary = sets.map { case (label, df) => summarize(label, df) }.reduce(_ unionByName _)

    // The rest uses all empty-outs
    val alertsAll = alertOutcomes(emptyOuts).cache()
    val emptiesAll = emptyOutcomes(emptyOuts).cache()

    val byHour = emptiesAll.groupBy(col("rule"), hour(col("empty_time")).as("hour"))
      .agg(count(lit(1)).as("empty_outs"), sum(col("caught").cast("int")).as("caught"))
      .join(alertsAll.groupBy(col("rule"), hour(col("alert_time")).as("hour"))
          .agg(count(lit(1)).as("alerts"), sum(col("hit").cast("int")).as("hits")),
        Seq("rule", "hour"), "outer")
      .na.fill(0)
      .withColumn("precision", round(try_divide(col("hits"), col("alerts")), 3))
      .withColumn("recall", round(try_divide(col("caught"), col("empty_outs")), 3))
      .orderBy("rule", "hour")

    // Where does the drain rule add something? Alerts at 1-2 bikes overlap with the baseline.
    val byBikes = alertsAll
      .withColumn("bikes_at_alert", when(col("bikes") <= 2, "1-2").otherwise("3+"))
      .groupBy("rule", "bikes_at_alert")
      .agg(count(lit(1)).as("alerts"), sum(col("hit").cast("int")).as("hits"),
        expr("percentile(lead_min, 0.5)").as("lead_median_min"))
      .withColumn("precision", round(try_divide(col("hits"), col("alerts")), 3))
      .withColumn("lead_median_min", round(col("lead_median_min"), 1))
      .orderBy("rule", "bikes_at_alert")

    // Which empty-outs did each rule catch, and how much more warning did drain_rate give?
    val perEmpty = emptiesAll.groupBy("station_id", "empty_time").pivot("rule", Seq("drain_rate", "low_count"))
      .agg(first(col("caught")).as("caught"), first(col("warning_min")).as("warning"))
    val overlap = perEmpty
      .withColumn("caught_by",
        when(col("drain_rate_caught") && col("low_count_caught"), "both")
          .when(col("drain_rate_caught"), "drain_rate only")
          .when(col("low_count_caught"), "low_count only")
          .otherwise("neither"))
      .groupBy("caught_by")
      .agg(count(lit(1)).as("empty_outs"),
        round(expr("percentile(drain_rate_warning - low_count_warning, 0.5)"), 1).as("median_extra_warning_min_drain_vs_low"))
      .orderBy("caught_by")

    val hits = alertsAll.filter(col("hit"))
      .select(col("rule"), col("station_id"), col("name"), col("alert_time"), col("empty_time"),
        round(col("lead_min"), 1).as("lead_min"), col("bikes"),
        round(col("drain_per_min"), 3).as("drain_per_min"),
        round(col("minutes_to_empty"), 1).as("minutes_to_empty"))
      .orderBy("rule", "alert_time")

    val alertsCsv = allAlerts.select(col("rule"), col("station_id"), col("name"), col("alert_time"),
        col("bikes"), round(col("drain_per_min"), 3).as("drain_per_min"),
        round(col("minutes_to_empty"), 1).as("minutes_to_empty"))
      .orderBy("alert_time", "rule", "station_id")

    // How long scored empty-outs lasted, by what ended them (null = still empty at the end)
    val emptyDurations = emptyOuts
      .filter(col("empty_time") >= scoreFrom && col("empty_time") <= scoreUntil)
      .withColumn("minutes_empty", (secs("recovered_time") - secs("empty_time")) / 60.0)
      .withColumn("ended_by", coalesce(col("recovered_by"), lit("still empty at end")))
      .groupBy("cause", "ended_by")
      .agg(count(lit(1)).as("empty_outs"),
        round(expr("percentile(minutes_empty, 0.5)"), 1).as("median_minutes_empty"),
        round(expr("percentile(minutes_empty, 0.9)"), 1).as("p90_minutes_empty"))
      .withColumnRenamed("cause", "emptied_by")
      .orderBy(col("emptied_by"), col("empty_outs").desc)

    // Every change in the recording by likely cause and hour: how many, and bikes moved
    val changesByCause = events.filter(col("kind") === "change")
      .groupBy(hour(col("time")).as("hour"), col("cause"))
      .agg(count(lit(1)).as("changes"),
        sum(when(col("delta") > 0, col("delta")).otherwise(0)).as("bikes_added"),
        sum(when(col("delta") < 0, -col("delta")).otherwise(0)).as("bikes_removed"))
      .orderBy("hour", "cause")

    // Citywide windows; drop windows that start before the first snapshot (partial)
    val citywideDir = new File(s"$outDir/citywide")
    val citywide =
      if (citywideDir.exists()) Some(spark.read.parquet(citywideDir.getPath)
        .filter(col("window_start") >= start).orderBy("window_start"))
      else None

    def tally(df: DataFrame, c: String) =
      df.groupBy(c).count().collect().map(r => s"${r.get(0)}=${r.getLong(1)}").sorted.mkString(", ")
    val recording = Seq(
      s"Events: $outDir/events",
      s"Snapshots from $start to $end (America/New_York)",
      s"Scored: empty-outs $scoreFrom to $scoreUntil; alerts (precision) $scoreFrom to $alertsUntil",
      s"Parameters: horizonMin=$horizonMin warmupMin=$warmupMin rearm=$rearm",
      s"Stations with events: ${events.select("station_id").distinct().count()}",
      s"Bike-count changes: ${events.filter(col("kind") === "change").count()}",
      s"Changes by cause (whole recording): ${tally(events.filter(col("kind") === "change"), "cause")}",
      s"Empty-out episodes (whole recording): ${emptyOuts.count()}; by cause of the last drop: " +
        s"${tally(emptyOuts, "cause")}; quiet stations: ${emptyOuts.filter(col("quiet")).count()}",
      s"Alerts (whole recording): ${allAlerts.groupBy("rule").count().collect().map(r => s"${r.getString(0)}=${r.getLong(1)}").sorted.mkString(", ")}")

    new File(resultsDir).mkdirs()
    writeCsv(summary, s"$resultsDir/summary.csv")
    writeCsv(byHour, s"$resultsDir/by_hour.csv")
    writeCsv(byBikes, s"$resultsDir/by_bikes_at_alert.csv")
    writeCsv(emptyDurations, s"$resultsDir/empty_durations.csv")
    writeCsv(changesByCause, s"$resultsDir/changes_by_cause.csv")
    writeCsv(overlap, s"$resultsDir/overlap.csv")
    writeCsv(hits, s"$resultsDir/hits.csv")
    writeCsv(alertsCsv, s"$resultsDir/alerts.csv")
    citywide.foreach(writeCsv(_, s"$resultsDir/citywide.csv"))
    writeLines(recording, s"$resultsDir/recording.txt")

    recording.foreach(println)
    println("\nSummary:")
    summary.drop("precision_lo95", "precision_hi95", "recall_lo95", "recall_hi95").show(false)
    println("By bikes at alert:")
    byBikes.show(false)
    println("Which rule caught each empty-out:")
    overlap.show(false)
    spark.stop()
  }

  /** 95% Wilson score interval bound for k successes out of n, rounded; null when n = 0. */
  def wilson(k: Column, n: Column, lower: Boolean): Column = {
    val z = 1.96
    // ANSI mode: no division may see n = 0, even in a branch that isn't taken
    val nn = when(n > 0, n)
    val p = k / nn
    val center = p + lit(z * z) / (nn * 2)
    val margin = lit(z) * sqrt(p * (lit(1) - p) / nn + lit(z * z) / (nn * nn * 4))
    val bound = (if (lower) center - margin else center + margin) / (lit(1) + lit(z * z) / nn)
    when(n > 0, round(bound, 3))
  }

  /** Small results: collect to the driver and write one plain CSV file. */
  def writeCsv(df: DataFrame, path: String): Unit = {
    def cell(v: Any): String = v match {
      case null => ""
      case s: String if s.exists(c => c == ',' || c == '"') => "\"" + s.replace("\"", "\"\"") + "\""
      case other => other.toString
    }
    writeLines(df.columns.mkString(",") +: df.collect().toSeq.map(_.toSeq.map(cell).mkString(",")), path)
  }

  def writeLines(lines: Seq[String], path: String): Unit = {
    val w = new PrintWriter(new File(path), "UTF-8")
    try lines.foreach(w.println) finally w.close()
  }
}
