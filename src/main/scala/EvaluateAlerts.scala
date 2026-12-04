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
// three sets of empty-outs:
//   all                 every empty-out
//   excl_truck_drops    without empty-outs reached by one drop of `truckDrop`+ bikes
//                       (a rebalancing truck or maintenance, not riders)
//   excl_truck_quiet    also without stations that had fewer than 3 readings in the fit
//                       window (no rate could be fitted, so no drain alert was possible)
//
// Scored period: from the first snapshot + warmupMin (stations need history) to the last
// snapshot, optionally narrowed with from=/until= (to choose settings on one period and
// report on another). Alerts are scored for precision only up to horizonMin before the end
// (later ones can't be checked); for recall, any alert in the horizonMin before an empty-out
// counts, even one before the scored period.
//
// Usage:
//   spark-submit --class EvaluateAlerts --master local[*] <jar> <out dir> <results dir> \
//       [horizonMin=20] [warmupMin=20] [rearm=4] [truckDrop=5] \
//       [from=2026-12-04T17:00] [until=2026-12-04T21:00]          (NYC local time)
// Reads <out dir>/events and <out dir>/citywide (written by StationAlerts).
// Writes to <results dir>: summary.csv, by_hour.csv, by_bikes_at_alert.csv, overlap.csv,
//   hits.csv, alerts.csv, citywide.csv, recording.txt

import java.io.{File, PrintWriter}
import java.sql.Timestamp

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._

case class Change(station_id: String, time: Timestamp, bikes: Int, delta: Int, readings_in_window: Int)
case class EmptyOut(station_id: String, empty_time: Timestamp, truck: Boolean, quiet: Boolean)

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
    val known = Set("horizonMin", "warmupMin", "rearm", "truckDrop", "from", "until")
    opts.keys.filterNot(known).foreach(k => throw new IllegalArgumentException(s"Unknown parameter: $k"))
    val horizonMin = opts.get("horizonMin").map(_.toDouble).getOrElse(20.0)
    val warmupMin = opts.get("warmupMin").map(_.toDouble).getOrElse(20.0)
    val rearm = opts.get("rearm").map(_.toInt).getOrElse(4)
    val truckDrop = opts.get("truckDrop").map(_.toInt).getOrElse(5)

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
      .select("station_id", "time", "bikes", "delta", "readings_in_window").as[Change]
      .groupByKey(_.station_id)
      .flatMapGroups { (_, changes) =>
        var armed = true
        changes.toVector.sortBy(_.time.getTime).flatMap { c =>
          val before = c.bikes - c.delta
          if (c.bikes >= rearm) armed = true
          if (armed && c.bikes == 0 && before > 0) {
            armed = false
            Some(EmptyOut(c.station_id, c.time, truck = -c.delta >= truckDrop, quiet = c.readings_in_window < 3))
          } else None
        }
      }
      .toDF().cache()

    val allAlerts = events.filter(col("kind") === "alert")
      .select(col("rule"), col("station_id"), col("name"), col("time").as("alert_time"),
        col("bikes"), col("drain_per_min"), col("minutes_to_empty"))
      .cache()
    val scoredAlerts = allAlerts.filter(col("alert_time") >= scoreFrom && col("alert_time") <= alertsUntil)
    val rules = Seq("drain_rate", "low_count").toDF("rule") // scored even if a rule never fired
    val secs = (c: String) => unix_timestamp(col(c))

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

    def summarize(label: String, empties: DataFrame): DataFrame = {
      val a = alertOutcomes(empties).groupBy("rule").agg(
        count(lit(1)).as("alerts"),
        sum(col("hit").cast("int")).as("hits"),
        expr("percentile(lead_min, array(0.25, 0.5, 0.75))").as("lead_q"),
        avg(when(col("hit"), (col("lead_min") >= 10).cast("int"))).as("hits_with_10min_warning"))
      val e = emptyOutcomes(empties).groupBy("rule").agg(
        count(lit(1)).as("empty_outs"),
        sum(col("caught").cast("int")).as("caught"))
      rules.join(a, Seq("rule"), "left").join(e, Seq("rule"), "left").na.fill(0, Seq("alerts", "hits", "empty_outs", "caught"))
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
          round(col("hits_with_10min_warning"), 3).as("hits_with_10min_warning"))
    }

    val sets = Seq(
      "all" -> emptyOuts,
      "excl_truck_drops" -> emptyOuts.filter(!col("truck")),
      "excl_truck_quiet" -> emptyOuts.filter(!col("truck") && !col("quiet")))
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

    // Citywide windows; drop windows that start before the first snapshot (partial)
    val citywideDir = new File(s"$outDir/citywide")
    val citywide =
      if (citywideDir.exists()) Some(spark.read.parquet(citywideDir.getPath)
        .filter(col("window_start") >= start).orderBy("window_start"))
      else None

    val counts = emptyOuts.agg(count(lit(1)), sum(col("truck").cast("int")), sum(col("quiet").cast("int"))).head()
    val recording = Seq(
      s"Events: $outDir/events",
      s"Snapshots from $start to $end (America/New_York)",
      s"Scored: empty-outs $scoreFrom to $scoreUntil; alerts (precision) $scoreFrom to $alertsUntil",
      s"Parameters: horizonMin=$horizonMin warmupMin=$warmupMin rearm=$rearm truckDrop=$truckDrop",
      s"Stations with events: ${events.select("station_id").distinct().count()}",
      s"Bike-count changes: ${events.filter(col("kind") === "change").count()}",
      s"Empty-out episodes (whole recording): ${counts.getLong(0)}, of which one-drop >= $truckDrop bikes: " +
        s"${Option(counts.get(1)).getOrElse(0)}, quiet station: ${Option(counts.get(2)).getOrElse(0)}",
      s"Alerts (whole recording): ${allAlerts.groupBy("rule").count().collect().map(r => s"${r.getString(0)}=${r.getLong(1)}").sorted.mkString(", ")}")

    new File(resultsDir).mkdirs()
    writeCsv(summary, s"$resultsDir/summary.csv")
    writeCsv(byHour, s"$resultsDir/by_hour.csv")
    writeCsv(byBikes, s"$resultsDir/by_bikes_at_alert.csv")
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
