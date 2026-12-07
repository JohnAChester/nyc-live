// John Chester | CISC 5950 Big Data Computing | Phase 2 (subway) | 12/4/2026
//
// EvaluateSubway: batch evaluation of SubwayDisruptions against the MTA's own service
// alerts (recorded alongside the trip feeds), plus the effect on nearby Citi Bike docks.
//
// 1. Episodes: incident windows (query 3) on the same route and direction that overlap or
//    are within mergeGapMin are merged into one episode. Its detection time is when the
//    minStations-th distinct platform became overdue (from the flags).
// 2. Alerts: each recorded alert is classified
//      planned     alert_type starts with "Planned", or the id is a planned_work id (scheduled work)
//      info        Boarding Change, Station Notice, Extra Service, Special Schedule,
//                  elevator/escalator notices: not about trains being late
//      unplanned   everything else (Delays, Severe Delays, Stops Skipped, Reduced Service,
//                  Part Suspended, ...): the ground truth
// 3. Precision: episodes (detected in the scored period; with strictStart, STARTING in it) on
//    a route with an unplanned alert, either direction, where the episode ends after
//    matchBeforeMin before the alert's creation and is detected no later than 15 min after
//    the alert ended. An alert ends at the first saved alert file it is missing from (the
//    recorder saves only when the feed changes, so its last file is too early).
//    Episodes explained only by planned work are reported separately.
// 4. Recall and lead time, per INCIDENT: the MTA posts one incident as several alert entries
//    (lmm:alert:279277:26 Delays and :29 Stops Skipped), grouped by the id before the last
//    colon. Unplanned incidents created in the scored period, up to matchAfterMin before its
//    end (later ones have no full window to be detected in); detected if an episode on one of
//    their routes overlaps [created - matchBeforeMin, created + matchAfterMin].
//    lead_min = created - the earliest such episode's detection (as planned);
//    lead_nearest_min = created - the latest such detection at or before creation (or the
//    earliest after it), which doesn't credit an older, unrelated episode on the route.
//    Detection is the flag's event time; the live job writes flags up to ~5.5 min later
//    (passage watermark + trigger), so leads are upper bounds for a live reader.
// 5. Headway check (does the passage logic work?): observed gaps vs the schedule, by route.
// 6. Bikes (with bikeEvents= and stationInfo=): rider pickups and returns at docks within
//    radiusM of an episode's platforms, during the episode (detection to end + 15 min) vs
//    the preMin before; the same ratio for all docks citywide as the control.
//    lift = (near during / near before) / (city during / city before).
//
// Usage:
//   spark-submit --class EvaluateSubway --master local[*] <jar> <subway out dir> <alerts dir>
//       <schedule dir> <results dir> [key=value ...]
//   Parameters (defaults): warmupMin=30 matchBeforeMin=30 matchAfterMin=30 mergeGapMin=15
//                          minStations=3 minPlatforms=1 radiusM=400 preMin=60 bikeEvents= stationInfo=
//                          from= until= (New York local time, e.g. 2026-12-04T17:00:00)
//                          strictStart=false

import java.sql.Timestamp

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

case class IncidentWindow(route_id: String, direction: String, first_flag: Timestamp,
                          last_flag: Timestamp, stops: Seq[String])
case class Episode(route_id: String, direction: String, start: Timestamp, end: Timestamp,
                   windows: Int, stops: Seq[String])

object EvaluateSubway {
  val infoTypes = Seq("Boarding Change", "Station Notice", "Extra Service", "Special Schedule")

  def main(args: Array[String]): Unit = {
    if (args.length < 4) {
      System.err.println("Usage: EvaluateSubway <subway out dir> <alerts dir> <schedule dir> <results dir> [key=value ...]")
      sys.exit(1)
    }
    val Array(outDir, alertsDir, scheduleDir, resultsDir) = args.take(4)
    // key=value; Windows cmd splits arguments at "=", so "key value" pairs are accepted too
    def pairs(rest: List[String]): List[String] = rest match {
      case k :: v :: tail if !k.contains("=") => s"$k=$v" :: pairs(tail)
      case x :: tail => x :: pairs(tail)
      case Nil => Nil
    }
    val kv = pairs(args.drop(4).toList).map(_.split("=", 2)).map(a => a(0) -> a(1)).toMap
    val known = Set("warmupMin", "matchBeforeMin", "matchAfterMin", "mergeGapMin", "minStations", "minPlatforms", "strictStart",
      "radiusM", "preMin", "bikeEvents", "stationInfo", "from", "until")
    kv.keys.filterNot(known).foreach(k => throw new IllegalArgumentException(s"Unknown parameter: $k"))
    def num(k: String, d: Double) = kv.get(k).map(_.toDouble).getOrElse(d)
    val warmupMin = num("warmupMin", 30)
    val matchBefore = num("matchBeforeMin", 30)
    val matchAfter = num("matchAfterMin", 30)
    val mergeGap = num("mergeGapMin", 15)
    val minStations = num("minStations", 3).toInt
    val minPlatforms = num("minPlatforms", 1).toInt
    val strictStart = kv.get("strictStart").exists(_.toBoolean)
    val radiusM = num("radiusM", 400)
    val preMin = num("preMin", 60)

    // from=/until= and the CSVs' times are New York local time on any machine: java.sql.Timestamp
    // parses and prints in the JVM's default zone, so pin it (a UTC machine would shift by 5 h)
    java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("America/New_York"))
    val spark = SparkSession.builder().appName("Evaluate subway disruptions")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.session.timeZone", "America/New_York")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._
    new java.io.File(resultsDir).mkdirs()
    val csv = (df: DataFrame, name: String) => EvaluateAlerts.writeCsv(df, s"$resultsDir/$name")
    def mins(n: Double) = expr(s"INTERVAL ${(n * 60).toLong} SECONDS")

    // ---- Recording span and scored period ----
    val passages = spark.read.parquet(s"$outDir/passages")
    val span = passages.agg(min("snap_time"), max("snap_time")).head()
    val recStart = span.getTimestamp(0)
    val recEnd = span.getTimestamp(1)
    def local(s: String) = Timestamp.valueOf(java.time.LocalDateTime.parse(s))
    val warmEnd = new Timestamp(recStart.getTime + (warmupMin * 60000).toLong)
    val scoreFrom = kv.get("from").map(local).filter(_.after(warmEnd)).getOrElse(warmEnd)
    val scoreUntil = kv.get("until").map(local).filter(_.before(recEnd)).getOrElse(recEnd)
    // Alerts created after this can't have a full matchAfter window to be detected in
    val alertUntil = new Timestamp(scoreUntil.getTime - (matchAfter * 60000).toLong)
    println(s"Recording $recStart to $recEnd; scored $scoreFrom to $scoreUntil")

    // ---- Alerts ----
    val alerts = SubwayAlerts.load(spark, alertsDir, recEnd)
      .withColumn("is_new", col("created") >= lit(scoreFrom) && col("created") <= lit(alertUntil))
      .cache()

    // ---- Episodes ----
    val windows = spark.read.parquet(s"$outDir/incidents")
      .select("route_id", "direction", "first_flag", "last_flag", "stops").as[IncidentWindow]
    val gapMs = (mergeGap * 60000).toLong
    val episodesRaw = windows.groupByKey(w => (w.route_id, w.direction)).flatMapGroups { (_, ws) =>
      val sorted = ws.toVector.sortBy(_.first_flag.getTime)
      val out = Vector.newBuilder[Episode]
      var cur: Option[Episode] = None
      for (w <- sorted) cur match {
        case Some(e) if w.first_flag.getTime <= e.end.getTime + gapMs =>
          cur = Some(e.copy(end = if (w.last_flag.after(e.end)) w.last_flag else e.end,
            windows = e.windows + 1, stops = (e.stops ++ w.stops).distinct))
        case _ =>
          cur.foreach(out += _)
          cur = Some(Episode(w.route_id, w.direction, w.first_flag, w.last_flag, 1, w.stops.distinct))
      }
      cur.foreach(out += _)
      out.result()
    }.toDF()

    // Detection time: when the minStations-th distinct platform of the episode became overdue
    val gaps = spark.read.parquet(s"$outDir/gaps")
    val flags = gaps.filter(col("kind") === "flag")
    val firstFlagPerStop = episodesRaw.as("e")
      .join(flags.as("f"), col("f.route_id") === col("e.route_id") && col("f.direction") === col("e.direction") &&
        col("f.time").between(col("e.start"), col("e.end")) && array_contains(col("e.stops"), col("f.stop_id")))
      .groupBy(col("e.route_id"), col("e.direction"), col("e.start"), col("f.stop_id"))
      .agg(min(col("f.time")).as("t"))
    // minPlatforms > 1: an episode counts only once that many distinct platforms are overdue,
    // and is detected at that moment, so the rule could run live (no look at the final size)
    val detectAt = math.max(minStations, minPlatforms)
    val detect = firstFlagPerStop
      .groupBy("route_id", "direction", "start")
      .agg(sort_array(collect_list("t")).as("ts"))
      .withColumn("detected", expr(s"try_element_at(ts, $detectAt)"))
      .drop("ts")
    val joined = episodesRaw.join(detect, Seq("route_id", "direction", "start"), "left")
    val episodes = (if (minPlatforms > 1) joined.filter(col("detected").isNotNull)
                    else joined.withColumn("detected", coalesce(col("detected"), col("start"))))
      .withColumn("platforms", size(col("stops")))
      .withColumn("duration_min", round((col("end").cast("long") - col("start").cast("long")) / 60.0, 1))
      .withColumn("episode_id", concat_ws("|", col("route_id"), col("direction"),
        date_format(col("start"), "yyyy-MM-dd HH:mm")))
      // strictStart=true: an episode belongs to the period it STARTS in, whenever it is
      // detected, so a holdout shares no episode with the data the rules were chosen on, and
      // a rule that detects later (minPlatforms) keeps the same episodes as one that doesn't.
      // Otherwise: the period it is detected in.
      .filter(if (strictStart) col("start").between(lit(scoreFrom), lit(scoreUntil))
              else col("detected").between(lit(scoreFrom), lit(scoreUntil)))
      .cache()

    // ---- Matching episodes to alerts ----
    val alertRoutes = alerts.select(col("alert_id"), col("alert_type"), col("category"), col("created"),
      col("until"), col("active_period"), col("header"), explode(col("routes")).as("route_id"))
    val unplannedMatch = episodes.as("e").join(alertRoutes.filter(col("category") === "unplanned").as("a"),
        col("e.route_id") === col("a.route_id") &&
          col("e.end") >= col("a.created") - mins(matchBefore) && col("e.detected") <= col("a.until") + mins(15))
      .groupBy(col("e.episode_id"))
      .agg(concat_ws("; ", collect_set(concat_ws(": ", col("a.alert_type"), col("a.alert_id")))).as("unplanned_alerts"),
        // Matched by an alert created during the recording, not only by a long-lived one
        // posted hours earlier (e.g. a route-wide alert from the morning)
        max((col("a.created") >= lit(recStart)).cast("int")).as("recent_alert"))
    // Planned work: an active period of the alert overlaps the episode
    val plannedMatch = episodes.as("e").join(
        alertRoutes.filter(col("category") === "planned")
          .select(col("alert_id"), col("alert_type"), col("route_id"), explode(col("active_period")).as("p")).as("a"),
        col("e.route_id") === col("a.route_id") &&
          timestamp_seconds(col("a.p").getItem(0)) <= col("e.end") &&
          coalesce(timestamp_seconds(col("a.p").getItem(1)), lit(recEnd)) >= col("e.start"))
      .groupBy(col("e.episode_id"))
      .agg(concat_ws("; ", collect_set(concat_ws(": ", col("a.alert_type"), col("a.alert_id")))).as("planned_alerts"))
    val scored = episodes
      .join(unplannedMatch, Seq("episode_id"), "left")
      .join(plannedMatch, Seq("episode_id"), "left")
      .withColumn("explained_by",
        when(col("unplanned_alerts").isNotNull, "unplanned")
          .when(col("planned_alerts").isNotNull, "planned")
          .otherwise("none"))
      .cache()

    // ---- Recall and lead time ----
    // Per incident: its entries' earliest creation and all their routes
    val incidents = alerts.filter(col("category") === "unplanned")
      .groupBy("incident_id")
      .agg(min("created").as("created"),
        concat_ws(",", array_sort(collect_set(col("alert_type")))).as("alert_types"),
        count(lit(1)).as("entries"),
        array_distinct(flatten(collect_list("routes"))).as("routes"))
      .filter(col("created") >= lit(scoreFrom) && col("created") <= lit(alertUntil))
    val nEntries = alerts.filter(col("category") === "unplanned" && col("is_new")).count()
    val recall = incidents.select(col("incident_id"), col("alert_types"), col("entries"), col("created"),
        explode(col("routes")).as("route_id")).as("a")
      .join(episodes.as("e"), col("a.route_id") === col("e.route_id") &&
        col("e.detected") <= col("a.created") + mins(matchAfter) &&
        col("e.end") >= col("a.created") - mins(matchBefore), "left")
      .groupBy(col("a.incident_id"), col("a.alert_types"), col("a.entries"), col("a.created"))
      .agg(concat_ws(",", array_sort(collect_set(col("a.route_id")))).as("routes"),
        min(col("e.detected")).as("first_detected"),
        max(when(col("e.detected") <= col("a.created"), col("e.detected"))).as("last_before"),
        concat_ws("; ", collect_set(col("e.episode_id"))).as("episodes"))
      .withColumn("detected", col("first_detected").isNotNull)
      .withColumn("nearest_detected", coalesce(col("last_before"), col("first_detected")))
      .withColumn("lead_min", round((col("created").cast("long") - col("first_detected").cast("long")) / 60.0, 1))
      .withColumn("lead_nearest_min", round((col("created").cast("long") - col("nearest_detected").cast("long")) / 60.0, 1))
      .drop("last_before")
      .cache()

    // ---- Summary ----
    val n = scored.count()
    val nUnpl = scored.filter(col("explained_by") === "unplanned").count()
    val nPlan = scored.filter(col("explained_by") === "planned").count()
    val nAlerts = recall.count()
    val nDet = recall.filter(col("detected")).count()
    val nRecent = scored.filter(col("recent_alert") === 1).count()
    val leads = recall.filter(col("detected")).select("lead_min").as[Double].collect().sorted
    val leadsNear = recall.filter(col("detected")).select("lead_nearest_min").as[Double].collect().sorted
    // Percentile with linear interpolation (the median of an even count is the mean of the middle two)
    def pct(xs: Array[Double], q: Double) = if (xs.isEmpty) Double.NaN else {
      val pos = (xs.length - 1) * q
      val (lo, hi) = (math.floor(pos).toInt, math.ceil(pos).toInt)
      xs(lo) + (xs(hi) - xs(lo)) * (pos - lo)
    }
    val summary = Seq(
      ("recording_start", recStart.toString), ("recording_end", recEnd.toString),
      ("scored_from", scoreFrom.toString), ("scored_until", scoreUntil.toString),
      ("episodes", n.toString),
      ("episodes_matching_unplanned_alert", nUnpl.toString),
      ("episodes_explained_by_planned_work", nPlan.toString),
      ("episodes_unexplained", (n - nUnpl - nPlan).toString),
      ("precision", ratio(nUnpl, n)),
      ("precision_ci95", wilson(nUnpl, n)),
      ("precision_excluding_planned_work", ratio(nUnpl, n - nPlan)),
      ("episodes_matching_alert_created_during_recording", nRecent.toString),
      ("precision_alerts_created_during_recording", ratio(nRecent, n)),
      ("new_unplanned_alert_entries", nEntries.toString),
      ("new_unplanned_incidents", nAlerts.toString),
      ("new_unplanned_incidents_detected", nDet.toString),
      ("recall", ratio(nDet, nAlerts)),
      ("recall_ci95", wilson(nDet, nAlerts)),
      ("lead_min_median", f"${pct(leads, 0.5)}%.1f"),
      ("lead_min_p25_p75", f"${pct(leads, 0.25)}%.1f to ${pct(leads, 0.75)}%.1f"),
      ("detected_before_alert", leads.count(_ > 0).toString),
      ("lead_nearest_min_median", f"${pct(leadsNear, 0.5)}%.1f"),
      ("lead_nearest_min_p25_p75", f"${pct(leadsNear, 0.25)}%.1f to ${pct(leadsNear, 0.75)}%.1f"),
      ("detected_before_alert_nearest", leadsNear.count(_ > 0).toString)
    ).toDF("metric", "value")
    csv(summary, "summary.csv")
    summary.show(40, truncate = false)

    csv(scored.select(col("episode_id"), col("route_id"), col("direction"), col("start"), col("detected"),
      col("end"), col("duration_min"), col("platforms"), col("windows"), col("explained_by"),
      col("unplanned_alerts"), col("planned_alerts"), concat_ws(" ", col("stops")).as("stops"))
      .orderBy("detected"), "episodes.csv")
    // No alert text here (MTA terms): ids and types only, so recall.csv can go in results/
    csv(recall.select("incident_id", "alert_types", "entries", "routes", "created", "detected", "first_detected",
      "lead_min", "nearest_detected", "lead_nearest_min", "episodes").orderBy("created"), "recall.csv")
    csv(alerts.select(col("alert_id"), col("category"), col("alert_type"),
        concat_ws(",", col("routes")).as("routes"), col("created"), col("first_seen"), col("ended"),
        col("is_new"), col("header"))
      .orderBy("category", "created"), "alerts.csv")
    csv(alerts.groupBy("category", "alert_type").agg(count(lit(1)).as("alerts"),
        sum(col("is_new").cast("int")).as("created_in_scored_period"))
      .orderBy("category", "alert_type"), "alert_types.csv")
    csv(scored.groupBy("route_id").agg(count(lit(1)).as("episodes"),
        sum((col("explained_by") === "unplanned").cast("int")).as("unplanned"),
        sum((col("explained_by") === "planned").cast("int")).as("planned"),
        sum((col("explained_by") === "none").cast("int")).as("unexplained"))
      .orderBy(desc("episodes")), "episodes_by_route.csv")

    // ---- Headway check: does passage detection see the scheduled service? ----
    val hw = gaps.filter(col("kind") === "headway" && !isnan(col("headway_min")))
      .filter(col("time").between(lit(scoreFrom), lit(scoreUntil)))
    val headwayCheck = hw.groupBy("route_id")
      .agg(count(lit(1)).as("gaps"),
        round(expr("percentile_approx(gap_min, 0.5, 10000)"), 2).as("observed_median_min"),
        round(expr("percentile_approx(headway_min, 0.5, 10000)"), 2).as("scheduled_median_min"),
        round(expr("percentile_approx(gap_min / headway_min, 0.5, 10000)"), 2).as("median_ratio"),
        // Strictly over, as the flags are
        round(avg((col("gap_min") > col("threshold_min")).cast("double")), 4).as("share_over_threshold"))
      .orderBy("route_id")
    csv(headwayCheck, "headway_check.csv")
    headwayCheck.show(40, truncate = false)

    // Flags and episodes by hour, for context
    csv(flags.filter(col("time").between(lit(scoreFrom), lit(scoreUntil)))
      .groupBy(hour(col("time")).as("hour")).agg(count(lit(1)).as("flags"),
        countDistinct("route_id", "stop_id").as("platforms"))
      .join(scored.groupBy(hour(col("detected")).as("hour")).agg(count(lit(1)).as("episodes")), Seq("hour"), "full")
      .na.fill(0).orderBy("hour"), "by_hour.csv")

    // ---- Bikes near disrupted platforms ----
    for (bikeDir <- kv.get("bikeEvents"); info <- kv.get("stationInfo")) {
      val pairs = NearbyDocks.pairs(spark, scheduleDir, info, radiusM)
      val bikes = spark.read.parquet(bikeDir).filter(col("kind") === "change" && col("cause") === "riders")
        .select(col("station_id"), col("time"),
          when(col("delta") < 0, -col("delta")).otherwise(0).as("taken"),
          when(col("delta") > 0, col("delta")).otherwise(0).as("returned"))
        .cache()
      val bspan = bikes.agg(min("time"), max("time")).head()
      val (bStart, bEnd) = (bspan.getTimestamp(0), bspan.getTimestamp(1))
      val allDocks = bikes.select("station_id").distinct().count()

      // Periods: before = [detected - preMin, detected), during = [detected, end + 15 min]
      val eps = scored
        .withColumn("pre_start", col("detected") - mins(preMin))
        .withColumn("during_end", col("end") + mins(15))
        .filter(col("pre_start") >= lit(bStart) && col("during_end") <= lit(bEnd))
        .select("episode_id", "route_id", "explained_by", "stops", "pre_start", "detected", "during_end")
      val near = eps.select(col("episode_id"), explode(col("stops")).as("stop_id"))
        .join(pairs, "stop_id").select("episode_id", "station_id").distinct()

      def counts(scope: DataFrame, label: String) = scope.as("s")
        .join(bikes.as("b"), col("b.station_id") === col("s.station_id") &&
          col("b.time") >= col("s.pre_start") && col("b.time") <= col("s.during_end"))
        .groupBy(col("s.episode_id"))
        .agg(sum(when(col("b.time") < col("s.detected"), col("b.taken"))).as(s"${label}_taken_before"),
          sum(when(col("b.time") >= col("s.detected"), col("b.taken"))).as(s"${label}_taken_during"),
          sum(when(col("b.time") < col("s.detected"), col("b.returned"))).as(s"${label}_returned_before"),
          sum(when(col("b.time") >= col("s.detected"), col("b.returned"))).as(s"${label}_returned_during"))
      val nearCounts = counts(eps.join(near, "episode_id"), "near")
      val cityCounts = eps.as("s").join(bikes.as("b"),
          col("b.time") >= col("s.pre_start") && col("b.time") <= col("s.during_end"))
        .groupBy(col("s.episode_id"))
        .agg(sum(when(col("b.time") < col("s.detected"), col("b.taken"))).as("city_taken_before"),
          sum(when(col("b.time") >= col("s.detected"), col("b.taken"))).as("city_taken_during"),
          sum(when(col("b.time") < col("s.detected"), col("b.returned"))).as("city_returned_before"),
          sum(when(col("b.time") >= col("s.detected"), col("b.returned"))).as("city_returned_during"))
      val effect = eps
        .join(near.groupBy("episode_id").agg(count(lit(1)).as("near_docks")), Seq("episode_id"), "left")
        .join(nearCounts, Seq("episode_id"), "left")
        .join(cityCounts, Seq("episode_id"), "left")
        .na.fill(0)
        .withColumn("minutes_before", lit(preMin))
        .withColumn("minutes_during", round((col("during_end").cast("long") - col("detected").cast("long")) / 60.0, 1))
        .withColumn("taken_lift", lift("taken"))
        .withColumn("returned_lift", lift("returned"))
        .drop("stops")
        .orderBy("detected")
      csv(effect, "bike_effect.csv")

      // Pooled over episodes (rates per minute, so episodes of different length combine)
      val pooled = effect.agg(
          count(lit(1)).as("episodes"), sum("near_docks").as("near_docks"),
          sum(col("near_taken_before") / col("minutes_before")).as("nb"),
          sum(col("near_taken_during") / col("minutes_during")).as("nd"),
          sum(col("city_taken_before") / col("minutes_before")).as("cb"),
          sum(col("city_taken_during") / col("minutes_during")).as("cd"),
          sum(col("near_returned_before") / col("minutes_before")).as("rnb"),
          sum(col("near_returned_during") / col("minutes_during")).as("rnd"),
          sum(col("city_returned_before") / col("minutes_before")).as("rcb"),
          sum(col("city_returned_during") / col("minutes_during")).as("rcd"))
        .select(col("episodes"), col("near_docks"), lit(allDocks).as("all_docks"),
          round(try_divide(col("nd"), col("nb")), 3).as("near_taken_ratio"),
          round(try_divide(col("cd"), col("cb")), 3).as("city_taken_ratio"),
          round(try_divide(try_divide(col("nd"), col("nb")), try_divide(col("cd"), col("cb"))), 3).as("taken_lift"),
          round(try_divide(col("rnd"), col("rnb")), 3).as("near_returned_ratio"),
          round(try_divide(col("rcd"), col("rcb")), 3).as("city_returned_ratio"),
          round(try_divide(try_divide(col("rnd"), col("rnb")), try_divide(col("rcd"), col("rcb"))), 3).as("returned_lift"))
      csv(pooled, "bike_effect_summary.csv")
      println(s"Bike data $bStart to $bEnd; episodes with full bike coverage:")
      pooled.show(false)

      // Cross-check: the streaming join (query 4) saw these many bike changes near flags
      val nearPath = new java.io.File(s"$outDir/near_bikes")
      if (nearPath.exists()) println(s"Query 4 (stream-stream join) rows: ${spark.read.parquet(s"$outDir/near_bikes").count()}")
    }

    EvaluateAlerts.writeLines(Seq(
      s"Recording: $recStart to $recEnd (America/New_York)",
      s"Scored: $scoreFrom to $scoreUntil",
      s"Passages: ${passages.count()}",
      s"Flags: ${flags.count()}",
      s"Incident windows: ${windows.count()}, episodes (scored): $n",
      s"Alerts seen: ${alerts.count()}"), s"$resultsDir/recording.txt")
    spark.stop()
  }

  /** (near during / near before) / (city during / city before), from per-minute rates. */
  private def lift(what: String): Column = {
    def rate(scope: String, period: String) =
      try_divide(col(s"${scope}_${what}_$period"), col(s"minutes_$period"))
    round(try_divide(try_divide(rate("near", "during"), rate("near", "before")),
      try_divide(rate("city", "during"), rate("city", "before"))), 3)
  }

  private def ratio(k: Long, n: Long): String = if (n > 0) f"${k.toDouble / n}%.3f" else ""

  /** 95% Wilson interval as "lo to hi". */
  private def wilson(k: Long, n: Long): String = {
    if (n == 0) return ""
    val z = 1.96
    val p = k.toDouble / n
    val c = p + z * z / (2 * n)
    val m = z * math.sqrt(p * (1 - p) / n + z * z / (4.0 * n * n))
    val d = 1 + z * z / n
    f"${(c - m) / d}%.3f to ${(c + m) / d}%.3f"
  }
}

/** The MTA's recorded service alerts, one row per alert entry, classified as in EvaluateSubway
 *  (planned, info, unplanned), with routes mapped to base routes, created/first_seen/ended/
 *  until times and incident_id (the entry id before its last colon). Shared with
 *  SubwayRouteModel, so both use the same ground truth. recEnd: "until" for alerts still up. */
object SubwayAlerts {
  def load(spark: SparkSession, alertsDir: String, recEnd: Timestamp): DataFrame = {
    val alertSchema = new StructType()
      .add("alert_id", StringType).add("alert_type", StringType)
      .add("created_at", LongType).add("updated_at", LongType)
      .add("active_period", ArrayType(ArrayType(LongType)))
      .add("routes", ArrayType(StringType)).add("stops", ArrayType(StringType))
      .add("header", StringType).add("feed_ts", LongType).add("fetched_at", LongType)
    val rawAlerts = spark.read.schema(alertSchema).json(alertsDir)
    val lastFetch = rawAlerts.agg(max("fetched_at")).head().getLong(0)
    // Saved alert files: an alert ended when the next saved file no longer lists it
    val nextFile = rawAlerts.select(col("fetched_at")).distinct()
      .withColumn("next_fetch_s", lead(col("fetched_at"), 1).over(
        org.apache.spark.sql.expressions.Window.orderBy("fetched_at")))
    rawAlerts
      .groupBy("alert_id")
      .agg(max_by(col("alert_type"), col("fetched_at")).as("alert_type"),
        min("created_at").as("created_s"),
        min("fetched_at").as("first_seen_s"), max("fetched_at").as("last_seen_s"),
        array_distinct(flatten(collect_list("routes"))).as("routes_raw"),
        max_by(col("active_period"), col("fetched_at")).as("active_period"),
        max_by(col("header"), col("fetched_at")).as("header"))
      .join(nextFile.withColumnRenamed("fetched_at", "last_seen_s"), Seq("last_seen_s"), "left")
      .withColumn("routes", array_distinct(transform(col("routes_raw"), r => Routes.base(r))))
      .withColumn("category",
        // Planned work also posts types like "Reduced Service" or "Expect Delays"; its id says so
        when(col("alert_type").startsWith("Planned") || col("alert_id").contains(":planned_work:"), "planned")
          .when(col("alert_type").isin(EvaluateSubway.infoTypes: _*) || lower(col("alert_type")).contains("elevator") ||
            lower(col("alert_type")).contains("escalator"), "info")
          .otherwise("unplanned"))
      .withColumn("created", timestamp_seconds(col("created_s")))
      .withColumn("first_seen", timestamp_seconds(col("first_seen_s")))
      // Ended at the first saved file without it; still posted at the last fetch: active
      // until the end of the recording
      .withColumn("ended", when(col("last_seen_s") < lit(lastFetch) && col("next_fetch_s").isNotNull,
        timestamp_seconds(col("next_fetch_s"))))
      .withColumn("until", coalesce(col("ended"), lit(recEnd)))
      .withColumn("incident_id", regexp_extract(col("alert_id"), "^(.*):[^:]*$", 1))
      .withColumn("incident_id", when(col("incident_id") === "", col("alert_id")).otherwise(col("incident_id")))
      .drop("routes_raw")
  }
}
