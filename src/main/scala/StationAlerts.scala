// John Chester | CISC 5950 Big Data Computing | Practical project | 12/4/2026
//
// StationAlerts: Spark Structured Streaming job that warns which Citi Bike
// stations will run out of bikes in the next 20 minutes.
//
// Input: a folder of gzipped JSON-lines snapshots written by recorder/record_gbfs.py,
// one file per fetch of the GBFS station_status feed (every 60 s).
//
// Two streaming queries:
//   1. events:   snapshots -> clean -> drop late/duplicate snapshots (watermark) ->
//                per-station state (transformWithState) -> join station names/locations
//                -> out/events (Parquet). Each event is either a "change" (a station's
//                bike count changed) or an "alert" (rule "drain_rate", "low_count", or
//                "model" when a trained model is given, see Features.scala). With
//                emitFeatures=true, every reading also becomes a "reading" event carrying
//                the model's features (training data for TrainModel).
//   2. citywide: reads out/events as a stream -> net bikes removed and added across the
//                city, split by likely cause (riders, vans, bikes disabled/reactivated),
//                in 15-minute windows sliding every 5 minutes -> out/citywide (Parquet).
//
// Event time is the snapshot's time (the feed's last_updated), not the station's
// last_reported: the feed often changes a station's bike count without changing its
// last_reported (12% of changes on 12/4/2026), so last_reported can't order a station's
// readings. Snapshot time is up to ~60 s after the real change; fine for a 20-minute horizon.
//
// Modes:
//   replay  read everything in the folder (Trigger.AvailableNow), one file per batch
//           so it behaves like the live run, then stop. All report results come from replay.
//   live    keep running, checking for new files every minute.
//
// Usage:
//   spark-submit --class StationAlerts --master local[*] <jar> \
//       <replay|live> <status dir> <station_information.json> <out dir> [key=value ...]
//   Parameters (defaults): windowMin=15 horizonMin=20 rearm=4 low=2 minReadings=3
//                          minSpanMin=5 watermarkMin=10 maxStaleMin=30 refillMin=5
//                          filesPerBatch=1 (replay) / 60 (live: lets it catch up on a backlog)
//                          model=<MLlib model folder from TrainModel> threshold=0.5 emitFeatures=false

import java.sql.Timestamp

import org.apache.spark.sql.{Encoders, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming._
import org.apache.spark.sql.types._

/** One station in one snapshot: snapshot time, the station's own report time, what it had. */
case class Reading(
    station_id: String, time: Timestamp, reported: Timestamp,
    bikes: Int, ebikes: Int, docks: Int, disabled: Int)

/** Output of the per-station state: a bike-count change or an alert. */
case class StationEvent(
    kind: String,            // "change" or "alert"
    rule: String,            // alerts: "drain_rate" or "low_count"; changes: ""
    station_id: String,
    time: Timestamp,         // event time: the snapshot's time (feed last_updated)
    bikes: Int,              // bikes available after this report
    delta: Int,              // change since the previous report (changes; 0 for alerts)
    drain_per_min: Double,   // fitted drain rate over the window, bikes/minute (+ = emptying)
    minutes_to_empty: Double,// bikes / drain rate; -1 if not draining
    reports_in_window: Int,  // distinct station reports (last_reported) in the fit window
    delta_docks: Int,        // change in free docks over the same step (changes; 0 for alerts)
    delta_disabled: Int,     // change in disabled bikes over the same step (changes; 0 for alerts)
    cause: String,           // changes: likely cause, see ChangeCause; alerts: ""
    score: Double = -1.0,    // "model" alerts and readings: the model's probability; else -1
    features: Seq[Double] = Seq.empty // "reading" events: Features.names, in order
)

/**
 * Likely cause of a change in bikes available, from what else changed in the same step:
 *   reactivated   bikes up, disabled bikes down by at least half as many (repair, battery swap)
 *   disabled      bikes down, disabled bikes up by at least half as many
 *   van_refill    bikes up by refillMin+, free docks down by at least half as many
 *   van_pickup    bikes down by refillMin+, free docks up by at least half as many
 *   large_other   bikes up or down by refillMin+, neither of the above
 *   riders        any smaller change: rider pickups and returns (docked or not)
 */
object ChangeCause {
  def apply(delta: Int, deltaDocks: Int, deltaDisabled: Int, refillMin: Int): String = {
    val n = math.abs(delta)
    val half = (n + 1) / 2
    if (delta > 0 && -deltaDisabled >= half) "reactivated"
    else if (delta < 0 && deltaDisabled >= half) "disabled"
    else if (n >= refillMin && delta > 0 && -deltaDocks >= half) "van_refill"
    else if (n >= refillMin && delta < 0 && deltaDocks >= half) "van_pickup"
    else if (n >= refillMin) "large_other"
    else "riders"
  }
}

/** Which alert rules may fire again. A rule re-arms once the station has `rearm` bikes
 *  and the rule's own condition no longer holds. */
case class Armed(drain: Boolean, low: Boolean, model: Boolean = false)

object Armed {
  /** Arming before a reading is checked. `drainHolds`: the drain-rate projection says the
   *  station empties within the horizon. Without the `drainHolds` check (before 12/5/2026)
   *  the drain rule, which usually fires above `rearm` bikes, re-armed at once and fired
   *  again at every reading while its projection held. The low-count rule needs no such
   *  check: it fires at `low` bikes or fewer, below `rearm`. The model rule re-arms like
   *  the drain rule: `modelHolds` is its probability at or above the threshold. */
  def next(prev: Option[Armed], bikes: Int, drainHolds: Boolean, rearm: Int,
      modelHolds: Boolean = false): Armed = {
    val a = prev.getOrElse(Armed(drain = false, low = false))
    if (bikes >= rearm) Armed(drain = a.drain || !drainHolds, low = true, model = a.model || !modelHolds)
    else a
  }
}

case class Params(
    citywide: Boolean = false, // live: also run query 2 (replays always do; the site doesn't read it)
    windowMin: Int = 15,     // drain rate is fitted over this many minutes of reports
    horizonMin: Double = 20, // alert if projected to empty within this many minutes
    rearm: Int = 4,          // a rule can fire again once the station has this many bikes
    low: Int = 2,            // baseline rule: alert at this many bikes or fewer
    minReadings: Int = 3,    // need at least this many readings (snapshots) in the window to fit a rate
    minSpanMin: Int = 5,     // ...covering at least this many minutes
    watermarkMin: Int = 10,  // snapshots this far behind the newest are dropped as late
    maxStaleMin: Int = 30,   // ignore stations whose report is this much older than the fetch
    filesPerBatch: Int = 0,  // snapshot files per micro-batch; 0 = 1 in replay, 60 in live
    refillMin: Int = 5,      // a change of this many bikes in one step can be a van (ChangeCause)
    model: String = "",      // MLlib model folder from TrainModel: adds the "model" alert rule
    threshold: Double = 0.5, // ...which alerts when its probability reaches this
    emitFeatures: Boolean = false // also write every reading with its features (for TrainModel)
)

object Params {
  /** Parses key=value arguments. Windows cmd splits arguments at "=", so a key followed
   *  by its value as the next argument is accepted too. */
  def parse(args: Seq[String]): Params = {
    def pairs(rest: List[String]): List[String] = rest match {
      case k :: v :: tail if !k.contains("=") => s"$k=$v" :: pairs(tail)
      case kv :: tail => kv :: pairs(tail)
      case Nil => Nil
    }
    pairs(args.toList).foldLeft(Params())(set)
  }

  private def set(p: Params, kv: String): Params = {
    kv.split("=", 2) match {
      case Array("windowMin", v)     => p.copy(windowMin = v.toInt)
      case Array("citywide", v)      => p.copy(citywide = v.toBoolean)
      case Array("horizonMin", v)    => p.copy(horizonMin = v.toDouble)
      case Array("rearm", v)         => p.copy(rearm = v.toInt)
      case Array("low", v)           => p.copy(low = v.toInt)
      case Array("minReadings", v)   => p.copy(minReadings = v.toInt)
      case Array("minSpanMin", v)    => p.copy(minSpanMin = v.toInt)
      case Array("watermarkMin", v)  => p.copy(watermarkMin = v.toInt)
      case Array("maxStaleMin", v)   => p.copy(maxStaleMin = v.toInt)
      case Array("filesPerBatch", v) => p.copy(filesPerBatch = v.toInt)
      case Array("refillMin", v)     => p.copy(refillMin = v.toInt)
      case Array("model", v)         => p.copy(model = v)
      case Array("threshold", v)     => p.copy(threshold = v.toDouble)
      case Array("emitFeatures", v)  => p.copy(emitFeatures = v.toBoolean)
      case _ => throw new IllegalArgumentException(s"Unknown parameter: $kv")
    }
  }
}

/**
 * Per-station state: the last `windowMin` minutes of reports (at least 30, for the
 * model's features) and which alert rules are armed. For each new report it emits a
 * "change" event if the bike count moved, and an alert when a rule fires.
 */
class StationTracker(p: Params, scorer: Option[Scorer] = None)
    extends StatefulProcessor[String, Reading, StationEvent] {
  private val keepMin = math.max(p.windowMin, Features.historyMin)

  @transient private var history: ListState[Reading] = _
  @transient private var armed: ValueState[Armed] = _

  override def init(outputMode: OutputMode, timeMode: TimeMode): Unit = {
    history = getHandle.getListState[Reading]("history", Encoders.product[Reading], TTLConfig.NONE)
    armed = getHandle.getValueState[Armed]("armed", Encoders.product[Armed], TTLConfig.NONE)
  }

  override def handleInputRows(
      stationId: String,
      rows: Iterator[Reading],
      timerValues: TimerValues): Iterator[StationEvent] = {
    var hist = if (history.exists()) history.get().toVector else Vector.empty[Reading]
    var arm = if (armed.exists()) Some(armed.get()) else None
    val out = Vector.newBuilder[StationEvent]

    for (r <- rows.toVector.sortBy(_.time.getTime)) {
      // Older than (or same as) what we already have: nothing new
      if (hist.isEmpty || r.time.after(hist.last.time)) {
        val prev = hist.lastOption
        val delta = prev.map(r.bikes - _.bikes).getOrElse(0)
        hist = (hist :+ r).filter(_.time.getTime >= r.time.getTime - keepMin * 60000L)
        val cutoff = r.time.getTime - p.windowMin * 60000L
        val win = hist.filter(_.time.getTime >= cutoff)

        val drain = drainPerMinute(win)
        val toEmpty = if (drain > 0) r.bikes / drain else -1.0

        val n = win.map(_.reported.getTime).distinct.size

        val feats = if (scorer.isDefined || p.emitFeatures) Features.compute(hist) else null
        val prob = scorer.map(_.probability(feats, r.station_id, r.time.getTime)).getOrElse(-1.0)
        if (p.emitFeatures)
          out += StationEvent("reading", "", stationId, r.time, r.bikes, 0, drain, toEmpty, n, 0, 0, "",
            prob, feats.toSeq)
        // Compare with the previous reading even if it has aged out of the fit window
        if (prev.isDefined && delta != 0) {
          val dDocks = r.docks - prev.get.docks
          val dDisabled = r.disabled - prev.get.disabled
          out += StationEvent("change", "", stationId, r.time, r.bikes, delta, drain, toEmpty, n,
            dDocks, dDisabled, ChangeCause(delta, dDocks, dDisabled, p.refillMin))
        }

        // First report for a station: arm only if it starts well stocked, so stations
        // that are already low when recording starts don't all alert at once.
        val drainHolds = r.bikes >= 1 && drain > 0 && toEmpty <= p.horizonMin
        val modelHolds = scorer.isDefined && r.bikes >= 1 && prob >= p.threshold
        var a = Armed.next(arm, r.bikes, drainHolds, p.rearm, modelHolds)

        if (a.drain && drainHolds) {
          out += StationEvent("alert", "drain_rate", stationId, r.time, r.bikes, 0, drain, toEmpty, n, 0, 0, "")
          a = a.copy(drain = false)
        }
        if (a.low && r.bikes >= 1 && r.bikes <= p.low) {
          out += StationEvent("alert", "low_count", stationId, r.time, r.bikes, 0, drain, toEmpty, n, 0, 0, "")
          a = a.copy(low = false)
        }
        if (a.model && modelHolds) {
          out += StationEvent("alert", "model", stationId, r.time, r.bikes, 0, drain, toEmpty, n, 0, 0, "", prob)
          a = a.copy(model = false)
        }
        arm = Some(a)
      }
    }

    history.put(hist.toArray)
    arm.foreach(armed.update)
    out.result().iterator
  }

  /** Least-squares slope of bikes over time, in bikes/minute, sign flipped (+ = emptying). */
  private def drainPerMinute(h: Vector[Reading]): Double = {
    if (h.size < p.minReadings) return 0.0
    val t0 = h.head.time.getTime
    val xs = h.map(r => (r.time.getTime - t0) / 60000.0)
    if (xs.last - xs.head < p.minSpanMin) return 0.0
    val ys = h.map(_.bikes.toDouble)
    val mx = xs.sum / xs.size
    val my = ys.sum / ys.size
    val sxx = xs.map(x => (x - mx) * (x - mx)).sum
    if (sxx == 0) 0.0
    else -xs.zip(ys).map { case (x, y) => (x - mx) * (y - my) }.sum / sxx
  }
}

object StationAlerts {
  // The fields record_gbfs.py writes
  val statusSchema: StructType = new StructType()
    .add("station_id", StringType)
    .add("num_bikes_available", IntegerType)
    .add("num_ebikes_available", IntegerType)
    .add("num_docks_available", IntegerType)
    .add("num_bikes_disabled", IntegerType)
    .add("num_docks_disabled", IntegerType)
    .add("is_installed", IntegerType)
    .add("is_renting", IntegerType)
    .add("is_returning", IntegerType)
    .add("last_reported", LongType)
    .add("feed_last_updated", LongType)
    .add("fetched_at", LongType)

  def main(args: Array[String]): Unit = {
    if (args.length < 4 || !Set("replay", "live").contains(args(0))) {
      System.err.println(
        "Usage: StationAlerts <replay|live> <status dir> <station_information.json> <out dir> [key=value ...]")
      sys.exit(1)
    }
    val Array(mode, statusDir, infoFile, outDir) = args.take(4)
    val live = mode == "live"
    val parsed = Params.parse(args.drop(4).toSeq)
    val p = if (parsed.filesPerBatch > 0) parsed else parsed.copy(filesPerBatch = if (live) 60 else 1)

    val spark = SparkSession.builder()
      .appName("Citi Bike Station Alerts")
      // transformWithState needs the RocksDB state store
      .config("spark.sql.streaming.stateStore.providerClass",
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
      // Small data: a few state partitions, not the default 200
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    println(s"StationAlerts $mode: $statusDir -> $outDir")
    println(s"Parameters: $p")

    // Record every batch's progress (rows, durations) for the report. Local output folders
    // only: on a cluster the driver may run on another machine (the console line still prints).
    val localOut = !outDir.contains("://")
    spark.streams.addListener(new ProgressLog(if (localOut) Some(s"$outDir/progress.jsonl") else None))

    val trigger = if (live) Trigger.ProcessingTime("1 minute") else Trigger.AvailableNow()
    // Live: each sink log keeps 30 hours of files (the site reads 26), so it and the queries
    // that read it stay small. Unbounded, they grew to 100+ MB and pushed CPU past the burst baseline.
    val retention = if (live) "30h" else "3650d"

    // Station names, locations and capacity (a static table, joined to the stream)
    val stations = spark.read.option("multiLine", "true").json(infoFile)
      .select(explode(col("data.stations")).as("s"))
      .select(col("s.station_id"), col("s.name"), col("s.lat"), col("s.lon"), col("s.capacity"))

    // ---- Query 1: per-station events ----
    val readings = spark.readStream
      .schema(statusSchema)
      .option("pathGlobFilter", "*.jsonl.gz")
      .option("maxFilesPerTrigger", p.filesPerBatch.toLong)
      .json(statusDir)
      // Installed and renting (a station that isn't renting can't be "emptied" by riders),
      // and not long-dead (some stations report timestamps from years ago)
      .filter(col("is_installed") === 1 && col("is_renting") === 1 && col("last_reported").isNotNull &&
        col("fetched_at") - col("last_reported") <= p.maxStaleMin * 60)
      .select(
        col("station_id"),
        timestamp_seconds(col("feed_last_updated")).as("time"),
        timestamp_seconds(col("last_reported")).as("reported"),
        col("num_bikes_available").as("bikes"),
        col("num_ebikes_available").as("ebikes"),
        col("num_docks_available").as("docks"),
        col("num_bikes_disabled").as("disabled"))
      // Each station appears once per snapshot. Drop a reading only if the same snapshot is
      // seen twice (e.g. a copied file). Not repeats of unchanged reports across snapshots:
      // which copy a batch keeps would depend on batch boundaries (found by streaming test 1),
      // and the per-station state needs every snapshot to know how recent it is (test 4).
      // The watermark drops whole snapshots that arrive more than watermarkMin late.
      .withWatermark("time", s"${p.watermarkMin} minutes")
      .dropDuplicatesWithinWatermark("station_id", "time")
      .as[Reading]

    // The trained model, if given, is loaded once here and shipped with the processor
    val scorer = if (p.model.nonEmpty) Some(Scorer.load(spark, p.model, Bikes)) else None
    scorer.foreach(sc => println(s"Model: $sc from ${p.model}, threshold ${p.threshold}"))

    val events = readings
      .groupByKey(_.station_id)
      .transformWithState(new StationTracker(p, scorer), TimeMode.None(), OutputMode.Append())
      .join(broadcast(stations), Seq("station_id"), "left")

    val eventsQuery = events.writeStream
      .queryName("events")
      .format("parquet")
      .option("path", s"$outDir/events")
      .option("retention", retention)
      .option("checkpointLocation", s"$outDir/checkpoint/events")
      .outputMode("append")
      .trigger(trigger)
      .start()

    // ---- Query 2: citywide net bikes removed / added, sliding windows ----
    def startCitywide(): StreamingQuery = spark.readStream
      .schema(Encoders.product[StationEvent].schema)
      .parquet(s"$outDir/events")
      .filter(col("kind") === "change")
      .withWatermark("time", s"${p.watermarkMin} minutes")
      .groupBy(window(col("time"), "15 minutes", "5 minutes"))
      .agg(
        // Net change between consecutive snapshots: undercounts trips (a bike out and one
        // back within a minute cancel) and includes rebalancing trucks
        sum(when(col("delta") < 0, -col("delta")).otherwise(0)).as("net_bikes_removed"),
        sum(when(col("delta") > 0, col("delta")).otherwise(0)).as("net_bikes_added"),
        sum(when(col("cause") === "riders" && col("delta") < 0, -col("delta")).otherwise(0)).as("rider_bikes_removed"),
        sum(when(col("cause") === "riders" && col("delta") > 0, col("delta")).otherwise(0)).as("rider_bikes_added"),
        sum(when(col("cause") === "van_refill", col("delta")).otherwise(0)).as("van_bikes_added"),
        sum(when(col("cause") === "van_pickup", -col("delta")).otherwise(0)).as("van_bikes_removed"),
        sum(when(col("cause") === "reactivated", col("delta")).otherwise(0)).as("bikes_reactivated"),
        sum(when(col("cause") === "disabled", -col("delta")).otherwise(0)).as("bikes_disabled"),
        count(lit(1)).as("station_changes"))
      .select(col("window.start").as("window_start"), col("window.end").as("window_end"),
        col("net_bikes_removed"), col("net_bikes_added"), col("rider_bikes_removed"),
        col("rider_bikes_added"), col("van_bikes_added"), col("van_bikes_removed"),
        col("bikes_reactivated"), col("bikes_disabled"), col("station_changes"))
      .writeStream
      .queryName("citywide")
      .format("parquet")
      .option("path", s"$outDir/citywide")
      .option("retention", retention)
      .option("checkpointLocation", s"$outDir/checkpoint/citywide")
      .outputMode("append")
      .trigger(trigger)
      .start()

    if (live) {
      // Query 2 reads Query 1's output folder, which must exist first
      if (p.citywide) {
        while (eventsQuery.lastProgress == null && eventsQuery.isActive) Thread.sleep(1000)
        startCitywide()
      }
      spark.streams.awaitAnyTermination()
    } else {
      eventsQuery.awaitTermination()
      startCitywide().awaitTermination()

      // Summary of what the replay produced
      val ev = spark.read.parquet(s"$outDir/events")
      println("Events by kind and rule:")
      ev.groupBy("kind", "rule").count().orderBy("kind", "rule").show(false)
      println(s"Stations with events: ${ev.select("station_id").distinct().count()}")
      println(s"Event time range: ${ev.agg(min("time"), max("time")).head().mkString(" to ")}")
    }
    spark.stop()
  }
}

/** Appends each micro-batch's progress JSON (one line per batch) to a local file. */
class ProgressLog(path: Option[String]) extends StreamingQueryListener {
  private def append(line: String): Unit = synchronized {
    if (path.isEmpty) return
    val f = new java.io.File(path.get)
    f.getParentFile.mkdirs()
    val w = new java.io.FileWriter(f, true)
    try w.write(line + "\n") finally w.close()
  }
  override def onQueryStarted(e: StreamingQueryListener.QueryStartedEvent): Unit = ()
  override def onQueryProgress(e: StreamingQueryListener.QueryProgressEvent): Unit = {
    val pr = e.progress
    append(pr.json.replace("\n", ""))
    println(f"[${pr.name}] batch ${pr.batchId}%4d: ${pr.numInputRows}%6d rows in " +
      f"${pr.durationMs.get("triggerExecution")}%5d ms")
  }
  override def onQueryTerminated(e: StreamingQueryListener.QueryTerminatedEvent): Unit =
    e.exception.foreach(ex => println(s"Query ${e.id} failed: $ex"))
}
