// John Chester | CISC 5950 Big Data Computing | Phase 2 (subway) | 12/4/2026
//
// SubwayDisruptions: Spark Structured Streaming job that spots subway disruptions from
// the live MTA feeds, by noticing trains that should have come and didn't.
//
// Input: a folder of gzipped JSON-lines files written by recorder/record_subway.py, one
// file per fetch (every 30 s), one row per train with its next stops and predicted times.
// Plus the scheduled-headway table from SubwaySchedule.
//
// Three streaming queries, each reading the previous one's Parquet output as a stream:
//   1. passages:  per train (transformWithState): when a stop drops off the front of a
//                 train's list of upcoming stops, the train has passed it. Emits one row
//                 per (train, platform) with the passage time.
//   2. gaps:      per route and platform (transformWithState with EVENT-TIME TIMERS):
//                 after each train, set a timer at (scheduled headway x factor, at least
//                 minGapMin). If the watermark passes the timer before the next train
//                 arrives, emit a "flag": this platform is overdue. Also emits each
//                 observed gap ("headway") and when a flagged platform sees a train again
//                 ("recovered"). Timers are what make this work: a disruption is the
//                 ABSENCE of input rows, so there is no row to react to.
//                 Batch-independence: if the next train shows up before the timer fired
//                 (both in one micro-batch, as in a replay), the same flag is emitted then,
//                 with the same event time. So live and replay give the same rows; live just
//                 emits them sooner.
//   3. incidents: flags in 15-minute windows sliding every 5 minutes, per route and
//                 direction; a window with flags at minStations or more platforms is an
//                 incident.
//   4. near_bikes (optional, with bikeEvents= and stationInfo=): stream-stream join of
//                 flags with Citi Bike changes (from StationAlerts) at docks within radiusM
//                 of the overdue platform, around the flag's time.
//   5. routes (optional, with routeFeatures=true or routeModel=): per route and direction
//                 (transformWithState with event-time timers), every 5 minutes, the features
//                 of the route-alert model and its probability (SubwayRoutes.scala).
//
// Event time: the feed's header timestamp for (1); the passage time for (2) and (3).
// Times are clamped to the interval between the two snapshots that show the passage,
// so they are accurate to about 30 s.
//
// Usage:
//   spark-submit --class SubwayDisruptions --master local[*] <jar> \
//       <replay|live> <trips dir> <schedule dir> <out dir> [key=value ...]
//   Parameters (defaults): factor=2.0 minGapMin=10 minStations=3 watermarkMin=10
//                          passageWatermarkMin=5 filesPerBatch=60 (files per micro-batch, in every
//                          query; 1 makes a replay run like live, with timers firing between batches)
//                          bikeEvents=<dir> stationInfo=<file> (both: run query 4)
//                          radiusM=400 nearBeforeMin=15 nearAfterMin=30
//                          routeFeatures=true (run query 5, SubwayRoutes.scala) routeModel=<MLlib model folder>

import java.sql.Timestamp

import org.apache.spark.sql.{Column, DataFrame, Encoders, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming._
import org.apache.spark.sql.types._

case class StopEta(stop_id: String, t: Option[Long])

/** One train in one snapshot. */
case class TripSnap(trip_key: String, route_id: String, time: Timestamp, stops: Seq[StopEta])

case class TripState(time: Timestamp, stops: Seq[StopEta], timer_ms: Long)

/** A train passed a platform. */
case class Passage(
    route_id: String, stop_id: String, direction: String,
    time: Timestamp,       // estimated passage time (clamped between the two snapshots)
    trip_key: String,
    snap_time: Timestamp)  // the snapshot that showed the passage

/** A passage with the schedule attached (stream-static join). */
case class PassageIn(
    route_id: String, stop_id: String, direction: String, time: Timestamp, trip_key: String,
    headway_min: Option[Double],     // scheduled headway for this route/platform/hour
    trains_next_hour: Option[Long])  // scheduled trains in the following hour

case class LastTrain(time: Timestamp, trip_key: String, timer_ms: Long, threshold_min: Double,
                     headway_min: Double, flagged: Boolean)

case class GapEvent(
    kind: String,          // "headway", "flag" or "recovered"
    route_id: String, stop_id: String, direction: String,
    time: Timestamp,       // headway/recovered: the train's passage; flag: when it became overdue
    since: Timestamp,      // the previous train's passage
    gap_min: Double,       // minutes since the previous train (flag: the threshold)
    headway_min: Double,   // scheduled headway (NaN if none)
    threshold_min: Double) // gap that triggers a flag (NaN if no timer was set)

case class SubwayParams(
    factor: Double = 2.0,        // flag when the gap reaches factor x scheduled headway...
    minGapMin: Double = 10,      // ...and at least this many minutes
    minStations: Int = 3,        // incident: flags at this many platforms of one route+direction in a window
    watermarkMin: Int = 10,      // trip snapshots this far behind the newest are dropped
    passageWatermarkMin: Int = 5,// passages this far behind are dropped; live flags come out this much later
    filesPerBatch: Int = 0,      // input files per micro-batch, every query (0 = 60)
    bikeEvents: String = "",     // query 4 (optional): StationAlerts' events folder...
    stationInfo: String = "",    // ...and its station_information.json
    radiusM: Double = 400,       // docks within this distance of a platform are "nearby"
    nearBeforeMin: Int = 15,     // query 4 joins bike changes from this long before a flag...
    nearAfterMin: Int = 30,      // ...to this long after
    routeFeatures: Boolean = false, // query 5: route-alert features every 5 min
    routeModel: String = "")     // query 5 with an MLlib model folder: its probability at every tick

object SubwayParams {
  def parse(args: Seq[String]): SubwayParams = {
    def pairs(rest: List[String]): List[String] = rest match {
      case k :: v :: tail if !k.contains("=") => s"$k=$v" :: pairs(tail)
      case kv :: tail => kv :: pairs(tail)
      case Nil => Nil
    }
    pairs(args.toList).foldLeft(SubwayParams()) { (p, kv) =>
      kv.split("=", 2) match {
        case Array("factor", v)              => p.copy(factor = v.toDouble)
        case Array("minGapMin", v)           => p.copy(minGapMin = v.toDouble)
        case Array("minStations", v)         => p.copy(minStations = v.toInt)
        case Array("watermarkMin", v)        => p.copy(watermarkMin = v.toInt)
        case Array("passageWatermarkMin", v) => p.copy(passageWatermarkMin = v.toInt)
        case Array("filesPerBatch", v)       => p.copy(filesPerBatch = v.toInt)
        case Array("bikeEvents", v)          => p.copy(bikeEvents = v)
        case Array("stationInfo", v)         => p.copy(stationInfo = v)
        case Array("radiusM", v)             => p.copy(radiusM = v.toDouble)
        case Array("nearBeforeMin", v)       => p.copy(nearBeforeMin = v.toInt)
        case Array("nearAfterMin", v)        => p.copy(nearAfterMin = v.toInt)
        case Array("routeFeatures", v)       => p.copy(routeFeatures = v.toBoolean)
        case Array("routeModel", v)          => p.copy(routeModel = v)
        case _ => throw new IllegalArgumentException(s"Unknown parameter: $kv")
      }
    }
  }
}

/**
 * Per train: remembers the last snapshot's upcoming stops. Stops that were at the front
 * of that list and are gone now have been passed.
 */
class TripTracker extends StatefulProcessor[String, TripSnap, Passage] {
  @transient private var last: ValueState[TripState] = _

  override def init(outputMode: OutputMode, timeMode: TimeMode): Unit = {
    // Trains finish their runs: an event-time timer drops a train's state 3 hours (event
    // time) after its last snapshot. (State TTL would need processing time, which would
    // make a replay depend on the wall clock.)
    last = getHandle.getValueState[TripState]("last", Encoders.product[TripState], TTLConfig.NONE)
  }

  override def handleExpiredTimer(
      tripKey: String, timerValues: TimerValues, expiredTimerInfo: ExpiredTimerInfo): Iterator[Passage] = {
    last.clear()
    Iterator.empty
  }

  override def handleInputRows(
      tripKey: String, rows: Iterator[TripSnap], timerValues: TimerValues): Iterator[Passage] = {
    var prev = if (last.exists()) Some(last.get()) else None
    var timerSet = prev.map(_.timer_ms).getOrElse(0L)
    val out = Vector.newBuilder[Passage]
    for (s <- rows.toVector.sortBy(_.time.getTime) if s.stops.nonEmpty) {
      if (prev.forall(p => s.time.after(p.time))) {
        // Same rule as the cleanup timer, applied here too so the result doesn't depend on
        // whether the timer fired before this snapshot arrived
        if (prev.exists(p => s.time.getTime - p.time.getTime >= TripTracker.forgetAfterMs)) prev = None
        prev.foreach { p =>
          // The stops before the first previous stop that is still listed have been passed.
          // [A,B,C,D] -> [C,D,E]: A and B passed. [A,B,C] -> [X,C]: A and B passed (the feed
          // put a stop in front). [A,B,C] -> [Z,A,B,C]: nothing (a stop added back in front).
          // [A,B,C] -> [A,C]: nothing (B skipped, not passed). No overlap at all (rerouted,
          // or more than the recorded stops passed in one step): emit nothing rather than guess.
          val now = s.stops.map(_.stop_id).toSet
          val idx = p.stops.indexWhere(st => now.contains(st.stop_id))
          if (idx > 0) {
            val lo = p.time.getTime
            val hi = s.time.getTime
            for (st <- p.stops.take(idx)) {
              val est = st.t.map(_ * 1000L).getOrElse(hi)
              val t = math.min(math.max(est, lo), hi)
              out += Passage(s.route_id, st.stop_id, st.stop_id.takeRight(1), new Timestamp(t),
                tripKey, s.time)
            }
          }
        }
        // One cleanup timer per train: move it to 3 hours after this snapshot
        if (timerSet > 0) getHandle.deleteTimer(timerSet)
        timerSet = s.time.getTime + TripTracker.forgetAfterMs
        getHandle.registerTimer(timerSet)
        prev = Some(TripState(s.time, s.stops, timerSet))
      }
    }
    prev.foreach(last.update)
    out.result().iterator
  }
}

object TripTracker {
  val forgetAfterMs: Long = 3L * 3600 * 1000
}

/**
 * Per route and platform: the last train's passage and an event-time timer for when the
 * next one is overdue.
 */
class GapTracker(p: SubwayParams) extends StatefulProcessor[String, PassageIn, GapEvent] {
  @transient private var last: ValueState[LastTrain] = _
  @transient private var pending: ListState[PassageIn] = _

  override def init(outputMode: OutputMode, timeMode: TimeMode): Unit = {
    last = getHandle.getValueState[LastTrain]("last", Encoders.product[LastTrain], TTLConfig.NONE)
    pending = getHandle.getListState[PassageIn]("pending", Encoders.product[PassageIn], TTLConfig.NONE)
  }

  // Passages don't reach this query in event-time order: a train's passage can be written
  // after a later train's at the same platform. Processed on arrival, the earlier one looked
  // stale and was dropped, so the gaps depended on how the input was split into batches.
  // Instead, passages wait here until the watermark passes them (a timer at each passage's
  // time), then go through in event-time order. Gaps come out up to passageWatermarkMin later.
  override def handleInputRows(
      key: String, rows: Iterator[PassageIn], timerValues: TimerValues): Iterator[GapEvent] = {
    val rs = rows.toArray
    if (rs.nonEmpty) {
      pending.appendList(rs)
      rs.map(_.time.getTime).distinct.foreach(getHandle.registerTimer)
    }
    Iterator.empty
  }

  // Every timer (a passage's, or an overdue check) does the same: process the passages the
  // watermark has passed, in time order, then flag the platform if its overdue time has
  // passed too. Timers are never deleted: a stale one finds nothing to do.
  override def handleExpiredTimer(
      key: String, timerValues: TimerValues, expiredTimerInfo: ExpiredTimerInfo): Iterator[GapEvent] = {
    val wm = timerValues.getCurrentWatermarkInMs()
    val all = if (pending.exists()) pending.get().toVector else Vector.empty
    val (ready, later) = all.partition(_.time.getTime <= wm)
    if (ready.nonEmpty) { if (later.isEmpty) pending.clear() else pending.put(later.toArray) }
    val out = Vector.newBuilder[GapEvent]
    out ++= process(ready, wm)
    if (last.exists()) {
      val c = last.get()
      if (!c.flagged && c.timer_ms > 0 && c.timer_ms <= wm) {
        last.update(c.copy(flagged = true, timer_ms = 0L))
        val Array(route, stop) = key.split("\\|", 2)
        out += GapEvent("flag", route, stop, stop.takeRight(1), new Timestamp(c.timer_ms), c.time,
          c.threshold_min, c.headway_min, c.threshold_min)
      }
    }
    out.result().iterator
  }

  private def process(rows: Vector[PassageIn], wm: Long): Vector[GapEvent] = {
    if (rows.isEmpty) return Vector.empty
    var cur = if (last.exists()) Some(last.get()) else None
    val out = Vector.newBuilder[GapEvent]
    for (r <- rows.sortBy(r => (r.time.getTime, r.trip_key))) {
      // The same train passing again, later: the feed listed the platform again after we
      // inferred the passage (the train was held there, or the first drop was early). The
      // train left at the later time, so the gap runs from then. Past the threshold already:
      // flag as the timer would have (same event time), and keep the original start.
      val samePassedLater = cur.exists(c => r.trip_key == c.trip_key && r.time.after(c.time))
      if (samePassedLater) cur.foreach { c =>
        if (!c.flagged) {
          if (c.timer_ms > 0 && r.time.getTime > c.timer_ms) {
            out += GapEvent("flag", r.route_id, r.stop_id, r.direction, new Timestamp(c.timer_ms),
              c.time, c.threshold_min, c.headway_min, c.threshold_min)
            cur = Some(c.copy(flagged = true, timer_ms = 0L))
          } else {
            val t = if (c.timer_ms > 0) {
              val nt = r.time.getTime + (c.threshold_min * 60000).toLong
              if (nt > wm) getHandle.registerTimer(nt)
              nt
            } else 0L
            cur = Some(c.copy(time = r.time, timer_ms = t))
          }
        }
      }
      // Same train seen again at the same time, or older than what we have: nothing new
      val isNew = cur.forall(c => r.time.after(c.time) && r.trip_key != c.trip_key)
      if (isNew) {
        cur.foreach { c =>
          val gap = (r.time.getTime - c.time.getTime) / 60000.0
          // Overdue but the timer hasn't fired: both trains arrived in one micro-batch (a
          // replay with large batches) or the watermark lagged. Emit the same flag the timer
          // would have, with the same event time, so the output doesn't depend on batching.
          // Strictly later: a train arriving exactly at the threshold (common, since the
          // feed's predictions are often whole minutes) is on time. Live, that train is
          // processed before the timer can fire (the watermark trails by minutes), so the
          // two paths agree.
          val overdue = !c.flagged && c.timer_ms > 0 && r.time.getTime > c.timer_ms
          if (overdue)
            out += GapEvent("flag", r.route_id, r.stop_id, r.direction, new Timestamp(c.timer_ms),
              c.time, c.threshold_min, c.headway_min, c.threshold_min)
          out += GapEvent("headway", r.route_id, r.stop_id, r.direction, r.time, c.time, gap,
            c.headway_min, c.threshold_min)
          if (c.flagged || overdue)
            out += GapEvent("recovered", r.route_id, r.stop_id, r.direction, r.time, c.time, gap,
              c.headway_min, c.threshold_min)
        }
        // Set a timer only when trains are scheduled now and in the next hour, so the end
        // of a route's service day doesn't look like a disruption
        val scheduled = r.headway_min.isDefined && r.trains_next_hour.exists(_ >= 1)
        val hw = r.headway_min.getOrElse(Double.NaN)
        val (timer, threshold) =
          if (scheduled) {
            val th = math.max(p.factor * hw, p.minGapMin)
            val t = r.time.getTime + (th * 60000).toLong
            if (t > wm) getHandle.registerTimer(t)  // else: flagged below, or by the next train
            (t, th)
          } else (0L, Double.NaN)
        cur = Some(LastTrain(r.time, r.trip_key, timer, threshold, hw, flagged = false))
      }
    }
    cur.foreach(last.update)
    out.result()
  }
}

/** Citi Bike docks near subway platforms, from coordinates (computed once, a static table). */
object NearbyDocks {
  /** Great-circle distance in meters. */
  def meters(lat1: Column, lon1: Column, lat2: Column, lon2: Column): Column = {
    val r = 6371000.0
    val dLat = radians(lat2 - lat1)
    val dLon = radians(lon2 - lon1)
    val a = pow(sin(dLat / 2), 2) + cos(radians(lat1)) * cos(radians(lat2)) * pow(sin(dLon / 2), 2)
    lit(2 * r) * asin(sqrt(a))
  }

  /** (platform stop_id, bike station_id, dist_m) for every pair within radiusM. */
  def pairs(spark: SparkSession, scheduleDir: String, stationInfo: String, radiusM: Double): DataFrame = {
    val platforms = spark.read.parquet(s"$scheduleDir/platforms")
      .select(col("stop_id"), col("lat").as("p_lat"), col("lon").as("p_lon"))
    val docks = spark.read.option("multiLine", "true").json(stationInfo)
      .select(explode(col("data.stations")).as("s"))
      .select(col("s.station_id").as("station_id"), col("s.lat").as("d_lat"), col("s.lon").as("d_lon"))
    // ~1,000 platforms x ~2,500 docks: a small cross join, pre-filtered by a lat/lon box
    platforms.crossJoin(docks)
      .filter(abs(col("p_lat") - col("d_lat")) < 0.01 && abs(col("p_lon") - col("d_lon")) < 0.013)
      .withColumn("dist_m", meters(col("p_lat"), col("p_lon"), col("d_lat"), col("d_lon")))
      .filter(col("dist_m") <= radiusM)
      .select(col("stop_id"), col("station_id"), round(col("dist_m"), 1).as("dist_m"))
  }
}

object SubwayDisruptions {
  // The fields record_subway.py writes. stops is [[stop_id, arrival, departure], ...];
  // reading it as strings keeps the numbers' text, cast below.
  val tripsSchema: StructType = new StructType()
    .add("feed", StringType)
    .add("feed_ts", LongType)
    .add("fetched_at", LongType)
    .add("trip_id", StringType)
    .add("start_date", StringType)
    .add("route_id", StringType)
    .add("train_id", StringType)
    .add("assigned", BooleanType)
    .add("direction", StringType)
    .add("stops", ArrayType(ArrayType(StringType)))
    .add("veh_stop", StringType)
    .add("veh_status", IntegerType)
    .add("veh_ts", LongType)

  def main(args: Array[String]): Unit = {
    if (args.length < 4 || !Set("replay", "live").contains(args(0))) {
      System.err.println(
        "Usage: SubwayDisruptions <replay|live> <trips dir> <schedule dir> <out dir> [key=value ...]")
      sys.exit(1)
    }
    val Array(mode, tripsDir, scheduleDir, outDir) = args.take(4)
    val live = mode == "live"
    val parsed = SubwayParams.parse(args.drop(4).toSeq)
    val p = if (parsed.filesPerBatch > 0) parsed else parsed.copy(filesPerBatch = 60)

    val spark = SparkSession.builder()
      .appName("Subway Disruptions")
      .config("spark.sql.streaming.stateStore.providerClass",
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
      .config("spark.sql.shuffle.partitions", "4")
      // Schedule hours are New York local time
      .config("spark.sql.session.timeZone", "America/New_York")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    println(s"SubwayDisruptions $mode: $tripsDir -> $outDir")
    println(s"Parameters: $p")
    val localOut = !outDir.contains("://")
    spark.streams.addListener(new ProgressLog(if (localOut) Some(s"$outDir/progress.jsonl") else None))
    val trigger = if (live) Trigger.ProcessingTime("30 seconds") else Trigger.AvailableNow()
    // Live: each sink log keeps 30 hours of files (the site reads 26), so it and the queries
    // that read it stay small. Unbounded, they grew to 100+ MB and pushed CPU past the burst baseline.
    val retention = if (live) "30h" else "3650d"

    // ---- Query 1: train passages ----
    val snaps = spark.readStream
      .schema(tripsSchema)
      .option("pathGlobFilter", "*.jsonl.gz")
      .option("maxFilesPerTrigger", p.filesPerBatch.toLong)
      .json(tripsDir)
      .filter(col("trip_id").isNotNull && col("route_id").isNotNull && size(col("stops")) > 0)
      .select(
        // A train's key: the trip ID up to its direction. The feed adds a path suffix once a
        // train is assigned (104250_6..N becomes 104250_6..N03R), and the NYCT train_id is
        // no better: its first character is a status marker that changes mid-trip
        // ("06 1722+ BBR/177" becomes "/6 1722+ BBR/177"). Either change would split one
        // train into two and lose its passages.
        concat_ws("|", col("start_date"),
          // "..N" in most feeds, ".N" for the shuttles and Staten Island (112100_FS.N01R);
          // trip IDs with no direction at all (105050_0) are kept whole
          when(col("trip_id").rlike("\\.{1,2}[NS]"), regexp_extract(col("trip_id"), "^(.*?\\.{1,2}[NS])", 1))
            .otherwise(col("trip_id"))).as("trip_key"),
        Routes.base(col("route_id")).as("route_id"),
        timestamp_seconds(col("feed_ts")).as("time"),
        transform(col("stops"), s => struct(
          s.getItem(0).as("stop_id"),
          coalesce(s.getItem(2), s.getItem(1)).cast("long").as("t"))).as("stops"))
      .withWatermark("time", s"${p.watermarkMin} minutes")
      .dropDuplicatesWithinWatermark("trip_key", "time")
      .as[TripSnap]

    val passagesQuery = snaps
      .groupByKey(_.trip_key)
      .transformWithState(new TripTracker, TimeMode.EventTime(), OutputMode.Append())
      .writeStream
      .queryName("passages")
      .format("parquet")
      .option("path", s"$outDir/passages")
      .option("retention", retention)
      .option("checkpointLocation", s"$outDir/checkpoint/passages")
      .outputMode("append")
      .trigger(trigger)
      .start()

    // ---- Query 2: gaps between trains, flags from event-time timers ----
    val headways = spark.read.parquet(s"$scheduleDir/headways")
    // A schedule made with SubwaySchedule days=true has a timetable per calendar-day profile
    // (weekends included); the phase 2 schedule has the weekday timetable only
    val byDay = headways.columns.contains("day_type")
    println(s"Schedule: ${if (byDay) "calendar-day profiles" else "weekday timetable"}")
    def withSchedule(passages: DataFrame): DataFrame = {
      val withHour = passages.withColumn("hour", hour(col("time")))
      if (byDay) {
        val dow = date_format(col("time"), "E")
        withHour.withColumn("day_type", when(dow === "Mon", "Mon").when(dow === "Sat", "Sat")
            .when(dow === "Sun", "Sun").otherwise("TueFri"))
          .join(broadcast(headways.select("day_type", "route_id", "stop_id", "hour", "headway_min",
            "trains_next_hour")), Seq("day_type", "route_id", "stop_id", "hour"), "left")
      } else {
        val thisHour = headways.select("route_id", "stop_id", "hour", "headway_min")
        val nextHour = headways.select(col("route_id"), col("stop_id"),
          ((col("hour") + 23) % 24).as("hour"), col("trains").as("trains_next_hour"))
        withHour.join(broadcast(thisHour), Seq("route_id", "stop_id", "hour"), "left")
          .join(broadcast(nextHour), Seq("route_id", "stop_id", "hour"), "left")
      }
    }

    def startGaps(): StreamingQuery = withSchedule(spark.readStream
      .schema(Encoders.product[Passage].schema)
      .option("maxFilesPerTrigger", p.filesPerBatch.toLong)
      .parquet(s"$outDir/passages")
      .withWatermark("time", s"${p.passageWatermarkMin} minutes"))
      .select("route_id", "stop_id", "direction", "time", "trip_key", "headway_min", "trains_next_hour")
      .as[PassageIn]
      .groupByKey(r => s"${r.route_id}|${r.stop_id}")
      .transformWithState(new GapTracker(p), TimeMode.EventTime(), OutputMode.Append())
      .writeStream
      .queryName("gaps")
      .format("parquet")
      .option("path", s"$outDir/gaps")
      .option("retention", retention)
      .option("checkpointLocation", s"$outDir/checkpoint/gaps")
      .outputMode("append")
      .trigger(trigger)
      .start()

    // ---- Query 3: incidents, sliding windows over flags ----
    def startIncidents(): StreamingQuery = spark.readStream
      .schema(Encoders.product[GapEvent].schema)
      .option("maxFilesPerTrigger", p.filesPerBatch.toLong)
      .parquet(s"$outDir/gaps")
      .filter(col("kind") === "flag")
      .withWatermark("time", s"${p.watermarkMin} minutes")
      .groupBy(window(col("time"), "15 minutes", "5 minutes"), col("route_id"), col("direction"))
      .agg(count(lit(1)).as("flags"),
        collect_set(col("stop_id")).as("stops"),
        min(col("time")).as("first_flag"),
        max(col("time")).as("last_flag"),
        max(col("threshold_min")).as("max_threshold_min"))
      .withColumn("platforms", size(col("stops")))
      .filter(col("platforms") >= p.minStations)
      .select(col("window.start").as("window_start"), col("window.end").as("window_end"),
        col("route_id"), col("direction"), col("platforms"), col("flags"), col("stops"),
        col("first_flag"), col("last_flag"), col("max_threshold_min"))
      .writeStream
      .queryName("incidents")
      .format("parquet")
      .option("path", s"$outDir/incidents")
      .option("retention", retention)
      .option("checkpointLocation", s"$outDir/checkpoint/incidents")
      .outputMode("append")
      .trigger(trigger)
      .start()

    // ---- Query 4 (optional): bike changes near overdue platforms, stream-stream join ----
    // Flags (this job) joined with Citi Bike changes (StationAlerts' output) at docks within
    // radiusM of the platform, from nearBeforeMin before the flag to nearAfterMin after.
    // Both sides have watermarks, and the time-range condition lets Spark drop old join
    // state. Phase 3 uses this for "docks near the A at Jay St are emptying" on the site.
    val withBikes = p.bikeEvents.nonEmpty && p.stationInfo.nonEmpty
    def startNear(): StreamingQuery = {
      val pairs = NearbyDocks.pairs(spark, scheduleDir, p.stationInfo, p.radiusM).cache()
      println(s"Platform-dock pairs within ${p.radiusM} m: ${pairs.count()}")
      val flags = spark.readStream
        .schema(Encoders.product[GapEvent].schema)
        .option("maxFilesPerTrigger", p.filesPerBatch.toLong)
        .parquet(s"$outDir/gaps")
        .filter(col("kind") === "flag")
        .select(col("route_id"), col("stop_id"), col("time").as("flag_time"), col("since"),
          col("threshold_min"))
        .withWatermark("flag_time", s"${p.watermarkMin} minutes")
        .join(broadcast(pairs), "stop_id")
      val bikeSchema = spark.read.parquet(p.bikeEvents).schema
      val bikes = spark.readStream.schema(bikeSchema)
        .option("maxFilesPerTrigger", p.filesPerBatch.toLong).parquet(p.bikeEvents)
        .filter(col("kind") === "change")
        .select(col("station_id").as("b_station_id"), col("name"), col("time").as("bike_time"),
          col("delta"), col("cause"), col("bikes"))
        .withWatermark("bike_time", s"${p.watermarkMin} minutes")
      flags.join(bikes, expr(
          s"station_id = b_station_id AND " +
          s"bike_time >= flag_time - INTERVAL ${p.nearBeforeMin} MINUTES AND " +
          s"bike_time <= flag_time + INTERVAL ${p.nearAfterMin} MINUTES"))
        .select("route_id", "stop_id", "flag_time", "since", "station_id", "name", "dist_m",
          "bike_time", "delta", "cause", "bikes")
        .writeStream
        .queryName("near_bikes")
        .format("parquet")
        .option("path", s"$outDir/near_bikes")
        .option("retention", retention)
        .option("checkpointLocation", s"$outDir/checkpoint/near_bikes")
        .outputMode("append")
        .trigger(trigger)
        .start()
    }

    // ---- Query 5 (optional): route-alert features and model, every 5 minutes ----
    val withRoutes = p.routeFeatures || p.routeModel.nonEmpty
    def startRoutes(): StreamingQuery = {
      val scorer = Some(p.routeModel).filter(_.nonEmpty)
        .map(Scorer.load(spark, _, RouteFeatures.names.size))
      println(s"Route model: ${scorer.getOrElse("none")}")
      spark.readStream
        .schema(Encoders.product[GapEvent].schema)
        .option("maxFilesPerTrigger", p.filesPerBatch.toLong)
        .parquet(s"$outDir/gaps")
        .filter(col("kind").isin("headway", "flag"))
        .withWatermark("time", s"${p.watermarkMin} minutes")
        .as[GapEvent]
        .groupByKey(e => s"${e.route_id}|${e.direction}")
        .transformWithState(new RouteTracker(scorer), TimeMode.EventTime(), OutputMode.Append())
        .writeStream
        .queryName("routes")
        .format("parquet")
        .option("path", s"$outDir/routes")
        .option("retention", retention)
        .option("checkpointLocation", s"$outDir/checkpoint/routes")
        .outputMode("append")
        .trigger(trigger)
        .start()
    }

    if (live) {
      // Each query reads the previous one's output folder, which must exist first
      while (passagesQuery.lastProgress == null && passagesQuery.isActive) Thread.sleep(1000)
      val gapsQuery = startGaps()
      while (gapsQuery.lastProgress == null && gapsQuery.isActive) Thread.sleep(1000)
      startIncidents()
      if (withRoutes) startRoutes()
      if (withBikes) startNear()
      spark.streams.awaitAnyTermination()
    } else {
      passagesQuery.awaitTermination()
      startGaps().awaitTermination()
      startIncidents().awaitTermination()
      if (withRoutes) {
        startRoutes().awaitTermination()
        println(s"Route ticks: ${spark.read.parquet(s"$outDir/routes").count()}")
      }
      if (withBikes) {
        startNear().awaitTermination()
        println(s"Bike changes near flagged platforms: ${spark.read.parquet(s"$outDir/near_bikes").count()}")
      }

      val gaps = spark.read.parquet(s"$outDir/gaps")
      println(s"Passages: ${spark.read.parquet(s"$outDir/passages").count()}")
      println("Gap events by kind:")
      gaps.groupBy("kind").count().orderBy("kind").show(false)
      val inc = spark.read.parquet(s"$outDir/incidents")
      println(s"Incident windows: ${inc.count()}")
      inc.groupBy("route_id", "direction").count().orderBy(desc("count")).show(40, truncate = false)
    }
    spark.stop()
  }
}
