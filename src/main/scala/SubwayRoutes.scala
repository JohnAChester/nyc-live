// John Chester | CISC 5950 Big Data Computing | Phase 2b (subway route model) | 12/7/2026
//
// Query 5 of SubwayDisruptions (PLAN.md phase 2b): per route and direction, every 5 minutes
// of event time (a "tick"), the features of the route-alert model, and the model's
// probability when one is loaded (routeModel=<MLlib model folder>).
//
// RouteTracker is a transformWithState operator keyed by "route|direction". It keeps the
// route's recent gap events (query 2: "headway" = a train passed a platform, "flag" = a
// platform became overdue) and one event-time timer, at the next 5-minute boundary. When the
// watermark passes it, the tick's features are computed from the events at or before the
// tick, and the timer moves on. Every tick the watermark has passed is computed in the same
// call, so the output doesn't depend on how the input was split into micro-batches. Ticks
// stop 3 hours after the route's last event and restart with its next one.

import java.sql.Timestamp
import java.time.{Instant, ZoneId}

import org.apache.spark.sql.Encoders
import org.apache.spark.sql.streaming._

/** A gap event as the route operator keeps it. */
case class RouteEvent(kind: String, stop_id: String, time: Long, headway_min: Double)

/** The next tick of a route, in ms. */
case class NextTick(ms: Long)

/** One tick of one route and direction: the features, and the model's probability (-1 without a model). */
case class RouteTick(route_id: String, direction: String, time: Timestamp, features: Seq[Double], score: Double)

object RouteFeatures {
  val names: Seq[String] = Seq(
    "overdue_now", "flagged_15", "flagged_30", "flag_share_15",
    "max_gap_ratio", "median_gap_ratio", "trains_ratio_30", "trains_trend_15",
    "min_since_first_flag", "flagged_change_15", "sched_headway", "hour_sin", "hour_cos")

  val tickMs: Long = 5 * 60000L
  val historyMs: Long = 150 * 60000L     // events kept: 120 min for feature 9, plus room
  val stopAfterMs: Long = 3 * 3600000L   // no event for this long: stop ticking
  private val nyc = ZoneId.of("America/New_York")
  private val m = 60000L

  def nextTick(t: Long): Long = (t / tickMs + 1) * tickMs

  private def median(xs: Seq[Double]): Double = {
    val s = xs.sorted
    if (s.isEmpty) Double.NaN
    else if (s.size % 2 == 1) s(s.size / 2) else (s(s.size / 2 - 1) + s(s.size / 2)) / 2
  }

  /** The 13 features at `tick` (ms) from the route's events (any order; later ones ignored). */
  def compute(all: Seq[RouteEvent], tick: Long): Array[Double] = {
    val evs = all.filter(_.time <= tick)
    val trains = evs.filter(_.kind == "headway")
    val flags = evs.filter(_.kind == "flag")

    // Platforms with a train in the last 60 minutes, their last train and scheduled gap
    val last = trains.groupBy(_.stop_id).map { case (s, es) => s -> es.maxBy(_.time) }
    val active = last.filter { case (_, e) => e.time > tick - 60 * m }
    val withHw = active.filter { case (_, e) => !e.headway_min.isNaN && e.headway_min > 0 }

    // 1: flagged and no train since
    val overdue = flags.groupBy(_.stop_id).count { case (s, fs) =>
      val f = fs.map(_.time).max
      !trains.exists(e => e.stop_id == s && e.time > f)
    }.toDouble
    def flagged(from: Long, to: Long): Double =
      flags.filter(e => e.time > tick - from * m && e.time <= tick - to * m).map(_.stop_id).distinct.size.toDouble
    val f15 = flagged(15, 0)
    val f30 = flagged(30, 0)
    val share = f15 / math.max(active.size, 1)

    // 5-6: open gap at each active platform with a schedule, over its scheduled gap
    val ratios = withHw.values.map(e => math.min((tick - e.time).toDouble / m / e.headway_min, 10.0)).toSeq
    val maxRatio = if (ratios.isEmpty) 1.0 else ratios.max
    val medRatio = if (ratios.isEmpty) 1.0 else median(ratios)

    // 7-8: trains seen over trains scheduled at those platforms
    def seenRatio(from: Long, to: Long): Double = {
      val obs = trains.count(e => withHw.contains(e.stop_id) && e.time > tick - from * m && e.time <= tick - to * m)
      val exp = withHw.values.map(e => (from - to) / e.headway_min).sum
      if (exp > 0) math.min(obs / exp, 3.0) else 1.0
    }
    val seen30 = seenRatio(30, 0)
    val trend = seenRatio(15, 0) - seenRatio(30, 15)

    // 9: minutes since the first flag of the current run (flags with no 15-minute break)
    val ft = flags.map(_.time).sorted(Ordering[Long].reverse)
    val sinceFirst = if (ft.isEmpty || ft.head <= tick - 15 * m) 0.0 else {
      var first = ft.head
      ft.tail.takeWhile { t => val ok = first - t <= 15 * m; if (ok) first = t; ok }
      math.min((tick - first).toDouble / m, 120.0)
    }

    val change = f15 - flagged(30, 15)
    val sched = if (withHw.isEmpty) 30.0 else median(withHw.values.map(_.headway_min).toSeq)
    val local = Instant.ofEpochMilli(tick).atZone(nyc)
    val h = 2 * math.Pi * (local.getHour + local.getMinute / 60.0) / 24

    Array(overdue, f15, f30, share, maxRatio, medRatio, seen30, trend, sinceFirst, change, sched,
      math.sin(h), math.cos(h))
  }
}

class RouteTracker(scorer: Option[Scorer]) extends StatefulProcessor[String, GapEvent, RouteTick] {
  @transient private var events: ListState[RouteEvent] = _
  @transient private var next: ValueState[NextTick] = _

  override def init(outputMode: OutputMode, timeMode: TimeMode): Unit = {
    events = getHandle.getListState[RouteEvent]("events", Encoders.product[RouteEvent], TTLConfig.NONE)
    next = getHandle.getValueState[NextTick]("next", Encoders.product[NextTick], TTLConfig.NONE)
  }

  override def handleInputRows(
      key: String, rows: Iterator[GapEvent], timerValues: TimerValues): Iterator[RouteTick] = {
    val rs = rows.filter(r => r.kind == "headway" || r.kind == "flag")
      .map(r => RouteEvent(r.kind, r.stop_id, r.time.getTime, r.headway_min)).toArray
    if (rs.nonEmpty) {
      events.appendList(rs)
      if (!next.exists()) {
        val t = RouteFeatures.nextTick(rs.map(_.time).min - 1)
        getHandle.registerTimer(t)
        next.update(NextTick(t))
      }
    }
    Iterator.empty
  }

  override def handleExpiredTimer(
      key: String, timerValues: TimerValues, expiredTimerInfo: ExpiredTimerInfo): Iterator[RouteTick] = {
    if (!next.exists()) return Iterator.empty
    val wm = timerValues.getCurrentWatermarkInMs()
    val Array(route, dir) = key.split("\\|", 2)
    var evs = events.get().toVector
    var tick: Long = next.get().ms
    val out = Vector.newBuilder[RouteTick]
    var stopped = false
    while (!stopped && tick <= wm) {
      val f = RouteFeatures.compute(evs, tick)
      out += RouteTick(route, dir, new Timestamp(tick), f.toSeq, scorer.map(_.probability(f)).getOrElse(-1.0))
      val lastEvent = evs.iterator.map(_.time).filter(_ <= tick).foldLeft(Long.MinValue)(math.max)
      if (tick - lastEvent >= RouteFeatures.stopAfterMs) stopped = true
      else tick += RouteFeatures.tickMs
    }
    if (stopped) {
      // Events after the last tick (none, unless they came early) restart the ticks
      val later = evs.filter(_.time > tick)
      events.clear()
      next.clear()
      if (later.nonEmpty) {
        events.appendList(later.toArray)
        val t = RouteFeatures.nextTick(later.map(_.time).min - 1)
        getHandle.registerTimer(t)
        next.update(NextTick(t))
      }
    } else {
      evs = evs.filter(_.time > tick - RouteFeatures.historyMs)
      events.clear()
      if (evs.nonEmpty) events.appendList(evs.toArray)
      getHandle.registerTimer(tick)
      next.update(NextTick(tick))
    }
    out.result().iterator
  }
}
