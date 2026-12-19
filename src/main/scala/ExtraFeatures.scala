// John Chester | CISC 5950 Big Data Computing | nyc-live | 12/18/2026
//
// Model inputs that depend only on the station (or route), the time, and a history table:
// time of day and weekend, day of week, and how often this station empties (this route gets
// a new incident) around this hour. Training and the streaming jobs both call
// ExtraFeatures.compute, so they use exactly the same numbers. The inputs from the recent
// readings are in Features (bikes) and RouteFeatures (subway).

import java.time.{DayOfWeek, Instant, ZoneId, ZonedDateTime}

/** Which model: the keys are station_id for Bikes and "route_id|direction" for Subway. */
sealed trait Task { def name: String; def baseNames: Seq[String] }
case object Bikes extends Task { val name = "bikes"; def baseNames: Seq[String] = Features.names }
case object Subway extends Task { val name = "subway"; def baseNames: Seq[String] = RouteFeatures.names }

/** A model's inputs: the base ones, then those of `groups`, always in the order of FeatureSpec.known. */
case class FeatureSpec(task: Task, groups: Seq[String], historyK: Double) {
  def extraNames: Seq[String] = groups.flatMap {
    case "time"    => if (task == Bikes) Seq("hour_sin", "hour_cos", "weekend") else Seq("weekend")
    case "dow"     => ExtraFeatures.dowNames
    case "history" => Seq("hist_rate", "hist_n")
  }
  def allNames: Seq[String] = task.baseNames ++ extraNames
  def usesHistory: Boolean = groups.contains("history")
}

object FeatureSpec {
  val known: Seq[String] = Seq("time", "dow", "history")
  def apply(task: Task, groups: Seq[String], historyK: Double = 60.0): FeatureSpec = {
    val bad = groups.filterNot(known.contains)
    if (bad.nonEmpty) throw new IllegalArgumentException(
      s"Unknown input group: ${bad.mkString(", ")} (known: ${known.mkString(", ")})")
    new FeatureSpec(task, known.filter(groups.contains), historyK)
  }
}

/** Smoothed rates from the training days (HistoryTable): (key, hour, day type) -> (rate, rows
 *  behind it per training day of that type), and (hour, day type) -> the rate over all keys, for a key with no cell. */
case class History(cells: Map[(String, Int, Int), (Double, Double)], fallback: Map[(Int, Int), Double]) {
  def lookup(key: String, hour: Int, dayType: Int): (Double, Double) =
    cells.getOrElse((key, hour, dayType), (fallback.getOrElse((hour, dayType), 0.0), 0.0))
}

object History {
  val empty: History = History(Map.empty, Map.empty)
}

object ExtraFeatures {
  // Monday is the baseline: all six are 0
  val dowNames: Seq[String] = Seq("dow_tue", "dow_wed", "dow_thu", "dow_fri", "dow_sat", "dow_sun")
  private val nyc = ZoneId.of("America/New_York")

  private def at(timeMs: Long): ZonedDateTime = Instant.ofEpochMilli(timeMs).atZone(nyc)
  private def dayType(z: ZonedDateTime): Int =
    if (z.getDayOfWeek == DayOfWeek.SATURDAY || z.getDayOfWeek == DayOfWeek.SUNDAY) 1 else 0

  def hourOf(timeMs: Long): Int = at(timeMs).getHour
  /** The New York date, as yyyy-MM-dd. */
  def dayOf(timeMs: Long): String = at(timeMs).toLocalDate.toString
  /** 0 on weekdays, 1 on Saturday and Sunday. */
  def dayTypeOf(timeMs: Long): Int = dayType(at(timeMs))

  /** The inputs named by spec.extraNames, in that order. */
  def compute(spec: FeatureSpec, key: String, timeMs: Long, history: History): Array[Double] = {
    val z = at(timeMs)
    val weekend = dayType(z)
    spec.groups.flatMap {
      case "time" =>
        val angle = 2 * math.Pi * (z.getHour * 60 + z.getMinute) / 1440
        if (spec.task == Bikes) Seq(math.sin(angle), math.cos(angle), weekend.toDouble) else Seq(weekend.toDouble)
      case "dow" =>
        (2 to 7).map(d => if (z.getDayOfWeek.getValue == d) 1.0 else 0.0)
      case "history" =>
        val (rate, n) = history.lookup(key, z.getHour, weekend)
        Seq(rate, math.log1p(n))
    }.toArray
  }
}
