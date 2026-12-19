// John Chester | CISC 5950 Big Data Computing | nyc-live | 12/19/2026
//
// When a rule's condition ("2 bikes or fewer", "probability 0.3 or more") becomes an alert.
// The live jobs alert once and stay silent until the condition has stopped. BikePolicies
// compares that with repeating, and with letting the model filter the count rule, on
// recorded readings (subway: SubwayRouteModel evaluate policies=<csv>).
//
// Usage:
//   spark-submit --class BikePolicies --master local[*] <jar> <features replay> <model folder>/gbt|logistic <results csv>

import java.sql.Timestamp

import org.apache.spark.ml.functions.{array_to_vector, vector_to_array}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object AlertPolicy {
  /** `canRearm`: after a step like this where the condition doesn't hold, it may alert anew. */
  case class Step(time: Long, holds: Boolean, canRearm: Boolean = true, canFire: Boolean = true)

  /** Indexes of the steps that alert. `repeatMs`: alert again this long after the last alert
   *  while the condition holds (None: once). */
  def fires(steps: Vector[Step], repeatMs: Option[Long], armedAtStart: Boolean): Vector[Int] = {
    var armed = armedAtStart
    var last: Option[Long] = None
    val out = Vector.newBuilder[Int]
    for ((s, i) <- steps.zipWithIndex) {
      if (!s.holds) { if (s.canRearm) armed = true }
      else if (s.canFire && (armed || repeatMs.exists(ms => last.exists(s.time - _ >= ms)))) {
        out += i
        armed = false
        last = Some(s.time)
      }
    }
    out.result()
  }

  val thresholds: Seq[Double] = Seq(0.05, 0.1, 0.15, 0.2, 0.3, 0.4, 0.5)
}

object BikePolicies {
  /** Counted as in EvaluateAlerts. `events`: empty-outs; `early`: caught 10+ minutes ahead. */
  case class Counts(alerts: Int, hits: Int, events: Int, caught: Int, early: Int) {
    def +(o: Counts): Counts =
      Counts(alerts + o.alerts, hits + o.hits, events + o.events, caught + o.caught, early + o.early)
  }

  /** Times of the drops to 0 that count: the station had `rearm` bikes since the last one. */
  def emptyOuts(bikes: Vector[(Long, Int)], rearm: Int): Vector[Long] = {
    var armed = false
    var prev = 0
    bikes.flatMap { case (t, b) =>
      if (b >= rearm) armed = true
      val counts = b == 0 && prev > 0 && armed
      if (counts) armed = false
      prev = b
      if (counts) Some(t) else None
    }
  }

  /** Alerts too close to the end to check don't count for precision, but can catch an empty-out. */
  def count(alerts: Vector[Long], empties: Vector[Long], from: Long, until: Long, horizonMs: Long): Counts = {
    val scored = alerts.filter(a => a >= from && a <= until - horizonMs)
    val events = empties.filter(e => e >= from && e <= until)
    def warned(e: Long, atLeast: Long) = alerts.exists(a => a < e && a >= e - horizonMs && a <= e - atLeast)
    Counts(scored.size, scored.count(a => empties.exists(e => e > a && e <= a + horizonMs)),
      events.size, events.count(warned(_, 0)), events.count(warned(_, 10 * 60000L)))
  }

  def main(args: Array[String]): Unit = {
    if (args.length != 3) {
      System.err.println("Usage: BikePolicies <features replay> <model folder>/gbt|logistic <results csv>")
      sys.exit(1)
    }
    val rearm = 4
    val minute = 60000L
    val horizonMs = 20 * minute
    val spark = SparkSession.builder().appName("Bike alert policies")
      .config("spark.sql.session.timeZone", "America/New_York").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    val events = spark.read.parquet(s"${args(0)}/events")
    // EvaluateAlerts' period: the first to the last change, less 20 minutes of warm-up
    val Seq(start, end) = events.filter(col("kind") === "change").agg(min("time"), max("time")).head().toSeq
      .map(_.asInstanceOf[Timestamp].getTime)
    val scorer = Scorer.load(spark, args(1), Bikes)
    val rows = events.filter(col("kind") === "reading")
      .select(col("station_id").as("key"), col("time"), col("bikes"), array_to_vector(col("features")).as("features"))
    val scored = scorer.model.transform(ModelInputs.forScoring(rows, scorer.spec, scorer.history))
      .select(col("key"), col("time"), col("bikes"), vector_to_array(col("probability"))(1).as("p"))
      .as[(String, Timestamp, Int, Double)]

    // name, threshold, "holds" for (bikes, probability)
    type Holds = (Int, Double) => Boolean
    val rules: Seq[(String, Double, Holds)] =
      (1 to 3).map(k => (s"bikes<=$k", 0.0, ((b, _) => b <= k): Holds)) ++
        AlertPolicy.thresholds.flatMap { t =>
          ("model", t, ((_, p) => p >= t): Holds) +:
            (1 to 3).map(k => (s"model&bikes<=$k", t, ((b, p) => b <= k && p >= t): Holds))
        }
    val results = scored.groupByKey(_._1).flatMapGroups { (_, it) =>
      val rs = it.map { case (_, t, b, p) => (t.getTime, b, p) }.toVector.sortBy(_._1)
      val empties = emptyOuts(rs.map(r => (r._1, r._2)), rearm)
      for ((name, t, holds) <- rules.iterator; repeat <- Iterator(false, true)) yield {
        val steps = rs.map { case (time, b, p) => AlertPolicy.Step(time, b >= 1 && holds(b, p), b >= rearm) }
        val at = AlertPolicy.fires(steps, if (repeat) Some(horizonMs) else None, armedAtStart = false).map(steps(_).time)
        val c = count(at, empties, start + 20 * minute, end, horizonMs)
        (name, t, repeat, c.alerts, c.hits, c.events, c.caught, c.early)
      }
    }.toDF("rule", "threshold", "repeat", "alerts", "hits", "events", "caught", "early")
      .groupBy("rule", "threshold", "repeat")
      .agg(sum("alerts"), sum("hits"), sum("events"), sum("caught"), sum("early"))
      .orderBy("rule", "threshold", "repeat").collect()
    TrainModel.writeLines(args(2), "rule,threshold,repeat,alerts,hits,events,caught,early" +:
      results.map(_.toSeq.mkString(",")).toSeq)
    spark.stop()
  }
}
