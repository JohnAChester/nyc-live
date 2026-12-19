// John Chester | CISC 5950 Big Data Computing | Practical project | 12/5/2026
//
// Features for the learned model, and the model itself as the
// streaming job evaluates it.
//
// Features.compute runs inside StationTracker at every reading, on the station's last
// 30 minutes of readings, so training (TrainModel, from a replay with emitFeatures=true)
// and scoring (StationTracker with model=<MLlib model folder>) use exactly the same numbers.
//
// Scorer: the model trained with Spark MLlib, called inside the stateful operator next to
// the two rules.

import org.apache.spark.ml.classification.{GBTClassificationModel, LogisticRegressionModel,
  ProbabilisticClassificationModel}
import org.apache.spark.ml.linalg.{Vectors, Vector => MLVector}
import org.apache.spark.sql.SparkSession

object Features {
  val names: Seq[String] = Seq(
    "bikes", "ebikes", "docks", "disabled", "fill",
    "drain_5", "drain_15", "drain_30",
    "delta_5", "delta_15", "delta_30",
    "to_empty_15", "changes_15", "min_since_change", "min_bikes_30")

  val historyMin = 30

  /** `h`: the station's readings in time order, the newest last, covering at least the
   *  last `historyMin` minutes (older ones are ignored). */
  def compute(h: Vector[Reading]): Array[Double] = {
    val r = h.last
    val t = r.time.getTime
    def since(m: Int) = h.filter(_.time.getTime >= t - m * 60000L)
    val h30 = since(historyMin)

    def slope(m: Int): Double = {
      val w = since(m)
      if (w.size < 3) return 0.0
      val t0 = w.head.time.getTime
      val xs = w.map(x => (x.time.getTime - t0) / 60000.0)
      if (xs.last - xs.head < m / 2.0) return 0.0
      val ys = w.map(_.bikes.toDouble)
      val mx = xs.sum / xs.size
      val my = ys.sum / ys.size
      val sxx = xs.map(x => (x - mx) * (x - mx)).sum
      if (sxx == 0) 0.0 else -xs.zip(ys).map { case (x, y) => (x - mx) * (y - my) }.sum / sxx
    }
    def delta(m: Int): Double = (r.bikes - since(m).head.bikes).toDouble

    val spaces = r.bikes + r.docks + r.disabled
    val fill = if (spaces > 0) r.bikes.toDouble / spaces else 0.0
    val d15 = slope(15)
    val toEmpty = if (d15 > 0) math.min(r.bikes / d15, 120.0) else 120.0
    val pairs15 = since(15).sliding(2).filter(_.size == 2).toVector
    val changes15 = pairs15.count(p => p(0).bikes != p(1).bikes).toDouble
    val lastChange = h30.sliding(2).filter(p => p.size == 2 && p(0).bikes != p(1).bikes)
      .map(_(1).time.getTime).toVector.lastOption
    // No change within the history: the history's length (30), so the feature has no jump
    val minSinceChange = lastChange.map(c => (t - c) / 60000.0).getOrElse(historyMin.toDouble)

    Array(
      r.bikes, r.ebikes, r.docks, r.disabled, fill,
      slope(5), d15, slope(30),
      delta(5), delta(15), delta(30),
      toEmpty, changes15, minSinceChange, h30.map(_.bikes).min.toDouble)
  }
}

/** A trained MLlib model (logistic regression or gradient-boosted trees), loaded on the
 *  driver and shipped with the stateful processor, which calls it once per reading (bikes)
 *  or tick (subway). It adds the model's extra inputs (ExtraFeatures) to the base ones.
 *  `predictProbability` is MLlib's own scoring of a single feature vector, the same code
 *  `transform` runs on a DataFrame. */
class Scorer(val model: ProbabilisticClassificationModel[MLVector, _], val spec: FeatureSpec,
    val history: History) extends Serializable {
  /** `base`: the task's base inputs; `key`: station_id, or "route_id|direction". */
  def probability(base: Array[Double], key: String, timeMs: Long): Double =
    model.predictProbability(Vectors.dense(base ++ ExtraFeatures.compute(spec, key, timeMs, history)))(1)
  override def toString: String =
    model.getClass.getSimpleName + (if (spec.groups.isEmpty) "" else spec.groups.mkString(" + ", " + ", ""))
}

object Scorer {
  /** Loads <model folder>/gbt or /logistic as saved by TrainModel or SubwayRouteModel; its
   *  metadata says which kind it is, and the folder's features.json which inputs it needs. */
  def load(spark: SparkSession, path: String, task: Task): Scorer = {
    val meta = spark.read.text(s"$path/metadata").head().getString(0)
    val m: ProbabilisticClassificationModel[MLVector, _] =
      if (meta.contains("GBTClassificationModel")) GBTClassificationModel.load(path)
      else if (meta.contains("LogisticRegressionModel")) LogisticRegressionModel.load(path)
      else throw new IllegalArgumentException(s"Not a model TrainModel writes: $path")
    val (spec, history) = ModelSpec.read(spark, new java.io.File(path).getAbsoluteFile.getParent, task)
    ModelSpec.check(m.numFeatures, spec, path)
    new Scorer(m, spec, history)
  }
}
