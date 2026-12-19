// John Chester | CISC 5950 Big Data Computing | nyc-live | 12/18/2026
//
// Shared by TrainModel (bikes) and SubwayRouteModel: the extra inputs (ExtraFeatures) added
// to recorded rows, the lasso report, and scores pooled over several days.
//
// PoolScores reads the rows that "auc" and "evaluate" write with scored=<folder>, and writes
// the area under the precision-recall and ROC curves per folder and over all of a variant's:
//   spark-submit --class PoolScores --master local[*] <jar> <results csv> <variant>:<scored dir>[+<scored dir>...] ...

import java.sql.Timestamp

import org.apache.spark.ml.classification.LogisticRegression
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.ml.linalg.{Vector => MLVector, Vectors}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

/** One logistic regression with an L1 penalty: the inputs it kept, and its score on other days. */
case class LassoFit(regParam: Double, prAuc: Double, kept: Seq[(String, Double)])

object ModelInputs {
  val lassoPenalties: Seq[Double] = Seq(1e-4, 3e-4, 1e-3, 3e-3, 1e-2)

  /** "time+history" (or with commas; spark-submit.cmd can split those). "base" or "" is no extra group. */
  def parseGroups(s: String): Seq[String] = s.split("[+,]").map(_.trim).filter(g => g.nonEmpty && g != "base").toSeq

  // rows: key, time, label and the base inputs as the vector "features", among other columns
  private def withExtras(rows: DataFrame, spec: FeatureSpec, historyFor: Long => History): DataFrame = {
    val extend = udf((key: String, t: Timestamp, base: MLVector) =>
      Vectors.dense(base.toArray ++ ExtraFeatures.compute(spec, key, t.getTime, historyFor(t.getTime))))
    if (spec.groups.isEmpty) rows
    else rows.withColumn("features", extend(col("key"), col("time"), col("features")))
  }

  /** For fitting: each row's history is learned from the other days only, so its own label is
   *  not among its inputs. Also returns the table over all days, for scoring later days. */
  def forTraining(rows: DataFrame, spec: FeatureSpec): (DataFrame, Option[History]) =
    if (!spec.usesHistory) (withExtras(rows, spec, _ => History.empty), None)
    else {
      val counts = HistoryTable.counts(rows)
      val byDay = rows.sparkSession.sparkContext.broadcast(HistoryTable.leaveDayOut(counts, spec.historyK))
      (withExtras(rows, spec, t => byDay.value(ExtraFeatures.dayOf(t))), Some(HistoryTable.smooth(counts, spec.historyK)))
    }

  def forScoring(rows: DataFrame, spec: FeatureSpec, history: History): DataFrame = {
    val h = rows.sparkSession.sparkContext.broadcast(history)
    withExtras(rows, spec, _ => h.value)
  }

  def days(rows: DataFrame): Seq[String] = {
    val day = udf((t: Timestamp) => ExtraFeatures.dayOf(t.getTime))
    rows.select(day(col("time"))).distinct().collect().map(_.getString(0)).sorted.toSeq
  }

  /** Areas under the precision-recall and ROC curves; NaN when there are no positive rows.
   *  `bins`: points on the curve (1000 is Spark's default, 0 is every distinct score). */
  def areas(scored: DataFrame, rawCol: String, bins: Int = 1000): (Double, Double) =
    if (scored.filter(col("label") === 1.0).isEmpty) (Double.NaN, Double.NaN)
    else {
      val ev = new BinaryClassificationEvaluator().setNumBins(bins).setLabelCol("label").setRawPredictionCol(rawCol)
      (ev.setMetricName("areaUnderPR").evaluate(scored), ev.setMetricName("areaUnderROC").evaluate(scored))
    }

  /** Logistic regression with an L1 penalty at each strength, scored on `valid`. */
  def lassoPath(train: DataFrame, valid: DataFrame, spec: FeatureSpec): Seq[LassoFit] = {
    val (fitRows, history) = forTraining(train, spec)
    val tr = fitRows.select("label", "features").cache()
    val va = forScoring(valid, spec, history.getOrElse(History.empty)).select("label", "features").cache()
    val fits = lassoPenalties.map { reg =>
      val m = new LogisticRegression().setRegParam(reg).setElasticNetParam(1.0)
        .setStandardization(true).setMaxIter(100).fit(tr)
      LassoFit(reg, areas(m.transform(va), "rawPrediction")._1,
        spec.allNames.zip(m.coefficients.toArray).filter(_._2 != 0.0))
    }
    tr.unpersist(); va.unpersist()
    fits
  }

  def lassoReport(train: DataFrame, valid: DataFrame, spec: FeatureSpec): Seq[String] = {
    val groupNames = ("base" -> spec.task.baseNames) +:
      spec.groups.map(g => g -> FeatureSpec(spec.task, Seq(g)).extraNames)
    s"Trained on ${days(train).mkString(", ")}; scored on ${days(valid).mkString(", ")}" +:
      lassoPath(train, valid, spec).flatMap { f =>
        f"penalty ${f.regParam}%.4f: area under precision-recall curve ${f.prAuc}%.4f, ${f.kept.size} of ${spec.allNames.size} inputs kept" +:
          groupNames.map { case (g, names) =>
            val kept = f.kept.filter { case (n, _) => names.contains(n) }
            s"  $g (${kept.size} of ${names.size}): " + kept.map { case (n, c) => f"$n $c%+.4f" }.mkString(", ")
          }
      }
  }

  /** label and each model's probability, for PoolScores. `models`: column name -> transformed rows. */
  def writeScored(data: DataFrame, models: Seq[(String, DataFrame => DataFrame)], path: String): Unit =
    models.foldLeft(data) { case (df, (name, transform)) =>
      transform(df).withColumn(name, vector_to_array(col("probability"))(1))
        .drop("probability", "rawPrediction", "prediction")
    }.select(col("label") +: models.map(m => col(m._1)): _*).write.mode("overwrite").parquet(path)
}

object PoolScores {
  // 0 = exact. Millions of rows, and the alerts come from the first few thousand: Spark's 1000
  // points blur just that part, by more than the 0.005 that decides between two variants
  val bins = 0

  def main(args: Array[String]): Unit = {
    if (args.length < 2 || args.tail.exists(!_.contains(":"))) {
      System.err.println("Usage: PoolScores <results csv> <variant>:<scored dir>[+<scored dir>...] ...")
      sys.exit(1)
    }
    val spark = SparkSession.builder().appName("Pooled scores")
      .config("spark.sql.shuffle.partitions", "8").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    val variants = args.tail.toSeq.map { a => val Array(v, dirs) = a.split(":", 2); v -> dirs.split("\\+").toSeq }
    val lines = pool(spark, variants)
    TrainModel.writeLines(args(0), lines)
    lines.foreach(println)
    spark.stop()
  }

  def pool(spark: SparkSession, variants: Seq[(String, Seq[String])]): Seq[String] =
    "variant,scored,model,rows,positives,pr_auc,roc_auc" +: variants.flatMap { case (v, dirs) =>
      val sets = dirs.map(d => d -> spark.read.parquet(d)) :+ ("pooled" -> spark.read.parquet(dirs: _*))
      sets.flatMap { case (name, df) =>
        val c = df.cache()
        val (n, pos) = (c.count(), c.filter(col("label") === 1.0).count())
        val out = df.columns.filter(_ != "label").toSeq.map { m =>
          val (pr, roc) = ModelInputs.areas(c, m, bins)
          s"$v,$name,$m,$n,$pos,$pr,$roc"
        }
        c.unpersist()
        out
      }
    }
}
