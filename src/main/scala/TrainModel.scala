// John Chester | CISC 5950 Big Data Computing | Practical project | 12/5/2026
//
// TrainModel: trains the learned alert model (PLAN.md section 5c) with Spark MLlib, in batch.
//
// Input: the events of StationAlerts replays run with emitFeatures=true, whose "reading"
// events carry each reading's features (Features.scala); one or more replays (days),
// separated by commas. Rows: readings with 1+ bikes, from warmupMin after each replay's
// first snapshot to horizonMin before its last (so every label is known).
//
// Label: 1 if the station has an empty-out within the next horizonMin minutes, counted the
// way EvaluateAlerts counts them: a drop to 0 bikes after the station has had `rearm` bikes
// since its previous empty-out (or since its first reading). A station bouncing 0 -> 1 -> 0
// right after emptying is not a new empty-out, so readings in that bounce are negatives,
// as the scorer would treat an alert there.
//
// Two models, settings fixed in PLAN.md 5c (no tuning here):
//   logistic regression (regParam 0.01, standardized features, 100 iterations)
//   gradient-boosted trees (50 trees of depth 4, step 0.1, subsampling 0.8, seed 42)
// Saved as MLlib models in <model dir>/logistic and <model dir>/gbt; StationAlerts loads one
// with model=<folder> and calls it inside the stateful operator.
//
// Usage:
//   spark-submit --class TrainModel --master local[*] <jar> train <replay dir>[,<replay dir>...] <model dir> \
//       [horizonMin=20] [warmupMin=20] [rearm=4]
//   spark-submit --class TrainModel --master local[*] <jar> auc <replay dir>[,...] <model dir> <results file> \
//       [same options]
// "auc" scores other replays' readings with both saved models and writes the area under the
// precision-recall and ROC curves of the per-reading probabilities, next to two simple
// scores for reference (fewer bikes = riskier). If the replay itself ran a model, it also
// checks that the probabilities the stream computed equal MLlib's batch transform.

import java.io.{File, PrintWriter}
import java.sql.Timestamp

import org.apache.spark.ml.classification.{GBTClassificationModel, GBTClassifier,
  LogisticRegression, LogisticRegressionModel}
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator
import org.apache.spark.ml.functions.{array_to_vector, vector_to_array}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

object TrainModel {
  def main(args: Array[String]): Unit = {
    val usage = "Usage: TrainModel train <replay dir>[,...] <model dir> [key=value ...]\n" +
      "       TrainModel auc <replay dir>[,...] <model dir> <results file> [key=value ...]"
    if (args.length < 3 || !Set("train", "auc").contains(args(0))) { System.err.println(usage); sys.exit(1) }
    val mode = args(0)
    val replays = args(1).split(",").map(_.trim).filter(_.nonEmpty).toSeq
    val modelDir = args(2)
    val nPos = if (mode == "auc") 4 else 3
    if (args.length < nPos) { System.err.println(usage); sys.exit(1) }
    val opts = args.drop(nPos).mkString(" ").replace("=", " ").split("\\s+").filter(_.nonEmpty)
      .grouped(2).collect { case Array(k, v) => k -> v }.toMap
    val known = Set("horizonMin", "warmupMin", "rearm")
    opts.keys.filterNot(known).foreach(k => throw new IllegalArgumentException(s"Unknown parameter: $k"))
    val horizonMin = opts.get("horizonMin").map(_.toDouble).getOrElse(20.0)
    val warmupMin = opts.get("warmupMin").map(_.toDouble).getOrElse(20.0)
    val rearm = opts.get("rearm").map(_.toInt).getOrElse(4)

    val spark = SparkSession.builder()
      .appName("Citi Bike Model Training")
      .config("spark.sql.session.timeZone", "America/New_York")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val data = replays.map(labeled(spark, _, horizonMin, warmupMin, rearm)).reduce(_ unionByName _).cache()
    val n = data.count()
    val pos = data.filter(col("label") === 1.0).count()
    val report = Vector.newBuilder[String]
    replays.foreach { r =>
      val d = data.filter(col("replay") === r)
      report += s"Readings: $r, ${d.agg(min("time"), max("time")).head().mkString(" to ")} (NYC time), " +
        s"${d.count()} rows, ${d.select("empty_outs").head().getLong(0)} empty-outs after the warm-up"
    }
    report += f"Rows: $n, of which $pos (${100.0 * pos / n}%.2f%%) have an empty-out within $horizonMin%.0f minutes"

    if (mode == "train") {
      val lr = new LogisticRegression().setRegParam(0.01).setElasticNetParam(0.0)
        .setStandardization(true).setMaxIter(100).fit(data)
      val gbt = new GBTClassifier().setMaxIter(50).setMaxDepth(4).setStepSize(0.1)
        .setSubsamplingRate(0.8).setSeed(42).fit(data)
      lr.write.overwrite().save(s"$modelDir/logistic")
      gbt.write.overwrite().save(s"$modelDir/gbt")
      report ++= reference(data, "training rows")
      report += aucLine("logistic (training rows)", lr.transform(data))
      report += aucLine("gbt (training rows)", gbt.transform(data))
      report += "Logistic regression coefficients (original feature units; the features are correlated," +
        " so single coefficients are not interpretable):"
      Features.names.zip(lr.coefficients.toArray).foreach { case (f, c) => report += f"  $f%-17s $c%+.5f" }
      report += f"  intercept         ${lr.intercept}%+.5f"
      report += "Gradient-boosted trees, feature importance:"
      Features.names.zip(gbt.featureImportances.toArray).sortBy(-_._2)
        .foreach { case (f, v) => report += f"  $f%-17s $v%.3f" }
      writeLines(s"$modelDir/train-summary.txt", report.result())
    } else {
      report ++= reference(data, "these rows")
      for (name <- Seq("logistic", "gbt")) {
        val model = if (name == "logistic") LogisticRegressionModel.load(s"$modelDir/logistic")
                    else GBTClassificationModel.load(s"$modelDir/gbt")
        report += aucLine(name, model.transform(data))
      }
      // A replay that ran a model wrote the stream's probability in "score": compare with batch
      val streamed = data.filter(col("score") >= 0)
      if (!streamed.isEmpty) {
        val name = Seq("gbt", "logistic").find(m => replays.forall(_.contains(m))).getOrElse("gbt")
        val model = if (name == "logistic") LogisticRegressionModel.load(s"$modelDir/logistic")
                    else GBTClassificationModel.load(s"$modelDir/gbt")
        val diff = model.transform(streamed)
          .select(max(abs(vector_to_array(col("probability"))(1) - col("score")))).head().getDouble(0)
        report += f"Stream vs batch ($name): largest difference in probability $diff%.2e"
      }
      writeLines(args(3), report.result())
    }
    report.result().foreach(println)
    spark.stop()
  }

  /** A replay's readings, each marked with whether it is an empty-out (a drop to 0 bikes
   *  that EvaluateAlerts counts) and the time of the station's next empty-out after it. */
  def marked(spark: SparkSession, outDir: String, rearm: Int): DataFrame = {
    val w = Window.partitionBy("station_id").orderBy("time")
    val upToHere = w.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    val after = w.rowsBetween(1, Window.unboundedFollowing)
    spark.read.parquet(s"$outDir/events").filter(col("kind") === "reading")
      // A drop to 0 starts a segment; segment k runs from the k-th drop up to the next one
      .withColumn("drop", col("bikes") === 0 && coalesce(lag("bikes", 1).over(w), lit(0)) > 0)
      .withColumn("segment", sum(col("drop").cast("int")).over(upToHere))
      // A drop counts as an empty-out if the station had `rearm` bikes since the previous
      // drop (or since its first reading), as in EvaluateAlerts
      .withColumn("seg_max", max("bikes").over(Window.partitionBy("station_id", "segment")))
      .withColumn("prev_seg_max", lag("seg_max", 1).over(w))
      .withColumn("empty_out", col("drop") && col("prev_seg_max") >= rearm)
      .withColumn("next_empty_out", min(when(col("empty_out"), col("time"))).over(after))
  }

  /** Readings with 1+ bikes in a replay's scored period, their features, and the label. */
  def labeled(spark: SparkSession, outDir: String, horizonMin: Double, warmupMin: Double,
      rearm: Int): DataFrame = {
    val m = marked(spark, outDir, rearm).cache()
    val Seq(start, end) = m.agg(min("time"), max("time")).head().toSeq.map(_.asInstanceOf[Timestamp])
    val from = new Timestamp(start.getTime + (warmupMin * 60000).toLong)
    val until = new Timestamp(end.getTime - (horizonMin * 60000).toLong)
    // For checking against EvaluateAlerts' count over the same period (its "empty_outs")
    val empties = m.filter(col("empty_out") && col("time") >= lit(from)).count()
    m.filter(col("bikes") >= 1 && col("time") >= lit(from) && col("time") <= lit(until))
      .withColumn("label", when(col("next_empty_out").isNotNull &&
        unix_timestamp(col("next_empty_out")) - unix_timestamp(col("time")) <= (horizonMin * 60).toLong, 1.0)
        .otherwise(0.0))
      .select(lit(outDir).as("replay"), col("station_id"), col("time"), col("bikes"), col("score"),
        col("label"), array_to_vector(col("features")).as("features"), lit(empties).as("empty_outs"))
  }

  def aucLine(name: String, scored: DataFrame, rawCol: String = "rawPrediction"): String = {
    val ev = new BinaryClassificationEvaluator().setLabelCol("label").setRawPredictionCol(rawCol)
    val pr = ev.setMetricName("areaUnderPR").evaluate(scored)
    val roc = ev.setMetricName("areaUnderROC").evaluate(scored)
    f"$name: area under precision-recall curve $pr%.3f, under ROC curve $roc%.3f"
  }

  /** Simple scores for reference: fewer bikes now, and fewest bikes in 30 minutes. */
  def reference(data: DataFrame, what: String): Seq[String] = {
    val f = vector_to_array(col("features"))
    val d = data.withColumn("neg_bikes", -f(0)).withColumn("neg_min30", -f(14))
    Seq(aucLine(s"reference, fewer bikes ($what)", d, "neg_bikes"),
      aucLine(s"reference, fewest bikes in 30 min ($what)", d, "neg_min30"))
  }

  def writeLines(path: String, lines: Seq[String]): Unit = {
    val f = new File(path)
    f.getParentFile.mkdirs()
    val w = new PrintWriter(f, "UTF-8")
    try lines.foreach(w.println) finally w.close()
  }
}
