// John Chester | CISC 5950 Big Data Computing | nyc-live | 12/18/2026
// ModelInputs: the extra inputs added to recorded rows, the lasso report, and pooled scores.
import java.nio.file.Files
import java.sql.Timestamp
import java.time.OffsetDateTime

import org.apache.spark.ml.linalg.{Vector => MLVector, Vectors}
import org.apache.spark.sql.{DataFrame, SparkSession}

class ModelInputsTest extends munit.FunSuite {
  override val munitTimeout = scala.concurrent.duration.Duration(180, "s")
  lazy val spark: SparkSession = SparkSession.builder().master("local[2]").appName("ModelInputsTest")
    .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").getOrCreate()
  // Not stopped here: the suites share one session, and their JVM ends after them

  val base: MLVector = Vectors.dense(Array.tabulate(15)(_.toDouble))
  def ts(s: String): Timestamp = Timestamp.from(OffsetDateTime.parse(s).toInstant)
  /** Station A at 8 am: half its rows positive on Monday, none on Tuesday. */
  def rows: DataFrame = {
    val s = spark; import s.implicits._
    (for (d <- Seq(14, 15); i <- 0 until 60) yield
      ("A", ts(f"2026-12-$d%dT08:$i%02d:00-05:00"), if (d == 14 && i < 30) 1.0 else 0.0, base))
      .toDF("key", "time", "label", "features")
  }
  def inputs(df: DataFrame, day: Int): Set[Seq[Double]] =
    df.select("time", "features").collect().filter(_.getTimestamp(0).toInstant.toString.startsWith(s"2026-12-$day"))
      .map(_.getAs[MLVector](1).toArray.toSeq).toSet

  test("training rows get the history of the other days; the model keeps the full table") {
    val spec = FeatureSpec(Bikes, Seq("history"))
    val (df, history) = ModelInputs.forTraining(rows, spec)
    val full = HistoryTable.build(rows, 60.0)
    val others = HistoryTable.leaveDayOut(HistoryTable.counts(rows), 60.0)
    assertEquals(history, Some(full))
    val mon = inputs(df, 14)
    assertEquals(mon, Set(base.toArray.toSeq ++ Seq(others("2026-12-14").lookup("A", 8, 0)._1, math.log1p(60))))
    assertEquals(mon.head(15), 0.0) // Tuesday had no positives: Monday's own are not visible
    assertEquals(inputs(ModelInputs.forScoring(rows, spec, full), 14).head(15), full.lookup("A", 8, 0)._1)
  }

  test("a base model's rows are unchanged") {
    val (df, history) = ModelInputs.forTraining(rows, FeatureSpec(Bikes, Nil))
    assertEquals(history, None)
    assertEquals(inputs(df, 14), Set(base.toArray.toSeq))
  }

  test("groups parse from the command line, with + or commas") {
    assertEquals(ModelInputs.parseGroups("time+history"), Seq("time", "history"))
    assertEquals(ModelInputs.parseGroups("time,dow"), Seq("time", "dow"))
    assertEquals(ModelInputs.parseGroups("base"), Nil)
  }

  test("no positive rows: the area is NaN, not a number that looks like a score") {
    val s = spark; import s.implicits._
    val df = Seq((0.0, 0.1), (0.0, 0.7)).toDF("label", "p")
    assert(ModelInputs.areas(df, "p")._1.isNaN)
  }

  test("pooled scores are computed over all rows, also when one day has no positives") {
    val s = spark; import s.implicits._
    val dir = Files.createTempDirectory("pool").toString
    Seq((1.0, 0.9, 0.2), (0.0, 0.1, 0.3)).toDF("label", "gbt", "logistic").write.parquet(s"$dir/a")
    Seq((0.0, 0.95, 0.1)).toDF("label", "gbt", "logistic").write.parquet(s"$dir/b")
    val lines = PoolScores.pool(spark, Seq("v" -> Seq(s"$dir/a", s"$dir/b")))
    assertEquals(lines.head, "variant,scored,model,rows,positives,pr_auc,roc_auc")
    def pr(scored: String, model: String) = lines.map(_.split(",")).find(f => f(1) == scored && f(2) == model).get(5).toDouble
    assertEqualsDouble(pr(s"$dir/a", "gbt"), 1.0, 1e-6)
    assert(pr(s"$dir/b", "gbt").isNaN)
    val pooled = pr("pooled", "gbt") // the positive ranks second of three
    assert(pooled > 0 && pooled < 1, pooled.toString)
  }

  test("pooled areas resolve the top of the ranking, where the alerts come from") {
    val s = spark; import s.implicits._
    // 100 positives among the top 200 of 200,000 rows
    val dir = Files.createTempDirectory("bins").toString
    val df = (0 until 200000).map(i => (if (i < 200 && i % 2 == 0) 1.0 else 0.0, 1.0 - i / 200000.0)).toDF("label", "gbt")
    df.write.parquet(s"$dir/a")
    val exact = new org.apache.spark.ml.evaluation.BinaryClassificationEvaluator().setNumBins(0)
      .setRawPredictionCol("gbt").setMetricName("areaUnderPR").evaluate(df)
    val pooled = PoolScores.pool(spark, Seq("v" -> Seq(s"$dir/a"))).last.split(",")(5).toDouble
    assertEqualsDouble(pooled, exact, 1e-3)
  }

  test("subway rows whose label would look past the period's end are left out") {
    val s = spark; import s.implicits._
    val until = ts("2026-12-12T00:00:00-05:00")
    val ticks = Seq("2026-12-11T23:25:00-05:00", "2026-12-11T23:30:00-05:00", "2026-12-11T23:35:00-05:00")
      .map(t => (ts(t), false)).toDF("time", "left_out")
    assertEquals(SubwayRouteModel.usable(ticks, until, 30 * 60000L).count(), 2L)
  }

  test("lasso: a stronger penalty keeps fewer inputs, and the useful one survives") {
    val s = spark; import s.implicits._
    val rnd = new scala.util.Random(1)
    val data = Seq.fill(3000) {
      val x = Array.fill(15)(rnd.nextGaussian())
      val y = if (x(3) + 0.5 * rnd.nextGaussian() > 1) 1.0 else 0.0
      ("A", new Timestamp(ts("2026-12-07T00:00:00-05:00").getTime + rnd.nextInt(5 * 86400) * 1000L), y, Vectors.dense(x))
    }.toDF("key", "time", "label", "features")
    val fits = ModelInputs.lassoPath(data, data, FeatureSpec(Bikes, Seq("time", "dow")))
    assertEquals(fits.map(_.regParam), Seq(1e-4, 3e-4, 1e-3, 3e-3, 1e-2))
    assert(fits.last.kept.size < fits.head.kept.size, fits.map(_.kept.size).toString)
    assert(fits.forall(_.kept.exists(_._1 == Features.names(3))))
    assert(fits.forall(f => f.prAuc > 0.5 && f.prAuc <= 1))
  }
}
