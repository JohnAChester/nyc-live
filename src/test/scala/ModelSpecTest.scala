// John Chester | CISC 5950 Big Data Computing | nyc-live | 12/18/2026
// The history table, and a model folder's features.json and history.parquet.
import java.nio.file.{Files, Path}
import java.sql.Timestamp
import java.time.OffsetDateTime

import org.apache.spark.ml.classification.LogisticRegression
import org.apache.spark.ml.linalg.Vectors
import org.apache.spark.sql.{DataFrame, SparkSession}

class ModelSpecTest extends munit.FunSuite {
  override val munitTimeout = scala.concurrent.duration.Duration(120, "s")
  lazy val spark: SparkSession = SparkSession.builder().master("local[1]").appName("ModelSpecTest")
    .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
    .config("spark.sql.session.timeZone", "UTC") // the table must use New York hours anyway
    .getOrCreate()
  // Not stopped here: the suites share one session, and their JVM ends after them

  def tmp(): String = Files.createTempDirectory("modelspec").toString
  def ts(s: String): Timestamp = Timestamp.from(OffsetDateTime.parse(s).toInstant)

  /** n readings of a station in one hour of Monday 12/14, the first `pos` of them positive. */
  def cell(key: String, hour: Int, n: Int, pos: Int): Seq[(String, Timestamp, Double)] =
    (0 until n).map(i => (key, ts(f"2026-12-14T$hour%02d:${i % 60}%02d:00-05:00"), if (i < pos) 1.0 else 0.0))

  def rows: DataFrame = {
    val s = spark; import s.implicits._
    (cell("A", 8, 60, 30) ++ cell("A", 23, 60, 0) ++ cell("B", 8, 120, 6) ++ cell("B", 23, 60, 0))
      .toDF("key", "time", "label")
  }

  test("a cell's rate is smoothed toward the key's rate times the hour's pattern") {
    val h = HistoryTable.build(rows, 60.0)
    val g = 36.0 / 300
    val gHour = 36.0 / 180
    val rA = (30 + 60 * g) / (120 + 60)
    val prior = rA * gHour / g
    val (rate, n) = h.lookup("A", 8, 0)
    assertEqualsDouble(rate, (30 + 60 * prior) / (60 + 60), 1e-12)
    assertEquals(n, 60.0)
    assertEquals(h.lookup("new", 8, 0), (gHour, 0.0))
    assertEquals(h.lookup("A", 23, 0), (0.0, 60.0)) // hour 23 in New York, 04 in UTC
  }

  test("rates stay between 0 and 1") {
    val s = spark; import s.implicits._
    val r = (cell("A", 8, 60, 60) ++ cell("B", 9, 600, 0)).toDF("key", "time", "label")
    val h = HistoryTable.build(r, 60.0)
    assert(h.cells.values.forall { case (x, _) => x >= 0 && x <= 1 }, h.cells.toString)
  }

  test("no positive rows: every rate is 0, not NaN") {
    val s = spark; import s.implicits._
    val h = HistoryTable.build(cell("A", 8, 10, 0).toDF("key", "time", "label"), 60.0)
    assertEquals(h.lookup("A", 8, 0), (0.0, 10.0))
  }

  test("a training row's history leaves out its own day") {
    val s = spark; import s.implicits._
    val mon = cell("A", 8, 60, 30)
    val tue = cell("A", 8, 60, 0).map { case (k, t, y) => (k, new Timestamp(t.getTime + 86400000L), y) }
    val counts = HistoryTable.counts((mon ++ tue).toDF("key", "time", "label"))
    val by = HistoryTable.leaveDayOut(counts, 60.0)
    assertEquals(by.keySet, Set("2026-12-14", "2026-12-15"))
    assertEquals(by("2026-12-14"), HistoryTable.build(tue.toDF("key", "time", "label"), 60.0))
    assertEquals(by("2026-12-15"), HistoryTable.build(mon.toDF("key", "time", "label"), 60.0))
  }

  test("the readings behind a rate are per day, so more training days don't shift the input") {
    val s = spark; import s.implicits._
    val week = (0 until 4).flatMap(d => cell("A", 8, 45, 5).map { case (k, t, y) =>
      (k, new Timestamp(t.getTime + d * 86400000L), y) })
    val counts = HistoryTable.counts(week.toDF("key", "time", "label"))
    assertEquals(HistoryTable.smooth(counts, 60.0).lookup("A", 8, 0)._2, 45.0)
    HistoryTable.leaveDayOut(counts, 60.0).values.foreach(h => assertEquals(h.lookup("A", 8, 0)._2, 45.0))
  }

  test("a known key without rows in an hour gets its own rate times the hour's pattern, not the average") {
    val s = spark; import s.implicits._
    val r = (cell("A", 8, 60, 30) ++ cell("B", 8, 60, 0) ++ cell("B", 9, 60, 6)).toDF("key", "time", "label")
    val g = 36.0 / 180
    val rA = (30 + 60 * g) / 120
    val (rate, n) = HistoryTable.build(r, 60.0).lookup("A", 9, 0)
    assertEqualsDouble(rate, rA * (6.0 / 60) / g, 1e-12)
    assertEquals(n, 0.0)
  }

  test("a model folder gives back its inputs and history") {
    val dir = tmp()
    val spec = FeatureSpec(Bikes, Seq("time", "history"), 30.0)
    val table = HistoryTable.build(rows, 30.0)
    ModelSpec.write(spark, dir, spec, Some(table), Seq("2026-12-14"))
    val (spec2, h2) = ModelSpec.read(spark, dir, Bikes)
    assertEquals(spec2, spec)
    assertEquals(h2, table)
  }

  test("a folder without features.json is a base model") {
    assertEquals(ModelSpec.read(spark, tmp(), Subway), (FeatureSpec(Subway, Nil), History.empty))
  }

  test("a folder whose history table is missing is refused") {
    val dir = tmp()
    ModelSpec.write(spark, dir, FeatureSpec(Bikes, Seq("history")), Some(HistoryTable.build(rows, 60.0)), Nil)
    def delete(p: Path): Unit = {
      if (Files.isDirectory(p)) { val s = Files.list(p); try s.forEach(delete(_)) finally s.close() }
      Files.delete(p)
    }
    delete(Path.of(dir, "history.parquet"))
    val e = intercept[IllegalArgumentException](ModelSpec.read(spark, dir, Bikes))
    assert(e.getMessage.contains("history.parquet"), e.getMessage)
  }

  test("a folder made for the other task is refused") {
    val dir = tmp()
    ModelSpec.write(spark, dir, FeatureSpec(Subway, Seq("time")), None, Nil)
    intercept[IllegalArgumentException](ModelSpec.read(spark, dir, Bikes))
  }

  test("the scorer adds the extra inputs itself, and checks their number") {
    val s = spark; import s.implicits._
    val dir = tmp()
    val spec = FeatureSpec(Bikes, Seq("time"))
    val t = ts("2026-12-12T10:00:00-05:00").getTime
    val base = Array.fill(15)(1.0)
    val x = Vectors.dense(base ++ ExtraFeatures.compute(spec, "A", t, History.empty))
    val lr = new LogisticRegression().fit(
      Seq((1.0, x), (0.0, Vectors.zeros(18)), (0.0, Vectors.dense(Array.fill(18)(0.1)))).toDF("label", "features"))
    lr.write.overwrite().save(s"$dir/logistic")
    ModelSpec.write(spark, dir, spec, None, Nil)
    val sc = Scorer.load(spark, s"$dir/logistic", Bikes)
    assertEqualsDouble(sc.probability(base, "A", t), lr.predictProbability(x)(1), 1e-12)
    Files.delete(Path.of(dir, "features.json")) // now read as base: 15 inputs, but the model has 18
    intercept[IllegalArgumentException](Scorer.load(spark, s"$dir/logistic", Bikes))
  }
}
