// John Chester | CISC 5950 Big Data Computing | nyc-live | 12/18/2026
//
// What a model folder holds besides gbt/ and logistic/:
//   features.json    the input groups and the full list of input names, in order
//   history.parquet  the history table, when the model uses one
// A folder without features.json is a model on the base inputs only.

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

/** Rows and positive rows of one key in one New York hour of one day. */
case class HistoryCount(key: String, day: String, hour: Int, dayType: Int, n: Long, pos: Double)
case class HistoryRow(key: String, hour: Int, day_type: Int, rate: Double, n: Double)

/** How often a key's rows are positive, by hour and weekday/weekend. */
object HistoryTable {
  private val anyKey = "*" // the rows with the rate over all keys

  /** `rows`: key, time, label (0 or 1). */
  def counts(rows: DataFrame): Seq[HistoryCount] = {
    val spark = rows.sparkSession
    import spark.implicits._
    val hour = udf((t: java.sql.Timestamp) => ExtraFeatures.hourOf(t.getTime))
    val dayType = udf((t: java.sql.Timestamp) => ExtraFeatures.dayTypeOf(t.getTime))
    val day = udf((t: java.sql.Timestamp) => ExtraFeatures.dayOf(t.getTime))
    rows.groupBy(col("key"), day(col("time")).as("day"), hour(col("time")).as("hour"), dayType(col("time")).as("dayType"))
      .agg(count(lit(1)).as("n"), sum("label").as("pos"))
      .as[HistoryCount].collect().toSeq
  }

  /** A cell's n is its rows per training day (of that day type), so that it means the same in a
   *  table over more days, or with one left out. Each cell's rate, pulled toward its key's overall rate times the hour's pattern over all
   *  keys, as if `k` more rows had that rate. Few rows: mostly the pull; many: mostly its own. */
  def smooth(counts: Seq[HistoryCount], k: Double): History = {
    def total(cs: Iterable[HistoryCount]): (Double, Long) = (cs.iterator.map(_.pos).sum, cs.iterator.map(_.n).sum)
    val (allPos, allN) = total(counts)
    val g = if (allN > 0) allPos / allN else 0.0
    val byHour = counts.groupBy(c => (c.hour, c.dayType)).map { case (h, cs) => val (p, n) = total(cs); h -> p / n }
    val byKey = counts.groupBy(_.key).map { case (key, cs) => val (p, n) = total(cs); key -> (p + k * g) / (n + k) }
    val own = counts.groupBy(c => (c.key, c.hour, c.dayType))
    val days = counts.groupBy(_.dayType).map { case (dt, cs) => dt -> cs.iterator.map(_.day).toSet.size }
    // Every known key in every hour seen: without rows of its own there, just the pull
    val cells = (for ((key, r) <- byKey.iterator; ((hour, dt), h) <- byHour.iterator) yield {
      val (p, n) = total(own.getOrElse((key, hour, dt), Nil))
      val prior = if (g > 0) math.min(r * h / g, 1.0) else 0.0
      (key, hour, dt) -> (((p + k * prior) / (n + k), n.toDouble / days(dt)))
    }).toMap
    History(cells, byHour)
  }

  def build(rows: DataFrame, k: Double): History = smooth(counts(rows), k)

  /** For training: day -> the table from every other day, so that no training row sees its
   *  own day's labels in its inputs. */
  def leaveDayOut(counts: Seq[HistoryCount], k: Double): Map[String, History] =
    counts.map(_.day).distinct.map(d => d -> smooth(counts.filter(_.day != d), k)).toMap

  def save(spark: SparkSession, h: History, path: String): Unit = {
    import spark.implicits._
    val rows = h.cells.iterator.map { case ((key, hour, dt), (rate, n)) => HistoryRow(key, hour, dt, rate, n) } ++
      h.fallback.iterator.map { case ((hour, dt), rate) => HistoryRow(anyKey, hour, dt, rate, 0.0) }
    rows.toSeq.toDS().coalesce(1).write.mode("overwrite").parquet(path)
  }

  def load(spark: SparkSession, path: String): History = {
    import spark.implicits._
    val (all, cells) = spark.read.parquet(path).as[HistoryRow].collect().partition(_.key == anyKey)
    History(cells.map(r => (r.key, r.hour, r.day_type) -> (r.rate, r.n)).toMap,
      all.map(r => (r.hour, r.day_type) -> r.rate).toMap)
  }
}

object ModelSpec {
  def check(nFeatures: Int, spec: FeatureSpec, path: String): Unit =
    require(nFeatures == spec.allNames.size,
      s"model $path has $nFeatures inputs, expected ${spec.allNames.size} (${spec.allNames.mkString(", ")})")

  def write(spark: SparkSession, dir: String, spec: FeatureSpec, history: Option[History],
      trainingDays: Seq[String]): Unit = {
    require(spec.usesHistory == history.isDefined, "a history table is needed exactly when the inputs use one")
    history.foreach(HistoryTable.save(spark, _, s"$dir/history.parquet"))
    val om = new ObjectMapper()
    val o = om.createObjectNode()
    o.put("task", spec.task.name)
    def strings(field: String, xs: Seq[String]): Unit = { val a = o.putArray(field); xs.foreach(x => a.add(x)) }
    strings("groups", spec.groups)
    strings("names", spec.allNames)
    o.put("historyK", spec.historyK)
    strings("trainingDays", trainingDays)
    val f = new File(dir, "features.json")
    f.getParentFile.mkdirs()
    Files.write(f.toPath, om.writerWithDefaultPrettyPrinter().writeValueAsString(o).getBytes(UTF_8))
  }

  def read(spark: SparkSession, dir: String, task: Task): (FeatureSpec, History) = {
    val f = new File(dir, "features.json")
    if (!f.exists()) return (FeatureSpec(task, Nil), History.empty)
    val o = new ObjectMapper().readTree(f)
    require(o.get("task").asText == task.name, s"$f is for the ${o.get("task").asText} model, not ${task.name}")
    def strings(field: String): Seq[String] = o.get(field).elements().asScala.map(_.asText).toSeq
    val spec = FeatureSpec(task, strings("groups"), o.get("historyK").asDouble)
    require(strings("names") == spec.allNames,
      s"$f lists inputs this code doesn't make: ${strings("names").mkString(", ")}")
    val table = new File(dir, "history.parquet")
    require(!spec.usesHistory || table.exists(), s"the model in $dir needs history.parquet, which is missing")
    (spec, if (spec.usesHistory) HistoryTable.load(spark, table.getPath) else History.empty)
  }
}
