// John Chester | CISC 5950 Big Data Computing | Practical project | 12/4/2026
//
// CompareOutputs: checks that two streaming runs produced exactly the same rows
// (used by tests/streaming-tests.ps1 and tests/subway-tests.ps1: batch sizes, replay vs
// live, crash recovery, late data).
//
// Usage:
//   spark-submit --class CompareOutputs --master local[*] <jar> <out dir A> <out dir B> [until] [table]
//   until: only compare rows up to this event time, e.g. 2026-12-04T15:30:12 (NYC local time),
//          for comparing a live run that has gone further than a replay ("-" for no limit).
//   table: the output folder to compare (default events; the subway job: passages, gaps,
//          incidents). Event time is the "time" column, or "window_end" for windowed tables.
// Prints the row counts and the rows found in only one of the two; exit code 1 if they differ.

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object CompareOutputs {
  def main(args: Array[String]): Unit = {
    if (args.length < 2) {
      System.err.println("Usage: CompareOutputs <out dir A> <out dir B> [until]")
      sys.exit(2)
    }
    // until is New York local time on any machine (Timestamp.valueOf uses the JVM's zone)
    java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("America/New_York"))
    val spark = SparkSession.builder()
      .appName("Compare streaming outputs")
      .config("spark.sql.session.timeZone", "America/New_York")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val until = args.lift(2).filter(_ != "-")
      .map(s => java.sql.Timestamp.valueOf(java.time.LocalDateTime.parse(s)))
    val table = args.lift(3).getOrElse("events")
    def load(dir: String) = {
      val ev = spark.read.parquet(s"$dir/$table")
      val timeCol = if (ev.columns.contains("time")) "time" else "window_end"
      until.fold(ev)(t => ev.filter(col(timeCol) <= t)).cache()
    }
    // Compare the columns both runs have (runs from before the model was added lack "score"
    // and "features"), and leave out "reading" events (written only with emitFeatures=true)
    val (a0, b0) = (load(args(0)), load(args(1)))
    val common = a0.columns.filter(b0.columns.contains)
    def prep(df: org.apache.spark.sql.DataFrame) =
      (if (df.columns.contains("kind")) df.filter(col("kind") =!= "reading") else df).select(common.map(col): _*)
    val a = prep(a0)
    val b = prep(b0)
    val onlyA = a.exceptAll(b).cache()
    val onlyB = b.exceptAll(a).cache()
    val (na, nb, nOnlyA, nOnlyB) = (a.count(), b.count(), onlyA.count(), onlyB.count())

    println(s"A: ${args(0)} -> $na $table rows")
    println(s"B: ${args(1)} -> $nb $table rows")
    until.foreach(t => println(s"(rows up to $t)"))
    println(s"Only in A: $nOnlyA, only in B: $nOnlyB")
    if (nOnlyA > 0) onlyA.orderBy(onlyA.columns.take(4).map(col): _*).show(10, truncate = false)
    if (nOnlyB > 0) onlyB.orderBy(onlyB.columns.take(4).map(col): _*).show(10, truncate = false)
    // Both empty is reported as such, not as a pass that proves nothing
    val same = nOnlyA == 0 && nOnlyB == 0
    println(if (!same) "RESULT: DIFFERENT" else if (na == 0) "RESULT: IDENTICAL (both empty)" else "RESULT: IDENTICAL")
    spark.stop()
    if (!same) sys.exit(1)
  }
}
