// John Chester | CISC 5950 Big Data Computing | Practical project | 12/4/2026
//
// CompareOutputs: checks that two StationAlerts runs produced exactly the same events
// (used by tests/streaming-tests.ps1: batch sizes, replay vs live, crash recovery, late data).
//
// Usage:
//   spark-submit --class CompareOutputs --master local[*] <jar> <out dir A> <out dir B> [until]
//   until: only compare events up to this event time, e.g. 2026-12-04T15:30:12 (NYC local time),
//          for comparing a live run that has gone further than a replay.
// Prints the row counts and the rows found in only one of the two; exit code 1 if they differ.

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object CompareOutputs {
  def main(args: Array[String]): Unit = {
    if (args.length < 2) {
      System.err.println("Usage: CompareOutputs <out dir A> <out dir B> [until]")
      sys.exit(2)
    }
    val spark = SparkSession.builder()
      .appName("Compare StationAlerts outputs")
      .config("spark.sql.session.timeZone", "America/New_York")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val until = args.lift(2).map(s => java.sql.Timestamp.valueOf(java.time.LocalDateTime.parse(s)))
    def load(dir: String) = {
      val ev = spark.read.parquet(s"$dir/events")
      until.fold(ev)(t => ev.filter(col("time") <= t)).cache()
    }
    val a = load(args(0))
    val b = load(args(1))
    val onlyA = a.exceptAll(b).cache()
    val onlyB = b.exceptAll(a).cache()
    val (na, nb, nOnlyA, nOnlyB) = (a.count(), b.count(), onlyA.count(), onlyB.count())

    println(s"A: ${args(0)} -> $na events")
    println(s"B: ${args(1)} -> $nb events")
    until.foreach(t => println(s"(events up to $t)"))
    println(s"Only in A: $nOnlyA, only in B: $nOnlyB")
    if (nOnlyA > 0) onlyA.orderBy("time", "station_id").show(10, truncate = false)
    if (nOnlyB > 0) onlyB.orderBy("time", "station_id").show(10, truncate = false)
    val same = na > 0 && nOnlyA == 0 && nOnlyB == 0
    println(if (same) "RESULT: IDENTICAL" else "RESULT: DIFFERENT")
    spark.stop()
    if (!same) sys.exit(1)
  }
}
