// John Chester | CISC 5950 Big Data Computing | Phase 2 (subway) | 12/4/2026
//
// SubwaySchedule: batch job that turns the MTA's static subway timetable (GTFS) into
// the "normal gap between trains" lookup the streaming detector compares against.
//
// For one service day type (default Weekday), for every route, platform (stop_id,
// which carries the direction: 101N / 101S) and hour of the day:
//   trains       scheduled departures in that hour
//   headway_min  median scheduled gap between consecutive departures, gaps that start
//                in that hour (so a gap crossing the hour boundary counts once)
// Also writes the platform list with names and coordinates.
//
// Route variants run on the same tracks as their base route and are merged with it:
// 6X -> 6, 7X -> 7, FX -> F (Routes.base). The realtime feed is mapped the same way.
//
// Usage:
//   spark-submit --class SubwaySchedule --master local[*] <jar> <gtfs dir> <out dir> [service=Weekday]
// Output: <out dir>/headways (Parquet + headways.csv), <out dir>/platforms (Parquet + platforms.csv)

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object Routes {
  /** Express variants share the base route's tracks; the SIR feed calls some trips SS. */
  val base: Column => Column = r =>
    when(r.isin("6X", "7X", "FX"), substring(r, 1, 1))
      .when(r === "SS", lit("SI"))
      .otherwise(r)
}

object SubwaySchedule {
  def main(args: Array[String]): Unit = {
    if (args.length < 2) {
      System.err.println("Usage: SubwaySchedule <gtfs dir> <out dir> [service=Weekday]")
      sys.exit(1)
    }
    val Array(gtfs, outDir) = args.take(2)
    // service=Weekday, or "service Weekday" (Windows cmd splits arguments at "=")
    val service = Some(args.drop(2).mkString("=").stripPrefix("service=")).filter(_.nonEmpty)
      .getOrElse("Weekday")

    val spark = SparkSession.builder().appName("Subway schedule headways")
      .config("spark.sql.shuffle.partitions", "8").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    def csv(name: String): DataFrame = spark.read.option("header", "true").csv(s"$gtfs/$name")

    val trips = csv("trips.txt").filter(col("service_id") === service)
      .select(col("trip_id"), Routes.base(col("route_id")).as("route_id"))

    // GTFS times run past 24:00 for trips that start before midnight; keep seconds since
    // the service day's start and fold the hour into 0-23
    def secs(c: Column): Column = {
      val p = split(c, ":")
      p.getItem(0).cast("int") * 3600 + p.getItem(1).cast("int") * 60 + p.getItem(2).cast("int")
    }
    val deps = csv("stop_times.txt")
      .join(trips, "trip_id")
      .select(col("route_id"), col("stop_id"),
        secs(coalesce(col("departure_time"), col("arrival_time"))).as("t"))

    val w = Window.partitionBy("route_id", "stop_id").orderBy("t")
    val gaps = deps
      .withColumn("next_t", lead("t", 1).over(w))
      .withColumn("hour", (floor(col("t") / 3600) % 24).cast("int"))

    val headways = gaps.groupBy("route_id", "stop_id", "hour")
      .agg(count(lit(1)).as("trains"),
        // percentile_approx with high accuracy is exact for these small groups
        percentile_approx((col("next_t") - col("t")) / 60.0, lit(0.5), lit(10000)).as("headway_min"))
      .withColumn("headway_min", round(coalesce(col("headway_min"), lit(60.0)), 2))
      .orderBy("route_id", "stop_id", "hour")

    val platforms = csv("stops.txt").filter(col("parent_station").isNotNull)
      .select(col("stop_id"), col("stop_name"), col("parent_station"),
        col("stop_lat").cast("double").as("lat"), col("stop_lon").cast("double").as("lon"))

    headways.write.mode("overwrite").parquet(s"$outDir/headways")
    platforms.write.mode("overwrite").parquet(s"$outDir/platforms")
    EvaluateAlerts.writeCsv(headways, s"$outDir/headways.csv")
    EvaluateAlerts.writeCsv(platforms.orderBy("stop_id"), s"$outDir/platforms.csv")

    val hw = spark.read.parquet(s"$outDir/headways")
    println(s"Service $service: ${hw.count()} route/platform/hour rows, " +
      s"${hw.select("route_id").distinct().count()} routes, ${hw.select("stop_id").distinct().count()} platforms")
    hw.filter(col("hour") === 18).groupBy("route_id")
      .agg(round(expr("percentile_approx(headway_min, 0.5)"), 1).as("median_headway_6pm"),
        max("trains").as("max_trains_6pm"))
      .orderBy("route_id").show(40, truncate = false)
    spark.stop()
  }
}
