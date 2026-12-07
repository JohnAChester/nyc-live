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
// days=true (PLAN.md phase 2b) writes four calendar-day profiles instead, with a day_type
// column (Mon, TueFri, Sat, Sun) and trains_next_hour: a calendar day's trains are its own
// service's trips before 24:00 plus the previous day's service's trips after 24:00, so weekend
// gaps are compared with the weekend timetable. SubwayDisruptions joins on day_type when the
// table has it.
//
// Usage:
//   spark-submit --class SubwaySchedule --master local[*] <jar> <gtfs dir> <out dir> [service=Weekday] [days=true]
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
    // service=Weekday or days=true; Windows cmd splits arguments at "=", so "service Weekday" too
    def pairs(rest: List[String]): List[String] = rest match {
      case k :: v :: tail if !k.contains("=") => s"$k=$v" :: pairs(tail)
      case x :: tail => x :: pairs(tail)
      case Nil => Nil
    }
    val kv = pairs(args.drop(2).toList).map(_.split("=", 2)).map(a => a(0) -> a(1)).toMap
    kv.keys.filterNot(Set("service", "days")).foreach(k => throw new IllegalArgumentException(s"Unknown parameter: $k"))
    val service = kv.getOrElse("service", "Weekday")
    val byDay = kv.get("days").exists(_.toBoolean)

    val spark = SparkSession.builder().appName("Subway schedule headways")
      .config("spark.sql.shuffle.partitions", "8").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    def csv(name: String): DataFrame = spark.read.option("header", "true").csv(s"$gtfs/$name")

    // GTFS times run past 24:00 for trips that start before midnight: seconds since the
    // service day's start
    def secs(c: Column): Column = {
      val p = split(c, ":")
      p.getItem(0).cast("int") * 3600 + p.getItem(1).cast("int") * 60 + p.getItem(2).cast("int")
    }
    val stopTimes = csv("stop_times.txt")
      .select(col("trip_id"), col("stop_id"), secs(coalesce(col("departure_time"), col("arrival_time"))).as("t"))
      .cache()
    def departures(svc: String): DataFrame = stopTimes
      .join(csv("trips.txt").filter(col("service_id") === svc)
        .select(col("trip_id"), Routes.base(col("route_id")).as("route_id")), "trip_id")
      .select("route_id", "stop_id", "t")

    def headwaysOf(deps: DataFrame, keys: Seq[String]): DataFrame = {
      val w = Window.partitionBy("route_id", "stop_id").orderBy("t")
      deps
        .withColumn("next_t", lead("t", 1).over(w))
        .withColumn("hour", (floor(col("t") / 3600) % 24).cast("int"))
        .groupBy((keys ++ Seq("route_id", "stop_id", "hour")).map(col): _*)
        .agg(count(lit(1)).as("trains"),
          // percentile_approx with high accuracy is exact for these small groups
          percentile_approx((col("next_t") - col("t")) / 60.0, lit(0.5), lit(10000)).as("headway_min"))
        .withColumn("headway_min", round(coalesce(col("headway_min"), lit(60.0)), 2))
    }

    val headways = if (!byDay) {
      // One service day type, hours folded into 0-23 (the phase 2 table)
      headwaysOf(departures(service), Nil).orderBy("route_id", "stop_id", "hour")
    } else {
      // Calendar-day profiles (PLAN.md phase 2b): a calendar day's trains are its own service's
      // trips before 24:00 plus the previous day's service's trips after 24:00. Each profile
      // carries trains_next_hour (hour 23 reads hour 0 of the same profile).
      val profiles = Seq(("Mon", "Weekday", "Sunday"), ("TueFri", "Weekday", "Weekday"),
        ("Sat", "Saturday", "Weekday"), ("Sun", "Sunday", "Saturday"))
      val all = profiles.map { case (day, today, prev) =>
        val d = departures(today).filter(col("t") < 86400)
          .unionByName(departures(prev).filter(col("t") >= 86400).withColumn("t", col("t") - 86400))
        headwaysOf(d.withColumn("t", col("t") % 86400), Nil).withColumn("day_type", lit(day))
      }.reduce(_ unionByName _)
      val next = all.select(col("day_type"), col("route_id"), col("stop_id"),
        ((col("hour") + 23) % 24).as("hour"), col("trains").as("trains_next_hour"))
      all.join(next, Seq("day_type", "route_id", "stop_id", "hour"), "left")
        .withColumn("trains_next_hour", coalesce(col("trains_next_hour"), lit(0L)))
        .orderBy("day_type", "route_id", "stop_id", "hour")
    }

    val platforms = csv("stops.txt").filter(col("parent_station").isNotNull)
      .select(col("stop_id"), col("stop_name"), col("parent_station"),
        col("stop_lat").cast("double").as("lat"), col("stop_lon").cast("double").as("lon"))

    headways.write.mode("overwrite").parquet(s"$outDir/headways")
    platforms.write.mode("overwrite").parquet(s"$outDir/platforms")
    EvaluateAlerts.writeCsv(headways, s"$outDir/headways.csv")
    EvaluateAlerts.writeCsv(platforms.orderBy("stop_id"), s"$outDir/platforms.csv")

    val hw = spark.read.parquet(s"$outDir/headways")
    println(s"${if (byDay) "Calendar-day profiles" else s"Service $service"}: ${hw.count()} rows, " +
      s"${hw.select("route_id").distinct().count()} routes, ${hw.select("stop_id").distinct().count()} platforms")
    if (byDay) hw.filter(col("hour") === 18).groupBy("day_type")
      .agg(round(expr("percentile_approx(headway_min, 0.5)"), 1).as("median_headway_6pm"), sum("trains").as("trains_6pm"))
      .orderBy("day_type").show(truncate = false)
    hw.filter(col("hour") === 18).groupBy("route_id")
      .agg(round(expr("percentile_approx(headway_min, 0.5)"), 1).as("median_headway_6pm"),
        max("trains").as("max_trains_6pm"))
      .orderBy("route_id").show(40, truncate = false)
    spark.stop()
  }
}
