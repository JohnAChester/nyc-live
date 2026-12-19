// John Chester | CISC 5950 Big Data Computing | nyc-live | 12/18/2026
// ExtraFeatures: the inputs that depend only on the station or route, the time, and a history table.
import java.time.OffsetDateTime

class ExtraFeaturesTest extends munit.FunSuite {
  def ms(s: String): Long = OffsetDateTime.parse(s).toInstant.toEpochMilli
  val dow = Seq("dow_tue", "dow_wed", "dow_thu", "dow_fri", "dow_sat", "dow_sun")
  val history = History(Map(("S1", 8, 0) -> (0.2, 120.0)), Map((8, 0) -> 0.05))
  val mon8am = ms("2026-12-14T08:00:00-05:00")
  def extras(spec: FeatureSpec, key: String, t: Long): Map[String, Double] =
    spec.extraNames.zip(ExtraFeatures.compute(spec, key, t, history)).toMap

  test("names follow the fixed group order, per task") {
    assertEquals(FeatureSpec(Bikes, Seq("history", "time")).extraNames,
      Seq("hour_sin", "hour_cos", "weekend", "hist_rate", "hist_n"))
    assertEquals(FeatureSpec(Subway, Seq("time", "dow")).extraNames, "weekend" +: dow)
    assertEquals(FeatureSpec(Bikes, Seq("time")).allNames.take(15), Features.names)
    assertEquals(FeatureSpec(Subway, Nil).allNames, RouteFeatures.names)
  }

  test("an unknown group is refused") {
    intercept[IllegalArgumentException](FeatureSpec(Bikes, Seq("weather")))
  }

  test("hour and day come from New York time") {
    val sat = ms("2026-12-12T23:30:00-05:00") // Sunday 04:30 UTC
    assertEquals(ExtraFeatures.hourOf(sat), 23)
    assertEquals(ExtraFeatures.dayTypeOf(sat), 1)
    val x = extras(FeatureSpec(Bikes, Seq("time", "dow")), "S1", sat)
    assertEquals(x("weekend"), 1.0)
    assertEquals(dow.map(x), Seq(0.0, 0.0, 0.0, 0.0, 1.0, 0.0))
    val mon = ms("2026-12-14T00:10:00-05:00")
    assertEquals(ExtraFeatures.hourOf(mon), 0)
    assertEquals(ExtraFeatures.dayTypeOf(mon), 0)
    assertEquals(dow.map(extras(FeatureSpec(Bikes, Seq("dow")), "S1", mon)), Seq.fill(6)(0.0))
  }

  test("time of day is a point on a circle, from the minute of the day") {
    val x = extras(FeatureSpec(Bikes, Seq("time")), "S1", ms("2026-12-14T06:00:00-05:00"))
    assertEqualsDouble(x("hour_sin"), 1.0, 1e-9)
    assertEqualsDouble(x("hour_cos"), 0.0, 1e-9)
    val y = extras(FeatureSpec(Bikes, Seq("time")), "S1", ms("2026-12-14T06:30:00-05:00"))
    assertEqualsDouble(y("hour_sin"), math.sin(2 * math.Pi * 390 / 1440), 1e-9)
  }

  test("history gives the station's rate at that hour and how much data is behind it") {
    val x = extras(FeatureSpec(Bikes, Seq("history")), "S1", mon8am)
    assertEquals(x("hist_rate"), 0.2)
    assertEqualsDouble(x("hist_n"), math.log1p(120), 1e-12)
  }

  test("a key without history gets the rate for that hour, and no weight") {
    val x = extras(FeatureSpec(Bikes, Seq("history")), "new-station", mon8am)
    assertEquals(x("hist_rate"), 0.05)
    assertEquals(x("hist_n"), 0.0)
    val none = extras(FeatureSpec(Bikes, Seq("history")), "S1", ms("2026-12-14T03:00:00-05:00"))
    assertEquals(none("hist_rate"), 0.0) // an hour never seen in training
    assert(none.values.forall(v => !v.isNaN))
  }
}
