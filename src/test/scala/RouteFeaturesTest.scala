// John Chester | CISC 5950 Big Data Computing | Phase 2b | 12/7/2026
// RouteFeatures.compute on small hand-made event lists.
import java.sql.Timestamp

class RouteFeaturesTest extends munit.FunSuite {
  val m = 60000L
  val tick: Long = Timestamp.valueOf("2026-12-04 18:00:00").getTime
  def train(stop: String, minAgo: Double, hw: Double = 5.0) = RouteEvent("headway", stop, tick - (minAgo * m).toLong, hw)
  def flag(stop: String, minAgo: Double) = RouteEvent("flag", stop, tick - (minAgo * m).toLong, 5.0)
  def f(es: RouteEvent*): Map[String, Double] = RouteFeatures.names.zip(RouteFeatures.compute(es, tick)).toMap

  test("normal service: trains every 5 minutes at two platforms") {
    val es = for (s <- Seq("A01N", "A02N"); k <- 0 until 12) yield train(s, k * 5.0)
    val x = f(es: _*)
    assertEquals(x("overdue_now"), 0.0)
    assertEquals(x("flagged_15"), 0.0)
    assertEquals(x("min_since_first_flag"), 0.0)
    assertEqualsDouble(x("max_gap_ratio"), 0.0, 1e-12) // a train at each platform just now
    // last 30 min: trains at 0, 5, ..., 25 (6 each) over 30/5 = 6 expected
    assertEqualsDouble(x("trains_ratio_30"), 1.0, 1e-12)
    assertEqualsDouble(x("sched_headway"), 5.0, 1e-12)
    assertEqualsDouble(x("hour_cos"), math.cos(2 * math.Pi * 18 / 24), 1e-12)
  }

  test("a platform gone quiet: overdue, flagged, gap ratio, fewer trains") {
    val es = Seq(train("A01N", 40), train("A01N", 25), flag("A01N", 12), flag("A02N", 3),
      train("A02N", 45), train("A02N", 1))
    val x = f(es: _*)
    assertEquals(x("overdue_now"), 1.0)  // A02N had a train after its flag
    assertEquals(x("flagged_15"), 2.0)
    assertEquals(x("flagged_30"), 2.0)
    assertEqualsDouble(x("flag_share_15"), 1.0, 1e-12)
    assertEqualsDouble(x("max_gap_ratio"), 5.0, 1e-12) // A01N: 25 min over 5
    assertEqualsDouble(x("min_since_first_flag"), 12.0, 1e-12)
    assertEquals(x("flagged_change_15"), 2.0)
  }

  test("events after the tick are ignored, and a run of flags breaks at 15 minutes") {
    val es = Seq(flag("A01N", 50), flag("A02N", 30), flag("A03N", 10), flag("A04N", -5))
    val x = f(es: _*)
    assertEquals(x("flagged_15"), 1.0)
    assertEqualsDouble(x("min_since_first_flag"), 10.0, 1e-12) // 30 -> 10 is a 20-minute break
    assertEquals(x("overdue_now"), 3.0)
    assertEquals(RouteFeatures.nextTick(tick - 1), tick)
    assertEquals(RouteFeatures.nextTick(tick), tick + 5 * m)
  }
}
