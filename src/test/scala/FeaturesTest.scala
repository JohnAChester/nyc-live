// John Chester | CISC 5950 Big Data Computing | Practical project | 12/5/2026
// Features.compute on small hand-made histories.
import java.sql.Timestamp

class FeaturesTest extends munit.FunSuite {
  val t0 = Timestamp.valueOf("2026-12-04 17:00:00").getTime
  /** One reading per minute with these bike counts; 10 free docks, nothing disabled. */
  def hist(bikes: Int*): Vector[Reading] = bikes.zipWithIndex.map { case (b, i) =>
    val t = new Timestamp(t0 + i * 60000L)
    Reading("s1", t, t, b, 0, 10, 0)
  }.toVector
  def f(h: Vector[Reading]): Map[String, Double] = Features.names.zip(Features.compute(h)).toMap

  test("one reading: no rates, no changes, no projection") {
    val x = f(hist(5))
    assertEquals(x("drain_15"), 0.0)
    assertEquals(x("delta_30"), 0.0)
    assertEquals(x("changes_15"), 0.0)
    assertEquals(x("min_since_change"), 30.0)
    assertEquals(x("to_empty_15"), 120.0)
    assertEquals(x("min_bikes_30"), 5.0)
    assertEqualsDouble(x("fill"), 5.0 / 15, 1e-12)
  }

  test("steady drain of one bike a minute") {
    val x = f(hist(20 to 5 by -1: _*)) // 16 readings, 15 minutes
    assertEqualsDouble(x("drain_5"), 1.0, 1e-9)
    assertEqualsDouble(x("drain_15"), 1.0, 1e-9)
    assertEqualsDouble(x("drain_30"), 1.0, 1e-9) // 15 minutes of history: half of 30 is enough
    assertEquals(f(hist(20 to 8 by -1: _*))("drain_30"), 0.0) // 12 minutes: not enough
    assertEquals(x("delta_5"), -5.0)
    assertEquals(x("delta_15"), -15.0)
    assertEqualsDouble(x("to_empty_15"), 5.0, 1e-9)
    assertEquals(x("changes_15"), 15.0)
    assertEquals(x("min_since_change"), 0.0)
  }

  test("readings older than 30 minutes are ignored") {
    val x = f(hist((Seq(0) ++ Seq.fill(40)(8)): _*)) // empty 40 minutes ago, then 8 bikes
    assertEquals(x("min_bikes_30"), 8.0)
    assertEquals(x("min_since_change"), 30.0)
  }

  test("a station with no spaces reported has fill 0") {
    val r = hist(0).map(_.copy(docks = 0))
    assertEquals(f(r)("fill"), 0.0)
  }
}
