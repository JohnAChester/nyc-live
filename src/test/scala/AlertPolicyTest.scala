// John Chester | CISC 5950 Big Data Computing | nyc-live | 12/19/2026
// AlertPolicy: when a rule's condition becomes an alert, and how bike alerts are counted.
import AlertPolicy.{Step, fires}

class AlertPolicyTest extends munit.FunSuite {
  val min = 60000L
  /** One step a minute: h = holds, . = doesn't, lower/upper case no matter; '-' = doesn't hold and can't re-arm. */
  def steps(s: String): Vector[Step] = s.zipWithIndex.map { case (c, i) =>
    Step(i * min, holds = c == 'h', canRearm = c != '-')
  }.toVector

  test("once: alerts when the condition starts, and again only after it stopped") {
    assertEquals(fires(steps(".hhh.hh"), None, armedAtStart = false), Vector(1, 5))
  }
  test("a condition that already holds at the start doesn't alert, unless the rule starts armed") {
    assertEquals(fires(steps("hh.h"), None, armedAtStart = false), Vector(3))
    assertEquals(fires(steps("hh.h"), None, armedAtStart = true), Vector(0, 3))
  }
  test("a pause without re-arming doesn't give a second alert") {
    assertEquals(fires(steps(".hh-hh"), None, armedAtStart = false), Vector(1))
  }
  test("repeat: again once the wait is over and it still holds, counted from the last alert") {
    assertEquals(fires(steps(".hhhhhhh"), Some(3 * min), armedAtStart = false), Vector(1, 4, 7))
    assertEquals(fires(steps(".h----hh"), Some(3 * min), armedAtStart = false), Vector(1, 6))
  }
  test("repeat: never the first alert of a condition that held from the start") {
    assertEquals(fires(steps("hhhhhhh"), Some(3 * min), armedAtStart = false), Vector.empty[Int])
  }
  test("a step that can't alert leaves the rule armed") {
    val s = steps(".hh").updated(1, Step(min, holds = true, canRearm = true, canFire = false))
    assertEquals(fires(s, None, armedAtStart = false), Vector(2))
  }

  test("bike counts: hits, and empty-outs with an alert in the horizon before") {
    val h = 20 * min
    // Alerts at 1 (too early), 25 (hit) and 95 (too late to check); empty-outs at 40, 80 and 100
    val c = BikePolicies.count(Vector(1, 25, 95).map(_ * min), Vector(40, 80, 100).map(_ * min), 0, 100 * min, h)
    assertEquals(c, BikePolicies.Counts(alerts = 2, hits = 1, events = 3, caught = 2, early = 1))
  }
  test("empty-outs: only a drop to 0 after 4 or more bikes, as in EvaluateAlerts") {
    val bikes = Seq(3, 0, 2, 0, 4, 1, 0, 0, 5, 0)
    assertEquals(BikePolicies.emptyOuts(bikes.zipWithIndex.map { case (b, i) => (i * min, b) }.toVector, 4),
      Vector(6 * min, 9 * min))
  }
}
