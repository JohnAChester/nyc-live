// John Chester | CISC 5950 Big Data Computing | Practical project | 12/5/2026
// Re-arming of the alert rules (Armed.next): one drain-rate alert per warning.
class ArmedTest extends munit.FunSuite {
  val rearm = 4

  /** Runs a station through readings of (bikes, drain projection holds) and returns
   *  which readings fire the drain-rate rule. */
  def drainFires(readings: Seq[(Int, Boolean)]): Seq[Int] = {
    var arm: Option[Armed] = None
    readings.zipWithIndex.flatMap { case ((bikes, holds), i) =>
      var a = Armed.next(arm, bikes, holds, rearm)
      val fire = a.drain && holds
      if (fire) a = a.copy(drain = false)
      arm = Some(a)
      if (fire) Some(i) else None
    }
  }

  test("a station that starts well stocked is armed") {
    assertEquals(Armed.next(None, 10, drainHolds = false, rearm), Armed(drain = true, low = true, model = true))
  }

  test("a station that starts low is not armed") {
    assertEquals(Armed.next(None, 2, drainHolds = false, rearm), Armed(drain = false, low = false))
  }

  test("drain rule fires once while its projection holds above rearm bikes") {
    // Draining from 12 bikes, projection holds at every reading: one alert, not five
    assertEquals(drainFires(Seq(12 -> false, 10 -> true, 9 -> true, 8 -> true, 7 -> true, 6 -> true)), Seq(1))
  }

  test("drain rule re-arms once the projection clears, and fires on the next warning") {
    assertEquals(drainFires(Seq(12 -> false, 10 -> true, 9 -> true, 9 -> false, 8 -> true)), Seq(1, 4))
  }

  test("drain rule does not re-arm below rearm bikes, even if the projection clears") {
    assertEquals(drainFires(Seq(12 -> false, 5 -> true, 3 -> false, 2 -> true)), Seq(1))
  }

  test("drain rule re-arms after a refill") {
    assertEquals(drainFires(Seq(12 -> false, 5 -> true, 0 -> false, 15 -> false, 9 -> true)), Seq(1, 4))
  }

  test("low-count rule re-arms at rearm bikes, as before") {
    val fired = Armed(drain = true, low = false)
    assertEquals(Armed.next(Some(fired), 3, drainHolds = false, rearm).low, false)
    assertEquals(Armed.next(Some(fired), 4, drainHolds = true, rearm).low, true)
  }

  test("model rule fires once per warning and re-arms like the drain rule") {
    var arm: Option[Armed] = None
    val fired = Seq(12 -> false, 10 -> true, 9 -> true, 9 -> false, 8 -> true).map { case (bikes, holds) =>
      var a = Armed.next(arm, bikes, drainHolds = false, rearm, modelHolds = holds)
      val fire = a.model && holds
      if (fire) a = a.copy(model = false)
      arm = Some(a)
      fire
    }
    assertEquals(fired, Seq(false, true, false, false, true))
  }
}
