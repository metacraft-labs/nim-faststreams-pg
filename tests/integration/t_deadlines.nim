# SPDX-License-Identifier: Apache-2.0

## test_deadline_cancels_a_running_statement and
## test_acquire_deadline_does_not_wait_behind_slow_statements: a deadline
## (src/faststreams_pg/core/types.nim, DEADLINES) fails its caller at the
## deadline, and the batch still running on the server is cancelled there
## and read to its end before its connection is used again
## (src/faststreams_pg/core/cancel.nim).
##
## On each adapter (std/asyncdispatch, chronos and the blocking facade, each
## through its scenario module, cancel_asyncdispatch.nim, cancel_chronos.nim
## and cancel_blocking.nim), and on each of these targets: PostgreSQL 16
## and 17 directly (`session`), and PostgreSQL 17 through PgBouncer
## (`txPrepared` with `max_prepared_statements` 256 and 2, `txUnnamed` with
## 0):
## D. A pooled connection runs a batch of two statements, `SELECT 1` with a
##    row callback and then `SELECT pg_sleep(30)`, with a deadline 200 ms
##    away. The batch fails with `PgDeadlineExceeded`, never before its
##    deadline. Right after, the connection drains, and the pool counts the
##    deadline, the cancel sent and the connection draining. The drain reads
##    the statement's cancellation (57014), the cancel request completes,
##    and the drain keeps the connection; the row callback never runs,
##    since PostgreSQL holds a pipeline's results until its Sync, so the row
##    arrives only during the drain, which runs none of the caller's code.
##    A batch started on the connection right after the deadline, while it
##    drains, waits for the drain and returns its own result. The server
##    process that ran the statement is idle afterwards. Released, the
##    connection is idle in its pool, and nothing was closed after a cancel.
##    The blocking facade drains inside the call, which returns only then:
##    right after its error the connection no longer drains, the pool
##    counts nothing draining, and the next batch starts after the drain.
## R. The same pool's connection runs `pg_sleep(30)` with a deadline 200 ms
##    away, and is released as soon as the batch fails, while it drains: it
##    stays out of the pool (no idle connection, one draining), comes back
##    to the pool idle once its drain has ended, and the next `acquire`
##    lends that same connection, which serves. On the blocking facade the
##    release comes after the drain, and the connection is idle at once.
## And on PostgreSQL 17 directly:
## A. A pool of two whose connections both run `pg_sleep(5)`: an `acquire`
##    with a deadline 50 ms away fails with `PgDeadlineExceeded`, never
##    before its deadline, and the pool counts it. The long statements carry
##    deadlines of their own (1.5 s), so that both connections come back to
##    the pool after their drains. On the blocking facade, whose calls block
##    the thread, both connections are lent instead: nothing on its thread
##    could run a statement meanwhile.
## On a quiet host (tests/helpers/quiet.nim; NOT MEASURED otherwise), each
## batch of D fails within 100 ms of its deadline on an event loop, and by
## its deadline plus the cancel grace period (2 s) on the blocking facade;
## and the `acquire` of A within 500 ms of its start.
##
## Vacuity guards: in D, an observer connection sees a server process run
## the batch's `pg_sleep`, found by the column alias it carries, before the
## deadline, so the cancel had something to cancel (on the blocking facade,
## from a thread of its own, since the call blocks the test's); in A, it
## sees both connections run theirs when the `acquire` begins. On an event
## loop, the next batch of D runs while the connection still drains
## (checked right after the deadline), so its waiting is exercised.
##
## Falsifying mutations (`FASTSTREAMS_PG_TEST_CANCEL`,
## private/test_switches.nim), each run by this program in a child process
## of its own:
## - `no_drain` (the connection is used again as soon as the cancel has
##   completed, the rest of the batch unread): the next batch of D reads
##   the cancelled batch's leftovers, and fails, on every target;
## - `no_cancel` (no cancel is sent; the drain only reads the rest of the
##   batch): the statement runs on, the drain reads no 57014 and ends at
##   the grace period by closing the connection, and the next batch of D
##   fails, on every target;
## - `no_wait_for_drain` (a batch started on a draining connection does
##   not wait for the drain): the next batch of D is refused as using a
##   connection already in use, on every target, on each event loop;
## - `release_at_once` (a draining connection goes back to its pool at
##   once): R's connection is closed instead of coming back, on every
##   target, on each event loop.
## Each leaves D's vacuity guard and D's deadline passing.
##
## Stand-ins: none. Real servers and PgBouncer instances; `pg_sleep` stands
## for a slow statement.

import std/[asyncdispatch, exitprocs, tables, unittest]
import faststreams_pg/core/surface
import faststreams_pg/private/test_switches
import ../harness, ../helpers/[faults, quiet]
import ./cancel_scenarios, ./cancel_asyncdispatch, ./cancel_chronos,
  ./cancel_blocking

type
  AdapterRuns = object
    ## The scenarios on one adapter.
    name: string
    drainsInCall: bool ## the blocking facade: a call returns once drained
    deadlineAndRelease: proc (target: string; profile: PoolProfile;
                              observerTarget, tag: string): (DeadlineSeen,
                                  ReleaseSeen) {.nimcall.}
    acquireDeadline: proc (target, observerTarget, tag: string): AcquireSeen {.
        nimcall.}

  Planned = object
    label: string
    major: int
    instance: string ## the PgBouncer instance; "" for PostgreSQL directly
    profile: PoolProfile

proc adapters(): seq[AdapterRuns] =
  @[AdapterRuns(name: "asyncdispatch",
                deadlineAndRelease: cancel_asyncdispatch.deadlineAndRelease,
                acquireDeadline: cancel_asyncdispatch.acquireDeadline),
    AdapterRuns(name: "chronos",
                deadlineAndRelease: cancel_chronos.deadlineAndRelease,
                acquireDeadline: cancel_chronos.acquireDeadline),
    AdapterRuns(name: "blocking", drainsInCall: true,
                deadlineAndRelease: cancel_blocking.deadlineAndRelease,
                acquireDeadline: cancel_blocking.acquireDeadline)]

proc planned(): seq[Planned] =
  @[Planned(label: "PostgreSQL 16, session directly", major: 16,
            profile: session),
    Planned(label: "PostgreSQL 17, session directly", major: 17,
            profile: session),
    Planned(label: "PostgreSQL 17, txPrepared through PgBouncer tx256",
            major: 17, instance: "tx256", profile: txPrepared),
    Planned(label: "PostgreSQL 17, txPrepared through PgBouncer tx2",
            major: 17, instance: "tx2", profile: txPrepared),
    Planned(label: "PostgreSQL 17, txUnnamed through PgBouncer tx0",
            major: 17, instance: "tx0", profile: txUnnamed)]

proc quietWindow(): LagMeter =
  ## The loop's timer over 300 ms of nothing else.
  result = startLagMeter()
  waitFor sleepAsync(300)
  result.stop()

# The tests' names, the same in every run.
proc dVacuity(a, t: string): string =
  "D " & a & ", " & t & ": vacuity: the server ran the statement before the deadline"
proc dDeadline(a, t: string): string =
  "D " & a & ", " & t & ": the batch fails with PgDeadlineExceeded, never before its deadline"
proc dDrained(a, t: string): string =
  "D " & a & ", " & t & ": the statement is cancelled on the server and the batch drained"
proc dNext(a, t: string): string =
  "D " & a & ", " & t & ": the next batch on the connection returns its own result, after the drain"
proc dIdle(a, t: string): string =
  "D " & a & ", " & t & ": the server process is idle afterwards"
proc dCounters(a, t: string): string =
  "D " & a & ", " & t & ": the pool counts the deadline, the cancel and the drain"
proc rBack(a, t: string): string =
  "R " & a & ", " & t & ": a connection released after its batch's deadline comes back to the pool once drained"
proc dTiming(a: string): string =
  "D " & a & ": each batch fails in time after its deadline (a timing bound)"
proc aVacuity(a: string): string =
  "A " & a & ": vacuity: every connection of the pool was taken when acquire began"
proc aDeadline(a: string): string =
  "A " & a & ": acquire fails with PgDeadlineExceeded, never before its deadline"
proc aRecovered(a: string): string =
  "A " & a & ": both connections come back after their drains"
proc aTiming(a: string): string =
  "A " & a & ": acquire fails within 500 ms (a timing bound)"

recordResultsIfChild()

var h = startHarness()
try:
  for a in adapters():
    var seenD: seq[(Planned, DeadlineSeen, ReleaseSeen)]
    let before = quietWindow()
    for i, t in planned():
      let target =
        if t.instance.len == 0: h.target(h.cluster(t.major), tcp)
        else: h.target(h.bouncer(t.instance), poolDatabase(t.major), tcp)
      let observer = h.target(h.cluster(t.major), tcp)
      let (d, r) = a.deadlineAndRelease(target, t.profile, observer,
                                        "t_deadlines_" & a.name & "_" & $i)
      echo "    ", a.name, ", ", t.label, ": D ", d, "; R ", r
      seenD.add (t, d, r)
    let pg17 = h.target(h.cluster(17), tcp)
    let acq = a.acquireDeadline(pg17, pg17, "t_deadlines_" & a.name & "_acquire")
    let after = quietWindow()
    echo "    ", a.name, ": A ", acq, "; quiet windows: ", before.describe,
         ", ", after.describe

    suite "test_deadline_cancels_a_running_statement: " & a.name:
      for (t, d, r) in seenD:
        test dVacuity(a.name, t.label):
          check d.pid > 0
          check d.activeBefore
        test dDeadline(a.name, t.label):
          check d.raised.kind == "PgDeadlineExceeded"
          check d.raised.sqlState == ""
          check d.elapsedMs >= 200.0
        test dDrained(a.name, t.label):
          check d.drainingAfter == not a.drainsInCall
          check d.drain.ended and d.drain.kept
          check d.drain.cancelSent and d.drain.cancelCompleted
          check d.drain.sqlState == "57014"
          check d.drain.results > 0
          check d.callbacks == 0
        test dNext(a.name, t.label):
          check d.next == "next"
        test dIdle(a.name, t.label):
          check d.stateAfter == "idle"
        test dCounters(a.name, t.label):
          check d.statsAfter.deadlinesExpired == 1
          check d.statsAfter.cancelsSent == 1
          check d.statsAfter.draining == (if a.drainsInCall: 0 else: 1)
          check d.statsReleased.draining == 0
          check d.statsReleased.closedAfterCancel == 0
          check d.statsReleased.idle == 1
        test rBack(a.name, t.label):
          check r.raised.kind == "PgDeadlineExceeded"
          if a.drainsInCall:
            check r.idleAtRelease == 1 and r.drainingAtRelease == 0
          else:
            check r.idleAtRelease == 0 and r.drainingAtRelease == 1
          check r.idleLater
          check r.sameConnection and r.serves
          check r.statsEnd.deadlinesExpired == 2
          check r.statsEnd.cancelsSent == 2
          check r.statsEnd.closedAfterCancel == 0
      test dTiming(a.name):
        if not (before.quiet and after.quiet):
          echo "    NOT MEASURED: the host was not quiet (", before.describe,
               "; ", after.describe, ")"
          skip()
        else:
          # On an event loop, within 100 ms of the deadline; in the blocking
          # facade, which drains first, by the deadline plus the grace
          # period.
          let bound = if a.drainsInCall: 200.0 + 2000.0 else: 300.0
          for (t, d, r) in seenD:
            checkpoint t.label
            check d.elapsedMs < bound

    suite "test_acquire_deadline_does_not_wait_behind_slow_statements: " &
        a.name:
      test aVacuity(a.name):
        check acq.taken == 2
        check acq.running == (if a.drainsInCall: -1 else: 2)
      test aDeadline(a.name):
        check acq.raised.kind == "PgDeadlineExceeded"
        check acq.elapsedMs >= 50.0
        check acq.deadlinesExpired == 1
      test aRecovered(a.name):
        check acq.recovered
      test aTiming(a.name):
        if not (before.quiet and after.quiet):
          echo "    NOT MEASURED: the host was not quiet (", before.describe,
               "; ", after.describe, ")"
          skip()
        else:
          check acq.elapsedMs < 500.0
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  type Fault = object
    name: string
    mustFail: seq[string] ## the tests the fault must break
    mustPass: seq[string] ## tests that show the faulty run did run its cases

  proc each(f: proc (a, t: string): string; onlyEventLoops = false): seq[
      string] =
    for a in adapters():
      if onlyEventLoops and a.drainsInCall: continue
      for t in planned(): result.add f(a.name, t.label)

  let faultRuns = [
    Fault(name: "no_drain", mustFail: each(dNext),
          mustPass: each(dVacuity) & each(dDeadline)),
    Fault(name: "no_cancel", mustFail: each(dDrained) & each(dNext),
          mustPass: each(dVacuity) & each(dDeadline)),
    Fault(name: "no_wait_for_drain", mustFail: each(dNext, true),
          mustPass: each(dVacuity) & each(dDeadline) & each(dDrained)),
    Fault(name: "release_at_once", mustFail: each(rBack, true),
          mustPass: each(dVacuity) & each(dDeadline) & each(dNext))]

  for fault in faultRuns:
    suite "test_deadline_cancels_a_running_statement: falsifying mutation " &
        fault.name:
      let run = runChild({cancelSwitch: fault.name})
      test "the run with FASTSTREAMS_PG_TEST_CANCEL=" & fault.name & " reported its tests":
        checkpoint run.report
        check run.results.len > 0
      for name in fault.mustFail:
        test "killed by " & fault.name & ": " & name:
          check run.results.hasKey(name)
          check not run.results.getOrDefault(name, true)
      for name in fault.mustPass:
        test "still passes under " & fault.name & ": " & name:
          check run.results.getOrDefault(name, false)
