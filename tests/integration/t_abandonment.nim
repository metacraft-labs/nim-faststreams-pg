# SPDX-License-Identifier: Apache-2.0

## test_abandoned_batch_frees_its_connection: a caller that abandons a
## batch frees its connection as soon as the server has stopped working for
## it (src/faststreams_pg/core/cancel.nim, ABANDONING A BATCH): the batch is
## cancelled on the server and read to its end, and the connection comes
## back to its pool.
##
## On PostgreSQL 17 directly, a pool of one connection runs
## `SELECT pg_sleep(3)` without a deadline, and once the server runs it the
## caller abandons the batch in each of the ways an adapter offers:
## - on std/asyncdispatch and on chronos (cancel_asyncdispatch.nim,
##   cancel_chronos.nim): by triggering the `Canceller` it gave the batch;
##   and by releasing the connection while the batch is in flight;
## - on chronos, also by cancelling the batch's future.
## Each time, the batch's future ends at once: with `PgCancelled` for a
## `Canceller` and a release, and as cancelled for a cancelled future. The
## server process is idle within the cancel grace period (2 s); the drain
## read the statement's cancellation (57014), its cancel completed, and it
## kept the connection; and the connection comes back to its pool (a
## connection that was not released is released right after the future
## ends, while it drains), and the next `acquire` lends that same
## connection, which serves. On a quiet host (tests/helpers/quiet.nim; NOT
## MEASURED otherwise), each future ends within 100 ms of being abandoned.
## (The blocking facade offers only a deadline, which t_deadlines.nim
## covers: nothing on its thread runs during a call to abandon the batch.)
##
## And on each of the two adapters, a batch that would create a temporary
## table, given a `Canceller` that is triggered while the batch waits for
## the drain of an earlier batch on its connection (whose deadline passed):
## the batch fails with `PgCancelled`, and nothing of it was sent: the table
## does not exist afterwards. It fails at once, while the earlier drain
## still runs (which the stand-in below makes last at least 600 ms), and
## that drain goes on: once it has ended, it kept the connection, having
## read the statement's cancellation (57014) and seen its cancel complete.
## On a quiet host (NOT MEASURED otherwise) the batch fails within 100 ms
## of the canceller being triggered.
##
## And on each of the two adapters, a batch that would create a temporary
## table, given a `Canceller` that another thread created (that thread has
## ended by then): the batch fails with `PgUsageError`, its SQLSTATE empty,
## and nothing of it was sent: the table does not exist afterwards, which
## the same connection reports, so that the refusal left it usable.
##
## Negative control: on std/asyncdispatch, a batch running `pg_sleep(1)`
## whose future its caller drops, without any of the ways above, is still
## running 300 ms later: dropping a future abandons nothing.
##
## Vacuity guards: an observer connection sees each statement run before
## the batch is abandoned, so there was something to cancel; the
## connection of the late canceller's case still drained when its batch
## started, so that the batch did wait for the drain; and the batch of
## another thread's canceller, given a canceller of this thread instead
## (under another table's name), creates its table, so that the table's
## absence is the refusal's doing.
##
## Falsifying mutations (`FASTSTREAMS_PG_TEST_CANCEL`,
## private/test_switches.nim), each run by this program in a child process
## of its own: `ignore_canceller` (triggering a `Canceller` wakes no batch)
## lets the statement run on, and the `Canceller` cases fail on both
## adapters; `release_ignores_flight` (a release of a connection whose
## batch is in flight gives it to the pool at once, which closes it) fails
## the release cases; and `canceller_checked_early` (a batch's `Canceller`
## looked at only before the batch waits for an earlier drain, and a
## triggered one not waking a batch that subscribes to it later) lets the
## batch that waited for a drain run, and its case fails on both adapters;
## `foreign_canceller` (an adapter accepts a batch given another
## thread's `Canceller`) lets that batch run, and its case fails on both
## adapters; and `drain_wait_ignores_canceller` (a batch waits out an
## earlier batch's drain although its `Canceller` was triggered meanwhile)
## fails the batch only once that drain has ended, so that the case of a
## batch failing while the drain still runs fails on both adapters, while
## the batch still fails, nothing sent, and the drain still keeps its
## connection. Each leaves the other ways and the vacuity guards passing.
##
## Stand-ins: the late canceller's connection is opened off the loop, and
## `FASTSTREAMS_PG_TEST_CANCEL_MS=600` holds up the helper thread that sends
## its earlier batch's cancel for 600 ms, as a slow network or the cancel's
## TLS handshake would: it makes the earlier drain outlast the time the
## waiting batch takes to fail by a margin no host's noise can hide, with
## the loop free meanwhile. Otherwise a real PostgreSQL; `pg_sleep` stands
## for a slow statement.

import std/[asyncdispatch, exitprocs, tables, unittest]
import faststreams_pg/private/test_switches
import ../harness, ../helpers/[faults, quiet]
import ./cancel_scenarios, ./cancel_asyncdispatch, ./cancel_chronos

type Way = object
  adapter, way, expected: string ## the expected kind of what the future ends with
  run: proc (target, observerTarget, tag: string): AbandonSeen {.nimcall.}

proc ways(): seq[Way] =
  @[Way(adapter: "asyncdispatch", way: "a Canceller", expected: "PgCancelled",
        run: cancel_asyncdispatch.byCanceller),
    Way(adapter: "asyncdispatch", way: "a release in flight",
        expected: "PgCancelled", run: cancel_asyncdispatch.byRelease),
    Way(adapter: "chronos", way: "a Canceller", expected: "PgCancelled",
        run: cancel_chronos.byCanceller),
    Way(adapter: "chronos", way: "a release in flight",
        expected: "PgCancelled", run: cancel_chronos.byRelease),
    Way(adapter: "chronos", way: "a cancelled future",
        expected: "CancelledError", run: cancel_chronos.byCancelledFuture)]

proc quietWindow(): LagMeter =
  ## The loop's timer over 300 ms of nothing else.
  result = startLagMeter()
  waitFor sleepAsync(300)
  result.stop()

proc label(w: Way): string = w.adapter & ", " & w.way
proc vacuityName(w: Way): string =
  label(w) & ": vacuity: the server ran the statement before it was abandoned"
proc endsName(w: Way): string =
  label(w) & ": the batch's future ends, as the way abandons it"
proc freedName(w: Way): string =
  label(w) & ": the batch is cancelled and drained, and its connection comes back"
proc lateName(adapter: string): string =
  adapter & ", a Canceller triggered while its batch waits for a drain: the batch fails, nothing sent"
proc lateDrainName(adapter: string): string =
  adapter & ", a Canceller triggered while its batch waits for a drain: the batch fails at once, while the drain runs"
proc lateKeptName(adapter: string): string =
  adapter & ", a Canceller triggered while its batch waits for a drain: the drain goes on, and keeps its connection"
proc foreignName(adapter: string): string =
  adapter & ", a Canceller of another thread: the batch fails with PgUsageError, nothing sent"
proc foreignVacuityName(adapter: string): string =
  adapter & ": vacuity: given a Canceller of this thread, the same batch runs"
const
  timingName = "each future ends within 100 ms of being abandoned (a timing bound)"
  lateTimingName = "a batch waiting for a drain fails within 100 ms of its Canceller (a timing bound)"
  controlName = "negative control: a dropped std/asyncdispatch future abandons nothing"

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let pg = h.target(h.cluster(17), tcp)
  var seen: seq[(Way, AbandonSeen)]
  let before = quietWindow()
  for i, w in ways():
    let s = w.run(pg, pg, "t_abandonment_" & $i)
    echo "    ", label(w), ": ", s
    seen.add (w, s)
  let lates = @[
    ("asyncdispatch", cancel_asyncdispatch.cancelledWhileDraining(pg,
        "t_abandonment_late_a")),
    ("chronos", cancel_chronos.cancelledWhileDraining(pg,
        "t_abandonment_late_c"))]
  let after = quietWindow()
  for (a, s) in lates: echo "    late canceller, ", a, ": ", s
  let foreigns = @[
    ("asyncdispatch", cancel_asyncdispatch.foreignCanceller(pg,
        "t_abandonment_foreign_a")),
    ("chronos", cancel_chronos.foreignCanceller(pg,
        "t_abandonment_foreign_c"))]
  for (a, s) in foreigns: echo "    another thread's canceller, ", a, ": ", s
  let control = droppedFuture(pg, pg, "t_abandonment_control")
  echo "    control: ", control, "; quiet windows: ", before.describe, ", ",
       after.describe

  suite "test_abandoned_batch_frees_its_connection":
    for (w, s) in seen:
      test vacuityName(w):
        check s.pid > 0
      test endsName(w):
        check s.raised.kind == w.expected
        check s.raised.sqlState == ""
      test freedName(w):
        check s.idleInGrace
        check s.drain.ended and s.drain.kept and s.drain.cancelCompleted
        check s.drain.sqlState == "57014"
        check s.back and s.serves
    test timingName:
      if not (before.quiet and after.quiet):
        echo "    NOT MEASURED: the host was not quiet (", before.describe,
             "; ", after.describe, ")"
        skip()
      else:
        for (w, s) in seen:
          checkpoint label(w)
          check s.endedAfterMs < 100.0
    for (a, s) in lates:
      test lateName(a):
        check s.drainingBefore
        check s.raised.kind == "PgCancelled"
        check not s.created
      test lateDrainName(a):
        check s.raised.kind == "PgCancelled"
        check s.drainingAtFailure
      test lateKeptName(a):
        check s.drain.ended and s.drain.kept and s.drain.cancelCompleted
        check s.drain.cancelOffLoop
        check s.drain.sqlState == "57014"
    test lateTimingName:
      if not (before.quiet and after.quiet):
        echo "    NOT MEASURED: the host was not quiet (", before.describe,
             "; ", after.describe, ")"
        skip()
      else:
        for (a, s) in lates:
          checkpoint a
          check s.failedAfterMs < 100.0
    for (a, s) in foreigns:
      test foreignName(a):
        check s.raised.kind == "PgUsageError"
        check s.raised.sqlState == ""
        check not s.created
      test foreignVacuityName(a):
        check s.ownCreated
    test controlName:
      check control.pid > 0
      check control.runningLater
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  type Fault = object
    name: string
    mustFail, mustPass: seq[string]
  var cancellers, releases, others: seq[Way]
  for w in ways():
    if w.way == "a Canceller": cancellers.add w
    elif w.way == "a release in flight": releases.add w
    else: others.add w
  proc names(ws: seq[Way]; f: proc (w: Way): string): seq[string] =
    for w in ws: result.add f(w)
  let faultRuns = [
    Fault(name: "ignore_canceller", mustFail: names(cancellers, endsName),
          mustPass: names(ways(), vacuityName) & names(releases, freedName) &
                    names(others, freedName)),
    Fault(name: "release_ignores_flight", mustFail: names(releases, freedName),
          mustPass: names(ways(), vacuityName) & names(cancellers, freedName) &
                    names(others, freedName)),
    Fault(name: "canceller_checked_early",
          mustFail: @[lateName("asyncdispatch"), lateName("chronos")],
          mustPass: names(ways(), vacuityName) & names(ways(), freedName)),
    Fault(name: "foreign_canceller",
          mustFail: @[foreignName("asyncdispatch"), foreignName("chronos")],
          mustPass: @[foreignVacuityName("asyncdispatch"),
                      foreignVacuityName("chronos")] &
                    names(ways(), vacuityName) & names(ways(), freedName)),
    Fault(name: "drain_wait_ignores_canceller",
          mustFail: @[lateDrainName("asyncdispatch"),
                      lateDrainName("chronos")],
          mustPass: @[lateName("asyncdispatch"), lateName("chronos"),
                      lateKeptName("asyncdispatch"), lateKeptName("chronos")] &
                    names(ways(), vacuityName) & names(ways(), freedName))]
  for fault in faultRuns:
    suite "test_abandoned_batch_frees_its_connection: falsifying mutation " &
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
