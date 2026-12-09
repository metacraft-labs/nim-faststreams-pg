# SPDX-License-Identifier: Apache-2.0

## test_off_loop_pool_cancels_from_a_helper_thread: a connection opened off
## the loop sends its cancel requests from a helper thread, with
## `PQcancelBlocking` (src/faststreams_pg/core/cancel.nim, THE CANCEL), so
## that the CPU work of the cancel connection's handshake stays off the
## loop, as its own handshake's did.
##
## On PostgreSQL 17, over TCP, with the stand-in
## `FASTSTREAMS_PG_TEST_CANCEL_MS=600` (the thread that sends a cancel
## blocks for 600 ms first) set while each batch runs:
## 1. On std/asyncdispatch (cancel_asyncdispatch.nim), a pool that opens its
##    connections off the loop (`offLoopConnect`) lends a connection that
##    runs `SELECT pg_sleep(30)` with a deadline 200 ms away. The batch fails
##    with `PgDeadlineExceeded`; the drain's record says its cancel was sent
##    from a helper thread and completed, that it read the statement's
##    cancellation (57014), and that it kept the connection; the next batch
##    on the connection returns its own result; and while the cancel was
##    being sent, the loop's own timer kept firing (never more than 300 ms
##    late, half the stand-in's delay), a timing bound asserted only when
##    the host was quiet just before and just after (tests/helpers/quiet.nim)
##    and reported NOT MEASURED otherwise.
## 2. The control: the same on a pool that opens its connections on the
##    loop, whose cancel is sent on the loop: the drain's record says so,
##    and the stand-in held the loop's timer back by at least 500 ms, which
##    shows that the timer sees a loop the cancel blocks, so that case 1's
##    bound measures the loop and not the timer's own patience.
## 3. On chronos and on the blocking facade (cancel_chronos.nim,
##    cancel_blocking.nim), case 1 without the timer: the cancel was sent
##    from a helper thread and completed, the drain read 57014 and kept the
##    connection, and the next batch returns its own result.
##
## Vacuity guard: each connection of cases 1 and 3 was opened on a helper
## thread, and case 2's on the loop (`openedOffLoop`); case 2 is also the
## guard of case 1's bound.
##
## Falsifying mutation (`FASTSTREAMS_PG_TEST_CANCEL=cancel_on_loop`,
## private/test_switches.nim, a connection opened off the loop sends its
## cancel on the loop), run by this program in a child process: the
## helper-thread checks of cases 1 and 3 fail on every adapter, while case 2
## and the vacuity guard pass.
##
## Stand-ins: `FASTSTREAMS_PG_TEST_CANCEL_MS` stands in for the CPU work of
## a cancel connection's TLS handshake, at a size no host's noise can hide.
## Everything else is a real PostgreSQL.

import std/[asyncdispatch, exitprocs, tables, unittest]
import faststreams_pg/private/test_switches
import ../harness, ../helpers/[faults, quiet]
import ./cancel_scenarios, ./cancel_asyncdispatch, ./cancel_chronos,
  ./cancel_blocking

const
  ResponsiveWithinMs = 300.0 ## half the delay: a blocked loop is late by all of it
  BlockedAtLeastMs = 500.0

proc quietWindow(): LagMeter =
  ## The loop's timer over 300 ms of nothing else.
  result = startLagMeter()
  waitFor sleepAsync(300)
  result.stop()

proc vacuityName(a: string): string =
  a & ": vacuity: the connection was opened on a helper thread"
proc threadName(a: string): string =
  a & ": the cancel is sent from a helper thread, completes, and the drain keeps the connection"
const
  controlName = "asyncdispatch, the control: a connection opened on the loop sends its cancel on the loop, which the timer sees"
  timingName = "asyncdispatch: the loop's timer keeps firing while the cancel is sent from a helper thread (a timing bound)"

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let pg = h.target(h.cluster(17), tcp)
  let before = quietWindow()
  let offLoop = cancel_asyncdispatch.offLoopCancel(pg, true,
                                                   "t_cancel_offloop_1")
  let after = quietWindow()
  let onLoop = cancel_asyncdispatch.offLoopCancel(pg, false,
                                                  "t_cancel_offloop_2")
  let others = @[
    ("chronos", cancel_chronos.offLoopCancel(pg, true, "t_cancel_offloop_3c")),
    ("blocking", cancel_blocking.offLoopCancel(pg, true,
                                               "t_cancel_offloop_3b"))]
  echo "    1. ", offLoop
  echo "    2. ", onLoop
  for (a, s) in others: echo "    3. ", a, ": ", s
  echo "    quiet windows: ", before.describe, ", ", after.describe

  template checksOf(s: OffLoopSeen) =
    check s.raised.kind == "PgDeadlineExceeded"
    check s.drain.cancelOffLoop
    check s.drain.cancelSent and s.drain.cancelCompleted
    check s.drain.kept and s.drain.sqlState == "57014"
    check s.next == "next"

  suite "test_off_loop_pool_cancels_from_a_helper_thread":
    test vacuityName("asyncdispatch"):
      check offLoop.openedOffLoop
      check not onLoop.openedOffLoop
    test threadName("asyncdispatch"):
      checksOf(offLoop)
    test controlName:
      check onLoop.raised.kind == "PgDeadlineExceeded"
      check not onLoop.drain.cancelOffLoop
      check onLoop.drain.kept and onLoop.drain.sqlState == "57014"
      check onLoop.maxLateMs >= BlockedAtLeastMs
    test timingName:
      if not (before.quiet and after.quiet):
        echo "    NOT MEASURED: the host was not quiet (", before.describe,
             "; ", after.describe, ")"
        skip()
      else:
        check offLoop.maxLateMs < ResponsiveWithinMs
    for (a, s) in others:
      test vacuityName(a):
        check s.openedOffLoop
      test threadName(a):
        checksOf(s)
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  var mustFail = @[threadName("asyncdispatch")]
  var mustPass = @[controlName, vacuityName("asyncdispatch")]
  for a in ["chronos", "blocking"]:
    mustFail.add threadName(a)
    mustPass.add vacuityName(a)
  suite "test_off_loop_pool_cancels_from_a_helper_thread: falsifying mutation cancel_on_loop":
    let run = runChild({cancelSwitch: "cancel_on_loop"})
    test "the run with FASTSTREAMS_PG_TEST_CANCEL=cancel_on_loop reported its tests":
      checkpoint run.report
      check run.results.len > 0
    for name in mustFail:
      test "killed by cancel_on_loop: " & name:
        check run.results.hasKey(name)
        check not run.results.getOrDefault(name, true)
    for name in mustPass:
      test "still passes under cancel_on_loop: " & name:
        check run.results.getOrDefault(name, false)
