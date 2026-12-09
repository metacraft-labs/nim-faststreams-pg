# SPDX-License-Identifier: Apache-2.0

## test_drain_that_cannot_finish_closes_after_grace: a connection whose
## abandoned batch cannot be drained is closed at the end of its cancel
## grace period, counted as closed after a cancel, and replaced
## (src/faststreams_pg/core/cancel.nim, WHEN THE CONNECTION IS USED AGAIN).
##
## On each adapter (std/asyncdispatch, chronos and the blocking facade, each
## through its scenario module, cancel_asyncdispatch.nim, cancel_chronos.nim
## and cancel_blocking.nim),
## on PostgreSQL 17, through a relay to its TCP port: a pool of one
## connection with a cancel grace period of 500 ms. Its connection runs
## `SELECT pg_sleep(30)` with a deadline 200 ms away (400 ms on the blocking
## facade, whose observer runs on a thread of its own); once the server runs
## the statement, the relay stops relaying, as a network partition would, so
## that neither the cancel request nor the rest of the batch can get
## through. (The blocking facade's call returns only once the drain has
## ended.) The batch fails with `PgDeadlineExceeded`; at the
## end of the grace period the drain closes the connection, whose drain
## record says it was not kept, that the batch was not read to its end and
## the cancel did not complete within the grace period; and the pool counts
## it closed after a cancel and no longer draining. Released, it leaves the
## pool. Once the relay relays again, the pool's next `acquire` opens a new
## connection, which serves. The drain ends no sooner than 500 ms after the
## batch's deadline (asserted in every run), and on a quiet host
## (tests/helpers/quiet.nim; NOT MEASURED otherwise) less than 250 ms after
## that.
##
## Vacuity guard: an observer connection, directly to the server, sees the
## statement running before the relay stops, so the drain had a batch to
## read and a statement to cancel.
##
## Falsifying mutation (`FASTSTREAMS_PG_TEST_CANCEL=keep_after_grace`,
## private/test_switches.nim, the drain keeps a connection whose grace
## period ended), run by this program in a child process: the connection
## stays open and uncounted, and the closing test fails, while the vacuity
## guard and the deadline pass.
##
## Stand-ins: the relay (tests/helpers/relay.nim) stands for the network
## between the library and the server, which no test can partition on cue;
## it relays bytes unchanged until it stops. Everything else is a real
## PostgreSQL.

import std/[asyncdispatch, exitprocs, strutils, tables, unittest]
import faststreams_pg/private/test_switches
import ../harness, ../helpers/[faults, quiet, relay]
import ./cancel_scenarios, ./cancel_asyncdispatch, ./cancel_chronos,
  ./cancel_blocking

type AdapterRuns = object
  name: string
  grace: proc (relayTarget, observerTarget: string; r: Relay;
               tag: string): GraceSeen {.nimcall.}

proc adapters(): seq[AdapterRuns] =
  @[AdapterRuns(name: "asyncdispatch", grace: cancel_asyncdispatch.grace),
    AdapterRuns(name: "chronos", grace: cancel_chronos.grace),
    AdapterRuns(name: "blocking", grace: cancel_blocking.grace)]

proc quietWindow(): LagMeter =
  ## The loop's timer over 300 ms of nothing else.
  result = startLagMeter()
  waitFor sleepAsync(300)
  result.stop()

proc vacuityName(a: string): string =
  a & ": vacuity: the server ran the statement before the partition"
proc deadlineName(a: string): string =
  a & ": the batch fails with PgDeadlineExceeded"
proc closedName(a: string): string =
  a & ": the drain that cannot end closes the connection at the end of the grace period"
proc replacedName(a: string): string =
  a & ": the pool replaces the connection"
proc timingName(a: string): string =
  a & ": the drain ends within 250 ms after the grace period (a timing bound)"

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let pg = h.target(h.cluster(17), tcp)
  for a in adapters():
    let r = startRelay(h.cluster(17).port)
    let before = quietWindow()
    let seen = a.grace("host=127.0.0.1 port=" & $r.port & " dbname=postgres " &
                       "user=postgres sslmode=disable gssencmode=disable", pg,
                       r, "t_cancel_grace_" & a.name)
    let after = quietWindow()
    r.stop()
    echo "    ", a.name, ": ", seen, "; quiet windows: ", before.describe, ", ",
         after.describe
    suite "test_drain_that_cannot_finish_closes_after_grace: " & a.name:
      test vacuityName(a.name):
        check seen.activeBefore
      test deadlineName(a.name):
        check seen.raised.kind == "PgDeadlineExceeded"
      test closedName(a.name):
        check seen.closed
        check seen.drain.ended and not seen.drain.kept
        check seen.drain.cancelSent and not seen.drain.cancelCompleted
        check "within the cancel grace period of 500 ms" in seen.drain.reason
        check seen.closedAfterMs >= 500.0
        check seen.statsAfter.closedAfterCancel == 1
        check seen.statsAfter.draining == 0
        check seen.statsAfter.open == 0
      test replacedName(a.name):
        check seen.replaced
      test timingName(a.name):
        if not (before.quiet and after.quiet):
          echo "    NOT MEASURED: the host was not quiet (", before.describe,
               "; ", after.describe, ")"
          skip()
        else:
          check seen.closedAfterMs < 750.0
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  var mustFail, mustPass: seq[string]
  for a in adapters():
    mustFail.add closedName(a.name)
    mustPass.add [vacuityName(a.name), deadlineName(a.name)]
  suite "test_drain_that_cannot_finish_closes_after_grace: falsifying mutation keep_after_grace":
    let run = runChild({cancelSwitch: "keep_after_grace"})
    test "the run with FASTSTREAMS_PG_TEST_CANCEL=keep_after_grace reported its tests":
      checkpoint run.report
      check run.results.len > 0
    for name in mustFail:
      test "killed by keep_after_grace: " & name:
        check run.results.hasKey(name)
        check not run.results.getOrDefault(name, true)
    for name in mustPass:
      test "still passes under keep_after_grace: " & name:
        check run.results.getOrDefault(name, false)
