# SPDX-License-Identifier: Apache-2.0

## test_close_from_another_task_fails_the_waiting_batch: a connection that
## other code of the thread closes while a batch on it waits for the server
## fails that batch at once with `PgConnectionError` (08003), and leaves
## nothing of its socket registered with the event loop
## (src/faststreams_pg/core/connection.nim, CLOSING A CONNECTION).
##
## On PostgreSQL 17 directly, on std/asyncdispatch and on chronos
## (cancel_asyncdispatch.nim, cancel_chronos.nim): a connection runs a
## batch, without a deadline, of `SELECT pg_sleep(30)`; once an observer
## connection sees the server run it, another task of the loop (the
## scenario's own code, between two turns of the loop) closes the
## connection. The batch's future fails with `PgConnectionError`, SQLSTATE
## 08003, saying that the connection was closed while the operation waited;
## the connection is closed; and the next connection opened, which gets the
## closed socket's descriptor number (tests/integration/descriptors.nim),
## is registered with the same loop and serves. On a quiet host
## (tests/helpers/quiet.nim; NOT MEASURED otherwise), each batch fails
## within 100 ms of the close.
##
## The blocking facade has no other task to close a connection during a
## call, and refuses a close from another thread (`PgUsageError`,
## tests/unit/t_ownership_guard.nim). Its own code can close it from a
## notification handler while `pumpNotifications` waits
## (cancel_blocking.nim): two notifications arrive, and the first handler
## closes the connection. The wait returns, having run that handler once
## and no handler after the close; the connection is closed; and a later
## wait for notifications fails with 08003.
##
## Vacuity guards: the server ran the batch's statement, and the batch was
## in flight, its future pending, when the connection was closed; the
## closed socket's number did go to the next connection; and the handler
## that closes the connection did run.
##
## Falsifying mutation (`FASTSTREAMS_PG_TEST_CANCEL=close_strands_batch`,
## private/test_switches.nim), run by this program in a child process of
## its own with a timeout: a close leaves a waiting batch as it is. On
## std/asyncdispatch its wait is never woken, and the batch's future has
## not ended 5 s after the close; on chronos the batch reads the closed
## connection as a lost one, 08006. Both batch cases fail; the vacuity
## guards, the next connection's and the blocking facade's cases pass.
##
## Stand-ins: none. A real PostgreSQL; `pg_sleep` stands for a slow
## statement.

import std/[asyncdispatch, exitprocs, strutils, tables, unittest]
import faststreams_pg/private/test_switches
import ../harness, ../helpers/[faults, quiet]
import ./cancel_scenarios, ./cancel_asyncdispatch, ./cancel_chronos,
  ./cancel_blocking

const
  faultRunMs = 120_000 ## how long the fault run of this program may take

proc endsName(adapter: string): string =
  adapter & ": the waiting batch fails at once with PgConnectionError 08003"
proc nextName(adapter: string): string =
  adapter & ": the closed socket's number serves the next connection on the same loop"
proc vacuityName(adapter: string): string =
  adapter & ": vacuity: the batch was in flight, and the server ran it, at the close"
const
  handlerName = "blocking: a notification handler closes the connection: the wait returns, and runs no handler after the close"
  handlerVacuityName = "blocking: vacuity: the handler that closes the connection ran"
  timingName = "each batch fails within 100 ms of the close (a timing bound)"

proc quietWindow(): LagMeter =
  ## The loop's timer over 300 ms of nothing else.
  result = startLagMeter()
  waitFor sleepAsync(300)
  result.stop()

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let pg = h.target(h.cluster(17), tcp)
  let before = quietWindow()
  let runs = @[
    ("asyncdispatch", cancel_asyncdispatch.closedFromAnotherTask(pg,
        "t_close_in_flight_a")),
    ("chronos", cancel_chronos.closedFromAnotherTask(pg,
        "t_close_in_flight_c"))]
  let after = quietWindow()
  for (a, s) in runs: echo "    ", a, ": ", s
  let handler = closedFromHandler(pg, "t_close_in_flight_b")
  echo "    blocking, a handler that closes: ", handler
  echo "    quiet windows: ", before.describe, ", ", after.describe

  suite "test_close_from_another_task_fails_the_waiting_batch":
    for (a, s) in runs:
      test endsName(a):
        check s.raised.kind == "PgConnectionError"
        check s.raised.sqlState == "08003"
        check "closed while an operation on it waited" in s.raised.msg
        check s.closed
      test nextName(a):
        check s.reused
        check s.serves
      test vacuityName(a):
        check s.pid > 0
        check s.waiting
    test timingName:
      if not (before.quiet and after.quiet):
        echo "    NOT MEASURED: the host was not quiet (", before.describe,
             "; ", after.describe, ")"
        skip()
      else:
        for (a, s) in runs:
          checkpoint a
          check s.endedAfterMs >= 0.0 and s.endedAfterMs < 100.0
    test handlerName:
      check handler.pumped.kind == ""
      check handler.returned
      check handler.firstCalls == 1
      check handler.laterCalls == 0
      check handler.closed
      check handler.nextWait.kind == "PgConnectionError"
      check handler.nextWait.sqlState == "08003"
    test handlerVacuityName:
      check handler.firstCalls >= 1
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  let fault = "close_strands_batch"
  suite "test_close_from_another_task_fails_the_waiting_batch: falsifying mutation " &
      fault:
    let run = runChild({cancelSwitch: fault}, timeoutMs = faultRunMs)
    test "the run with FASTSTREAMS_PG_TEST_CANCEL=" & fault & " reported its tests":
      checkpoint run.report
      check run.results.len > 0
      check not run.timedOut
    for name in [endsName("asyncdispatch"), endsName("chronos")]:
      test "killed by " & fault & ": " & name:
        check run.results.hasKey(name)
        check not run.results.getOrDefault(name, true)
    for name in [vacuityName("asyncdispatch"), vacuityName("chronos"),
                 nextName("asyncdispatch"), nextName("chronos"), handlerName,
                 handlerVacuityName]:
      test "still passes under " & fault & ": " & name:
        check run.results.getOrDefault(name, false)
