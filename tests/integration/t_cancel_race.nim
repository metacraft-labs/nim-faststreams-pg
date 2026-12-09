# SPDX-License-Identifier: Apache-2.0

## test_late_cancel_never_cancels_the_next_client: a deadline that races the
## end of its batch never lets the batch's cancel request reach the next
## statement on the same server connection, through PgBouncer or directly
## (src/faststreams_pg/core/cancel.nim, WHEN THE CONNECTION IS USED AGAIN).
##
## Why it can happen at all: a cancel request names a server process, not a
## statement, and travels over a connection of its own, so it can reach the
## server after the statement it was meant for has ended, while the
## process runs another one. The library therefore uses a connection again
## only once libpq has reported the cancel complete, which it does once the
## server has closed the cancel connection, having acted on it, and once
## the batch has been read up to its Sync; PostgreSQL discards a cancel that
## finds the process waiting for a command
## (https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-CANCELING-REQUESTS).
##
## On PostgreSQL 17, on the std/asyncdispatch adapter (cancel_asyncdispatch.nim;
## the cancel and the drain are the core's, the same on every adapter), with
## a client A that is a pool of one connection whose batch sleeps 20 ms.
## Its duration is first measured with no deadline (the median of ten
## runs); in each of 200 iterations A's deadline is then drawn between 0.4
## and 1.2 times that duration, so that it passes sometimes before the
## server has finished, sometimes after, and sometimes while the results
## are on their way.
## P. Through a PgBouncer instance whose pool holds ONE server connection
##    (`default_pool_size = 1`, transaction pooling, `txUnnamed`), another
##    client B starts a statement that sleeps 200 ms a moment after A's
##    batch was sent; PgBouncer queues it until A's transaction ends and
##    then runs it on the same server connection.
## D. Directly, where the next statement on the server process is A's own,
##    started as soon as A's batch has ended (while it drains, after a
##    deadline), and sleeping 50 ms.
## In every iteration of each: A's batch either returns its own result, or
## fails with `PgDeadlineExceeded` and its drain keeps the connection; the
## next statement returns its own result, never 57014; and A's next batch,
## with a deadline of 5 s, returns its own result, so the pool never sticks.
##
## Vacuity guards: in at least a fifth of the iterations of each scenario,
## a cancel was sent while A's batch was in flight, so the race was run;
## and in P every statement that reported its server process (A's that
## returned, and all of B's) ran on one and the same, so B's statements did
## run on the server connection A's cancels were meant for.
##
## Negative control: through the same PgBouncer, after A's batch has
## returned the server process it ran on, B starts a statement that sleeps
## 1 s on that same process, and an observer connected directly to the
## server sends `pg_cancel_backend` of A's process: B's statement fails
## with 57014. So a cancel of A's that reached the server connection late
## would show in B's results.
##
## Falsifying mutation (`FASTSTREAMS_PG_TEST_CANCEL=cancel_unawaited`,
## private/test_switches.nim, run by this program in a child process of its
## own): every cancel is sent from a helper thread and counts as complete
## as soon as the thread has started, so the drain keeps the connection
## once the batch has been read to its end, while the cancel request may
## still be on its way. In D the late cancel then reaches A's next
## statement in some iterations, which fails with 57014. Through PgBouncer
## the same fault need not show: PgBouncer forwards a cancel only to the
## server connection its client holds at that moment, and A has given it
## up by then; this test does not assert either way there.
##
## Stand-ins: none. Real PostgreSQL and PgBouncer; `pg_sleep` stands for
## the statements' work.

import std/[exitprocs, monotimes, sequtils, strutils, tables, unittest]
import faststreams_pg/core/surface
import faststreams_pg/private/test_switches
import ../harness, ../helpers/faults
import ./cancel_scenarios, ./cancel_asyncdispatch

const
  iterations = 200
  oneServer = BouncerSpec(name: "one", maxPreparedStatements: 0, poolSize: 1)

# The tests' names, the same in every run.
proc vacuityName(s: string): string =
  s & ": vacuity: at least a fifth of the iterations sent a cancel while A's batch was in flight"
proc oneServerName(): string =
  "P: vacuity: every statement ran on the one server connection"
proc outcomeName(s: string): string =
  s & ": each batch of A returns its result, or fails at its deadline and its drain keeps the connection"
proc nextName(s: string): string =
  s & ": the next statement on the server connection is never cancelled"
proc afterName(s: string): string =
  s & ": A's next batch returns its own result in every iteration"
const controlName = "negative control: pg_cancel_backend of A's server process cancels the next client's statement"

proc summary(r: RaceSeen): string =
  var returned, deadlines, cancels, nextCancelled: int
  for it in r.iterations:
    if it.aPid > 0: inc returned
    elif it.aValue.startsWith("raised PgDeadlineExceeded"): inc deadlines
    if it.cancelSent: inc cancels
    if "57014" in it.next: inc nextCancelled
  "A's batch measured at " & formatFloat(r.calibratedMs, ffDecimal, 2) &
    " ms; " & $r.iterations.len & " iterations: " & $returned &
    " returned, " & $deadlines & " at their deadline, " & $cancels &
    " cancels sent, " & $nextCancelled & " next statements cancelled"

proc firstBad(r: RaceSeen; ok: proc (i: int; it: RaceIteration): bool): string =
  ## The first iteration that `ok` rejects, described; "" when none.
  for i, it in r.iterations:
    if not ok(i, it): return "iteration " & $i & ": " & $it

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[oneServer]
var h = startHarness(cfg)
try:
  let direct = h.target(h.cluster(17), tcp)
  let bouncer = h.target(h.bouncer(oneServer.name), poolDatabase(17), tcp)
  let seed = getMonoTime().ticks
  echo "    seed ", seed
  let p = cancelRace(bouncer, txUnnamed, bouncer, iterations, seed)
  echo "    P: ", p.summary
  let d = cancelRace(direct, session, "", iterations, seed + 1)
  echo "    D: ", d.summary
  let control = raceControl(bouncer, txUnnamed, bouncer, direct,
                            "t_cancel_race_control")
  echo "    control: ", control

  suite "test_late_cancel_never_cancels_the_next_client":
    for (name, r) in [("P", p), ("D", d)]:
      test vacuityName(name):
        var cancels = 0
        for it in r.iterations:
          if it.cancelSent: inc cancels
        check r.iterations.len == iterations
        check cancels * 5 >= iterations
      test outcomeName(name):
        let bad = r.firstBad(proc (i: int; it: RaceIteration): bool =
          it.aPid > 0 or (it.aValue.startsWith("raised PgDeadlineExceeded") and
                          it.drain.ended and it.drain.kept))
        checkpoint bad
        check bad == ""
      test nextName(name):
        let bad = r.firstBad(proc (i: int; it: RaceIteration): bool =
          it.nextPid > 0)
        checkpoint bad
        check bad == ""
      test afterName(name):
        let bad = r.firstBad(proc (i: int; it: RaceIteration): bool =
          it.after == "after " & $i)
        checkpoint bad
        check bad == ""
    test oneServerName():
      var pids: seq[int]
      for it in p.iterations:
        if it.aPid > 0: pids.add it.aPid
        if it.nextPid > 0: pids.add it.nextPid
      check pids.len >= iterations
      check pids.len > 0 and pids.allIt(it == pids[0])
    test controlName:
      check control.pid > 0
      check control.nextPid == control.pid
      check control.cancelled == "true"
      check control.nextRaised.kind == "PgServerError"
      check control.nextRaised.sqlState == "57014"
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  const fault = "cancel_unawaited"
  let mustFail = @[nextName("D")]
  let mustPass = @[vacuityName("P"), vacuityName("D"), oneServerName(),
                   controlName]
  suite "test_late_cancel_never_cancels_the_next_client: falsifying mutation " &
      fault:
    let run = runChild({cancelSwitch: fault})
    test "the run with FASTSTREAMS_PG_TEST_CANCEL=" & fault & " reported its tests":
      checkpoint run.report
      check run.results.len > 0
    for name in mustFail:
      test "killed by " & fault & ": " & name:
        check run.results.hasKey(name)
        check not run.results.getOrDefault(name, true)
    for name in mustPass:
      test "still passes under " & fault & ": " & name:
        check run.results.getOrDefault(name, false)
