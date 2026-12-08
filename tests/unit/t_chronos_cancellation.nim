# SPDX-License-Identifier: Apache-2.0

## test_chronos_cancellation_leaves_nothing_behind: cancelling a future of
## the chronos adapter (src/faststreams_pg/chronos.nim, CANCELLATION) ends it
## as cancelled at once, and leaves no connection, socket or count behind.
## What every adapter does alike, chronos included, is the conformance
## suite's (tests/conformance/).
##
## On PostgreSQL 17 and against a stand-in server that never answers:
## 1. A BATCH: a pooled connection's `SELECT pg_sleep(5)` is cancelled once
##    the server runs it. The future ends cancelled while the server still
##    runs the statement, so the cancellation did not wait for the batch; the
##    connection is closed, since the library cannot yet cancel the batch on
##    the server and read the rest of it; and the pool, given it back,
##    closes it and lends a new connection that serves.
## 2. A HANDSHAKE ON THE LOOP, to the stand-in: cancelled once the stand-in
##    has accepted it, it ends cancelled and the stand-in sees its connection
##    closed.
## 3. A HANDSHAKE ON A HELPER THREAD, delayed by the stand-in
##    `FASTSTREAMS_PG_TEST_HANDSHAKE_MS=800`: cancelled before the thread
##    connects, it ends cancelled, and the connection the thread then opens
##    to PostgreSQL is closed when it arrives (no backend with its
##    `application_name` is left).
## 4. AN ACQUIRE that waits on a full pool of one is cancelled, and in the
##    same turn of the loop, before the cancellation reaches it, a release
##    hands it the pool's connection: the acquire ends cancelled, and the
##    connection is back in the pool, idle, and serves the next acquire.
## 5. AN ACQUIRE THAT OPENS A CONNECTION, on an on-demand pool whose target
##    is the stand-in: cancelled while its handshake waits, it ends
##    cancelled, the pool counts no handshake in progress and nothing open,
##    and the stand-in sees the connection closed: the pool's handshake
##    procedure was unwound, not dropped.
## The module also declares a procedure that awaits `connectPg` under
## chronos's `raises: [PgError, CancelledError]`: it builds only while
## `connectPg` declares no more than the library's errors.
##
## Vacuity guards: in 1 the server ran the statement before the cancel; in 2
## and 5 the stand-in accepted the connection before the cancel; in 3 the
## same handshake, not cancelled, opens under the same delay; in 4 a
## release does hand its connection to a caller waiting in `acquire`, the
## same connection, when nothing cancels it.
##
## Falsifying mutations (`FASTSTREAMS_PG_TEST_CHRONOS`,
## private/test_switches.nim), each run by this program in a child process
## of its own: `keep_batch` (a cancelled batch is left in flight) fails 1's
## closed connection; `keep_handshake` (a connection being opened on the
## loop is left open) fails 2, and 5, whose handshake also runs on the
## loop; `keep_late` (a connection a helper thread
## delivers after its caller left is left open) fails 3; `lose_delivered`
## (a connection handed to a cancelled acquire is dropped) fails 4; and
## `no_unwind` (a procedure is dropped where it waits) fails 5. Each leaves
## the other scenarios passing.
##
## Stand-ins: the stand-in server (tests/helpers/standin_server.nim) stands
## in for a server that accepts a connection and never answers, which keeps
## a handshake waiting for as long as the test needs, and reports when its
## client closes the connection. `FASTSTREAMS_PG_TEST_HANDSHAKE_MS` stands in
## for a slow handshake. Everything else runs on a real PostgreSQL.

import std/[exitprocs, os, strutils, tables, unittest]
import pkg/chronos
import faststreams_pg/chronos
import faststreams_pg/private/test_switches
import ../harness, ../helpers/[faults, standin_server]

proc libraryErrorsOnly(target: string) {.async: (raises: [PgError,
    CancelledError]).} =
  ## Builds only while `connectPg` declares no more than the library's
  ## errors (module header).
  let c = await connectPg(target, session)
  c.close()

proc eventually(cond: proc (): bool; seconds: float): bool =
  ## Runs the loop until `cond` holds, for at most `seconds`.
  for _ in 1 .. int(seconds * 20):
    if cond(): return true
    waitFor sleepAsync(50.milliseconds)
  cond()

proc stateOf(observer: PgConnection; pid: int): string =
  ## What `pg_stat_activity` says the backend `pid` is doing; "gone" when it
  ## has no row.
  let r = waitFor observer.query(statement("SELECT coalesce((SELECT state " &
      "FROM pg_stat_activity WHERE pid = $1), 'gone')", [Int4Oid]),
      [param(pid)])
  r.rows[0].values[0].get

proc backends(observer: PgConnection; app: string): int =
  let r = waitFor observer.query(statement("SELECT count(*)::int4 FROM " &
      "pg_stat_activity WHERE application_name = $1", [TextOid]), [param(app)])
  parseInt(r.rows[0].values[0].get)

proc serves(c: PgConnection): bool =
  (waitFor c.query("SELECT 'served'")).rows[0].values[0] == some("served")

const
  lateApp = "faststreams_pg_chronos_late"
  batchRan = "1. vacuity: the server ran the statement"
  batchAtOnce = "1. a cancelled batch ends cancelled while the server still runs it"
  batchClosed = "1. a cancelled batch's connection is closed, and its pool replaces it"
  onLoopClosed = "2. a cancelled handshake on the loop closes its connection"
  offLoopControl = "3. vacuity: a handshake on a helper thread opens under the delay"
  offLoopClosed = "3. a connection a helper thread delivers after its caller left is closed"
  handoverControl = "4. vacuity: a release hands its connection to a caller waiting in acquire"
  handoverKept = "4. an acquire cancelled in the turn a release hands it a connection gives it back"
  unwound = "5. a cancelled acquire unwinds its pool's handshake"

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let pg = h.target(h.cluster(17), tcp)
  waitFor libraryErrorsOnly(pg)
  let observer = waitFor connectPg(pg, session)
  let silentServer = startStandIn(silent, holdMs = 10_000)

  # 1. A batch.
  let p1 = newPgPool("chronos-batch", pg, session, maxSize = 1)
  waitFor p1.start()
  let c1 = waitFor p1.acquire()
  let pid = c1.backendPid
  let running = c1.runBatch(@[item(statement("SELECT pg_sleep(5)"))])
  let ran = eventually(proc (): bool = observer.stateOf(pid) == "active", 5.0)
  waitFor running.cancelAndWait()
  let stateAfter = observer.stateOf(pid)
  let batchCancelled = running.cancelled()
  let c1Open = c1.isOpen
  p1.release(c1)
  let afterRelease = (open: p1.open, idle: p1.idleCount)
  let c1b = waitFor p1.acquire()
  let replaced = c1b.backendPid != pid and c1b.serves
  p1.release(c1b)
  p1.close()
  echo "    1. state before the cancel ran ", ran, ", after ", stateAfter,
       "; cancelled ", batchCancelled, "; still open ", c1Open,
       "; after release ", afterRelease, "; replaced ", replaced

  # 2. A handshake on the loop.
  let opening = connectPg(silentServer.target, session, timeoutMs = 10_000)
  let accepted = eventually(proc (): bool = silentServer.accepts == 1, 5.0)
  waitFor opening.cancelAndWait()
  let onLoopCancelled = opening.cancelled()
  let closedByClient = eventually(proc (): bool =
    silentServer.peerClosed == 1, 3.0)
  echo "    2. accepted ", accepted, "; cancelled ", onLoopCancelled,
       "; closed by the client ", closedByClient

  # 3. A handshake on a helper thread.
  putEnv(handshakeDelaySwitch, "800")
  var controlOpened = false
  try:
    let control = waitFor connectPg(pg & " application_name=" & lateApp &
                                    "_control", session, offLoop = true)
    controlOpened = control.openedOffLoop and control.serves
    control.close()
  except CatchableError as e:
    echo "    3. the control failed: ", e.msg
  let late = connectPg(pg & " application_name=" & lateApp, session,
                       offLoop = true)
  waitFor sleepAsync(100.milliseconds)
  waitFor late.cancelAndWait()
  delEnv(handshakeDelaySwitch)
  let offLoopCancelled = late.cancelled()
  waitFor sleepAsync(1500.milliseconds) # the thread connects about 0.8 s in
  let lateGone = eventually(proc (): bool = observer.backends(lateApp) == 0,
                            3.0)
  echo "    3. control opened ", controlOpened, "; cancelled ",
       offLoopCancelled, "; late connection gone ", lateGone

  # 4. An acquire cancelled in the turn a release hands it a connection.
  let p4 = newPgPool("chronos-handover", pg, session, maxSize = 1)
  waitFor p4.start()
  var handedOver = false
  block:
    let held = waitFor p4.acquire()
    let heldPid = held.backendPid
    let waiting = p4.acquire()
    p4.release(held)
    let got = waitFor waiting
    handedOver = got.backendPid == heldPid
    p4.release(got)
  let held = waitFor p4.acquire()
  let waiting = p4.acquire() # waits: the pool's one connection is lent
  waiting.cancelSoon() # reaches it at the loop's next turn...
  p4.release(held) # ...in which this release has handed it `held`
  discard eventually(proc (): bool = waiting.finished, 2.0)
  let handover = (cancelled: waiting.cancelled(), open: p4.open,
                  idle: p4.idleCount)
  var servedAfter = false
  try:
    let again = waitFor p4.acquire()
    servedAfter = again.serves
    p4.release(again)
  except CatchableError as e:
    echo "    4. the next acquire failed: ", e.msg
  p4.close()
  echo "    4. handed over ", handedOver, "; after the cancel ", handover,
       "; served after ", servedAfter

  # 5. An acquire that opens a connection.
  let p5 = newPgPool("chronos-unwind", silentServer.target, session,
                     maxSize = 2)
  p5.started = true # skips the self-test, which needs a real server: acquire is under test
  let acquiring = p5.acquire()
  let reached = eventually(proc (): bool = silentServer.accepts == 2, 5.0)
  waitFor acquiring.cancelAndWait()
  let unwinding = (cancelled: acquiring.cancelled(),
                   handshaking: p5.handshaking, open: p5.open)
  let closedToo = eventually(proc (): bool = silentServer.peerClosed == 2, 3.0)
  echo "    5. reached ", reached, "; after the cancel ", unwinding,
       "; closed ", closedToo

  silentServer.stop()
  observer.close()

  suite "test_chronos_cancellation_leaves_nothing_behind":
    test batchRan:
      check ran
    test batchAtOnce:
      check batchCancelled
      check stateAfter == "active"
    test batchClosed:
      check not c1Open
      check afterRelease == (open: 0, idle: 0)
      check replaced
    test onLoopClosed:
      check accepted and onLoopCancelled
      check closedByClient
    test offLoopControl:
      check controlOpened
    test offLoopClosed:
      check offLoopCancelled
      check lateGone
    test handoverControl:
      check handedOver
    test handoverKept:
      check handover == (cancelled: true, open: 1, idle: 1)
      check servedAfter
    test unwound:
      check reached
      check unwinding == (cancelled: true, handshaking: 0, open: 0)
      check closedToo
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  type Fault = object
    name: string
    mustFail: seq[string] ## the tests the fault must break
    mustPass: seq[string] ## tests that show the faulty run did run its cases

  let all = @[batchRan, batchAtOnce, batchClosed, onLoopClosed,
              offLoopControl, offLoopClosed, handoverControl, handoverKept,
              unwound]
  proc without(names: seq[string]; dropped: varargs[string]): seq[string] =
    for n in names:
      if n notin dropped: result.add n

  let faultRuns = [
    Fault(name: "keep_batch", mustFail: @[batchClosed],
          mustPass: all.without(batchClosed)),
    Fault(name: "keep_handshake", mustFail: @[onLoopClosed, unwound],
          mustPass: all.without(onLoopClosed, unwound)),
    Fault(name: "keep_late", mustFail: @[offLoopClosed],
          mustPass: all.without(offLoopClosed)),
    Fault(name: "lose_delivered", mustFail: @[handoverKept],
          mustPass: all.without(handoverKept)),
    Fault(name: "no_unwind", mustFail: @[unwound],
          mustPass: all.without(unwound))]

  for fault in faultRuns:
    suite "test_chronos_cancellation_leaves_nothing_behind: falsifying mutation " &
        fault.name:
      let run = runChild({chronosSwitch: fault.name})
      test "the run with FASTSTREAMS_PG_TEST_CHRONOS=" & fault.name & " reported its tests":
        checkpoint run.report
        check run.results.len > 0
      for name in fault.mustFail:
        test "killed by " & fault.name & ": " & name:
          check run.results.hasKey(name)
          check not run.results.getOrDefault(name, true)
      for name in fault.mustPass:
        test "still passes under " & fault.name & ": " & name:
          check run.results.getOrDefault(name, false)
