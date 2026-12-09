# SPDX-License-Identifier: Apache-2.0

## test_chronos_cancellation_leaves_nothing_behind: cancelling a future of
## the chronos adapter (src/faststreams_pg/chronos.nim, CANCELLATION) ends it
## as cancelled at once, and leaves no connection, socket or count behind.
## What every adapter does alike, chronos included, is the conformance
## suite's (tests/conformance/).
##
## On PostgreSQL 17 and against a stand-in server that never answers:
## 1. A BATCH: a pooled connection's `SELECT pg_sleep(5)` is cancelled once
##    the server runs it. The future ends cancelled while the connection
##    still drains, so the cancellation did not wait for the cancel and the
##    drain that follow it; the batch is cancelled on the server and read to
##    its end (the drain reads 57014 and keeps the connection), and the
##    server process is idle afterwards; and the pool, given the connection
##    back while it drains, takes it back once the drain has ended, and
##    lends that same connection, which serves.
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
## 6. A WARM POOL'S REFILL, which nothing in the library cancels yet,
##    cancelled through the adapter's test hook (`runningRefill`, test
##    builds only), on pools of one connection: a. while it opens a
##    replacement on the stand-in, whose handshake waits; b. while it waits
##    after a failed replacement, against a stand-in that refuses every
##    connection, with a `sleeper` that never ends. Each time the refill
##    ends, without retrying: nothing is counted open or in a handshake,
##    the cancellation is not counted as a failed replacement (b keeps the
##    one real failure), and a later `refill` runs, so the pool does not
##    take itself to be refilling still.
## The module also declares a procedure that awaits `connectPg` under
## chronos's `raises: [PgError, CancelledError]`: it builds only while
## `connectPg` declares no more than the library's errors.
##
## Vacuity guards: in 1 the server ran the statement before the cancel, and
## the pool held the connection out while it drained; in 2
## and 5 the stand-in accepted the connection before the cancel; in 3 the
## same handshake, not cancelled, opens under the same delay; in 4 a
## release does hand its connection to a caller waiting in `acquire`, the
## same connection, when nothing cancels it; in 6a the stand-in accepted the
## replacement's connection before the cancel, and in 6b the refill had
## failed once and was waiting in the sleeper.
##
## Falsifying mutations (`FASTSTREAMS_PG_TEST_CHRONOS`,
## private/test_switches.nim), each run by this program in a child process
## of its own: `keep_batch` (a cancelled batch is left in flight, neither
## cancelled nor drained) fails 1's drain and its connection's return;
## `keep_handshake` (a connection being opened on the
## loop is left open) fails 2, and 5, whose handshake also runs on the
## loop; `keep_late` (a connection a helper thread
## delivers after its caller left is left open) fails 3; `lose_delivered`
## (a connection handed to a cancelled acquire is dropped) fails 4; and
## `no_unwind` (a procedure is dropped where it waits) fails 5, and 6, whose
## refill is left counted and running. And
## `FASTSTREAMS_PG_TEST_POOL=retry_cancelled` (the refill retries the
## cancellation like a failed replacement, which the adapter answers at
## once, so that it would spin forever but for the fault's cap of 16
## retries) fails 6. Each leaves the other scenarios passing.
##
## Stand-ins: the stand-in server (tests/helpers/standin_server.nim) stands
## in for a server that accepts a connection and never answers, which keeps
## a handshake waiting for as long as the test needs, and reports when its
## client closes the connection, and for one that refuses every connection
## (6b), which fails a replacement on cue. `FASTSTREAMS_PG_TEST_HANDSHAKE_MS`
## stands in for a slow handshake, and 6b's sleeper replaces only the clock
## the refill waits on, which a pool takes as a parameter for tests.
## Everything else runs on a real PostgreSQL.

import std/[exitprocs, os, strutils, tables, unittest]
import pkg/chronos
import faststreams_pg/chronos
import faststreams_pg/core/connection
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
  batchAtOnce = "1. a cancelled batch ends cancelled while its connection still drains"
  batchDrained = "1. a cancelled batch is cancelled on the server and drained, and its connection reused"
  onLoopClosed = "2. a cancelled handshake on the loop closes its connection"
  offLoopControl = "3. vacuity: a handshake on a helper thread opens under the delay"
  offLoopClosed = "3. a connection a helper thread delivers after its caller left is closed"
  handoverControl = "4. vacuity: a release hands its connection to a caller waiting in acquire"
  handoverKept = "4. an acquire cancelled in the turn a release hands it a connection gives it back"
  unwound = "5. a cancelled acquire unwinds its pool's handshake"
  refillOpened = "6a. vacuity: the refill was opening a replacement when it was cancelled"
  refillOpening = "6a. a refill cancelled while it opens a replacement ends, and leaves no count"
  refillWaited = "6b. vacuity: the refill had failed once and waited when it was cancelled"
  refillWaiting = "6b. a refill cancelled while it waits after a failure ends, and leaves no count"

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
  let batchCancelled = running.cancelled()
  let drainingAtCancel = c1.draining
  p1.release(c1) # while it drains: the pool takes it back once drained
  let atRelease = (open: p1.open, idle: p1.idleCount)
  let backInPool = eventually(proc (): bool = p1.idleCount == 1, 5.0)
  let drained = c1.lastDrain
  let stateAfter = observer.stateOf(pid)
  let c1b = waitFor p1.acquire()
  let reused = c1b == c1 and c1b.backendPid == pid and c1b.serves
  p1.release(c1b)
  p1.close()
  echo "    1. state before the cancel ran ", ran, "; cancelled ",
       batchCancelled, "; draining ", drainingAtCancel, "; at release ",
       atRelease, "; back in the pool ", backInPool, "; drain ", drained,
       "; state after ", stateAfter, "; reused ", reused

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

  # 6a. A refill cancelled while it opens a replacement.
  let p6 = newPgPool("chronos-refill-open", silentServer.target, session,
                     maxSize = 1, warm = true)
  p6.started = true # skips the self-test, which needs a real server: the refill is under test
  let accepted6 = silentServer.accepts
  p6.refill()
  let opening6 = eventually(proc (): bool =
    silentServer.accepts == accepted6 + 1, 5.0)
  let refill6 = p6.runningRefill()
  waitFor refill6.cancelAndWait()
  let afterOpening = (ended: refill6.finished, open: p6.open,
                      handshaking: p6.handshaking, failures: p6.refillFailures)
  p6.refill() # runs, unless the pool takes itself to be refilling still
  let again6 = eventually(proc (): bool =
    silentServer.accepts == accepted6 + 2, 5.0)
  waitFor p6.runningRefill().cancelAndWait()
  p6.close()
  echo "    6a. opening ", opening6, "; after the cancel ", afterOpening,
       "; a later refill ran ", again6

  # 6b. A refill cancelled while it waits after a failed replacement.
  let refusingServer = startStandIn(refusing)
  let p7 = newPgPool("chronos-refill-wait", refusingServer.target, session,
                     maxSize = 1, warm = true)
  p7.started = true # as in 6a
  var waits = 0
  p7.sleeper = proc (ms: int): Future[void].Raising([CancelledError]) {.
      closure, gcsafe, raises: [].} =
    {.cast(gcsafe).}:
      inc waits
    # Never completed: the refill waits until it is cancelled.
    Future[void].Raising([CancelledError]).init("t_chronos_cancellation.sleeper")
  p7.refill()
  let waited7 = eventually(proc (): bool = waits == 1, 5.0)
  let refill7 = p7.runningRefill()
  waitFor refill7.cancelAndWait()
  let afterWaiting = (ended: refill7.finished, open: p7.open,
                      handshaking: p7.handshaking, failures: p7.refillFailures)
  let attempts7 = refusingServer.accepts
  p7.refill() # as in 6a
  let again7 = eventually(proc (): bool =
    refusingServer.accepts == attempts7 + 1 and waits == 2, 5.0)
  waitFor p7.runningRefill().cancelAndWait()
  p7.close()
  refusingServer.stop()
  echo "    6b. waited ", waited7, "; after the cancel ", afterWaiting,
       "; a later refill ran ", again7

  silentServer.stop()
  observer.close()

  suite "test_chronos_cancellation_leaves_nothing_behind":
    test batchRan:
      check ran
    test batchAtOnce:
      check batchCancelled
      check drainingAtCancel
    test batchDrained:
      check atRelease == (open: 1, idle: 0)
      check backInPool
      check drained.ended and drained.kept and drained.cancelCompleted
      check drained.sqlState == "57014"
      check stateAfter == "idle"
      check reused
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
    test refillOpened:
      check opening6
    test refillOpening:
      check afterOpening == (ended: true, open: 0, handshaking: 0,
                             failures: 0)
      check again6
    test refillWaited:
      check waited7
    test refillWaiting:
      check afterWaiting == (ended: true, open: 0, handshaking: 0,
                             failures: 1)
      check again7
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  type Fault = object
    variable: string      ## the switch: `FASTSTREAMS_PG_TEST_CHRONOS` unless set
    name: string
    mustFail: seq[string] ## the tests the fault must break
    mustPass: seq[string] ## tests that show the faulty run did run its cases

  let all = @[batchRan, batchAtOnce, batchDrained, onLoopClosed,
              offLoopControl, offLoopClosed, handoverControl, handoverKept,
              unwound, refillOpened, refillOpening, refillWaited,
              refillWaiting]
  proc without(names: seq[string]; dropped: varargs[string]): seq[string] =
    for n in names:
      if n notin dropped: result.add n

  let faultRuns = [
    Fault(name: "keep_batch", mustFail: @[batchAtOnce, batchDrained],
          mustPass: all.without(batchAtOnce, batchDrained)),
    Fault(name: "keep_handshake", mustFail: @[onLoopClosed, unwound],
          mustPass: all.without(onLoopClosed, unwound)),
    Fault(name: "keep_late", mustFail: @[offLoopClosed],
          mustPass: all.without(offLoopClosed)),
    Fault(name: "lose_delivered", mustFail: @[handoverKept],
          mustPass: all.without(handoverKept)),
    Fault(name: "no_unwind",
          mustFail: @[unwound, refillOpening, refillWaiting],
          mustPass: all.without(unwound, refillOpening, refillWaiting)),
    Fault(variable: poolSwitch, name: "retry_cancelled",
          mustFail: @[refillOpening, refillWaiting],
          mustPass: all.without(refillOpening, refillWaiting))]

  for fault in faultRuns:
    let variable = if fault.variable.len > 0: fault.variable
                   else: chronosSwitch
    suite "test_chronos_cancellation_leaves_nothing_behind: falsifying mutation " &
        fault.name:
      let run = runChild({variable: fault.name})
      test "the run with " & variable & "=" & fault.name & " reported its tests":
        checkpoint run.report
        check run.results.len > 0
      for name in fault.mustFail:
        test "killed by " & fault.name & ": " & name:
          check run.results.hasKey(name)
          check not run.results.getOrDefault(name, true)
      for name in fault.mustPass:
        test "still passes under " & fault.name & ": " & name:
          check run.results.getOrDefault(name, false)
