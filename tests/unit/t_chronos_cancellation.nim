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
## 7. A POOL'S START, on PostgreSQL, whose self-test opens its connections
##    on a helper thread (`offLoopConnect`) under
##    `FASTSTREAMS_PG_TEST_HANDSHAKE_MS=800`: cancelled once the self-test's
##    first connection is open on the server, while it opens its second, it
##    ends cancelled; the self-test's connections are closed (no backend
##    with the pool's `application_name` is left, the second closed when
##    its thread delivers it); the pool counts nothing open or in a
##    handshake, records no refusal and is not started; and the dispatcher
##    holds no descriptor it did not hold before. A later `start`, without
##    the delay, passes, and the pool then lends a connection that serves.
## 8. A WAIT FOR NOTIFICATIONS (`pumpNotifications` with a 5-second
##    timeout) on a pooled connection that listens on a channel, cancelled
##    while it waits: it ends cancelled, and the connection's socket is
##    still registered with the dispatcher, the connection being open. A
##    notification sent then reaches the connection's handler at the next
##    wait, the connection serves, and the pool takes it back, idle. On
##    Linux also: nothing is armed on the socket after the cancel, which is
##    not in the kernel's epoll set of the dispatcher (its
##    `/proc/self/fdinfo` entry,
##    https://man7.org/linux/man-pages/man5/proc_pid_fdinfo.5.html). That
##    check is Linux's only: on macOS chronos waits through kqueue, which
##    offers no call that lists the filters a descriptor holds
##    (https://man.freebsd.org/cgi/man.cgi?query=kqueue&sektion=2), and
##    chronos keeps the events it armed in a table it does not export, so
##    the macOS run has no way to observe an armed callback short of
##    reading chronos's private state; it runs the rest of 8.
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
## failed once and was waiting in the sleeper; in 7 the self-test's first
## connection was open on the server and the second not yet when it was
## cancelled; in 8, on Linux, the wait was armed when it was cancelled (its
## socket was in the epoll set, which shows that the check can see it).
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
## `no_unwind` (a procedure is dropped where it waits) fails 5, 6, whose
## refill is left counted and running, and 7, whose self-test then leaves
## its first connection open; `keep_late` also fails 7, whose second
## connection, delivered after the cancel, is left open; and
## `keep_armed_on_cancel` (a cancelled wait for a socket leaves its
## callbacks armed) fails 8's check that nothing is armed, on Linux, where
## that check runs (the fault is not run elsewhere): the rest of 8 passes
## under it, since the next wait takes the callbacks off before it arms its
## own. And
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
from pkg/chronos/selectors2 import getFd
import faststreams_pg/chronos
import faststreams_pg/core/connection
import faststreams_pg/private/test_switches
from faststreams_pg/private/libpq import PQsocket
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

proc registered(): seq[int] =
  ## The descriptors below 4096 the dispatcher of this thread holds.
  let disp = getThreadDispatcher()
  for fd in 0 ..< 4096:
    if AsyncFD(fd) in disp: result.add fd

when defined(linux):
  proc armed(): seq[int] =
    ## The descriptors in the kernel's epoll set of this thread's
    ## dispatcher, which chronos adds a descriptor to only while a callback
    ## is armed on it (module header, 8): each `tfd:` line of the epoll
    ## descriptor's /proc/self/fdinfo entry names one. Linux only (module
    ## header, 8).
    let epoll = getThreadDispatcher().getIoHandler().getFd()
    for line in lines("/proc/self/fdinfo/" & $epoll):
      if line.startsWith("tfd:"):
        result.add parseInt(line.splitWhitespace()[1])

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
  startMidway = "7. vacuity: the self-test had one connection open and was opening another when start was cancelled"
  startCancelled = "7. a cancelled start closes the self-test's connections, leaves no count or registration, and a later start passes"
  pumpArmed = "8. vacuity: the wait for notifications was armed when it was cancelled"
  pumpCancelled = "8. a cancelled wait for notifications ends, and its connection hears the next notification, serves and goes back to its pool"
  pumpDisarmed = "8. a cancelled wait for notifications leaves nothing armed on its socket (Linux)"
  startApp = "faststreams_pg_chronos_start"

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

  # 7. A pool's start.
  let registeredBefore = registered()
  let p8 = newPgPool("chronos-start", pg & " application_name=" & startApp,
                     session, maxSize = 2, offLoopConnect = true)
  putEnv(handshakeDelaySwitch, "800")
  let starting = p8.start()
  let firstOpen = eventually(proc (): bool =
    observer.backends(startApp) >= 1, 5.0)
  let midway = firstOpen and not starting.finished and
               observer.backends(startApp) == 1
  waitFor starting.cancelAndWait()
  delEnv(handshakeDelaySwitch)
  let startEnded = (cancelled: starting.cancelled(), started: p8.started,
                    refused: p8.refused, open: p8.stats.open,
                    handshaking: p8.stats.handshaking)
  waitFor sleepAsync(1500.milliseconds) # the second thread delivers about 0.8 s in
  let startGone = eventually(proc (): bool =
    observer.backends(startApp) == 0, 3.0)
  let leftRegistered = registered()
  var startedLater = false
  try:
    waitFor p8.start()
    let c8 = waitFor p8.acquire()
    startedLater = p8.started and c8.serves
    p8.release(c8)
  except CatchableError as e:
    echo "    7. the later start failed: ", e.msg
  p8.close()
  echo "    7. midway ", midway, "; after the cancel ", startEnded,
       "; connections gone ", startGone, "; registered before ",
       registeredBefore, ", after ", leftRegistered, "; a later start ",
       startedLater

  # 8. A wait for notifications.
  let p9 = newPgPool("chronos-pump", pg, session, maxSize = 1)
  waitFor p9.start()
  let c9 = waitFor p9.acquire()
  var heard: seq[string] = @[]
  waitFor c9.listen("chronos_pump", proc (channel, payload: string;
                                           pid: int) {.gcsafe.} =
    {.cast(gcsafe).}:
      heard.add payload)
  let fd9 = int(PQsocket(c9.libpqConn))
  let pumping = c9.pumpNotifications(5_000)
  waitFor sleepAsync(50.milliseconds)
  when defined(linux):
    let armedBefore = fd9 in armed() and not pumping.finished
  waitFor pumping.cancelAndWait()
  let pumpEnded = (cancelled: pumping.cancelled(),
                   registered: fd9 in registered())
  when defined(linux):
    let armedAfter = fd9 in armed()
    echo "    8. armed before the cancel ", armedBefore, ", after ",
         armedAfter
  discard waitFor observer.exec("NOTIFY chronos_pump, 'after the cancel'")
  var pumpedAfter = false
  try:
    pumpedAfter = waitFor c9.pumpNotifications(2_000)
  except CatchableError as e:
    echo "    8. the next wait failed: ", e.msg
  let servedAfterPump = c9.serves
  p9.release(c9)
  let pumpPool = (open: p9.stats.open, idle: p9.idleCount)
  p9.close()
  echo "    8. after the cancel ", pumpEnded,
       "; next wait ", pumpedAfter, ", heard ", heard, "; served ",
       servedAfterPump, "; pool ", pumpPool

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
    test startMidway:
      check midway
    test startCancelled:
      check startEnded == (cancelled: true, started: false, refused: "",
                           open: 0, handshaking: 0)
      check startGone
      check leftRegistered == registeredBefore
      check startedLater
    when defined(linux):
      test pumpArmed:
        check armedBefore
      test pumpDisarmed:
        check not armedAfter
    test pumpCancelled:
      check pumpEnded == (cancelled: true, registered: true)
      check pumpedAfter and heard == @["after the cancel"]
      check servedAfterPump
      check pumpPool == (open: 1, idle: 1)
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  type Fault = object
    variable: string      ## the switch: `FASTSTREAMS_PG_TEST_CHRONOS` unless set
    name: string
    mustFail: seq[string] ## the tests the fault must break
    mustPass: seq[string] ## tests that show the faulty run did run its cases

  var all = @[batchRan, batchAtOnce, batchDrained, onLoopClosed,
              offLoopControl, offLoopClosed, handoverControl, handoverKept,
              unwound, refillOpened, refillOpening, refillWaited,
              refillWaiting, startMidway, startCancelled, pumpCancelled]
  when defined(linux):
    all.add [pumpArmed, pumpDisarmed] # module header, 8
  proc without(names: seq[string]; dropped: varargs[string]): seq[string] =
    for n in names:
      if n notin dropped: result.add n

  var faultRuns = @[
    Fault(name: "keep_batch", mustFail: @[batchAtOnce, batchDrained],
          mustPass: all.without(batchAtOnce, batchDrained)),
    Fault(name: "keep_handshake", mustFail: @[onLoopClosed, unwound],
          mustPass: all.without(onLoopClosed, unwound)),
    Fault(name: "keep_late", mustFail: @[offLoopClosed, startCancelled],
          mustPass: all.without(offLoopClosed, startCancelled)),
    Fault(name: "lose_delivered", mustFail: @[handoverKept],
          mustPass: all.without(handoverKept)),
    Fault(name: "no_unwind",
          mustFail: @[unwound, refillOpening, refillWaiting, startCancelled],
          mustPass: all.without(unwound, refillOpening, refillWaiting,
                                startCancelled)),
    Fault(variable: poolSwitch, name: "retry_cancelled",
          mustFail: @[refillOpening, refillWaiting],
          mustPass: all.without(refillOpening, refillWaiting))]
  when defined(linux):
    # Only Linux has the check this fault breaks (module header, 8).
    faultRuns.add Fault(name: "keep_armed_on_cancel",
                        mustFail: @[pumpDisarmed],
                        mustPass: all.without(pumpDisarmed))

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
