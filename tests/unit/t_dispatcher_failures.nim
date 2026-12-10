# SPDX-License-Identifier: Apache-2.0

## test_dispatcher_failure_is_a_connection_error: a call of the event
## loop's dispatcher that the system refuses (the thread's dispatcher cannot
## be created, the process has run out of descriptors, the kernel will not
## watch one more) reaches the caller as a `PgConnectionError`, not as the
## dispatcher's own error nor as a socket that is ready, and keeps the
## dispatcher's message (src/faststreams_pg/asyncdispatch.nim and
## src/faststreams_pg/chronos.nim, ERRORS): SQLSTATE 08001 while the
## connection opens, which is then closed, and 08006 once it is open, which
## is then broken.
##
## On PostgreSQL 17, over TCP, each scenario with one call of the adapter
## failing for the length of one operation (the stand-in below). On
## std/asyncdispatch:
## 1. `register`, while a connection opens on the loop, at its first call
##    of the dispatcher: `connectPg` raises PgConnectionError, 08001.
## 2. `addWrite`, while a connection opens on the loop, once its socket is
##    registered: 08001.
## 3. `addRead`, while a connection opens on the loop to a stand-in server
##    that never answers, once the handshake has sent its startup message
##    and waits for the answer: 08001, and the connection is closed: the
##    stand-in, which accepted it, sees its client close it.
## 4. `register`, while a connection opens off the loop, once the helper
##    thread has delivered it: 08001, and the delivered connection is
##    closed: no backend with its `application_name` is left.
## 5. `addEvent`, while a connection opens off the loop, before the helper
##    thread starts: 08001.
## 6. `addRead`, while a query waits for its result on an open connection:
##    `query` raises 08006, the connection is closed (`isOpen` is false), and
##    no backend with its `application_name` is left.
## 7. `addRead`, while an open connection waits for notifications:
##    `pumpNotifications` raises 08006, and the connection is broken
##    (`isOpen` is false).
## 8. `register`, while a query's batch registers the socket again, to take
##    off the callback a wait for notifications left armed when it timed
##    out (asyncdispatch.nim, `disarm`): `query` raises 08006, the
##    connection is broken, and closing it then raises nothing, since the
##    adapter knows that the dispatcher no longer holds its socket.
## 9. `register`, while a wait for notifications registers the socket
##    again, before it hands out the notifications libpq has collected, to
##    take off the callback an earlier wait left armed when it timed out:
##    `pumpNotifications` raises 08006, the connection is broken, and
##    closing it then raises nothing. This shows that the wait takes the
##    callback off before it calls the core; what that prevents, a
##    descriptor libpq closes inside that call left registered, cannot be
##    brought about with a real libpq (asyncdispatch.nim,
##    `pumpNotifications`).
## On chronos (dispatcher_chronos.nim), the same where chronos has the
## call, under chronos's names for it:
## C1. `register2`, while a connection opens on the loop: 08001.
## C2. `addWriter2`, while a connection opens on the loop, once its socket
##     is registered: 08001.
## C3. `addReader2`, while a connection opens on the loop to the stand-in
##     server that never answers: 08001, and the connection is closed.
## C4. `register2`, while a connection opens off the loop, once the helper
##     thread has delivered it: 08001, and the delivered connection is
##     closed.
## C5. `addReader2`, while a query waits for its result: 08006, the
##     connection is closed, and no backend of its is left.
## C6. `addReader2`, while an open connection waits for notifications:
##     08006, and the connection is broken.
## C7. `addReader2`, while a pooled connection drains a batch whose
##     deadline has passed (`SELECT pg_sleep(1)` with a deadline of 300
##     ms), at the drain's first wait for the batch's results: the batch
##     fails with its deadline (`PgDeadlineExceeded`) as without the
##     stand-in; the drain ends and closes the connection
##     (src/faststreams_pg/core/cancel.nim, `fail`), the reason it records
##     (`lastDrain`) keeps the stand-in's message; and once the connection
##     is released, its pool counts nothing open, idle or draining, and one
##     connection closed after a cancel, no backend of the connection is
##     left, and the pool's next connection serves.
## Each error's message keeps the stand-in's, after the name of the call
## that failed; while the connection opens, it also names the target.
##
## Vacuity guards, without the stand-in, on each adapter: a connection
## opens on the loop, and another off the loop, and each serves a query,
## while an observer connection counts its backend by its
## `application_name`; a query serves on an open connection; and a wait for
## notifications times out, after which a query serves (on
## std/asyncdispatch, its batch takes off the callback the wait left armed).
## In 6, C5 and C7 the observer counts the connection's backend before the
## query. On chronos, C7's batch drains without the stand-in, and the drain
## keeps its connection, having read the cancel's 57014: the scenario
## reaches a drain that waits. The stand-in's message in each error shows that its scenario
## reached the call it names, and that the error came from there.
##
## Falsifying mutations (private/test_switches.nim), each run by this
## program in a child process of its own, under a timeout, since a wait
## counted ready can spin:
## * `FASTSTREAMS_PG_TEST_ERRORS=dispatcher_unwrapped` (the
##   std/asyncdispatch dispatcher's error reaches the caller as the
##   dispatcher raised it, and what the adapter cleans up after it is
##   skipped) fails scenarios 1 to 9, and no chronos scenario;
## * `FASTSTREAMS_PG_TEST_ERRORS=connection_without_sqlstate` (a
##   `PgConnectionError` without its SQLSTATE) fails every scenario;
## * `FASTSTREAMS_PG_TEST_ERRORS=connection_without_sqlstate` passes C7,
##   which reads no SQLSTATE of a `PgConnectionError`;
## * `FASTSTREAMS_PG_TEST_CHRONOS=drop_os_message` (the chronos adapter
##   leaves the OS error's message out) fails C1 to C7, and none of 1 to 9;
## * `FASTSTREAMS_PG_TEST_CHRONOS=arm_as_ready` (the chronos adapter counts
##   a refused wait as the socket being ready, and the operation steps and
##   waits again) fails C2, C3, C5, C6 and C7, the scenarios whose refused
##   call is a wait, and none of 1 to 9: the handshake of C2 goes on and
##   succeeds, C3's waits out its timeout, C5's query spins until its
##   result arrives, C6's wait reports the socket readable at once, and
##   C7's drain spins until it has read the batch, and keeps the
##   connection;
## * `FASTSTREAMS_PG_TEST_SOCKET=keep_armed` (the std/asyncdispatch adapter
##   calls the core with a callback still armed, `disarm`) fails 8 and 9,
##   whose operations then never register the socket again, and no other;
## * `FASTSTREAMS_PG_TEST_SOCKET=keep_armed_at_batch` (the same, only before
##   a batch's first call into the core) fails 8, and no other.
## Each leaves the vacuity guards passing.
##
## Stand-ins: `FASTSTREAMS_PG_TEST_DISPATCHER=<call>` stands in for a call
## of the dispatcher that the system refuses, which a test could otherwise
## bring about only by starving the whole process of descriptors or the
## kernel of memory: the adapter's call of that name raises an `OSError`
## (EMFILE) instead of reaching the dispatcher, or, on chronos, returns that
## error. This program sets it in its own environment for one operation at
## a time, as each scenario says. In 3 and C3, the stand-in server
## (tests/helpers/standin_server.nim, `silent`) stands in for a server whose
## side of a connection shows that its client closed it while the handshake
## waited: a PostgreSQL backend has not yet reported itself in
## `pg_stat_activity` then, whether or not its client is still there.
## Everything else runs on a real PostgreSQL.

import std/[asyncdispatch, exitprocs, os, sequtils, strutils, tables,
            unittest]
import faststreams_pg/asyncdispatch
import faststreams_pg/private/test_switches
import ../harness, ../helpers/[faults, standin_server]
import ./dispatcher_chronos

type
  Run = object
    ## What scenarios 1 to 8 found (module header), in order, and then what
    ## the vacuity guards found.
    openRegister, openAddWrite, openAddRead: Seen
    openAddReadAccepted, openAddReadClosed: bool
    offRegister: Seen
    offRegisterGone: bool
    offAddEvent: Seen
    query: Seen
    queryCounted, queryClosed, queryGone: bool
    notify: Seen
    notifyBroken: bool
    reregister: Seen
    reregisterBroken: bool
    reregisterClose: string ## what closing its connection raised, or ""
    rewait: Seen
    rewaitBroken: bool
    rewaitClose: string ## what closing its connection raised, or ""
    onLoopServed, onLoopCounted, offLoopServed, offLoopCounted: bool
    queryServed, waitTimedOut, servedAfterWait: bool

proc serves(c: PgConnection): bool =
  (waitFor c.query("SELECT 'served'")).rows[0].values[0] == some("served")

proc backends(observer: PgConnection; app: string): int =
  ## The server's backends whose `application_name` is `app`.
  let r = waitFor observer.query(statement("SELECT count(*)::int4 FROM " &
      "pg_stat_activity WHERE application_name = $1", [TextOid]), [param(app)])
  parseInt(r.rows[0].values[0].get)

proc eventually(cond: proc (): bool): bool =
  ## Whether `cond` holds within 5 seconds, while the loop runs.
  for _ in 1 .. 100:
    if cond(): return true
    waitFor sleepAsync(50)
  cond()

proc noneLeft(observer: PgConnection; app: string): bool =
  ## Whether no backend whose `application_name` is `app` is left within 5
  ## seconds: a backend ends by itself once its client has closed the
  ## connection.
  eventually(proc (): bool = observer.backends(app) == 0)

const
  controlOnApp = "dispatcher_control_on_loop"
  controlOffApp = "dispatcher_control_off_loop"
  offRegisterApp = "dispatcher_off_loop_register"
  queryApp = "dispatcher_query"

proc named(target, app: string): string = target & " application_name=" & app

proc scenarios(target: string; observer: PgConnection): Run =
  ## Every scenario of the module header, after its vacuity guards.
  # The vacuity guards: each operation without the stand-in.
  block:
    let c = waitFor connectPg(target.named(controlOnApp), session)
    result.onLoopServed = c.serves and not c.openedOffLoop
    result.onLoopCounted = observer.backends(controlOnApp) == 1
    c.close()
  block:
    let c = waitFor connectPg(target.named(controlOffApp), session,
                              offLoop = true)
    result.offLoopServed = c.serves and c.openedOffLoop
    result.offLoopCounted = observer.backends(controlOffApp) == 1
    c.close()
  block:
    let c = waitFor connectPg(target, session)
    result.queryServed = c.serves
    result.waitTimedOut = not (waitFor c.pumpNotifications(10))
    result.servedAfterWait = c.serves
    c.close()

  # 1.-3. Opening on the loop.
  result.openRegister = failing("register", proc () =
    (waitFor connectPg(target, session)).close())
  result.openAddWrite = failing("addWrite", proc () =
    (waitFor connectPg(target, session)).close())
  block:
    let silentServer = startStandIn(silent, holdMs = 30_000)
    result.openAddRead = failing("addRead", proc () =
      (waitFor connectPg(silentServer.target, session)).close())
    result.openAddReadAccepted = eventually(proc (): bool =
      silentServer.accepts == 1)
    result.openAddReadClosed = eventually(proc (): bool =
      silentServer.peerClosed == 1)
    silentServer.stop()

  # 4.-5. Opening off the loop.
  result.offRegister = failing("register", proc () =
    (waitFor connectPg(target.named(offRegisterApp), session,
                       offLoop = true)).close())
  result.offRegisterGone = observer.noneLeft(offRegisterApp)
  result.offAddEvent = failing("addEvent", proc () =
    (waitFor connectPg(target, session, offLoop = true)).close())

  # 6. A query.
  block:
    let c = waitFor connectPg(target.named(queryApp), session)
    result.queryCounted = observer.backends(queryApp) == 1
    result.query = failing("addRead", proc () =
      discard waitFor c.query("SELECT 1"))
    result.queryClosed = not c.isOpen
    result.queryGone = observer.noneLeft(queryApp)
    c.close()

  # 7. A wait for notifications.
  block:
    let c = waitFor connectPg(target, session)
    result.notify = failing("addRead", proc () =
      discard waitFor c.pumpNotifications(100))
    result.notifyBroken = not c.isOpen
    c.close()

  # 8. A query whose batch takes off an armed callback.
  block:
    let c = waitFor connectPg(target, session)
    discard waitFor c.pumpNotifications(10) # times out, its callback armed
    result.reregister = failing("register", proc () =
      discard waitFor c.query("SELECT 1"))
    result.reregisterBroken = not c.isOpen
    try:
      c.close()
    except Exception as e:
      # A Defect too: std/selectors asserts that what it takes off is
      # registered.
      result.reregisterClose = $e.name & ": " & e.msg

  # 9. A wait for notifications that takes off an armed callback.
  block:
    let c = waitFor connectPg(target, session)
    discard waitFor c.pumpNotifications(10) # times out, its callback armed
    result.rewait = failing("register", proc () =
      discard waitFor c.pumpNotifications(100))
    result.rewaitBroken = not c.isOpen
    try:
      c.close()
    except Exception as e:
      # A Defect too, as in 8.
      result.rewaitClose = $e.name & ": " & e.msg

const
  openRegisterTest = "1. register fails while a connection opens on the loop: PgConnectionError, 08001"
  openAddWriteTest = "2. addWrite fails while a connection opens on the loop: PgConnectionError, 08001"
  openAddReadTest = "3. addRead fails while a connection opens on the loop: PgConnectionError, 08001, and the connection is closed"
  offRegisterTest = "4. register fails while a connection opens off the loop: PgConnectionError, 08001, and the connection is closed"
  offAddEventTest = "5. addEvent fails while a connection opens off the loop: PgConnectionError, 08001"
  queryTest = "6. addRead fails while a query waits: PgConnectionError, 08006, and the connection is closed"
  notifyTest = "7. addRead fails while a connection waits for notifications: PgConnectionError, 08006, and the connection is broken"
  reregisterTest = "8. register fails while a batch takes off an armed callback: PgConnectionError, 08006, and the connection is broken"
  rewaitTest = "9. register fails while a wait for notifications takes off an armed callback: PgConnectionError, 08006, and the connection is broken"
  vacuityTest = "vacuity: without the stand-in each operation succeeds, and an open connection's backend is counted"
  scenarioTests = [openRegisterTest, openAddWriteTest, openAddReadTest,
                   offRegisterTest, offAddEventTest, queryTest, notifyTest,
                   reregisterTest, rewaitTest]
  chronosOpenRegisterTest = "C1. chronos: register2 fails while a connection opens on the loop: PgConnectionError, 08001"
  chronosOpenAddWriterTest = "C2. chronos: addWriter2 fails while a connection opens on the loop: PgConnectionError, 08001"
  chronosOpenAddReaderTest = "C3. chronos: addReader2 fails while a connection opens on the loop: PgConnectionError, 08001, and the connection is closed"
  chronosOffRegisterTest = "C4. chronos: register2 fails while a connection opens off the loop: PgConnectionError, 08001, and the connection is closed"
  chronosQueryTest = "C5. chronos: addReader2 fails while a query waits: PgConnectionError, 08006, and the connection is closed"
  chronosNotifyTest = "C6. chronos: addReader2 fails while a connection waits for notifications: PgConnectionError, 08006, and the connection is broken"
  chronosDrainTest = "C7. chronos: addReader2 fails while a drain waits: the connection is closed, the drain's reason keeps the message, and its pool counts it closed"
  chronosVacuityTest = "vacuity: chronos: without the stand-in each operation succeeds, and an open connection's backend is counted"
  # The chronos scenarios whose operation raises a `PgConnectionError`
  # (module header, `connection_without_sqlstate`).
  chronosErrorTests = [chronosOpenRegisterTest, chronosOpenAddWriterTest,
                       chronosOpenAddReaderTest, chronosOffRegisterTest,
                       chronosQueryTest, chronosNotifyTest]
  chronosTests = @chronosErrorTests & @[chronosDrainTest]
  # The chronos scenarios whose refused call is a wait (module header,
  # `arm_as_ready`).
  chronosWaitTests = [chronosOpenAddWriterTest, chronosOpenAddReaderTest,
                      chronosQueryTest, chronosNotifyTest, chronosDrainTest]
  vacuityTests = [vacuityTest, chronosVacuityTest]

# Templates, not procedures: std/unittest's `check` fails the test it is
# expanded in, and only sets the exit code from inside a procedure.
template checkRaised(s: Seen; call, expected: string) =
  ## `s` raised a `PgConnectionError` with SQLSTATE `expected`, whose message
  ## keeps the stand-in's for `call`.
  checkpoint $s
  check s.raised
  check s.connection
  check s.sqlState == expected
  check s.keeps(call)

template checkOpening(s: Seen; call: string) =
  checkRaised(s, call, "08001")
  check "cannot connect to PostgreSQL (" in s.msg

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let target = h.target(h.cluster(17), tcp)
  let observer = waitFor connectPg(target, session)
  let run = scenarios(target, observer)
  observer.close()
  echo "    ", [run.openRegister, run.openAddWrite, run.openAddRead,
                run.offRegister, run.offAddEvent, run.query, run.notify,
                run.reregister, run.rewait].mapIt(it.brief).join("; ")
  let onChronos = chronosScenarios(target)
  echo "    chronos: ", [onChronos.openRegister, onChronos.openAddWriter,
                         onChronos.openAddReader, onChronos.offRegister,
                         onChronos.query, onChronos.notify,
                         onChronos.drain].mapIt(
                             it.brief).join("; ")

  suite "test_dispatcher_failure_is_a_connection_error":
    test openRegisterTest:
      checkOpening(run.openRegister, "register")
    test openAddWriteTest:
      checkOpening(run.openAddWrite, "addWrite")
    test openAddReadTest:
      checkOpening(run.openAddRead, "addRead")
      check run.openAddReadAccepted
      check run.openAddReadClosed
    test offRegisterTest:
      checkOpening(run.offRegister, "register")
      check run.offRegisterGone
    test offAddEventTest:
      checkOpening(run.offAddEvent, "addEvent")
    test queryTest:
      checkRaised(run.query, "addRead", "08006")
      check run.queryCounted
      check run.queryClosed
      check run.queryGone
    test notifyTest:
      checkRaised(run.notify, "addRead", "08006")
      check run.notifyBroken
    test reregisterTest:
      checkRaised(run.reregister, "register", "08006")
      check run.reregisterBroken
      check run.reregisterClose == ""
    test rewaitTest:
      checkRaised(run.rewait, "register", "08006")
      check run.rewaitBroken
      check run.rewaitClose == ""
    test vacuityTest:
      check run.onLoopServed and run.onLoopCounted
      check run.offLoopServed and run.offLoopCounted
      check run.queryServed
      check run.waitTimedOut and run.servedAfterWait
    test chronosOpenRegisterTest:
      checkOpening(onChronos.openRegister, "register2")
    test chronosOpenAddWriterTest:
      checkOpening(onChronos.openAddWriter, "addWriter2")
    test chronosOpenAddReaderTest:
      checkOpening(onChronos.openAddReader, "addReader2")
      check onChronos.openAddReaderAccepted
      check onChronos.openAddReaderClosed
    test chronosOffRegisterTest:
      checkOpening(onChronos.offRegister, "register2")
      check onChronos.offRegisterGone
    test chronosQueryTest:
      checkRaised(onChronos.query, "addReader2", "08006")
      check onChronos.queryCounted
      check onChronos.queryClosed
      check onChronos.queryGone
    test chronosNotifyTest:
      checkRaised(onChronos.notify, "addReader2", "08006")
      check onChronos.notifyBroken
    test chronosDrainTest:
      checkpoint $onChronos.drain
      check onChronos.drain.name == "PgDeadlineExceeded"
      check onChronos.drainCounted
      check onChronos.drainRecord.ended and not onChronos.drainRecord.kept
      checkpoint onChronos.drainRecord.reason
      check ("addReader2 failed: " & dispatcherStandIn("addReader2").msg) in
          onChronos.drainRecord.reason
      check onChronos.drainClosed
      check onChronos.drainPool.open == 0 and onChronos.drainPool.idle == 0
      check onChronos.drainPool.draining == 0
      check onChronos.drainPool.closedAfterCancel == 1
      check onChronos.drainGone
      check onChronos.drainServedAfter
    test chronosVacuityTest:
      check onChronos.drainKept.ended and onChronos.drainKept.kept
      check onChronos.drainKept.sqlState == "57014"
      check onChronos.onLoopServed and onChronos.onLoopCounted
      check onChronos.offLoopServed and onChronos.offLoopCounted
      check onChronos.queryServed
      check onChronos.waitTimedOut and onChronos.servedAfterWait
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  # Each fault, the variable that injects it, and the tests it must fail;
  # every other test of the program must still pass (module header).
  let faults = [
    (errorsSwitch, "dispatcher_unwrapped", @scenarioTests),
    (errorsSwitch, "connection_without_sqlstate",
     @scenarioTests & @chronosErrorTests),
    (chronosSwitch, "drop_os_message", @chronosTests),
    (chronosSwitch, "arm_as_ready", @chronosWaitTests),
    (socketSwitch, "keep_armed", @[reregisterTest, rewaitTest]),
    (socketSwitch, "keep_armed_at_batch", @[reregisterTest])]
  let allTests = @scenarioTests & @chronosTests & @vacuityTests
  for (variable, fault, killed) in faults:
    suite "test_dispatcher_failure_is_a_connection_error: falsifying " &
        "mutation " & fault:
      let child = runChild({variable: fault}, timeoutMs = 300_000)
      test "the run with " & variable & "=" & fault &
          " reported its tests":
        checkpoint child.report
        check not child.timedOut
        check child.results.len == allTests.len
      for name in allTests:
        if name in killed:
          test "killed by " & fault & ": " & name:
            check child.results.hasKey(name)
            check not child.results.getOrDefault(name, true)
        else:
          test "still passes under " & fault & ": " & name:
            check child.results.getOrDefault(name, false)
