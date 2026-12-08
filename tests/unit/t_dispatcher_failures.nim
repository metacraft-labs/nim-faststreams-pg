# SPDX-License-Identifier: Apache-2.0

## test_dispatcher_failure_is_a_connection_error: a call of the
## std/asyncdispatch dispatcher that the system refuses (the thread's
## dispatcher cannot be created, the process has run out of descriptors,
## the kernel will not watch one more) reaches the caller as a
## `PgConnectionError`, not as the dispatcher's own error, and keeps the
## dispatcher's message (src/faststreams_pg/asyncdispatch.nim, ERRORS):
## SQLSTATE 08001 while the connection opens, which is then closed, and
## 08006 once it is open, which is then broken.
##
## On PostgreSQL 17, over TCP, each scenario with one call of the adapter
## failing for the length of one operation (the stand-in below):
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
## Each error's message keeps the stand-in's, after the name of the call
## that failed; while the connection opens, it also names the target.
##
## Vacuity guards, without the stand-in: a connection opens on the loop,
## and another off the loop, and each serves a query, while an observer
## connection counts its backend by its `application_name`; a query serves
## on an open connection; and a wait for notifications times out, after
## which a query, whose batch takes off the callback the wait left armed,
## serves. In 6 the observer counts the connection's backend before the
## query. The stand-in's message in each error shows that its scenario
## reached the call it names, and that the error came from there.
##
## Falsifying mutations (`FASTSTREAMS_PG_TEST_ERRORS`,
## private/test_switches.nim), each run by this program in a child process
## of its own: `dispatcher_unwrapped` (the dispatcher's error reaches the
## caller as the dispatcher raised it, and what the adapter cleans up after
## it is skipped) fails every scenario; and `connection_without_sqlstate`
## (a `PgConnectionError` without its SQLSTATE) fails every scenario too.
## Each leaves the vacuity guards passing.
##
## Stand-ins: `FASTSTREAMS_PG_TEST_DISPATCHER=<call>` stands in for a call
## of the dispatcher that the system refuses, which a test could otherwise
## bring about only by starving the whole process of descriptors or the
## kernel of memory: the adapter's call of that name raises an `OSError`
## (EMFILE) instead of reaching the dispatcher. This program sets it in its
## own environment for one operation at a time, as each scenario says. In
## 3, the stand-in server (tests/helpers/standin_server.nim, `silent`)
## stands in for a server whose side of a connection shows that its client
## closed it while the handshake waited: a PostgreSQL backend has not yet
## reported itself in `pg_stat_activity` then, whether or not its client
## is still there. Everything else runs on a real PostgreSQL.

import std/[asyncdispatch, exitprocs, os, sequtils, strutils, tables,
            unittest]
import faststreams_pg/asyncdispatch
import faststreams_pg/private/test_switches
import ../harness, ../helpers/[faults, standin_server]

type
  Seen = object
    ## What one operation raised under the stand-in.
    raised: bool     ## it raised; false when it returned
    name: string     ## the type of what it raised
    connection: bool ## that is a `PgConnectionError`
    sqlState: string ## its SQLSTATE, when it is a `PgError`
    msg: string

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
    onLoopServed, onLoopCounted, offLoopServed, offLoopCounted: bool
    queryServed, waitTimedOut, servedAfterWait: bool

proc failing(call: string; operation: proc ()): Seen =
  ## What `operation` raised while the adapter's call `call` of the
  ## dispatcher fails (module header, Stand-ins).
  putEnv(dispatcherSwitch, call)
  try:
    operation()
  except CatchableError as e:
    result = Seen(raised: true, name: $e.name, msg: e.msg,
                  connection: e of PgConnectionError)
    if e of PgError: result.sqlState = (ref PgError)(e).sqlState
  finally:
    delEnv(dispatcherSwitch)

proc keeps(s: Seen; call: string): bool =
  ## The error's message keeps the stand-in's, after the call's name.
  (call & " failed: " & dispatcherStandIn(call).msg) in s.msg

proc brief(s: Seen): string =
  ## What `s` raised, in a few words, for the log.
  if not s.raised: "returned"
  elif s.sqlState.len > 0: s.name & " " & s.sqlState
  else: s.name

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

const
  openRegisterTest = "1. register fails while a connection opens on the loop: PgConnectionError, 08001"
  openAddWriteTest = "2. addWrite fails while a connection opens on the loop: PgConnectionError, 08001"
  openAddReadTest = "3. addRead fails while a connection opens on the loop: PgConnectionError, 08001, and the connection is closed"
  offRegisterTest = "4. register fails while a connection opens off the loop: PgConnectionError, 08001, and the connection is closed"
  offAddEventTest = "5. addEvent fails while a connection opens off the loop: PgConnectionError, 08001"
  queryTest = "6. addRead fails while a query waits: PgConnectionError, 08006, and the connection is closed"
  notifyTest = "7. addRead fails while a connection waits for notifications: PgConnectionError, 08006, and the connection is broken"
  reregisterTest = "8. register fails while a batch takes off an armed callback: PgConnectionError, 08006, and the connection is broken"
  vacuityTest = "vacuity: without the stand-in each operation succeeds, and an open connection's backend is counted"
  scenarioTests = [openRegisterTest, openAddWriteTest, openAddReadTest,
                   offRegisterTest, offAddEventTest, queryTest, notifyTest,
                   reregisterTest]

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
                run.reregister].mapIt(it.brief).join("; ")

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
    test vacuityTest:
      check run.onLoopServed and run.onLoopCounted
      check run.offLoopServed and run.offLoopCounted
      check run.queryServed
      check run.waitTimedOut and run.servedAfterWait
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  for fault in ["dispatcher_unwrapped", "connection_without_sqlstate"]:
    suite "test_dispatcher_failure_is_a_connection_error: falsifying " &
        "mutation " & fault:
      let child = runChild({errorsSwitch: fault})
      test "the run with FASTSTREAMS_PG_TEST_ERRORS=" & fault &
          " reported its tests":
        checkpoint child.report
        check child.results.len == scenarioTests.len + 1
      for name in scenarioTests:
        test "killed by " & fault & ": " & name:
          check child.results.hasKey(name)
          check not child.results.getOrDefault(name, true)
      test "still passes under " & fault & ": " & vacuityTest:
        check child.results.getOrDefault(vacuityTest, false)
