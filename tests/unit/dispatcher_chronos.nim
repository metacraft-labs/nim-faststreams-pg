# SPDX-License-Identifier: Apache-2.0

## The chronos half of test_dispatcher_failure_is_a_connection_error
## (t_dispatcher_failures.nim), in a module of its own, since chronos's names
## and std/asyncdispatch's cannot meet in one module. Its scenarios, its
## stand-ins and its falsifying mutations are described there.

import std/[os, strutils]
import pkg/chronos
import faststreams_pg/chronos
import faststreams_pg/core/connection
import faststreams_pg/private/test_switches
import ../helpers/standin_server

type
  Seen* = object
    ## What one operation raised under the stand-in.
    raised*: bool     ## it raised; false when it returned
    name*: string     ## the type of what it raised
    connection*: bool ## that is a `PgConnectionError`
    sqlState*: string ## its SQLSTATE, when it is a `PgError`
    msg*: string

  ChronosRun* = object
    ## What the chronos scenarios C1 to C7 found (t_dispatcher_failures.nim),
    ## in order, and then what their vacuity guards found.
    openRegister*, openAddWriter*, openAddReader*: Seen
    openAddReaderAccepted*, openAddReaderClosed*: bool
    offRegister*: Seen
    offRegisterGone*: bool
    query*: Seen
    queryCounted*, queryClosed*, queryGone*: bool
    notify*: Seen
    notifyBroken*: bool
    drain*: Seen ## what the batch whose drain is refused raised
    drainCounted*, drainClosed*, drainGone*, drainServedAfter*: bool
    drainRecord*: DrainRecord ## its connection's last drain
    drainPool*: PoolStats ## its pool's counters once it is released
    onLoopServed*, onLoopCounted*, offLoopServed*, offLoopCounted*: bool
    queryServed*, waitTimedOut*, servedAfterWait*: bool
    drainKept*: DrainRecord ## C7's control: the drain without the stand-in

proc failing*(call: string; operation: proc ()): Seen =
  ## What `operation` raised while the adapter's call `call` of the
  ## dispatcher fails (t_dispatcher_failures.nim, Stand-ins).
  putEnv(dispatcherSwitch, call)
  try:
    operation()
  except CatchableError as e:
    result = Seen(raised: true, name: $e.name, msg: e.msg,
                  connection: e of PgConnectionError)
    if e of PgError: result.sqlState = (ref PgError)(e).sqlState
  finally:
    delEnv(dispatcherSwitch)

proc keeps*(s: Seen; call: string): bool =
  ## The error's message keeps the stand-in's, after the call's name.
  (call & " failed: " & dispatcherStandIn(call).msg) in s.msg

proc brief*(s: Seen): string =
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
    waitFor sleepAsync(50.milliseconds)
  cond()

proc noneLeft(observer: PgConnection; app: string): bool =
  ## Whether no backend whose `application_name` is `app` is left within 5
  ## seconds: a backend ends by itself once its client has closed the
  ## connection.
  eventually(proc (): bool = observer.backends(app) == 0)

const
  controlOnApp = "dispatcher_chronos_control_on_loop"
  controlOffApp = "dispatcher_chronos_control_off_loop"
  offRegisterApp = "dispatcher_chronos_off_loop_register"
  queryApp = "dispatcher_chronos_query"
  drainApp = "dispatcher_chronos_drain"
  DrainDeadlineMs = 300 ## C7's batch: its deadline, well before its statement ends

proc named(target, app: string): string = target & " application_name=" & app

proc sleeping(c: PgConnection): Future[seq[Outcome]].Raising(
    [CatchableError]) =
  ## C7's batch: a statement that runs for a second, given a deadline that
  ## passes long before, so that its connection drains it. The batch has
  ## armed its wait for the result when this returns, since an async
  ## procedure runs until it first waits.
  c.runBatch(@[item(statement("SELECT pg_sleep(1)"))],
             deadlineIn(DrainDeadlineMs.milliseconds))

proc chronosScenarios*(target: string): ChronosRun =
  ## Every chronos scenario of t_dispatcher_failures.nim, after its vacuity
  ## guards, with an observer connection of its own.
  let observer = waitFor connectPg(target, session)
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
  block:
    # C7's drain, which the dispatcher lets watch the socket.
    let c = waitFor connectPg(target, session)
    try:
      discard waitFor c.sleeping()
    except CatchableError:
      discard # the deadline, which starts the drain
    discard eventually(proc (): bool = not c.draining)
    result.drainKept = c.lastDrain
    c.close()

  # C1.-C3. Opening on the loop.
  result.openRegister = failing("register2", proc () =
    (waitFor connectPg(target, session)).close())
  result.openAddWriter = failing("addWriter2", proc () =
    (waitFor connectPg(target, session)).close())
  block:
    let silentServer = startStandIn(silent, holdMs = 30_000)
    # A timeout shorter than the default, so that a fault that makes the
    # handshake wait again instead of failing (`arm_as_ready`) ends soon.
    result.openAddReader = failing("addReader2", proc () =
      (waitFor connectPg(silentServer.target, session,
                         timeoutMs = 3000)).close())
    result.openAddReaderAccepted = eventually(proc (): bool =
      silentServer.accepts == 1)
    result.openAddReaderClosed = eventually(proc (): bool =
      silentServer.peerClosed == 1)
    silentServer.stop()

  # C4. Opening off the loop.
  result.offRegister = failing("register2", proc () =
    (waitFor connectPg(target.named(offRegisterApp), session,
                       offLoop = true)).close())
  result.offRegisterGone = observer.noneLeft(offRegisterApp)

  # C5. A query.
  block:
    let c = waitFor connectPg(target.named(queryApp), session)
    result.queryCounted = observer.backends(queryApp) == 1
    result.query = failing("addReader2", proc () =
      discard waitFor c.query("SELECT 1"))
    result.queryClosed = not c.isOpen
    result.queryGone = observer.noneLeft(queryApp)
    c.close()

  # C6. A wait for notifications.
  block:
    let c = waitFor connectPg(target, session)
    result.notify = failing("addReader2", proc () =
      discard waitFor c.pumpNotifications(100))
    result.notifyBroken = not c.isOpen
    c.close()

  # C7. A drain. The stand-in is set once the batch has armed its own wait,
  # so that the first call it refuses is the drain's, made when the
  # deadline has passed (`failing` sets it as the operation starts).
  block:
    let p = newPgPool("dispatcher-chronos-drain", target.named(drainApp),
                      session, maxSize = 1)
    waitFor p.start()
    let c = waitFor p.acquire()
    result.drainCounted = observer.backends(drainApp) == 1
    let running = c.sleeping()
    result.drain = failing("addReader2", proc () =
      discard waitFor running)
    result.drainRecord = c.lastDrain
    result.drainClosed = not c.isOpen and not c.draining
    p.release(c)
    result.drainPool = p.stats
    result.drainGone = observer.noneLeft(drainApp)
    try:
      let again = waitFor p.acquire()
      result.drainServedAfter = again.serves
      p.release(again)
    except CatchableError:
      discard # reported as not served
    p.close()
  observer.close()
