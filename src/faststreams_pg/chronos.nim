# SPDX-License-Identifier: Apache-2.0

## nim-faststreams-pg on chronos 4 (https://github.com/status-im/nim-chronos):
## the module a program imports to use the library from chronos `{.async.}`
## procedures.
##
## ```nim
## import chronos
## import faststreams_pg/chronos
##
## proc main() {.async.} =
##   let pool = newPgPool("app", "host=/run/postgresql dbname=app", session)
##   await pool.start()
##   let c = await pool.acquire()
##   try:
##     let r = await c.query(statement("SELECT $1::int4 + 1", [Int4Oid]),
##                           [param(41)])
##     echo r.rows[0].values[0].get
##   finally:
##     pool.release(c)
##
## waitFor main()
## ```
##
## It brings in the library's types and the procedures that need no event
## loop (core/surface.nim), and adds the procedures that wait, under the
## names and with the meaning the other adapters give them
## (asyncdispatch.nim), each of which returns a chronos future: opening a
## connection (`connectPg`), batches and the one-statement procedures, LISTEN
## and notifications, a rotating target's `connect`, and a pool's self-test,
## `start`, `acquire`, `release` and refill. chronos is a dependency of this
## module only: the rest of the library never imports it.
##
## THE ADAPTER. The core never waits (core/connection.nim, NO WAITING);
## this module waits for it on the chronos dispatcher of the calling thread:
## * Sockets. A connection's socket is registered with the dispatcher
##   (`register2`) and unregistered before libpq closes it, or as soon as
##   the core finds that libpq has closed it by itself, when the server
##   dropped the connection (core/connection.nim, THE ADAPTER'S HOLD ON THE
##   SOCKET). Each wait arms a reader or a writer callback on it, or both
##   (`addReader2`, `addWriter2`), which the wait removes when it ends,
##   however it ends, so a wait that gave up leaves nothing armed, and
##   nothing is armed while the core runs: the dispatcher can take a closed
##   descriptor off its records only then. While a connection opens,
##   libpq may close its socket and open another, which can get the old
##   one's number (libpq says so of `PQsocket`,
##   https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-PQCONNECTSTARTPARAMS);
##   so in that phase the socket is registered for each wait only, and
##   unregistered before libpq is called again.
## * Time. A need with a deadline is waited for with chronos's
##   `withTimeout`, which cancels the wait at the deadline; a pool's refill
##   sleeps with `sleepAsync`, unless a test replaced it (`sleeper`); and the
##   refill is scheduled with `callSoon`, so it never runs inside the call
##   that closed a connection.
## * Helper threads. An off-loop handshake's thread wakes the dispatcher
##   through a chronos `ThreadSignalPtr`. A task of the adapter's takes the
##   thread's result whenever it comes, however long the caller waited,
##   closes the connection when the caller no longer waits for it, joins the
##   thread once it has ended, and closes the signal.
## * Procedures (core/procedures.nim): `drive` performs each step a
##   procedure yields, with `connectPg`, `runBatch` or the pool's sleeper.
##
## DEADLINES (core/types.nim, DEADLINES). A batch given a deadline waits for
## its socket no longer than until then; when the deadline passes, its
## future fails with `PgDeadlineExceeded` in that turn of the loop, and the
## batch is cancelled on the server and read to its end without its caller
## (core/cancel.nim), by a task of this module's (`driveDrain`), which waits
## on the connection's socket and on the cancel connection's, registered for
## each wait only, until the drain ends or its grace period does. A
## connection opened off the loop sends its cancel from a helper thread,
## which wakes the dispatcher through a `ThreadSignalPtr`, as an off-loop
## handshake does. Meanwhile
## the connection drains:
## * a batch or a wait for notifications started on it waits until the
##   drain has ended, within its own deadline or timeout, and then runs, or
##   finds the connection closed (`PgConnectionError`, 08003, saying why); a
##   batch whose `Canceller` is triggered meanwhile fails at once, nothing
##   sent (ABANDONING A BATCH);
## * a `release` of it is finished when the drain has ended: the pool takes
##   the connection back then, and keeps or replaces it as for any release.
## `acquire` takes a deadline too, and waits for a connection until then, or
## for the pool's acquire timeout when it is given none. A deadline may be
## given as a chronos `Duration` (`deadlineIn(200.milliseconds)`) or as the
## library's (core/types.nim).
##
## ABANDONING A BATCH (core/cancel.nim, ABANDONING A BATCH). Besides
## cancelling the batch's future (CANCELLATION), a caller abandons a batch by
## triggering the `Canceller` it gave it, or by releasing its connection
## while the batch is in flight. Either fails the batch's future with
## `PgCancelled`, in the turn of the loop in which it happens, and the batch
## is cancelled and drained as after a deadline; a release is finished once
## the drain has ended. The batch in flight is kept on its connection's
## binding (`Flight`) for both to reach it, and is abandoned by its own
## `runBatch`, once a step has returned, since either can happen inside a
## step, from a row callback. A `Canceller` belongs to the thread that
## created it, as a connection does: a batch given another thread's is
## refused with `PgUsageError` before anything is sent. A row callback or a
## notification handler that raises abandons its batch the same way, and
## its error reaches the caller unchanged (core/batch.nim, A RAISING
## CALLBACK).
##
## ERRORS. Each procedure that returns a future declares what it raises in
## chronos's `raises` list
## (https://github.com/status-im/nim-chronos/blob/master/docs/src/error_handling.md):
## the library's errors, every one of which derives from `PgError`
## (core/types.nim, ERRORS), and `CancelledError`. Where the caller's own
## code runs inside a procedure (a row callback or a notification handler,
## which any batch and any wait for notifications can run, and a
## re-resolver, which a rotating target's `connect` runs, and with it a
## self-test, `start`, `acquire` and a pool's handshake), what that code
## raises reaches the caller unchanged, as on every adapter, and its type is
## the caller's: those procedures declare `CatchableError`. A callback that
## raises an exception that is neither a `CatchableError` nor a `Defect`
## reaches the caller as chronos's `AsyncExceptionError`, whose `parent` it
## is. `connectPg` runs no code of the caller's, and declares
## `[PgError, CancelledError]`. A future its caller cancels ends as
## cancelled, with chronos's `CancelledError`, never with an error of the
## library.
##
## The dispatcher's calls that watch a socket (`register2`, `addReader2`,
## `addWriter2`) return an OS error when the system refuses them: the
## process has run out of descriptors, or the kernel will not watch one
## more. The adapter makes each through `dispatcher`, and the operation that
## made it raises a `PgConnectionError` in its place, which keeps the OS
## error's message after the call's name, as the std/asyncdispatch adapter
## does: 08001 while a connection opens, which is then closed; 08006 once
## it is open, which is then broken and not used again, and a batch in
## flight is aborted, which closes it (core/batch.nim, `abort`), since the
## adapter can no longer wait for its socket. A refused wait is never
## counted as the socket being ready: a refusal that lasts would then make
## a batch step and wait again without end. A drain the dispatcher refuses
## closes its connection (core/cancel.nim, `fail`), and the reason it
## records keeps the message too. Where a call only cleans up
## (`unregister2`, `removeReader2`, `removeWriter2`), its failure is
## ignored, so that it never replaces the error already on its way to the
## caller.
##
## CANCELLATION. Cancelling a future of this module (`cancelSoon`,
## `cancelAndWait`) ends it as cancelled at once, in the turn of the loop in
## which the cancellation reaches it, and leaves nothing behind:
## * A batch (`runBatch`, and the one-statement procedures and `listen`,
##   which run one) is abandoned: it is cancelled on the server and read to
##   its end under the adapter, as after a deadline (DEADLINES), and nothing
##   it left on the connection reaches a later batch. The connection stays
##   out of its pool, if released meanwhile, until that drain has ended.
## * Opening a connection: a connection being opened on the loop is closed;
##   one being opened on a helper thread is closed when the thread delivers
##   it.
## * A wait for notifications ends; the connection is unchanged.
## * An `acquire` that waits leaves the pool's queue, and a connection a
##   release handed to it in the same turn of the loop goes back to the pool.
## * A procedure (a rotating target's `connect`, a self-test, `start`, the
##   pool's handshake inside `acquire`) unwinds: the step it waited for is
##   answered with the cancellation, which the procedure raises where it
##   reads the answer, so that its own clean-up runs (a self-test closes its
##   connections, the pool's handshake takes back its count), and no further
##   step is performed. A pool's refill, which nothing cancels yet, would
##   end the same way, without retrying (core/procedures.nim,
##   CANCELLATION).
##
## Every future it returns is a chronos future, and it registers its sockets
## with the dispatcher of the thread that opened them. A connection or a
## pool is used only on the thread that created it, never in a process
## forked from its own, and only through this module, not another
## adapter's: anywhere else, each of its operations raises `PgUsageError`
## before it reaches libpq or the dispatcher (core/ownership.nim).

import std/[monotimes, options]
from std/oserrors import osErrorMsg
from std/times import initDuration
import pkg/chronos
import pkg/chronos/threadsync
import ./core/[types, connection, batch, cancel, procedures, rotating_target,
               selftest, pool, surface]
when defined(faststreamsPgTestSwitches):
  import ./private/test_switches

export surface

const adapterName = "faststreams_pg/chronos"
  ## The name its connections and pools record, which each of its
  ## operations checks (core/ownership.nim).

type
  OnConnect* = proc (c: PgConnection): Future[void].Raising([
      CatchableError]) {.closure, gcsafe, raises: [].}
    ## A pool's on-connect hook (core/pool.nim, THE ON-CONNECT HOOK): a
    ## chronos procedure declared `{.async: (raises: [CatchableError]).}`.

  ChronosHook = ref object of RootObj
    run: OnConnect

  Sleeper* = proc (ms: int): Future[void].Raising([CancelledError]) {.
      closure, gcsafe, raises: [].}
    ## Replaces the clock a warm pool's refill waits on. Left nil outside
    ## tests, which means chronos's `sleepAsync`.

  SocketWait = Future[bool].Raising([CancelledError])
    ## A wait for a socket, which completes with whether the socket became
    ## readable (`arm`).

  ChronosBinding = ref object of ConnBinding
    ## A connection's socket, as the dispatcher holds it.
    fd: AsyncFD
    registered: bool
    armed: SocketWait ## the wait whose callbacks are on the socket; nil when none
    # Its drain and its batch in flight (module header, DEADLINES and
    # ABANDONING A BATCH): completed when its drain ends, nil when it does
    # not drain; the pool a release while it drained, or while its batch was
    # in flight, gives it back to once the drain has ended; and the batch in
    # flight on it, nil when none.
    drained: Future[void].Raising([])
    pendingRelease: PgPool
    flight: Flight
    when defined(faststreamsPgTestSwitches):
      opening: bool ## test builds only: a handshake on the loop runs (`detach`)

  Flight = ref object of CancelListener
    ## A batch in flight, which its caller can abandon (module header,
    ## ABANDONING A BATCH); also a batch that waits for an earlier batch's
    ## drain before it starts, which its `Canceller` can end (`waitForDrain`).
    abandoned: ref PgCancelled ## set once it is to be abandoned
    # The batch's connection; nil for a batch that waits for a drain, which
    # has no step to stop.
    conn: PgConnection
    woken: Future[void].Raising([]) ## completed then, to end the batch's wait

  ChronosPool = ref object of PoolBinding
    ## What a pool keeps for this adapter.
    sleeper: Sleeper
    when defined(faststreamsPgTestSwitches):
      refillRun: FutureBase ## test builds only: the refill, for tests to cancel

  ChronosWaiter = ref object of PoolWaiter
    ## A caller waiting in `acquire`. Only this module finishes `fut`:
    ## `deliver` completes it, a failed replacement fails it, and nothing
    ## cancels it.
    fut: Future[PgConnection].Raising([CatchableError])

proc chronosBinding(c: PgConnection): ChronosBinding = ChronosBinding(c.binding)

proc abandonWith(f: Flight; e: ref PgCancelled) =
  ## Asks for the batch to be abandoned with `e` (module header, ABANDONING
  ## A BATCH): its `runBatch` does so once its step has returned.
  if f.abandoned != nil: return
  f.abandoned = e
  # Its step, if one runs now (the request came from a row callback or a
  # notification handler), runs none of that code again and returns
  # (core/connection.nim, `abandonAsked`).
  if f.conn != nil: f.conn.askAbandon()
  if not f.woken.finished: f.woken.complete()

method wake(f: Flight) =
  f.abandonWith(cancelledError("the batch was abandoned through its " &
                               "Canceller: it is cancelled on the server, " &
                               "and the rest of it is read before the " &
                               "connection is used again"))

proc chronosPool(p: PgPool): ChronosPool = ChronosPool(p.binding)

template callerCode(body: untyped) =
  ## Runs `body`, in which the core may run the caller's own code: a row
  ## callback, a notification handler, a re-resolver or a pool's jitter
  ## (module header, ERRORS). Nim assumes such a call can raise any
  ## `Exception`; what it raises leaves here unchanged when it is a
  ## `CatchableError` (or a `Defect`), and as chronos's
  ## `AsyncExceptionError` otherwise, so that the procedures around it can
  ## declare `CatchableError`. The cast tells chronos, which requires its
  ## async procedures to be GC-safe, what holds by construction: that code
  ## runs on the thread of the connection or the pool it belongs to
  ## (core/ownership.nim), as part of the caller's own await, and the
  ## library hands it nothing of another thread's.
  {.cast(gcsafe).}:
    try:
      body
    except CatchableError as e:
      raise e
    except Defect as e:
      raise e
    except Exception as e:
      raise (ref AsyncExceptionError)(msg: e.msg, parent: e)

# Calls of the dispatcher (module header, ERRORS)

template dispatcher(call: static string; body: untyped): string =
  ## Makes `body`, the dispatcher's call named `call`, which returns
  ## chronos's `Result[void, OSErrorCode]`: "" when it succeeded, and
  ## otherwise the call's name and the OS error's message.
  block:
    var failure = ""
    var make = true
    when defined(faststreamsPgTestSwitches):
      # The stand-in `FASTSTREAMS_PG_TEST_DISPATCHER=<call>`
      # (private/test_switches.nim): the call fails, as the system refusing
      # it would make it, without reaching the dispatcher.
      if switchValue(dispatcherSwitch) == call:
        failure = call & " failed: " & dispatcherStandIn(call).msg
        make = false
    if make:
      let r = body
      if r.isErr: failure = call & " failed: " & osErrorMsg(r.error)
    when defined(faststreamsPgTestSwitches):
      # The fault `drop_os_message` (private/test_switches.nim): the OS
      # error's message is dropped, as before the adapter kept it.
      if failure.len > 0 and
          switchValue(chronosSwitch) == "drop_os_message":
        failure = call & " failed"
    failure

proc cannotWatch(failure: string): string =
  ## What the `PgConnectionError` raised for the dispatcher's `failure`
  ## says.
  "the event loop cannot watch the socket: " & failure

proc watchLost(c: PgConnection; failure: string): ref PgConnectionError =
  ## The error of a connection in use whose socket the dispatcher refused
  ## to watch (08006): it is marked broken, and is not used again.
  c.broken = true
  connectionError(cannotWatch(failure), "08006")

# Waiting on the socket

proc disarm(b: ChronosBinding) =
  ## Removes the callbacks of the wait armed on the socket, if any; its
  ## future is left as it is.
  if b.armed != nil:
    b.armed = nil
    discard removeReader2(b.fd)
    discard removeWriter2(b.fd)

proc detach(b: ChronosBinding) =
  ## Takes the socket off the dispatcher, without closing it.
  b.disarm()
  if b.registered:
    var unregister = true
    when defined(faststreamsPgTestSwitches):
      # The fault `keep_replaced` (private/test_switches.nim): while a
      # connection opens, the adapter forgets the socket without taking it
      # off the dispatcher, which keeps its registration.
      unregister = not (b.opening and
                        switchValue(chronosSwitch) == "keep_replaced")
    if unregister: discard unregister2(b.fd)
    b.registered = false

proc attach(b: ChronosBinding; fd: cint): string =
  ## Registers `fd` with the dispatcher, in place of the socket registered
  ## before: "" when it did, and the dispatcher's failure when it refused
  ## (`dispatcher`), the socket then not registered.
  if b.registered and b.fd == AsyncFD(fd): return ""
  b.detach()
  b.fd = AsyncFD(fd)
  result = dispatcher("register2"):
    register2(b.fd)
  b.registered = result.len == 0

method unbind(b: ChronosBinding) =
  ## libpq is about to close the socket, or has closed it
  ## (core/connection.nim, THE ADAPTER'S HOLD ON THE SOCKET). A wait still
  ## armed on it ends as though the socket were readable, so that its caller
  ## asks the core again, which finds the connection closed.
  let waiting = b.armed
  b.detach()
  if waiting != nil and not waiting.finished: waiting.complete(true)

proc arm(b: ChronosBinding; wait: Wait; failure: var string): SocketWait =
  ## Waits until the registered socket is ready for `wait`; completes with
  ## whether it became readable. A wait still armed on the socket is
  ## replaced: its callbacks are removed, and its future is left to its own
  ## deadline or cancellation. Cancelling the wait removes its callbacks.
  ## When the dispatcher refuses to watch the socket, returns nil, with
  ## nothing armed, and sets `failure` to what it said (`dispatcher`); the
  ## caller fails its operation (module header, ERRORS).
  failure = ""
  let fut = SocketWait.init("faststreams_pg.socket")
  b.disarm()
  b.armed = fut
  proc settle(readable: bool) =
    if fut.finished: return # a callback queued in the same turn as another
    if b.armed == fut: b.disarm()
    fut.complete(readable)
  proc onRead(udata: pointer) {.gcsafe, raises: [].} = settle(true)
  proc onWrite(udata: pointer) {.gcsafe, raises: [].} = settle(false)
  proc onCancel(udata: pointer) {.gcsafe, raises: [].} =
    var take = true
    when defined(faststreamsPgTestSwitches):
      # The fault `keep_armed_on_cancel` (private/test_switches.nim): a
      # cancelled wait leaves its callbacks armed on the socket.
      take = switchValue(chronosSwitch) != "keep_armed_on_cancel"
    if take and b.armed == fut: b.disarm()
  if wait in {waitRead, waitReadWrite}:
    failure = dispatcher("addReader2"):
      addReader2(b.fd, onRead)
  if failure.len == 0 and wait in {waitWrite, waitReadWrite}:
    failure = dispatcher("addWriter2"):
      addWriter2(b.fd, onWrite)
  if failure.len > 0:
    when defined(faststreamsPgTestSwitches):
      # The fault `arm_as_ready` (private/test_switches.nim): the refused
      # wait counts as the socket being ready, so that a refusal that lasts
      # makes a batch step and wait again without end.
      if switchValue(chronosSwitch) == "arm_as_ready":
        failure = ""
        settle(true)
        return fut
    # Takes off what was armed before the refusal, if anything.
    b.disarm()
    return nil
  fut.cancelCallback = onCancel
  fut

# Opening a connection (core/connection.nim, OPENING A CONNECTION)

proc openOnLoop(c: PgConnection; b: ChronosBinding; conninfo: string;
                timeoutMs: int) {.async: (raises: [PgError,
                    CancelledError]).} =
  when defined(faststreamsPgTestSwitches):
    b.opening = true
  var (opening, need) = c.startOnLoop(conninfo, timeoutMs)
  while need.wait != waitNone:
    let remaining = millisUntil(need.deadline.get)
    if remaining <= 0:
      raise opening.timedOut()
    var failure = b.attach(need.fd)
    var wait: SocketWait = nil
    if failure.len == 0: wait = b.arm(need.wait, failure)
    if failure.len > 0:
      # Closing the half-open connection takes its socket off the
      # dispatcher, if it holds it (module header, ERRORS).
      b.detach()
      opening.abandon()
      raise c.openError(cannotWatch(failure))
    var ready = false
    try:
      ready = await wait.withTimeout(milliseconds(remaining))
    except CancelledError as e:
      b.detach()
      var close = true
      when defined(faststreamsPgTestSwitches):
        # The fault `keep_handshake` (private/test_switches.nim): the
        # half-open connection is left open.
        close = switchValue(chronosSwitch) != "keep_handshake"
      if close: opening.abandon()
      raise e
    # libpq may replace the socket at its next call, possibly with one that
    # gets the same number (module header, Sockets).
    var keep = false
    when defined(faststreamsPgTestSwitches):
      # The fault `keep_replaced`: the socket stays registered across the
      # call, and `detach` forgets it without taking it off the dispatcher
      # once libpq has replaced it.
      keep = switchValue(chronosSwitch) == "keep_replaced"
    if not keep: b.detach()
    if not ready:
      raise opening.timedOut()
    need = opening.resume()
  when defined(faststreamsPgTestSwitches):
    b.opening = false
  let failure = b.attach(need.fd)
  if failure.len > 0:
    c.closeConnection()
    raise c.openError(cannotWatch(failure))

proc wakeThroughSignal(ctx: pointer) {.nimcall, gcsafe.} =
  ## Runs on the helper thread, once its result is in the channel: wakes the
  ## dispatcher through the handshake's signal.
  discard cast[ThreadSignalPtr](ctx).fireSync()

proc collect(opening: OffLoopOpen; signal: ThreadSignalPtr;
             arrived: Future[void].Raising([CancelledError])) {.async: (
                 raises: []).} =
  ## Takes the helper thread's result whenever it comes (module header,
  ## Helper threads): completes `arrived` for a caller still waiting, and
  ## otherwise closes the connection. Then joins the thread once it has
  ## ended, polling rather than blocking the loop, and closes the signal,
  ## which the thread no longer uses.
  while not opening.receive():
    try:
      await signal.wait()
    except AsyncError:
      # The signal cannot be waited on: look for the result again shortly.
      try:
        await sleepAsync(1.milliseconds)
      except CancelledError:
        discard # nothing cancels this task, which must run to its end
    except CancelledError:
      discard # as above
  var close = opening.abandoned or arrived.finished
  when defined(faststreamsPgTestSwitches):
    # The fault `keep_late`: a connection nobody waits for is left open.
    if switchValue(chronosSwitch) == "keep_late": close = false
  if close: opening.closeLate()
  elif not arrived.finished: arrived.complete()
  while opening.threadRunning():
    try:
      await sleepAsync(1.milliseconds)
    except CancelledError:
      discard # as above
  opening.joinThread()
  discard signal.close()

proc openOffLoop(c: PgConnection; b: ChronosBinding; conninfo: string;
                 timeoutMs: int) {.async: (raises: [PgError,
                     CancelledError]).} =
  let opening = c.prepareOffLoop(conninfo, timeoutMs)
  let signal = ThreadSignalPtr.new().valueOr:
    opening.dispose()
    raise c.openError("cannot start the handshake thread: " & error)
  try:
    opening.startThread(wakeThroughSignal, cast[pointer](signal))
  except CatchableError as e:
    discard signal.close()
    raise c.openError("cannot start the handshake thread: " & e.msg)
  let arrived = Future[void].Raising([CancelledError]).init(
      "faststreams_pg.handshake")
  asyncSpawn collect(opening, signal, arrived)
  let remaining = millisUntil(opening.deadline)
  var ready = false
  if remaining > 0:
    try:
      ready = await arrived.withTimeout(milliseconds(remaining))
    except CancelledError as e:
      # The connection, if it arrives, is closed then (`collect`), or now
      # if it already has.
      opening.abandoned = true
      opening.closeLate()
      raise e
  if not ready:
    # A connection that has arrived already is closed here (`timedOut`),
    # and one that arrives later by `collect`.
    raise opening.timedOut()
  let failure = b.attach(opening.adopt())
  if failure.len > 0:
    c.closeConnection()
    raise c.openError(cannotWatch(failure))

proc connectPg*(conninfo: string; profile: PoolProfile;
                timeoutMs = 10_000; offLoop = false;
                cancelGraceMs = DefaultCancelGraceMs): Future[
                    PgConnection] {.async: (raises: [PgError,
                        CancelledError]).} =
  ## Opens a connection without blocking the calling thread. Raises
  ## `PgConnectionError` with SQLSTATE 08001 if libpq cannot parse `conninfo`,
  ## the server is unreachable or refuses the credentials, or the connection
  ## is not ready within `timeoutMs`; the error names the target with every
  ## secret masked. With `offLoop`, the handshake and its CPU work happen on
  ## a helper thread instead of the loop, and so does every handshake to a
  ## target that names a host without `hostaddr`, whose name libpq would
  ## otherwise look up on the loop (core/connection.nim, OPENING A
  ## CONNECTION). `cancelGraceMs` bounds the cancel and the drain of a batch
  ## whose deadline passes, or which is abandoned (module header,
  ## DEADLINES).
  let b = ChronosBinding(adapter: adapterName)
  let c = newConnection(conninfo, profile, b)
  c.cancelGraceMs = cancelGraceMs
  if opensOffLoop(conninfo, offLoop):
    await c.openOffLoop(b, conninfo, timeoutMs)
  else:
    await c.openOnLoop(b, conninfo, timeoutMs)
  c

# Deadlines (core/types.nim, DEADLINES)

proc deadlineIn*(d: chronos.Duration): Deadline =
  ## The deadline `d` from now, for a chronos `Duration`:
  ## `deadlineIn(200.milliseconds)` (module header, DEADLINES).
  deadlineAt(getMonoTime() + initDuration(nanoseconds = d.nanoseconds))

# Drains (core/cancel.nim; module header, DEADLINES)

proc finishRelease(p: PgPool; c: PgConnection) {.gcsafe, raises: [PgError].}

template guarded(d: Drain; body: untyped) =
  ## Runs `body`, a call of the drain into the core, which reads the batch:
  ## a draining batch runs none of the caller's code (core/batch.nim,
  ## DEADLINES AND DRAINS), but Nim assumes the batch's row callbacks, which
  ## the core can call, raise anything. Should anything be raised all the
  ## same, the drain closes the connection, since `driveDrain` raises
  ## nothing.
  {.cast(gcsafe).}:
    try:
      body
    except CatchableError as e:
      d.fail("the drain failed: " & e.msg)
    except Defect as e:
      raise e
    except Exception as e:
      d.fail("the drain failed: " & e.msg)

proc collectCancel(oc: OffLoopCancel; signal: ThreadSignalPtr;
                   arrived: Future[void].Raising([CancelledError])) {.async: (
                       raises: []).} =
  ## Takes the result of an off-loop cancel's helper thread whenever it
  ## comes (core/cancel.nim, THE CANCEL): completes `arrived` while the drain
  ## waits for it, and otherwise frees the cancel connection (`finishLate`).
  ## Then joins the thread once it has ended, polling rather than blocking
  ## the loop, and closes the signal, which the thread no longer uses.
  while not oc.receive():
    try:
      await signal.wait()
    except AsyncError:
      # The signal cannot be waited on: look for the result again shortly.
      try:
        await sleepAsync(1.milliseconds)
      except CancelledError:
        discard # nothing cancels this task, which must run to its end
    except CancelledError:
      discard # as above
  if oc.abandoned: oc.finishLate()
  elif not arrived.finished: arrived.complete()
  while oc.threadRunning():
    try:
      await sleepAsync(1.milliseconds)
    except CancelledError:
      discard # as above
  oc.joinThread()
  discard signal.close()

proc startCancelThread(d: Drain): Future[void].Raising([CancelledError]) =
  ## Starts the helper thread of the drain's off-loop cancel, whose result
  ## completes the returned future once taken (`collectCancel`); nil when
  ## the drain ended instead, having closed the connection.
  let signal = ThreadSignalPtr.new().valueOr:
    d.fail("cannot start the cancel request's thread: " & error)
    return nil
  d.startCancelThread(wakeThroughSignal, cast[pointer](signal))
  if d.ended:
    discard signal.close()
    return nil
  let arrived = Future[void].Raising([CancelledError]).init(
      "faststreams_pg.cancelArrived")
  asyncSpawn collectCancel(d.offLoopCancel, signal, arrived)
  arrived

proc driveDrain(c: PgConnection; b: ChronosBinding; d: Drain) {.async: (
    raises: []).} =
  ## Drives the drain of `c` to its end (core/cancel.nim, THE ADAPTER'S
  ## PART): waits on the connection's socket and on the cancel connection's,
  ## registered for each wait only, until the drain has ended or its grace
  ## period has. Then lets an operation waiting for the drain go on, and
  ## finishes a release that came meanwhile. Nothing cancels it, and it
  ## raises nothing: when the dispatcher will not watch a socket, the
  ## connection is closed (`fail`).
  var needs: DrainNeeds
  if not d.ended:
    guarded(d): needs = d.begin()
  var cancelArrived: Future[void].Raising([CancelledError]) = nil
  if not d.ended and d.offLoopCancel != nil:
    cancelArrived = startCancelThread(d)
  while not d.ended:
    let remaining = millisUntil(needs.deadline)
    if remaining <= 0:
      d.expire()
      break
    var main: SocketWait = nil
    if needs.batch.wait != waitNone:
      var failure = ""
      main = b.arm(needs.batch.wait, failure)
      if failure.len > 0:
        d.fail(cannotWatch(failure))
        break
    let cancelFd = AsyncFD(needs.cancel.fd)
    var cancelReady: Future[void].Raising([CancelledError]) = nil
    if needs.cancel.wait != waitNone:
      var failure = dispatcher("register2"):
        register2(cancelFd)
      if failure.len > 0:
        b.disarm()
        d.fail("the event loop cannot watch the cancel connection's " &
               "socket: " & failure)
        break
      let ready = Future[void].Raising([CancelledError]).init(
          "faststreams_pg.cancel")
      proc onReady(udata: pointer) {.gcsafe, raises: [].} =
        if not ready.finished: ready.complete()
      if needs.cancel.wait == waitRead:
        failure = dispatcher("addReader2"):
          addReader2(cancelFd, onReady)
      else:
        failure = dispatcher("addWriter2"):
          addWriter2(cancelFd, onReady)
      if failure.len > 0:
        discard unregister2(cancelFd)
        b.disarm()
        d.fail("the event loop cannot watch the cancel connection's " &
               "socket: " & failure)
        break
      cancelReady = ready
    let timer = sleepAsync(remaining.milliseconds)
    var waits = @[FutureBase(timer)]
    if main != nil: waits.add FutureBase(main)
    if cancelReady != nil: waits.add FutureBase(cancelReady)
    if cancelArrived != nil: waits.add FutureBase(cancelArrived)
    try:
      discard await race(waits)
    except CancelledError, ValueError:
      discard # nothing cancels this task, and the list is never empty
    timer.cancelSoon()
    if cancelReady != nil:
      # Taken off before the core polls the cancel again, which may close
      # its socket or open another (core/cancel.nim, THE CANCEL).
      if needs.cancel.wait == waitRead: discard removeReader2(cancelFd)
      else: discard removeWriter2(cancelFd)
      discard unregister2(cancelFd)
    let mainReady = main != nil and main.finished
    if main != nil and not mainReady: b.disarm()
    let cancelDone = cancelReady != nil and cancelReady.finished
    let cancelIn = cancelArrived != nil and cancelArrived.finished
    if not mainReady and not cancelDone and not cancelIn:
      d.expire() # the grace period ended first
      break
    if mainReady:
      var readable = false
      try:
        readable = main.read()
      except CatchableError:
        discard # it completed: there is nothing to raise
      guarded(d): needs = d.batchReady(readable)
    if cancelDone and not d.ended:
      guarded(d): needs = d.cancelReady()
    if cancelIn and not d.ended:
      guarded(d): needs = d.cancelArrived()
      cancelArrived = nil
  let drained = b.drained
  b.drained = nil
  if drained != nil and not drained.finished: drained.complete()
  let pool = b.pendingRelease
  b.pendingRelease = nil
  if pool != nil:
    try:
      pool.finishRelease(c)
    except CatchableError:
      discard # the pool's own thread: the ownership check passes

proc startDrain(c: PgConnection; b: ChronosBinding; run: BatchRun) =
  ## Abandons the batch, which sends its cancel, and starts the task that
  ## drains it (`driveDrain`). When the batch has ended there is nothing to
  ## drain, and a release that waited for it is finished at once. Nothing is
  ## left armed on the socket while the core reads it.
  b.disarm()
  let d = run.abandon()
  if d == nil:
    let pool = b.pendingRelease
    b.pendingRelease = nil
    if pool != nil:
      try:
        pool.finishRelease(c)
      except CatchableError:
        discard # the pool's own thread: the ownership check passes
    return
  b.drained = Future[void].Raising([]).init("faststreams_pg.drained",
                                            {FutureFlag.OwnCancelSchedule})
  asyncSpawn c.driveDrain(b, d)

proc waitForDrain(c: PgConnection; b: ChronosBinding;
                  deadline: Option[MonoTime];
                  canceller: Canceller = nil) {.async: (raises: [
                      CatchableError]).} =
  ## Waits until the connection's drain has ended (module header,
  ## DEADLINES), at most until `deadline`, at which it raises
  ## `PgDeadlineExceeded`, nothing having been sent. A batch waits with its
  ## `canceller`, if it has one: once that is triggered, also before the
  ## wait, the wait ends at once with `PgCancelled`, nothing having been
  ## sent, while the drain goes on (module header, ABANDONING A BATCH). It
  ## waits through `race`, which leaves the drain's own future as it is when
  ## the caller is cancelled.
  var wait = true
  when defined(faststreamsPgTestSwitches):
    # The fault `no_wait_for_drain` (private/test_switches.nim).
    wait = switchValue(cancelSwitch) != "no_wait_for_drain"
  if not wait: return
  var observe = canceller != nil
  when defined(faststreamsPgTestSwitches):
    # The faults `drain_wait_ignores_canceller` and `canceller_checked_early`
    # (private/test_switches.nim): the wait does not look at the canceller.
    if switchValue(cancelSwitch) in ["drain_wait_ignores_canceller",
                                     "canceller_checked_early"]:
      observe = false
  # The batch, waiting, as its canceller wakes it; `listen` wakes it at once
  # when the canceller was triggered already. It is not the batch in flight
  # (`ChronosBinding.flight`): a release meanwhile finds the connection
  # draining, not a batch to abandon.
  var waiter: Flight = nil
  if observe:
    waiter = Flight(woken: Future[void].Raising([]).init(
        "faststreams_pg.cancelledWhileWaiting", {FutureFlag.OwnCancelSchedule}))
    canceller.listen(waiter)
  try:
    while c.draining and b.drained != nil:
      let drained = b.drained
      var others: seq[FutureBase] = @[]
      if waiter != nil: others.add FutureBase(waiter.woken)
      if deadline.isNone:
        discard await race(FutureBase(drained), others)
      else:
        let remaining = millisUntil(deadline.get)
        if remaining <= 0:
          raise c.deadlinePassed("while the connection drained an abandoned " &
                                 "batch, before anything was sent")
        let timer = sleepAsync(remaining.milliseconds)
        others.add FutureBase(timer)
        try:
          discard await race(FutureBase(drained), others)
        finally:
          timer.cancelSoon()
      if waiter != nil and waiter.abandoned != nil:
        raise cancelledError("the batch's Canceller was triggered before " &
                             "the batch could start, while the drain of an " &
                             "earlier batch held its connection: nothing was " &
                             "sent")
      if not drained.finished:
        raise c.deadlinePassed("while the connection drained an abandoned " &
                               "batch, before anything was sent")
  finally:
    if waiter != nil: canceller.unlisten(waiter)

# Batches (core/batch.nim)

proc runWork(c: PgConnection; items: seq[BatchItem]; script: Option[string];
             deadline = noDeadline(); canceller: Canceller = nil): Future[
                 seq[Outcome]] {.async: (raises: [CatchableError]).} =
  ## Writes the batch's statements and a single Sync at once, then reads
  ## each statement's outcome in order. Statements after a failed one do not
  ## run, and their outcomes say `aborted`. A failing statement is reported
  ## in its outcome, with the server's error, also when what failed is the
  ## Parse that prepared it: the batch raises only when the connection
  ## fails (`PgConnectionError`), its deadline passes (`PgDeadlineExceeded`)
  ## or it is misused (`PgUsageError`), besides what a row callback or a
  ## notification handler raises. A named statement the connection has not
  ## prepared yet is prepared once, before its first use, however often the
  ## batch uses it (core/batch.nim, BATCHES).
  ##
  ## `deadline` bounds sending the batch, the server's work and reading
  ## every result up to its Sync. When it passes, the future fails at once
  ## with `PgDeadlineExceeded`, and the batch is cancelled on the server and
  ## read to its end in the background before the connection is used again,
  ## or the connection is closed (module header, DEADLINES): such a batch
  ## may have run all, some or none of its statements. Cancelling the future
  ## abandons the batch the same way, and the future ends as cancelled
  ## (module header, CANCELLATION). On a connection that is draining an
  ## earlier batch, the batch waits for the drain first.
  ##
  ## `canceller`, once triggered, abandons the batch the same way, and its
  ## future fails with `PgCancelled`; so does releasing the connection while
  ## the batch is in flight (module header, ABANDONING A BATCH). A batch
  ## given a canceller triggered already fails at once, nothing sent, and
  ## so does one whose canceller is triggered while it waits for an earlier
  ## batch's drain. The canceller belongs to the thread that created it:
  ## given another thread's, the batch fails with `PgUsageError`, nothing
  ## sent. A row callback or a notification handler that closes the
  ## connection ends the batch with `PgConnectionError` (08003), the
  ## connection closed (core/connection.nim, CLOSING A CONNECTION).
  c.checkUse(adapterName)
  if canceller != nil: canceller.checkOwner()
  when defined(faststreamsPgTestSwitches):
    if switchValue(cancelSwitch) == "canceller_checked_early" and
        canceller != nil and canceller.cancelled:
      raise cancelledError("the batch's Canceller was triggered before it " &
                           "started: nothing was sent")
  let b = chronosBinding(c)
  # The wait ends at once when the canceller is triggered meanwhile.
  if c.draining: await c.waitForDrain(b, deadline.at, canceller)
  if deadline.at.isSome and millisUntil(deadline.at.get) <= 0:
    raise c.deadlinePassed("before the batch was sent")
  # Checked here too, after any wait for a drain: from here to `listen`,
  # nothing waits.
  var early = false
  when defined(faststreamsPgTestSwitches):
    # The fault `canceller_checked_early` (private/test_switches.nim): the
    # canceller is looked at only before the wait for a drain.
    early = switchValue(cancelSwitch) == "canceller_checked_early"
  if canceller != nil and canceller.cancelled and not early:
    raise cancelledError("the batch's Canceller was triggered before it " &
                         "started: nothing was sent")
  let run = c.beginBatch(items, deadline.at, script)
  let flight = Flight(conn: c, woken: Future[void].Raising([]).init(
      "faststreams_pg.abandoned", {FutureFlag.OwnCancelSchedule}))
  b.flight = flight
  if canceller != nil: canceller.listen(flight)
  try:
    var readable = false
    while true:
      var need: Need
      try:
        callerCode:
          need = run.step(readable)
      except CatchableError as e:
        # A row callback or a notification handler raised: the batch is
        # abandoned, and drained, before its error reaches the caller,
        # unchanged (core/batch.nim, A RAISING CALLBACK).
        if run.callerRaised: c.startDrain(b, run)
        raise e
      if flight.abandoned != nil:
        # Asked for during the step, from a row callback (module header,
        # ABANDONING A BATCH).
        c.startDrain(b, run)
        raise flight.abandoned
      if need.wait == waitNone:
        return run.outcomes()
      var inTime = true
      var failure = ""
      let wait = b.arm(need.wait, failure)
      if failure.len > 0:
        # The adapter cannot wait for the batch, nor drain it, so it closes
        # the connection (module header, ERRORS).
        run.abort()
        raise c.watchLost(failure)
      try:
        var timer: Future[void].Raising([CancelledError]) = nil
        if need.deadline.isSome:
          let remaining = millisUntil(need.deadline.get)
          if remaining > 0: timer = sleepAsync(remaining.milliseconds)
          else: inTime = false
        if inTime:
          # `race` leaves the futures it is given as they are, also when
          # this future is cancelled, which the handler below takes care of.
          var waits = @[FutureBase(wait), FutureBase(flight.woken)]
          if timer != nil: waits.add FutureBase(timer)
          try:
            discard await race(waits)
          except ValueError:
            discard # the list is never empty
          finally:
            if timer != nil: timer.cancelSoon()
          if wait.finished: readable = wait.read()
          elif flight.abandoned == nil: inTime = false # the deadline
        if not wait.finished: b.disarm()
      except CancelledError as e:
        var abandon = true
        when defined(faststreamsPgTestSwitches):
          # The fault `keep_batch`: the batch is left in flight.
          abandon = switchValue(chronosSwitch) != "keep_batch"
        if abandon: c.startDrain(b, run)
        else: b.disarm()
        raise e
      if flight.abandoned != nil:
        c.startDrain(b, run)
        raise flight.abandoned
      if not inTime:
        # The deadline: the caller gets its error now, in this turn, and the
        # batch is cancelled and drained without it (module header,
        # DEADLINES).
        let e = run.timedOut()
        c.startDrain(b, run)
        raise e
  finally:
    if b.flight == flight: b.flight = nil
    if canceller != nil: canceller.unlisten(flight)
    if b.pendingRelease != nil and not c.draining:
      # A release asked for the batch to be abandoned, and the batch ended
      # otherwise (its connection failed): nothing drains to finish the
      # release, which is finished now.
      let pool = b.pendingRelease
      b.pendingRelease = nil
      pool.finishRelease(c)

proc runBatch*(c: PgConnection; items: seq[BatchItem];
               deadline = noDeadline(); canceller: Canceller = nil): Future[
                   seq[Outcome]] {.async: (raises: [CatchableError]).} =
  ## Runs the batch `items` (`runWork`, which says how).
  return await c.runWork(items, none(string), deadline, canceller)

proc runScript*(c: PgConnection; sql: string; deadline = noDeadline();
                canceller: Canceller = nil): Future[void] {.
    async: (raises: [CatchableError]).} =
  ## Runs `sql`, a text of statements without parameters, by the simple
  ## query protocol (core/batch.nim, SCRIPTS), which runs them in order and
  ## stops at the first that fails; raises `PgServerError` for it, with
  ## every field. Deadlines, the `Canceller` and a cancelled future work as
  ## for a batch. Raises `PgUsageError`, before anything is sent, on a
  ## connection whose pool has a catalog, and while another operation uses
  ## the connection.
  let outcomes = await c.runWork(@[], some(sql), deadline, canceller)
  outcomes[0].raiseFor()

proc queryImpl(c: PgConnection; stmt: Statement; args: seq[PgParam];
               deadline: Deadline): Future[PgResult] {.async: (
                   raises: [CatchableError]).} =
  let outcomes = await c.runBatch(@[item(stmt, args)], deadline)
  outcomes[0].raiseFor()
  outcomes[0].result

proc query*(c: PgConnection; stmt: Statement;
            args: openArray[PgParam] = []; deadline = noDeadline()): Future[
                PgResult].Raising([CatchableError]) =
  ## Runs a single statement and returns its rows as an owned result, safe
  ## to keep across awaits. A statement the server rejects raises
  ## `PgServerError`, with the server's SQLSTATE and message; otherwise it
  ## raises as `runBatch` does, `deadline` included.
  c.queryImpl(stmt, @args, deadline)

proc query*(c: PgConnection; sql: string;
            args: openArray[PgParam] = []; deadline = noDeadline()): Future[
                PgResult].Raising([CatchableError]) =
  c.queryImpl(statement(sql), @args, deadline)

proc forEachRowImpl(c: PgConnection; stmt: Statement; args: seq[PgParam];
                    onRow: proc (row: PgRowBorrowed) {.closure.};
                    deadline: Deadline): Future[int64] {.async: (
                        raises: [CatchableError]).} =
  let outcomes = await c.runBatch(@[item(stmt, args, onRow)], deadline)
  outcomes[0].raiseFor()
  outcomes[0].result.rowsAffected

proc forEachRow*(c: PgConnection; stmt: Statement; args: openArray[PgParam];
                 onRow: proc (row: PgRowBorrowed) {.closure.};
                 deadline = noDeadline()): Future[int64].Raising(
                     [CatchableError]) =
  ## Runs a single statement in single-row mode and calls `onRow` for each
  ## row with a borrowed view, valid only during that call (core/types.nim,
  ## READING ROWS). Returns the number of rows. Raises as `query` does.
  c.forEachRowImpl(stmt, @args, onRow, deadline)

proc forEachRow*(c: PgConnection; sql: string; args: openArray[PgParam];
                 onRow: proc (row: PgRowBorrowed) {.closure.};
                 deadline = noDeadline()): Future[int64].Raising(
                     [CatchableError]) =
  c.forEachRowImpl(statement(sql), @args, onRow, deadline)

proc execImpl(c: PgConnection; sql: string; args: seq[PgParam];
              deadline: Deadline): Future[int64] {.async: (
                  raises: [CatchableError]).} =
  let outcomes = await c.runBatch(@[item(Statement(sql: sql), args)],
                                  deadline)
  outcomes[0].raiseFor()
  outcomes[0].result.rowsAffected

proc exec*(c: PgConnection; sql: string;
           args: openArray[PgParam] = []; deadline = noDeadline()): Future[
               int64].Raising([CatchableError]) =
  ## Runs a statement whose rows are not wanted, always as the unnamed
  ## statement whatever the profile: meant for transaction control and for
  ## statements that run once. Raises as `query` does.
  c.execImpl(sql, @args, deadline)

# LISTEN/NOTIFY (core/connection.nim)

proc rollbackIfOpen*(c: PgConnection; deadline = noDeadline()) {.
    async: (raises: [CatchableError]).} =
  ## Sends `ROLLBACK` only when the connection is inside a transaction, open
  ## or failed. After a `COMMIT` the server refused, it has rolled back
  ## already, and another `ROLLBACK` would only draw warning 25P01 (no
  ## transaction in progress).
  c.checkUse(adapterName)
  if c.needsRollback():
    discard await c.exec("ROLLBACK", deadline = deadline)

proc listen*(c: PgConnection; channel: string;
             onNotify: NotifyHandler) {.async: (raises: [CatchableError]).} =
  ## Adds `onNotify` to the handlers of `channel`, sending LISTEN only for
  ## the channel's first handler.
  c.checkUse(adapterName)
  let sql = c.subscribe(channel, onNotify)
  if sql.len > 0:
    discard await c.exec(sql)

proc pumpNotifications*(c: PgConnection; timeoutMs: int): Future[
    bool] {.async: (raises: [CatchableError]).} =
  ## Waits at most `timeoutMs` for data from the server and hands any
  ## notifications to their handlers. Returns true if the socket became
  ## readable. On a connection that is draining an abandoned batch, it
  ## waits for the drain first, within the same `timeoutMs` (module header,
  ## DEADLINES).
  c.checkUse(adapterName)
  var timeoutMs = timeoutMs
  if c.draining:
    let until = getMonoTime() + initDuration(milliseconds = timeoutMs)
    try:
      await c.waitForDrain(chronosBinding(c), some(until))
    except PgDeadlineExceeded:
      return false # the timeout passed while the connection drained
    timeoutMs = max(0, millisUntil(until))
  var need: Need
  callerCode:
    need = c.beginNotificationWait(timeoutMs)
  let remaining = millisUntil(need.deadline.get)
  if remaining <= 0: return false
  var failure = ""
  let wait = chronosBinding(c).arm(waitRead, failure)
  if failure.len > 0: raise c.watchLost(failure)
  if await wait.withTimeout(milliseconds(remaining)):
    callerCode:
      c.consume()
    return true
  return false

# Procedures (core/procedures.nim)

proc drive(p: Procedure; ctx: StepContext; pool: PgPool = nil) {.async: (
    raises: [CatchableError]).} =
  ## Runs a procedure to its end: performs each step it yields and records
  ## the answer in `ctx` before resuming it. A step's error is the answer
  ## too, which the procedure raises where it reads it; what the procedure
  ## itself raises fails the returned future. `pool` is the pool whose
  ## sleeper a sleep waits on. Cancelled while a step waits, it answers that
  ## step, and every later one without performing it, with the cancellation
  ## (`answerCancellation`), and then ends cancelled (module header,
  ## CANCELLATION).
  var cancelled: ref CancelledError = nil
  while true:
    var step: Step
    var done = false
    callerCode:
      step = p()
      done = finished(p)
    if done: break
    if cancelled != nil:
      ctx.answerCancellation(cancelled)
      continue
    try:
      case step.kind
      of stepConnect:
        ctx.answer(await connectPg(step.conninfo, step.profile,
                                   step.timeoutMs, step.offLoop))
      of stepBatch:
        ctx.answer(await step.conn.runBatch(step.items))
      of stepHook:
        await ChronosHook(step.hook).run(step.hookConn)
        ctx.answerDone()
      of stepSleep:
        let sleeper = if pool != nil: chronosPool(pool).sleeper else: nil
        if sleeper != nil: await sleeper(step.ms)
        else: await sleepAsync(step.ms.milliseconds)
        ctx.answerDone()
    except CancelledError as e:
      cancelled = e
      var unwind = true
      when defined(faststreamsPgTestSwitches):
        # The fault `no_unwind`: the procedure is dropped where it waits.
        unwind = switchValue(chronosSwitch) != "no_unwind"
      if not unwind: raise e
      ctx.answerCancellation(e)
    except CatchableError as e:
      ctx.answerFailure(e)
  if cancelled != nil: raise cancelled

proc connect*(rt: RotatingTarget; profile: PoolProfile;
              timeoutMs = 10_000): Future[PgConnection] {.async: (
                  raises: [CatchableError]).} =
  ## A connection with the target; on a refused credential, one
  ## re-resolution and at most one more attempt (core/rotating_target.nim).
  ## A target that requires verified TLS and does not pass the policy is
  ## refused before anything is sent (`PgConnectionError`, 08001).
  let ctx = StepContext()
  await drive(rt.connectProcedure(profile, timeoutMs, ctx), ctx)
  ctx.connected()

proc selfTest*(rt: RotatingTarget; profile: PoolProfile;
               maxHolders = 4): Future[string] {.async: (
                   raises: [CatchableError]).} =
  ## Runs the profile's self-test (core/selftest.nim) and returns "" when it
  ## passes, or the reason it failed. It opens its connections through `rt`
  ## like the pool does, so a process that starts in the middle of a
  ## credential rotation already follows the new credential here; and a
  ## connection string the verified-TLS policy refuses fails it, with the
  ## policy's reason, rather than escaping it.
  let ctx = SelfTestContext()
  await drive(selfTestProcedure(rt, profile, maxHolders, ctx), ctx)
  ctx.reason

proc selfTest*(target: string; profile: PoolProfile;
               maxHolders = 4): Future[string].Raising([CatchableError]) =
  ## The self-test for a target without credential re-resolution.
  selfTest(newRotatingTarget(target), profile, maxHolders)

# Pools (core/pool.nim)

proc newPgPool*(name, target: string; profile: PoolProfile; maxSize = 8;
                acquireTimeoutMs = 5_000; reresolve: Reresolver = nil;
                offLoopConnect = false; warm = false;
                cancelGraceMs = DefaultCancelGraceMs;
                onNotice: NoticeHandler = nil;
                catalog: openArray[Statement] = [];
                onConnect: OnConnect = nil): PgPool =
  ## `reresolve` lets the pool follow a rotated credential when the server
  ## refuses a new connection's authentication (core/rotating_target.nim);
  ## leave it nil when the credential never changes. With `offLoopConnect`,
  ## every new connection's handshake runs on a helper thread instead of the
  ## event loop, as it does anyway for a target that names a host without
  ## `hostaddr` (core/connection.nim, OPENING A CONNECTION). With `warm`, the
  ## pool is kept at `maxSize` and `acquire` never opens a connection
  ## (core/pool.nim, ON DEMAND OR WARM). `cancelGraceMs` bounds the cancel
  ## and the drain of a batch whose deadline passes, or which is abandoned,
  ## after which its connection is closed (module header, DEADLINES).
  ## `onNotice` receives every notice the server sends on the pool's
  ## connections, with all its fields; without it they are counted
  ## (`stats`, `noticesDropped`) and dropped, never written to stderr
  ## (core/connection.nim, NOTICES).
  ## `catalog`, when given, holds every statement the pool's connections
  ## may run; any other is refused before anything is sent, and the
  ## parameter type names of its statements are resolved when the pool
  ## starts (core/pool.nim, CATALOGS AND TYPE NAMES).
  ## `onConnect` runs on every new connection before it is used, the
  ## self-test's included; a hook that raises refuses the connection
  ## (core/pool.nim, THE ON-CONNECT HOOK).
  createPool(name, target, profile, maxSize, acquireTimeoutMs, reresolve,
             offLoopConnect, warm, ChronosPool(adapter: adapterName),
             cancelGraceMs, onNotice, catalog,
             (if onConnect == nil: nil else: ChronosHook(run: onConnect)))

proc `sleeper=`*(p: PgPool; sleeper: Sleeper) =
  ## Replaces the clock the pool's refill waits on (tests).
  chronosPool(p).sleeper = sleeper

proc sleeper*(p: PgPool): Sleeper = chronosPool(p).sleeper
  ## The clock the pool's refill waits on; nil means `sleepAsync`.

proc handshake(p: PgPool; timeoutMs = 10_000): Future[PgConnection] {.async: (
    raises: [CatchableError]).} =
  ## Opens one new connection for the pool, counted (core/pool.nim), waiting
  ## at most `timeoutMs` for it.
  let ctx = StepContext()
  await drive(p.handshakeProcedure(ctx, timeoutMs), ctx, p)
  ctx.connected()

proc refillTask(p: PgPool) {.async: (raises: []).} =
  ## A warm pool's refill, run to its end. It deals with its own failures,
  ## so nothing reaches the dispatcher.
  let ctx = StepContext()
  try:
    await drive(p.refillProcedure(ctx), ctx, p)
  except CatchableError:
    discard

proc refill*(p: PgPool) =
  ## Schedules a warm pool's refill (core/pool.nim, ON DEMAND OR WARM) on the
  ## dispatcher, unless one is running or scheduled already; does nothing
  ## for an on-demand or closed pool. No handshake ever runs inside this
  ## call.
  p.checkUse(adapterName)
  if not p.requestRefill(): return
  let pool = p
  callSoon(proc (udata: pointer) {.gcsafe, raises: [].} =
    if pool.refillDue():
      let running = refillTask(pool)
      when defined(faststreamsPgTestSwitches):
        chronosPool(pool).refillRun = running
      asyncSpawn running)

when defined(faststreamsPgTestSwitches):
  proc runningRefill*(p: PgPool): FutureBase =
    ## Test builds only: the future of the pool's latest refill, which
    ## nothing in the library cancels, for a test to cancel; nil before the
    ## first.
    chronosPool(p).refillRun

proc start*(p: PgPool) {.async: (raises: [CatchableError]).} =
  ## Runs the self-test. If it fails, for any reason the self-test reports,
  ## the verified-TLS policy's refusal of a connection string included, the
  ## pool refuses every `acquire` with the reason (`PgPoolRefused`), and
  ## `start` raises `PgPoolRefused` carrying it; a later `start` that passes
  ## makes it serve again. A warm pool then fills up to its size in
  ## the background (core/pool.nim). A withheld pool is left alone: no
  ## self-test, no connection, and it keeps refusing.
  p.checkUse(adapterName)
  if p.withheld: return
  let ctx = SelfTestContext()
  await drive(p.startProcedure(ctx), ctx, p)
  p.finishStart(ctx)
  p.refill()

proc reopen(p: PgPool; w: ChronosWaiter) {.async: (raises: []).}

proc finishRelease(p: PgPool; c: PgConnection) =
  ## The pool takes the connection back (core/pool.nim, `beginRelease`).
  let d = p.beginRelease(c)
  if d.refill: p.refill()
  if d.reopenFor != nil: asyncSpawn p.reopen(ChronosWaiter(d.reopenFor))

proc release*(p: PgPool; c: PgConnection) =
  ## Gives a connection back. A connection that failed, is retired or is
  ## still inside a transaction is closed instead of reused; a warm pool then
  ## refills in the background, and an on-demand pool opens a replacement for
  ## the first caller waiting. A connection that is draining an abandoned
  ## batch goes back to the pool once its drain has ended, and stays out of
  ## it until then (module header, DEADLINES). A connection whose batch is
  ## still in flight is released the same way, once that batch, abandoned
  ## by the release, has been cancelled and drained; its future fails with
  ## `PgCancelled` (module header, ABANDONING A BATCH).
  p.checkUse(adapterName)
  c.checkUse(adapterName)
  let b = chronosBinding(c)
  var inFlight = b.flight != nil
  when defined(faststreamsPgTestSwitches):
    # The fault `release_ignores_flight` (private/test_switches.nim).
    if switchValue(cancelSwitch) == "release_ignores_flight": inFlight = false
  if inFlight:
    b.flight.abandonWith(cancelledError("the batch was abandoned by the " &
        "release of its connection: it is cancelled on the server, and " &
        "the rest of it is read before the connection is used again"))
    b.pendingRelease = p # finished once the drain has ended
    return
  var later = c.draining and b.drained != nil
  when defined(faststreamsPgTestSwitches):
    # The fault `release_at_once` (private/test_switches.nim).
    if switchValue(cancelSwitch) == "release_at_once": later = false
  if later:
    b.pendingRelease = p # finished by `driveDrain`
    return
  p.finishRelease(c)

method deliver(w: ChronosWaiter; c: PgConnection) =
  w.fut.complete(c)

proc acquire*(p: PgPool; deadline = noDeadline()): Future[PgConnection] {.
    async: (raises: [CatchableError]).} =
  ## Returns an idle connection, or else the first one released (or, in a
  ## warm pool, opened by the refill) before `deadline`, or within
  ## `acquireTimeoutMs` when it is given none, and raises
  ## `PgDeadlineExceeded` when none comes in that time. An on-demand pool
  ## that is not full opens a connection instead of waiting, and raises what
  ## opening it raised, `PgDeadlineExceeded` when `deadline` ended the
  ## handshake (core/pool.nim, DEADLINES); a warm pool never does. A pool
  ## that refuses to serve raises `PgPoolRefused`. Cancelled while it waits,
  ## it leaves the pool's queue, and a connection a release handed it in the
  ## same turn of the loop goes back to the pool (module header,
  ## CANCELLATION).
  p.checkUse(adapterName)
  let d = p.beginAcquire(deadline.at)
  if d.refill: p.refill()
  case d.kind
  of acquireIdle:
    return d.conn
  of acquireOpen:
    var failure: ref CatchableError = nil
    try:
      return await p.handshake(d.openTimeoutMs)
    except CancelledError as e:
      p.openFailed()
      raise e
    except CatchableError as e:
      failure = e
    raise p.acquireOpenFailed(d, failure)
  of acquireWait:
    let w = ChronosWaiter(fut: Future[PgConnection].Raising(
        [CatchableError]).init("faststreams_pg.acquire",
                               {FutureFlag.OwnCancelSchedule}))
    p.wait(w)
    let timer = sleepAsync(max(0, millisUntil(d.deadline)).milliseconds)
    try:
      discard await race(w.fut, timer)
    except CancelledError as e:
      timer.cancelSoon()
      let handed = p.endWait(w)
      var giveBack = true
      when defined(faststreamsPgTestSwitches):
        # The fault `lose_delivered`: a connection handed over in this turn
        # is dropped.
        giveBack = switchValue(chronosSwitch) != "lose_delivered"
      if giveBack and handed != nil: p.release(handed)
      raise e
    timer.cancelSoon()
    # The core decides how the wait ended (core/pool.nim, `endWait`): a
    # connection handed over before now is the caller's, even when the timer
    # fired in the same turn of the loop. The waiter stays queued; handing
    # out and releasing pass over it.
    let handed = p.endWait(w)
    if handed != nil: return handed
    if w.fut.failed: return await w.fut # the replacement opened for it failed
    raise p.acquireTimedOut(d)

proc reopen(p: PgPool; w: ChronosWaiter) {.async: (raises: []).} =
  ## Opens a new connection for a caller waiting in `acquire`, in place of
  ## one the pool closed on its release.
  var fresh: PgConnection
  try:
    fresh = await p.handshake()
  except CatchableError as e:
    p.openFailed()
    if not w.abandoned: w.fut.fail(e)
    return
  if not p.handTo(w, fresh): # the caller's wait has ended
    try:
      p.release(fresh)
    except CatchableError:
      discard # the pool's own thread: the ownership check passes
