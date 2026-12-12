# SPDX-License-Identifier: Apache-2.0

## nim-faststreams-pg on the std/asyncdispatch event loop: the module a
## program imports to use the library from `{.async.}` procedures.
##
## ```nim
## import std/asyncdispatch
## import faststreams_pg/asyncdispatch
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
## loop (core/surface.nim), and adds the procedures that wait, each of which
## returns a std/asyncdispatch future: opening a connection (`connectPg`),
## batches and the one-statement procedures, LISTEN and notifications, a
## rotating target's `connect`, and a pool's self-test, `start`, `acquire`,
## `release` and refill.
##
## THE ADAPTER. The core never waits (core/connection.nim, NO WAITING);
## this module waits for it, on the dispatcher of the calling thread:
## * Sockets. A connection's socket is registered with the dispatcher, and
##   taken off it (`unbind`) before libpq closes it, or as soon as the core
##   finds that libpq has closed it or, while the connection opens, opened
##   another in its place, which is then registered (core/connection.nim,
##   THE ADAPTER'S HOLD ON THE SOCKET). A socket has at most one read
##   callback and one write callback armed at a time, shared by consecutive
##   waits: a wait that gave up early (a connect timeout,
##   `pumpNotifications`) leaves its callback in place, and the next wait
##   shares it rather than arming a second one. But nothing is left armed
##   when the adapter calls the core in a way that can make libpq close the
##   socket (`disarm`): std/selectors can take a closed descriptor off its
##   records only while nothing is armed on it, and fails otherwise, leaving
##   the number registered. A socket libpq opens in place of another while a
##   connection opens can get the old one's number; the registration then
##   stands for the new socket, since std/selectors hands a socket to the
##   kernel's set only while a callback is armed on it. When the connection
##   is closed while a wait is armed on its socket (by another task), the
##   wait ends as though the socket were ready, and the core then fails the
##   operation with `PgConnectionError` (08003).
## * Time. A need with a deadline is waited for with `withTimeout`, for the
##   milliseconds left until it; a pool's refill sleeps with `sleepAsync`,
##   unless a test replaced it (`sleeper`); and the refill is scheduled with
##   `callSoon`, so it never runs inside the call that closed a connection.
## * Helper threads. An off-loop handshake hands its result back through an
##   `AsyncEvent`, whose callback takes it and then joins the thread,
##   polling rather than blocking the loop.
## * Procedures (core/procedures.nim): `drive` performs each step a
##   procedure yields, with `connectPg`, `runBatch` or the pool's sleeper.
##
## DEADLINES (core/types.nim, DEADLINES). A batch given a deadline waits for
## its socket no longer than until then, on one timer for the whole batch;
## when the deadline passes, its future fails with `PgDeadlineExceeded` in
## that turn of the loop, and the batch is cancelled on the server and read
## to its end without its caller (core/cancel.nim), by a task of this
## module's (`driveDrain`), which waits on the connection's socket and on
## the cancel connection's, registered for each wait only, until the drain
## ends or its grace period does. A connection opened off the loop sends
## its cancel from a helper thread, which hands its result back through an
## `AsyncEvent`, as an off-loop handshake does. Meanwhile the connection drains:
## * a batch or a wait for notifications started on it waits until the
##   drain has ended, within its own deadline or timeout, and then runs, or
##   finds the connection closed (`PgConnectionError`, 08003, saying why); a
##   batch whose `Canceller` is triggered meanwhile fails at once, nothing
##   sent (ABANDONING A BATCH);
## * a `release` of it is finished when the drain has ended: the pool takes
##   the connection back then, and keeps or replaces it as for any release.
## `acquire` takes a deadline too, and waits for a connection until then, or
## for the pool's acquire timeout when it is given none.
##
## ABANDONING A BATCH (core/cancel.nim, ABANDONING A BATCH). A caller also
## abandons a batch by triggering the `Canceller` it gave it, or by
## releasing its connection while the batch is in flight; std/asyncdispatch
## futures cannot be cancelled. Either fails the batch's future with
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
## ERRORS. Every error its procedures raise derives from `PgError`
## (core/types.nim, ERRORS), besides what the caller's own code raises
## inside them. The dispatcher's calls raise std/asyncdispatch's and
## std/selectors' own errors (`OSError`, `IOSelectorsException`,
## `ValueError`) when the system refuses them: the thread's dispatcher,
## created at the adapter's first call on the thread, cannot be created,
## the process has run out of descriptors, or the kernel will not watch one
## more. The adapter makes each call on the loop's thread through
## `dispatcher`, and the operation that made it raises a
## `PgConnectionError` in place of what it raised, which keeps its message
## after the call's name: 08001 while a connection opens, which is then
## closed; 08006 once it is open, which is then broken and not used again,
## and a batch in flight is aborted, which closes it (core/batch.nim,
## `abort`): the adapter can no longer wait for the socket, so it cannot
## read the rest of the batch either.
## Where a call only cleans up, its failure is ignored, not reported.
## Taking a socket off the dispatcher (`unbind`) runs while a connection
## closes, which must go on, often with an error on its way to the caller,
## which the failure must not replace; and an off-loop handshake's event is
## released once the caller's outcome is decided. An event the dispatcher
## may still record after a failure is left open, so that its number is
## not given to another descriptor while it is recorded (core/connection.nim,
## THE ADAPTER'S HOLD ON THE SOCKET). The helper thread ignores a failure to
## wake the loop as well, which would otherwise end the process: the
## caller's wait then ends at its deadline. The timers (`sleepAsync`,
## `withTimeout`) and `callSoon` could fail only in creating the thread's
## dispatcher, which the calls above have created before any of them runs.
##
## Every future it returns is a std/asyncdispatch future, and it registers
## its sockets with the dispatcher of the thread that opened them. A
## connection or a pool is used only on the thread that created it, never
## in a process forked from its own, and only through this module, not
## another adapter's: anywhere else, each of its operations raises
## `PgUsageError` before it reaches libpq or the dispatcher
## (core/ownership.nim).

import std/[asyncdispatch, monotimes, options, times]
import ./core/[types, connection, batch, cancel, procedures, rotating_target,
               selftest, pool, surface]
when defined(faststreamsPgTestSwitches):
  import ./private/test_switches

export surface

const adapterName = "faststreams_pg/asyncdispatch"
  ## The name its connections and pools record, which each of its
  ## operations checks (core/ownership.nim).

type
  OnConnect* = proc (c: PgConnection): Future[void] {.closure, gcsafe.}
    ## A pool's on-connect hook (core/pool.nim, THE ON-CONNECT HOOK).

  AsyncHook = ref object of RootObj
    run: OnConnect

  Sleeper* = proc (ms: int): Future[void] {.closure, gcsafe.}
    ## Replaces the clock a warm pool's refill waits on. Left nil outside
    ## tests, which means std `sleepAsync`.

  AsyncBinding = ref object of ConnBinding
    ## A connection's socket, as registered with the dispatcher.
    fd: AsyncFD
    registered: bool
    pendingRead: Future[void]
    pendingWrite: Future[void]
    # Its drain and its batch in flight (module header, DEADLINES and
    # ABANDONING A BATCH): completed when its drain ends, nil when it does
    # not drain; the pool a release while it drained, or while its batch was
    # in flight, gives it back to once the drain has ended; and the batch in
    # flight on it, nil when none.
    drained: Future[void]
    pendingRelease: PgPool
    flight: Flight

  Flight = ref object of CancelListener
    ## A batch in flight, which its caller can abandon (module header,
    ## ABANDONING A BATCH); also a batch that waits for an earlier batch's
    ## drain before it starts, which its `Canceller` can end (`waitForDrain`).
    abandoned: ref PgCancelled ## set once it is to be abandoned
    # The batch's connection; nil for a batch that waits for a drain, which
    # has no step to stop.
    conn: PgConnection
    woken: Future[void] ## completed then, to end the batch's wait

  AsyncPool = ref object of PoolBinding
    ## What a pool keeps for this adapter.
    sleeper: Sleeper

  AsyncWaiter = ref object of PoolWaiter
    ## A caller waiting in `acquire`.
    fut: Future[PgConnection]

  DispatcherError = object of CatchableError
    ## A call of the dispatcher failed (`dispatcher`). It never leaves this
    ## module: the operation that made the call raises the
    ## `PgConnectionError` of its phase in its place, or, where the call
    ## only cleans up, ignores it (module header, ERRORS).

# Calls of the dispatcher (module header, ERRORS)

template dispatcher(call: static string; body: untyped) =
  ## Makes `body`, the dispatcher's call named `call`, and raises what it
  ## raised as a `DispatcherError`, whose message is the call's name and
  ## the original message.
  try:
    when defined(faststreamsPgTestSwitches):
      # The stand-in `FASTSTREAMS_PG_TEST_DISPATCHER=<call>`
      # (private/test_switches.nim): the call fails, as the system refusing
      # it would make it.
      if switchValue(dispatcherSwitch) == call:
        raise dispatcherStandIn(call)
    body
  except CatchableError as e:
    when defined(faststreamsPgTestSwitches):
      # The fault `dispatcher_unwrapped` of `FASTSTREAMS_PG_TEST_ERRORS`: the
      # error leaves as the dispatcher raised it.
      if switchValue(errorsSwitch) == "dispatcher_unwrapped": raise e
    raise newException(DispatcherError, call & " failed: " & e.msg, e)

proc cannotWatch(e: ref DispatcherError): string =
  ## What the `PgConnectionError` raised in place of `e` says.
  "the event loop cannot watch the socket: " & e.msg

proc watchLost(c: PgConnection; e: ref DispatcherError): ref PgConnectionError =
  ## The error of a connection in use whose socket the dispatcher failed to
  ## watch (08006): it is marked broken, and is not used again.
  c.broken = true
  connectionError(cannotWatch(e), "08006")

method unbind(b: AsyncBinding) =
  ## Takes the socket off the dispatcher. A wait still armed on it ends as
  ## though the socket were ready, so that its caller asks the core again,
  ## which finds the connection closed (core/connection.nim, CLOSING A
  ## CONNECTION): the dispatcher would never complete it once the socket is
  ## unregistered, and a batch waiting without a deadline would wait
  ## forever.
  if b.registered:
    b.registered = false
    let waits = [b.pendingRead, b.pendingWrite]
    b.pendingRead = nil
    b.pendingWrite = nil
    try:
      dispatcher("unregister"):
        unregister(b.fd)
    except CatchableError:
      # A failure is ignored, not reported (module header, ERRORS): closing
      # the connection must go on, and so must the error already on its way
      # to the caller, if any (core/connection.nim, `unbind`). Taking the
      # socket off does not fail anyway: before libpq closes it, the
      # dispatcher removes it from the kernel's set; once libpq has closed
      # it, nothing is armed on it (`disarm`), and the dispatcher only
      # forgets it.
      discard
    if not closeStrands():
      for w in waits:
        # `complete` queues the future's callbacks through the dispatcher's
        # callSoon hook, a procedure variable, which Nim assumes can raise
        # anything; the dispatcher's own hook only appends to its queue. So
        # the waiting caller runs later, never inside this call.
        {.cast(raises: []).}:
          if w != nil and not w.finished: w.complete()

proc abandonWith(f: Flight; e: ref PgCancelled) =
  ## Asks for the batch to be abandoned with `e` (module header, ABANDONING
  ## A BATCH): its `runBatch` does so once its step has returned.
  if f.abandoned != nil: return
  f.abandoned = e
  # Its step, if one runs now (the request came from a row callback or a
  # notification handler), runs none of that code again and returns
  # (core/connection.nim, `abandonAsked`).
  if f.conn != nil: f.conn.askAbandon()
  # `complete` queues the future's callbacks through the dispatcher's
  # callSoon hook, a procedure variable, which Nim assumes can raise
  # anything; the dispatcher's own hook only appends to its queue.
  {.cast(raises: []).}:
    if not f.woken.finished: f.woken.complete()

method wake(f: Flight) =
  f.abandonWith(cancelledError("the batch was abandoned through its " &
                               "Canceller: it is cancelled on the server, " &
                               "and the rest of it is read before the " &
                               "connection is used again"))

method deliver(w: AsyncWaiter; c: PgConnection) =
  # `complete` queues the future's callbacks through the dispatcher's
  # callSoon hook, a procedure variable, which Nim assumes can raise
  # anything; the dispatcher's own hook only appends to its queue.
  {.cast(raises: []).}:
    w.fut.complete(c)

proc asyncBinding(c: PgConnection): AsyncBinding = AsyncBinding(c.binding)

proc asyncPool(p: PgPool): AsyncPool = AsyncPool(p.binding)

# Waiting on the socket

proc watch(b: AsyncBinding; fd: cint) =
  ## Registers `fd` with the dispatcher. When libpq replaced the socket
  ## registered before, the core has normally let go of it already
  ## (`unbind`); one still registered is taken off here. Raises
  ## `DispatcherError` when the dispatcher fails; `registered` still says
  ## whether it holds a socket.
  if b.registered and b.fd == AsyncFD(fd): return
  if b.registered:
    dispatcher("unregister"):
      unregister(b.fd)
    b.registered = false
    b.pendingRead = nil
    b.pendingWrite = nil
  b.fd = AsyncFD(fd)
  dispatcher("register"):
    register(b.fd)
  b.registered = true

proc waitReadable(b: AsyncBinding): Future[void] =
  ## A socket has at most one read callback registered at a time. A wait
  ## that gave up early (`pumpNotifications`, a connect timeout) leaves its
  ## callback in place, and the next wait shares it rather than registering
  ## a second one. Raises `DispatcherError` when the dispatcher fails, and
  ## then leaves no wait to share.
  if b.pendingRead != nil and not b.pendingRead.finished:
    return b.pendingRead
  let fut = newFuture[void]("pg.readable")
  dispatcher("addRead"):
    addRead(b.fd, proc (fd: AsyncFD): bool =
      if not fut.finished: fut.complete()
      true)
  b.pendingRead = fut
  fut

proc waitWritable(b: AsyncBinding): Future[void] =
  if b.pendingWrite != nil and not b.pendingWrite.finished:
    return b.pendingWrite
  let fut = newFuture[void]("pg.writable")
  dispatcher("addWrite"):
    addWrite(b.fd, proc (fd: AsyncFD): bool =
      if not fut.finished: fut.complete()
      true)
  b.pendingWrite = fut
  fut

proc disarm(b: AsyncBinding) =
  ## Takes off the socket a callback that an earlier wait left armed: a
  ## flush whose wait ended on one of its two events leaves the other's, and
  ## a wait that gave up early (`pumpNotifications`) leaves its own. Called
  ## before each call into the core that can make libpq close the socket
  ## (the server dropped the connection), the first of a batch and of a
  ## wait for notifications included: std/selectors takes a closed
  ## descriptor off its records only while nothing is armed on it, and
  ## otherwise fails, leaving the number registered (module header,
  ## Sockets). std/asyncdispatch cannot remove a single callback, so the
  ## socket, still open here, is registered again, which removes them all.
  ## A future that a callback left armed would have completed is not
  ## completed any more: a wait that still shares one ends at its deadline.
  ## Raises `DispatcherError` when the dispatcher fails; `registered` still
  ## says whether it holds the socket.
  if not b.registered: return
  let armed = (b.pendingRead != nil and not b.pendingRead.finished) or
              (b.pendingWrite != nil and not b.pendingWrite.finished)
  when defined(faststreamsPgTestSwitches):
    # The fault `keep_armed` (private/test_switches.nim): the callback is
    # left armed.
    if switchValue(socketSwitch) == "keep_armed": return
  b.pendingRead = nil
  b.pendingWrite = nil
  if armed:
    dispatcher("unregister"):
      unregister(b.fd)
    b.registered = false
    dispatcher("register"):
      register(b.fd)
    b.registered = true

proc either(a, b: Future[void]): Future[void] =
  ## Completes once `a` or `b` completes. It adds a callback to each rather
  ## than replacing the ones they have, which std `or` would do.
  var ret = newFuture[void]("pg.either")
  if a.finished or b.finished:
    ret.complete()
    return ret
  a.addCallback(proc () {.gcsafe.} =
    if not ret.finished: ret.complete())
  b.addCallback(proc () {.gcsafe.} =
    if not ret.finished: ret.complete())
  ret

proc readyBefore(ready, timer: Future[void]): Future[bool] =
  ## Completes with true once `ready` completes, or with false once `timer`
  ## does first. It adds a callback to each rather than replacing the ones
  ## they have, which std `or` and `withTimeout` would do; and once `ready`
  ## has won, it takes its callback off `timer` again, so that a timer that
  ## bounds many waits (a batch's deadline, a drain's grace period) does not
  ## gather one per wait. Only this module puts callbacks on such a timer.
  var ret = newFuture[bool]("pg.readyBefore")
  if ready.finished or timer.finished:
    ret.complete(ready.finished)
    return ret
  ready.addCallback(proc () {.gcsafe.} =
    if not ret.finished:
      timer.clearCallbacks()
      ret.complete(true))
  timer.addCallback(proc () {.gcsafe.} =
    if not ret.finished: ret.complete(false))
  ret

proc finishedWithin(fut: FutureBase; ms: int): Future[bool] =
  ## Completes with true when `fut` finishes and with false after `ms`
  ## milliseconds. It adds a callback to `fut` rather than replacing the ones
  ## it has, which std `withTimeout` would do.
  var ret = newFuture[bool]("pg.finishedWithin")
  if fut.finished:
    ret.complete(true)
    return ret
  fut.addCallback(proc () {.gcsafe.} =
    if not ret.finished: ret.complete(true))
  sleepAsync(ms).addCallback(proc () {.gcsafe.} =
    if not ret.finished: ret.complete(false))
  ret

# Opening a connection (core/connection.nim, OPENING A CONNECTION)

proc openOnLoop(c: PgConnection; b: AsyncBinding; conninfo: string;
                timeoutMs: int) {.async.} =
  var (opening, need) = c.startOnLoop(conninfo, timeoutMs)
  while need.wait != waitNone:
    var w: Future[void]
    try:
      b.watch(need.fd)
      w = if need.wait == waitRead: b.waitReadable() else: b.waitWritable()
    except DispatcherError as e:
      # Closing the half-open connection takes its socket off the
      # dispatcher, if it holds it (module header, ERRORS).
      opening.abandon()
      raise c.openError(cannotWatch(e))
    let remaining = millisUntil(need.deadline.get)
    if remaining <= 0 or not await withTimeout(w, remaining):
      # Closing the connection takes its socket off the dispatcher, which
      # also removes the callback still waiting on it.
      raise opening.timedOut()
    need = opening.resume()
  try:
    b.watch(need.fd)
  except DispatcherError as e:
    c.closeConnection()
    raise c.openError(cannotWatch(e))

proc wakeLoop(ctx: pointer) {.nimcall, gcsafe.} =
  ## Runs on the helper thread, once its result is in the channel: wakes the
  ## loop through the handshake's event. A failure is ignored (module
  ## header, ERRORS): raised on this thread, it would end the process, and
  ## the loop, not woken, gives up on the handshake at its deadline, as the
  ## chronos adapter does when it cannot wake its own. The call does not go
  ## through `dispatcher`, which reads the test switches' environment on
  ## the calling thread.
  try:
    trigger(cast[AsyncEvent](ctx))
  except CatchableError:
    discard

proc releaseEvent(ev: AsyncEvent) =
  ## Takes an off-loop handshake's event off the dispatcher, and closes it.
  ## A failure is ignored, not reported (module header, ERRORS): the
  ## caller's outcome is decided by then. An event the dispatcher could not
  ## take off stays open, since the dispatcher still records its number.
  try:
    dispatcher("unregister"):
      unregister(ev)
  except CatchableError:
    return
  try:
    dispatcher("close"):
      close(ev)
  except CatchableError:
    discard # nothing records the event any more, which is freed regardless

proc joinWhenEnded(o: OffLoopOpen) {.gcsafe.} =
  ## Joins the helper thread once it has finished, polling rather than
  ## blocking the loop.
  if o.threadRunning():
    sleepAsync(1).addCallback(proc () {.gcsafe.} = joinWhenEnded(o))
  else:
    o.joinThread()

proc openOffLoop(c: PgConnection; b: AsyncBinding; conninfo: string;
                 timeoutMs: int) {.async.} =
  let opening = c.prepareOffLoop(conninfo, timeoutMs)
  var ev: AsyncEvent
  try:
    # The thread's dispatcher is created at its first use: here, before the
    # event exists, so that a dispatcher that cannot be created leaves no
    # event behind (below).
    dispatcher("getGlobalDispatcher"):
      discard getGlobalDispatcher()
    dispatcher("newAsyncEvent"):
      ev = newAsyncEvent()
  except DispatcherError as e:
    opening.dispose()
    raise c.openError("cannot start the handshake thread: " & e.msg)
  # When the event fires on the loop: take the thread's result, release the
  # event (triggering it is the last thing the thread does with it), and
  # join the thread once it has finished. These callbacks keep `opening`
  # alive until then, even when the caller is no longer waiting.
  let arrived = newFuture[void]("pg.handshake")
  try:
    dispatcher("addEvent"):
      addEvent(ev, proc (fd: AsyncFD): bool {.gcsafe.} =
        if not opening.receive():
          return false # woken without a result: keep listening
        releaseEvent(ev)
        if opening.abandoned: opening.closeLate()
        else: arrived.complete()
        joinWhenEnded(opening)
        true)
  except DispatcherError as e:
    # The event stays open: std/selectors records an event before the
    # kernel accepts it, and keeps the record when the kernel refuses
    # (module header, ERRORS).
    opening.dispose()
    raise c.openError("cannot start the handshake thread: " & e.msg)
  try:
    opening.startThread(wakeLoop, cast[pointer](ev))
  except CatchableError as e:
    releaseEvent(ev)
    raise c.openError("cannot start the handshake thread: " & e.msg)
  if not await finishedWithin(arrived, millisUntil(opening.deadline)):
    # The deadline wins, also over a result that reached the loop in the
    # same turn, which the event's callback has taken already: `timedOut`
    # closes that connection, and the callback closes one that comes later.
    raise opening.timedOut()
  let fd = opening.adopt()
  try:
    b.watch(fd)
  except DispatcherError as e:
    c.closeConnection()
    raise c.openError(cannotWatch(e))

proc connectPg*(conninfo: string; profile: PoolProfile;
                timeoutMs = 10_000; offLoop = false;
                cancelGraceMs = DefaultCancelGraceMs): Future[
                    PgConnection] {.async.} =
  ## Opens a connection without blocking the calling thread. Raises
  ## `PgConnectionError` with SQLSTATE 08001 if libpq cannot parse `conninfo`,
  ## the server is unreachable or refuses the credentials, the connection
  ## is not ready within `timeoutMs`, or the dispatcher fails (module
  ## header, ERRORS); the error names the target with every secret masked.
  ## With `offLoop`, the handshake and its CPU work happen on a helper
  ## thread instead of the loop, and so does every handshake to a target
  ## that names a host without `hostaddr`, whose name libpq would otherwise
  ## look up on the loop (core/connection.nim, OPENING A CONNECTION).
  ## `cancelGraceMs` bounds the cancel and the drain of a batch whose
  ## deadline passes (module header, DEADLINES).
  let b = AsyncBinding(adapter: adapterName)
  let c = newConnection(conninfo, profile, b)
  c.cancelGraceMs = cancelGraceMs
  if opensOffLoop(conninfo, offLoop):
    await c.openOffLoop(b, conninfo, timeoutMs)
  else:
    await c.openOnLoop(b, conninfo, timeoutMs)
  return c

# Drains (core/cancel.nim; module header, DEADLINES)

proc finishRelease(p: PgPool; c: PgConnection)

proc unwatchCancel(fd: AsyncFD) =
  ## Takes the cancel connection's socket off the dispatcher after a wait,
  ## before the core polls the cancel again, which may close the socket or
  ## open another (core/cancel.nim, THE CANCEL). A failure is ignored: the
  ## socket is still open here, and the dispatcher only takes it out of the
  ## kernel's set.
  try:
    dispatcher("unregister"):
      unregister(fd)
  except CatchableError:
    discard

proc joinCancelWhenEnded(oc: OffLoopCancel) {.gcsafe.} =
  ## Joins a cancel's helper thread once it has finished, polling rather
  ## than blocking the loop.
  if oc.threadRunning():
    sleepAsync(1).addCallback(proc () {.gcsafe.} = joinCancelWhenEnded(oc))
  else:
    oc.joinThread()

proc startCancelThread(d: Drain): Future[void] =
  ## Starts the helper thread of the drain's off-loop cancel (core/cancel.nim,
  ## THE CANCEL), whose result completes the returned future once taken; nil
  ## when the drain ended instead, having closed the connection. An event's
  ## callback takes the result whenever it comes, frees the cancel
  ## connection when the drain has ended meanwhile (`finishLate`), and joins
  ## the thread once it has ended.
  let oc = d.offLoopCancel
  var ev: AsyncEvent
  try:
    dispatcher("newAsyncEvent"):
      ev = newAsyncEvent()
  except DispatcherError as e:
    d.fail("cannot start the cancel request's thread: " & e.msg)
    return nil
  let arrived = newFuture[void]("pg.cancelArrived")
  try:
    dispatcher("addEvent"):
      addEvent(ev, proc (fd: AsyncFD): bool {.gcsafe.} =
        if not oc.receive():
          return false # woken without a result: keep listening
        releaseEvent(ev)
        if oc.abandoned: oc.finishLate()
        elif not arrived.finished: arrived.complete()
        joinCancelWhenEnded(oc)
        true)
  except DispatcherError as e:
    # The event stays open, as in `openOffLoop` (module header, ERRORS).
    d.fail("cannot start the cancel request's thread: " & e.msg)
    return nil
  d.startCancelThread(wakeLoop, cast[pointer](ev))
  if d.ended:
    releaseEvent(ev)
    return nil
  arrived

proc driveDrain(c: PgConnection; b: AsyncBinding; d: Drain) {.async.} =
  ## Drives the drain of `c` to its end (core/cancel.nim, THE ADAPTER'S
  ## PART): waits on the connection's socket and on the cancel connection's,
  ## registered for each wait only, until the drain has ended or its grace
  ## period has, on one timer for the whole drain. Then lets an operation
  ## waiting for the drain go on, and finishes a release that came
  ## meanwhile. It raises nothing: a failure of the dispatcher closes the
  ## connection (`fail`).
  var timer: Future[void] = nil
  try:
    try:
      # What the batch's last wait left armed (module header, Sockets).
      b.disarm()
    except DispatcherError as e:
      d.fail(cannotWatch(e))
    var needs = if d.ended: DrainNeeds() else: d.begin()
    var cancelArrived: Future[void] = nil # the off-loop cancel's result
    if not d.ended and d.offLoopCancel != nil:
      cancelArrived = startCancelThread(d)
    while not d.ended:
      var main, mainReadable, cancelReady: Future[void] = nil
      var cancelFd = AsyncFD(-1)
      try:
        case needs.batch.wait
        of waitNone: discard
        of waitRead:
          mainReadable = b.waitReadable()
          main = mainReadable
        of waitWrite:
          main = b.waitWritable()
        of waitReadWrite:
          mainReadable = b.waitReadable()
          main = b.waitWritable() or mainReadable
        if needs.cancel.wait != waitNone:
          let fd = AsyncFD(needs.cancel.fd)
          dispatcher("register"):
            register(fd)
          cancelFd = fd
          let ready = newFuture[void]("pg.cancelReady")
          let onReady = proc (fd: AsyncFD): bool =
            if not ready.finished: ready.complete()
            true
          if needs.cancel.wait == waitRead:
            dispatcher("addRead"):
              addRead(fd, onReady)
          else:
            dispatcher("addWrite"):
              addWrite(fd, onReady)
          cancelReady = ready
      except DispatcherError as e:
        if int(cancelFd) >= 0: unwatchCancel(cancelFd)
        d.fail(cannotWatch(e))
        break
      var any: Future[void] = nil
      for f in [main, cancelReady, cancelArrived]:
        if f != nil: any = if any == nil: f else: either(any, f)
      if any == nil:
        # Nothing to wait for but the grace period, which a drain that has
        # not ended always has something besides (core/cancel.nim): a wait
        # that never completes leaves the drain to `expire`.
        any = newFuture[void]("pg.nothing")
      if timer == nil:
        let remaining = millisUntil(needs.deadline)
        if remaining > 0: timer = sleepAsync(remaining)
      var ready = false
      if timer != nil: ready = await any.readyBefore(timer)
      if int(cancelFd) >= 0: unwatchCancel(cancelFd)
      if not ready:
        d.expire()
        break
      if main != nil and main.finished:
        try:
          b.disarm()
        except DispatcherError as e:
          d.fail(cannotWatch(e))
          break
        needs = d.batchReady(mainReadable != nil and mainReadable.finished)
      if cancelReady != nil and cancelReady.finished and not d.ended:
        needs = d.cancelReady()
      if cancelArrived != nil and cancelArrived.finished and not d.ended:
        needs = d.cancelArrived()
        cancelArrived = nil
  except CatchableError as e:
    # Nothing above raises but the dispatcher's calls, handled where they
    # are made; a defect of this module is no reason to keep a connection.
    d.fail("the drain failed: " & e.msg)
  finally:
    if timer != nil: timer.clearCallbacks()
    let drained = b.drained
    b.drained = nil
    if drained != nil and not drained.finished: drained.complete()
    let pool = b.pendingRelease
    b.pendingRelease = nil
    if pool != nil: pool.finishRelease(c)

proc startDrain(c: PgConnection; b: AsyncBinding; run: BatchRun) =
  ## Abandons the batch, which sends its cancel, and starts the task that
  ## drains it (`driveDrain`). When the batch has ended there is nothing to
  ## drain, and a release that waited for it is finished at once.
  let d = run.abandon()
  if d == nil:
    let pool = b.pendingRelease
    b.pendingRelease = nil
    if pool != nil: pool.finishRelease(c)
    return
  b.drained = newFuture[void]("pg.drained")
  asyncCheck c.driveDrain(b, d)

proc waitForDrain(c: PgConnection; b: AsyncBinding;
                  deadline: Option[MonoTime];
                  canceller: Canceller = nil) {.async.} =
  ## Waits until the connection's drain has ended (module header,
  ## DEADLINES), at most until `deadline`, at which it raises
  ## `PgDeadlineExceeded`, nothing having been sent. A batch waits with its
  ## `canceller`, if it has one: once that is triggered, also before the
  ## wait, the wait ends at once with `PgCancelled`, nothing having been
  ## sent, while the drain goes on (module header, ABANDONING A BATCH).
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
  # (`AsyncBinding.flight`): a release meanwhile finds the connection
  # draining, not a batch to abandon.
  var waiter: Flight = nil
  if observe:
    waiter = Flight(woken: newFuture[void]("pg.cancelledWhileWaiting"))
    canceller.listen(waiter)
  try:
    while c.draining and b.drained != nil:
      let drained = b.drained
      let ended = if waiter == nil: drained else: either(drained, waiter.woken)
      if deadline.isNone:
        await ended
      else:
        let remaining = millisUntil(deadline.get)
        if remaining <= 0 or not await finishedWithin(ended, remaining):
          raise c.deadlinePassed("while the connection drained an abandoned " &
                                 "batch, before anything was sent")
      if waiter != nil and waiter.abandoned != nil:
        raise cancelledError("the batch's Canceller was triggered before " &
                             "the batch could start, while the drain of an " &
                             "earlier batch held its connection: nothing was " &
                             "sent")
  finally:
    if waiter != nil:
      canceller.unlisten(waiter)
      waiter.woken.clearCallbacks() # this wait's; only this module puts any

# Batches (core/batch.nim)

proc runWork(c: PgConnection; items: seq[BatchItem]; script: Option[string];
             deadline = noDeadline(); canceller: Canceller = nil): Future[
                 seq[Outcome]] {.async.} =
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
  ## may have run all, some or none of its statements. On a connection that
  ## is draining an earlier batch, the batch waits for the drain first.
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
  let b = asyncBinding(c)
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
  # Nothing may be armed on the socket while libpq writes the batch, or
  # reads, which it can do then too (`disarm`); a busy connection's batch
  # keeps what it armed, and `beginBatch` refuses this one. No test shows
  # the stale registration this prevents, which needs libpq to close the
  # socket before the batch first waits: with libpq 17, a connection the
  # server ended, or reset, while a timed-out wait for notifications left
  # its callback armed is found dropped only at the step after that wait,
  # whose own `disarm` has taken the callback off by then.
  # t_dispatcher_failures.nim shows that the callback is taken off here.
  var take = not c.busy and not c.draining
  when defined(faststreamsPgTestSwitches):
    # The fault `keep_armed_at_batch` (private/test_switches.nim): only this
    # call's callback is left armed.
    if switchValue(socketSwitch) == "keep_armed_at_batch": take = false
  if take:
    try:
      b.disarm()
    except DispatcherError as e:
      raise c.watchLost(e)
  let run = c.beginBatch(items, deadline.at, script)
  let flight = Flight(conn: c, woken: newFuture[void]("pg.abandoned"))
  b.flight = flight
  if canceller != nil: canceller.listen(flight)
  var timer: Future[void] = nil # the deadline, one timer for the whole batch
  try:
    var readable = false
    while true:
      var need: Need
      try:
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
      var ready, rd: Future[void] = nil
      try:
        case need.wait
        of waitNone:
          return run.outcomes()
        of waitRead:
          rd = b.waitReadable()
          ready = rd
        of waitWrite:
          ready = b.waitWritable()
        of waitReadWrite:
          rd = b.waitReadable()
          ready = b.waitWritable() or rd
      except DispatcherError as e:
        # Only the dispatcher's calls raise it here. The adapter cannot wait
        # for the batch, nor drain it, so it closes the connection (module
        # header, ERRORS).
        run.abort()
        raise c.watchLost(e)
      ready = either(ready, flight.woken)
      var inTime = true
      if need.deadline.isNone:
        await ready
      else:
        if timer == nil:
          let remaining = millisUntil(need.deadline.get)
          if remaining > 0: timer = sleepAsync(remaining)
        if timer != nil: inTime = await ready.readyBefore(timer)
        else: inTime = false
      flight.woken.clearCallbacks() # this wait's; only this module puts any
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
      readable = rd != nil and rd.finished
      try:
        b.disarm() # the callback of the event that did not come, after an `or`
      except DispatcherError as e:
        run.abort()
        raise c.watchLost(e)
  finally:
    if timer != nil: timer.clearCallbacks()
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
                   seq[Outcome]] =
  ## Runs the batch `items` (`runWork`, which says how).
  c.runWork(items, none(string), deadline, canceller)

proc runScript*(c: PgConnection; sql: string; deadline = noDeadline();
                canceller: Canceller = nil): Future[void] {.async.} =
  ## Runs `sql`, a text of statements without parameters, by the simple
  ## query protocol (core/batch.nim, SCRIPTS), which runs them in order and
  ## stops at the first that fails; raises `PgServerError` for it, with
  ## every field. Deadlines and the `Canceller` work as for a batch. Raises
  ## `PgUsageError`, before anything is sent, on a connection whose pool has
  ## a catalog, and while another operation uses the connection.
  let outcomes = await c.runWork(@[], some(sql), deadline, canceller)
  outcomes[0].raiseFor()

proc queryImpl(c: PgConnection; stmt: Statement; args: seq[PgParam];
               deadline: Deadline): Future[PgResult] {.async.} =
  let outcomes = await c.runBatch(@[item(stmt, args)], deadline)
  outcomes[0].raiseFor()
  return outcomes[0].result

proc query*(c: PgConnection; stmt: Statement; args: openArray[PgParam] = [];
            deadline = noDeadline()): Future[PgResult] =
  ## Runs a single statement and returns its rows as an owned result, safe
  ## to keep across awaits. A statement the server rejects raises
  ## `PgServerError`, with the server's SQLSTATE and message; otherwise it
  ## raises as `runBatch` does, `deadline` included.
  c.queryImpl(stmt, @args, deadline)

proc query*(c: PgConnection; sql: string; args: openArray[PgParam] = [];
            deadline = noDeadline()): Future[PgResult] =
  c.queryImpl(statement(sql), @args, deadline)

proc forEachRowImpl(c: PgConnection; stmt: Statement; args: seq[PgParam];
                    onRow: proc (row: PgRowBorrowed) {.closure.};
                    deadline: Deadline): Future[int64] {.async.} =
  let outcomes = await c.runBatch(@[item(stmt, args, onRow)], deadline)
  outcomes[0].raiseFor()
  return outcomes[0].result.rowsAffected

proc forEachRow*(c: PgConnection; stmt: Statement; args: openArray[PgParam];
                 onRow: proc (row: PgRowBorrowed) {.closure.};
                 deadline = noDeadline()): Future[int64] =
  ## Runs a single statement in single-row mode and calls `onRow` for each
  ## row with a borrowed view, valid only during that call (core/types.nim,
  ## READING ROWS). Returns the number of rows. Raises as `query` does.
  c.forEachRowImpl(stmt, @args, onRow, deadline)

proc forEachRow*(c: PgConnection; sql: string; args: openArray[PgParam];
                 onRow: proc (row: PgRowBorrowed) {.closure.};
                 deadline = noDeadline()): Future[int64] =
  c.forEachRowImpl(statement(sql), @args, onRow, deadline)

proc execImpl(c: PgConnection; sql: string; args: seq[PgParam];
              deadline: Deadline): Future[int64] {.async.} =
  let outcomes = await c.runBatch(@[item(Statement(sql: sql), args)],
                                  deadline)
  outcomes[0].raiseFor()
  return outcomes[0].result.rowsAffected

proc exec*(c: PgConnection; sql: string; args: openArray[PgParam] = [];
           deadline = noDeadline()): Future[int64] =
  ## Runs a statement whose rows are not wanted, always as the unnamed
  ## statement whatever the profile: meant for transaction control and for
  ## statements that run once. Raises as `query` does.
  c.execImpl(sql, @args, deadline)

# LISTEN/NOTIFY (core/connection.nim)

proc rollbackIfOpen*(c: PgConnection; deadline = noDeadline()) {.async.} =
  ## Sends `ROLLBACK` only when the connection is inside a transaction, open
  ## or failed. After a `COMMIT` the server refused, it has rolled back
  ## already, and another `ROLLBACK` would only draw warning 25P01 (no
  ## transaction in progress).
  c.checkUse(adapterName)
  if c.needsRollback():
    discard await c.exec("ROLLBACK", deadline = deadline)

proc listen*(c: PgConnection; channel: string;
    onNotify: NotifyHandler) {.async.} =
  ## Adds `onNotify` to the handlers of `channel`, sending LISTEN only for
  ## the channel's first handler.
  c.checkUse(adapterName)
  let sql = c.subscribe(channel, onNotify)
  if sql.len > 0:
    discard await c.exec(sql)

proc pumpNotifications*(c: PgConnection; timeoutMs: int): Future[
    bool] {.async.} =
  ## Waits at most `timeoutMs` for data from the server and hands any
  ## notifications to their handlers. Returns true if the socket became
  ## readable. On a connection that is draining an abandoned batch, it
  ## waits for the drain first, within the same `timeoutMs` (module header,
  ## DEADLINES).
  c.checkUse(adapterName)
  let b = asyncBinding(c)
  var timeoutMs = timeoutMs
  if c.draining:
    let until = getMonoTime() + initDuration(milliseconds = timeoutMs)
    try:
      await c.waitForDrain(b, some(until))
    except PgDeadlineExceeded:
      return false # the timeout passed while the connection drained
    timeoutMs = max(0, millisUntil(until))
  # Nothing may be armed on the socket while the core hands out the
  # notifications libpq has collected (`disarm`), as before a batch: libpq
  # could close the socket there, and a read callback that an earlier wait
  # for notifications left armed when it timed out would then keep
  # std/selectors from forgetting the closed descriptor. No test shows it:
  # libpq closes the socket only while it reads or writes, or parses what
  # it has read, and parses every complete message it holds whenever it is
  # asked for a result or a notification, which the core does after each
  # read; so the call below, which only asks for notifications, finds
  # nothing new to parse. The adapter keeps its rule of calling the core
  # with nothing armed rather than rely on that. A busy connection's batch
  # keeps what it armed, and `beginNotificationWait` refuses this wait.
  if not c.busy and not c.draining:
    try:
      b.disarm()
    except DispatcherError as e:
      raise c.watchLost(e)
  let need = c.beginNotificationWait(timeoutMs)
  var r: Future[void]
  try:
    r = b.waitReadable()
  except DispatcherError as e:
    raise c.watchLost(e)
  if await withTimeout(r, millisUntil(need.deadline.get)):
    try:
      b.disarm()
    except DispatcherError as e:
      raise c.watchLost(e)
    c.consume()
    return true
  return false

# Procedures (core/procedures.nim)

proc drive(p: Procedure; ctx: StepContext; pool: PgPool = nil) {.async.} =
  ## Runs a procedure to its end: performs each step it yields and records
  ## the answer in `ctx` before resuming it. A step's error is the answer
  ## too, which the procedure raises where it reads it; what the procedure
  ## itself raises fails the returned future. `pool` is the pool whose
  ## sleeper a sleep waits on.
  while true:
    let step = p()
    if finished(p): break
    case step.kind
    of stepConnect:
      try:
        ctx.answer(await connectPg(step.conninfo, step.profile,
                                   step.timeoutMs, step.offLoop))
      except CatchableError as e:
        ctx.answerFailure(e)
    of stepBatch:
      try:
        ctx.answer(await step.conn.runBatch(step.items))
      except CatchableError as e:
        ctx.answerFailure(e)
    of stepHook:
      try:
        await AsyncHook(step.hook).run(step.hookConn)
        ctx.answerDone()
      except CatchableError as e:
        ctx.answerFailure(e)
    of stepSleep:
      let sleeper = if pool != nil: asyncPool(pool).sleeper else: nil
      await (if sleeper != nil: sleeper(step.ms) else: sleepAsync(step.ms))
      ctx.answerDone()

proc connect*(rt: RotatingTarget; profile: PoolProfile;
              timeoutMs = 10_000): Future[PgConnection] {.async.} =
  ## A connection with the target; on a refused credential, one
  ## re-resolution and at most one more attempt (core/rotating_target.nim).
  ## A target that requires verified TLS and does not pass the policy is
  ## refused before anything is sent (`PgConnectionError`, 08001).
  let ctx = StepContext()
  await drive(rt.connectProcedure(profile, timeoutMs, ctx), ctx)
  return ctx.connected()

proc selfTest*(rt: RotatingTarget; profile: PoolProfile;
               maxHolders = 4): Future[string] {.async.} =
  ## Runs the profile's self-test (core/selftest.nim) and returns "" when it
  ## passes, or the reason it failed. It opens its connections through `rt`
  ## like the pool does, so a process that starts in the middle of a
  ## credential rotation, while its configuration still names the old
  ## password, already follows the new one here; and a connection string the
  ## verified-TLS policy refuses fails it, with the policy's reason, rather
  ## than escaping it.
  let ctx = SelfTestContext()
  await drive(selfTestProcedure(rt, profile, maxHolders, ctx), ctx)
  return ctx.reason

proc selfTest*(target: string; profile: PoolProfile;
               maxHolders = 4): Future[string] =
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
  ## and the drain of a batch whose deadline passes, after which its
  ## connection is closed (module header, DEADLINES).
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
             offLoopConnect, warm, AsyncPool(adapter: adapterName),
             cancelGraceMs, onNotice, catalog,
             (if onConnect == nil: nil else: AsyncHook(run: onConnect)))

proc `sleeper=`*(p: PgPool; sleeper: Sleeper) =
  ## Replaces the clock the pool's refill waits on (tests).
  asyncPool(p).sleeper = sleeper

proc sleeper*(p: PgPool): Sleeper = asyncPool(p).sleeper
  ## The clock the pool's refill waits on; nil means `sleepAsync`.

proc handshake(p: PgPool; timeoutMs = 10_000): Future[PgConnection] {.async.} =
  ## Opens one new connection for the pool, counted (core/pool.nim), waiting
  ## at most `timeoutMs` for it.
  let ctx = StepContext()
  await drive(p.handshakeProcedure(ctx, timeoutMs), ctx, p)
  return ctx.connected()

proc refill*(p: PgPool) =
  ## Schedules a warm pool's refill (core/pool.nim, ON DEMAND OR WARM) on the
  ## dispatcher, unless one is running or scheduled already; does nothing
  ## for an on-demand or closed pool. No handshake ever runs inside this
  ## call.
  p.checkUse(adapterName)
  if not p.requestRefill(): return
  let pool = p
  callSoon(proc () {.gcsafe.} =
    if pool.refillDue():
      # The refill deals with its own failures, so nothing reaches the
      # dispatcher. The cast asserts what holds by construction: the pool
      # belongs to this thread, whose loop runs the refill.
      {.cast(gcsafe).}:
        let ctx = StepContext()
        asyncCheck drive(pool.refillProcedure(ctx), ctx, pool))

proc start*(p: PgPool) {.async.} =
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

proc acquire*(p: PgPool; deadline = noDeadline()): Future[
    PgConnection] {.async.} =
  ## Returns an idle connection, or else the first one released (or, in a
  ## warm pool, opened by the refill) before `deadline`, or within
  ## `acquireTimeoutMs` when it is given none, and raises
  ## `PgDeadlineExceeded` when none comes in that time. An on-demand pool
  ## that is not full opens a connection instead of waiting, and raises what
  ## opening it raised, `PgDeadlineExceeded` when `deadline` ended the
  ## handshake (core/pool.nim, DEADLINES); a warm pool never does. A pool
  ## that refuses to serve raises `PgPoolRefused`.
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
    except CatchableError as e:
      failure = e
    raise p.acquireOpenFailed(d, failure)
  of acquireWait:
    let w = AsyncWaiter(fut: newFuture[PgConnection]("pool.acquire"))
    p.wait(w)
    let remaining = millisUntil(d.deadline)
    if remaining > 0:
      discard await finishedWithin(w.fut, remaining)
    # The core decides how the wait ended (core/pool.nim, `endWait`): a
    # connection handed over before now is the caller's, even when the
    # timeout fired in the same turn of the loop. The waiter stays queued;
    # handing out and releasing pass over it.
    let handed = p.endWait(w)
    if handed != nil: return handed
    if w.fut.failed: raise w.fut.error # the replacement opened for it failed
    raise p.acquireTimedOut(d)

proc reopen(p: PgPool; w: AsyncWaiter) {.async.}

proc finishRelease(p: PgPool; c: PgConnection) =
  ## The pool takes the connection back (core/pool.nim, `beginRelease`).
  let d = p.beginRelease(c)
  if d.refill: p.refill()
  if d.reopenFor != nil: asyncCheck p.reopen(AsyncWaiter(d.reopenFor))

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
  let b = asyncBinding(c)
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

proc reopen(p: PgPool; w: AsyncWaiter) {.async.} =
  ## Opens a new connection for a caller waiting in `acquire`, in place of
  ## one the pool closed on its release.
  var fresh: PgConnection
  try:
    fresh = await p.handshake()
  except CatchableError as e:
    p.openFailed()
    if not w.abandoned: w.fut.fail(e)
    return
  if not p.handTo(w, fresh): p.release(fresh) # the caller's wait has ended
