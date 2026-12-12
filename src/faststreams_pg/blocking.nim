# SPDX-License-Identifier: Apache-2.0

## nim-faststreams-pg without an event loop: the module a program imports to
## use the library from ordinary, blocking code, such as a command-line tool,
## a migration runner or a test harness.
##
## ```nim
## import faststreams_pg/blocking
##
## let pool = newPgPool("tool", "host=/run/postgresql dbname=app", session)
## pool.start()
## let c = pool.acquire()
## try:
##   let r = c.query(statement("SELECT $1::int4 + 1", [Int4Oid]), [param(41)])
##   echo r.rows[0].values[0].get
## finally:
##   pool.release(c)
## ```
##
## It brings in the library's types and the procedures that need no event
## loop (core/surface.nim), and adds the procedures that wait, under the
## names and with the meaning the event-loop adapters give them
## (asyncdispatch.nim), except that each one returns its value, or raises its
## error, once its wait is over: opening a connection (`connectPg`), batches
## and the one-statement procedures, LISTEN and notifications, a rotating
## target's `connect`, and a pool's self-test, `start`, `acquire`, `release`
## and `refill`.
##
## THE FACADE. The core never waits (core/connection.nim, NO WAITING); a
## call of this module waits for it on the calling thread, which it blocks
## until the call returns. It must therefore never run on an event loop's
## thread.
## * Sockets. A call waits for what the core needs in poll(2)
##   (https://pubs.opengroup.org/onlinepubs/9699919799/functions/poll.html)
##   on the socket that need names, which it takes from every need, since
##   libpq can replace the socket while a connection opens. Nothing is
##   registered anywhere, so nothing needs undoing when libpq closes a
##   socket; and a need never names a socket libpq has closed, whose number
##   may already be another descriptor's: an operation that would wait on it
##   fails instead (core/connection.nim, THE ADAPTER'S HOLD ON THE SOCKET).
## * Time. A need with a deadline is waited for no longer than the
##   milliseconds left until it on the monotonic clock (`millisUntil`),
##   counted again whenever poll(2) returns early, a signal that interrupts it
##   included (EINTR). Once the deadline has passed, the core is told so
##   (`timedOut`), ready or not. A need without a deadline is waited for as
##   long as it takes.
## * Helper threads. An off-loop handshake's thread wakes the caller by
##   writing to a pipe, which the caller waits on in poll(2) until the
##   handshake's deadline. When the caller gives up first, the call returns
##   at the deadline as usual, and the facade closes the connection the
##   thread delivers later, and joins the thread, at the next connection the
##   calling thread opens (`reapLateHandshakes`), as an event loop would on
##   a later turn. libpq's `connect_timeout` bounds how long that thread runs
##   (core/connection.nim, OPENING A CONNECTION).
## * Procedures (core/procedures.nim): `drive` performs each step a
##   procedure yields with `connectPg`, `runBatch` or a sleep.
## * Deadlines (core/types.nim, DEADLINES). A batch given a deadline waits
##   for its socket no longer than until then. At the deadline the call
##   cancels the batch on the server and reads the rest of it
##   (core/cancel.nim) before it returns: it waits in poll(2) on the
##   connection's socket and on the cancel connection's at once, until the
##   drain has ended, keeping the connection, or the cancel grace period has,
##   closing it; then it raises `PgDeadlineExceeded`. A connection opened
##   off the loop sends its cancel from a helper thread, which wakes the
##   call through a pipe, as an off-loop handshake does; when the call ends
##   first, the thread's cancel connection is freed, and the thread joined,
##   at a later call (`reapLateCancels`). So a call returns at
##   the latest at its deadline plus the grace period, and a connection of
##   this facade never drains outside a call: the next call finds it free,
##   or closed. `acquire` takes a deadline too.
## * Releasing from a callback. The facade has no `Canceller`: nothing but
##   the call runs on its thread to trigger one. But a batch's own row
##   callback or notification handler runs there, inside the call, and may
##   release the batch's connection. The release only asks for the batch to
##   be abandoned (`BlockingBinding`), since the step that runs that code
##   goes on with the connection after it; the call abandons the batch once
##   that step has returned, drains it as at a deadline, gives the
##   connection back to its pool, and raises `PgCancelled`
##   (core/cancel.nim, ABANDONING A BATCH): it too returns at the latest at
##   the release plus the grace period. A close from that code ends the
##   batch with `PgConnectionError` (08003; core/connection.nim, CLOSING A
##   CONNECTION). One that raises abandons the batch too: the call drains
##   it, then raises that error, unchanged (core/batch.nim, A RAISING
##   CALLBACK).
## * Pools. Nothing runs in the background, since nothing but the caller's
##   own call runs on its thread. A warm pool (core/pool.nim, ON DEMAND OR
##   WARM) is filled by `start`, and a connection it closes is replaced when
##   the program calls `refill`, never inside `acquire` or `release`: a warm
##   pool's request path still never runs a handshake. And while a caller
##   waits in `acquire`, no other code of its thread can release a
##   connection to it, so a wait ends at its deadline, or at the pool's
##   acquire timeout, with `PgDeadlineExceeded`: a program that holds every
##   connection of a pool releases one before it acquires another.
##
## A connection or a pool is used only on the thread that created it, never
## in a process forked from its own, and only through this module, not an
## event-loop adapter's: anywhere else, each of its operations raises
## `PgUsageError` before it reaches libpq (core/ownership.nim).

import std/[monotimes, options, os, posix, times]
import ./core/[types, connection, batch, cancel, procedures, rotating_target,
               selftest, pool, surface]
when defined(faststreamsPgTestSwitches):
  import ./private/test_switches

export surface

const adapterName = "faststreams_pg/blocking"
  ## The name its connections and pools record, which each of its
  ## operations checks (core/ownership.nim).

type
  OnConnect* = proc (c: PgConnection) {.closure, gcsafe.}
    ## A pool's on-connect hook (core/pool.nim, THE ON-CONNECT HOOK).

  BlockingHook = ref object of RootObj
    run: OnConnect

  BlockingBinding = ref object of ConnBinding
    ## A connection of this facade. Its socket is registered nowhere, so
    ## the base `unbind` (nothing to undo) is right for it. While a call
    ## runs a batch on it, a release from that batch's row callback or
    ## notification handler is kept here, for the call to finish once it
    ## has abandoned the batch (module header, Releasing from a callback).
    inFlight: bool ## a call runs a batch on the connection (`runBatch`)
    pendingRelease: PgPool ## the pool such a release gives it back to

  BlockingPool = ref object of PoolBinding
    ## What a pool keeps for this facade: its refill while that waits after
    ## a failed replacement (`refill`).
    refilling: Procedure ## the refill, suspended at its wait; nil when none is
    refillCtx: StepContext
    resumeAt: MonoTime ## when that wait ends

  LateHandshake = ref object
    ## An off-loop handshake a call gave up on, kept until its thread has
    ## delivered its connection, which is closed then, and has ended.
    opening: OffLoopOpen
    readFd, writeFd: cint ## the pipe its thread wakes the caller through
    arrived: bool ## its result is in, and its connection was closed

  LateCancel = ref object
    ## An off-loop cancel whose drain ended first, kept until its thread has
    ## delivered, when its cancel connection is freed, and has ended.
    cancel: OffLoopCancel
    readFd, writeFd: cint ## the pipe its thread wakes the caller through

  Woke = enum
    ## How a wait in poll(2) ended.
    wokeWritable ## the socket is writable, and not readable
    wokeReadable ## the socket is readable, or has an error or hung up,
                 ## which only the core's next read can tell apart
    wokeLate     ## the deadline passed first
    wokeFailed   ## poll(2) itself failed (`osLastError`)

var lateCancels {.threadvar.}: seq[LateCancel]
  ## The off-loop cancels whose drains this thread's calls ended before
  ## their helper threads delivered (module header, Deadlines).

var lateHandshakes {.threadvar.}: seq[LateHandshake]
  ## The off-loop handshakes this thread's calls gave up on (module header,
  ## Helper threads). The facade's only state outside its objects, kept per
  ## thread, since a connection belongs to the thread that opened it.

proc blockingPool(p: PgPool): BlockingPool = BlockingPool(p.binding)

proc blockingBinding(c: PgConnection): BlockingBinding =
  BlockingBinding(c.binding)

# Waiting

proc waitReady(fd: cint; wait: Wait; deadline: Option[MonoTime]): Woke =
  ## Waits in poll(2) until `fd` is ready for `wait`, or until `deadline`
  ## passes (module header, Time). An error or a hang-up on the socket counts
  ## as readable: the core's next read reports it.
  var deadline = deadline
  when defined(faststreamsPgTestSwitches):
    # The fault `no_deadline` (private/test_switches.nim): the wait ignores
    # the deadline.
    if switchValue(blockingSwitch) == "no_deadline": deadline = none(MonoTime)
  var events: cshort = 0
  if wait in {waitRead, waitReadWrite}: events = events or POLLIN
  if wait in {waitWrite, waitReadWrite}: events = events or POLLOUT
  var pfd = TPollfd(fd: fd, events: events)
  while true:
    var timeout: cint = -1
    if deadline.isSome:
      let ms = millisUntil(deadline.get)
      if ms <= 0: return wokeLate
      timeout = cint(min(ms, int(high(cint))))
    pfd.revents = 0
    let n = posix.poll(addr pfd, Tnfds(1), timeout)
    if n > 0:
      if (pfd.revents and (POLLIN or POLLERR or POLLHUP or POLLNVAL)) != 0:
        return wokeReadable
      return wokeWritable
    if n < 0 and osLastError() != OSErrorCode(EINTR):
      return wokeFailed
    # A timeout or a signal: the deadline, if any, is judged again above.

proc sleepUntil(deadline: MonoTime) =
  ## Blocks the calling thread until `deadline` has passed on the monotonic
  ## clock.
  while true:
    let ms = millisUntil(deadline)
    if ms <= 0: return
    os.sleep(ms)

proc pollFailure(): string =
  "waiting for the server failed: " & osErrorMsg(osLastError())

# Opening a connection (core/connection.nim, OPENING A CONNECTION)

proc openOnLoop(c: PgConnection; conninfo: string; timeoutMs: int) =
  var (opening, need) = c.startOnLoop(conninfo, timeoutMs)
  while need.wait != waitNone:
    case waitReady(need.fd, need.wait, need.deadline)
    of wokeLate:
      raise opening.timedOut()
    of wokeFailed:
      let msg = pollFailure()
      opening.abandon()
      raise c.openError(msg)
    of wokeReadable, wokeWritable:
      need = opening.resume()

proc wakeThroughPipe(ctx: pointer) {.nimcall, gcsafe.} =
  ## Runs on the helper thread once its result is in the channel: wakes the
  ## caller by writing a byte to the pipe it waits on. `ctx` is the pipe's
  ## write end, which stays open until the thread has been joined.
  var b = 1'u8
  discard posix.write(cint(cast[int](ctx)), addr b, 1)

proc closePipe(h: LateHandshake) =
  discard posix.close(h.readFd)
  discard posix.close(h.writeFd)

proc reapLateHandshakes() =
  ## Closes the connection of each handshake this thread gave up on, once
  ## its thread delivers it, and joins each thread once it has ended (module
  ## header, Helper threads). Never blocks.
  when defined(faststreamsPgTestSwitches):
    # The fault `keep_late`: a handshake given up on is never cleaned up.
    if switchValue(blockingSwitch) == "keep_late": return
  var i = 0
  while i < lateHandshakes.len:
    let h = lateHandshakes[i]
    if not h.arrived and h.opening.receive():
      h.opening.closeLate()
      h.arrived = true
    if h.arrived and not h.opening.threadRunning():
      h.opening.joinThread()
      h.closePipe()
      lateHandshakes.del(i)
    else:
      inc i

proc reapLateCancels() =
  ## Frees the cancel connection of each off-loop cancel whose drain ended
  ## first, once its thread delivers, and joins each thread once it has
  ## ended (module header, Deadlines). Never blocks.
  var i = 0
  while i < lateCancels.len:
    let l = lateCancels[i]
    if l.cancel.receive(): l.cancel.finishLate()
    if l.cancel.receive() and not l.cancel.threadRunning():
      l.cancel.joinThread()
      discard posix.close(l.readFd)
      discard posix.close(l.writeFd)
      lateCancels.del(i)
    else:
      inc i

proc openOffLoop(c: PgConnection; conninfo: string; timeoutMs: int) =
  let opening = c.prepareOffLoop(conninfo, timeoutMs)
  var fds: array[0..1, cint]
  if posix.pipe(fds) != 0:
    let msg = osErrorMsg(osLastError())
    opening.dispose()
    raise c.openError("cannot start the handshake thread: " & msg)
  for fd in fds:
    discard fcntl(fd, F_SETFD, FD_CLOEXEC) # no child process inherits it
  let h = LateHandshake(opening: opening, readFd: fds[0], writeFd: fds[1])
  try:
    opening.startThread(wakeThroughPipe, cast[pointer](fds[1]))
  except CatchableError as e:
    h.closePipe()
    raise c.openError("cannot start the handshake thread: " & e.msg)
  while not opening.receive():
    case waitReady(h.readFd, waitRead, some(opening.deadline))
    of wokeReadable, wokeWritable:
      # The thread wrote its byte after sending its result, which `receive`
      # now takes; reading the byte keeps a spurious wake-up from spinning.
      var b: uint8
      discard posix.read(h.readFd, addr b, 1)
    of wokeLate:
      let e = opening.timedOut()
      lateHandshakes.add h
      raise e
    of wokeFailed:
      let msg = pollFailure()
      discard opening.timedOut() # a connection that arrives later is closed
      lateHandshakes.add h
      raise c.openError(msg)
  # The thread sends its result and then writes to the pipe, which is all
  # it has left to do: joining it waits only for that.
  opening.joinThread()
  h.closePipe()
  discard opening.adopt()

proc connectPg*(conninfo: string; profile: PoolProfile;
                timeoutMs = 10_000; offLoop = false;
                cancelGraceMs = DefaultCancelGraceMs): PgConnection =
  ## Opens a connection, waiting at most `timeoutMs` for it. Raises
  ## `PgConnectionError` with SQLSTATE 08001 if libpq cannot parse `conninfo`,
  ## the server is unreachable or refuses the credentials, or the connection
  ## is not ready in time; the error names the target with every secret
  ## masked. With `offLoop`, the handshake runs on a helper thread, as it
  ## does anyway for a target that names a host without `hostaddr`, whose
  ## name libpq would look up for as long as the lookup takes, past the
  ## timeout (core/connection.nim, OPENING A CONNECTION). `cancelGraceMs`
  ## bounds the cancel and the drain of a batch whose deadline passes
  ## (module header, Deadlines).
  reapLateHandshakes()
  reapLateCancels()
  let c = newConnection(conninfo, profile,
                        BlockingBinding(adapter: adapterName))
  c.cancelGraceMs = cancelGraceMs
  if opensOffLoop(conninfo, offLoop):
    c.openOffLoop(conninfo, timeoutMs)
  else:
    c.openOnLoop(conninfo, timeoutMs)
  c

# Drains (core/cancel.nim; module header, Deadlines)

proc pollEvents(wait: Wait): cshort =
  ## The poll(2) events that `wait` waits for.
  if wait in {waitRead, waitReadWrite}: result = result or POLLIN
  if wait in {waitWrite, waitReadWrite}: result = result or POLLOUT

proc driveDrain(d: Drain) =
  ## Drives the drain of an abandoned batch to its end on the calling thread
  ## (core/cancel.nim, THE ADAPTER'S PART): waits in poll(2) on the
  ## connection's socket and on the cancel connection's at once, or on the
  ## pipe an off-loop cancel's helper thread wakes it through, until the
  ## drain has ended or its grace period has, counted again whenever
  ## poll(2) returns early, a signal included.
  reapLateCancels()
  var needs = d.begin()
  let oc = d.offLoopCancel
  var pipeFds: array[0..1, cint] = [cint(-1), cint(-1)]
  if not d.ended and oc != nil:
    if posix.pipe(pipeFds) != 0:
      d.fail("cannot start the cancel request's thread: " &
             osErrorMsg(osLastError()))
    else:
      for fd in pipeFds:
        discard fcntl(fd, F_SETFD, FD_CLOEXEC) # no child process inherits it
      d.startCancelThread(wakeThroughPipe, cast[pointer](pipeFds[1]))
      if d.ended and not oc.threadRunning() and not oc.receive():
        # The thread did not start: nothing will write to the pipe.
        discard posix.close(pipeFds[0])
        discard posix.close(pipeFds[1])
        pipeFds = [cint(-1), cint(-1)]
  var pfds: array[3, TPollfd]
  var cancelIn = false # the helper thread's result was handed to the drain
  while not d.ended:
    if pipeFds[0] >= 0 and not cancelIn and oc.receive():
      cancelIn = true
      needs = d.cancelArrived()
      continue
    var n = 0
    var batchAt, cancelAt, pipeAt = -1
    if needs.batch.wait != waitNone:
      pfds[n] = TPollfd(fd: needs.batch.fd,
                        events: pollEvents(needs.batch.wait))
      batchAt = n
      inc n
    if needs.cancel.wait != waitNone:
      pfds[n] = TPollfd(fd: needs.cancel.fd,
                        events: pollEvents(needs.cancel.wait))
      cancelAt = n
      inc n
    if pipeFds[0] >= 0 and not cancelIn:
      pfds[n] = TPollfd(fd: pipeFds[0], events: POLLIN)
      pipeAt = n
      inc n
    let ms = millisUntil(needs.deadline)
    if ms <= 0:
      d.expire()
      break
    let ready = posix.poll(addr pfds[0], Tnfds(n),
                           cint(min(ms, int(high(cint)))))
    if ready < 0:
      if osLastError() == OSErrorCode(EINTR): continue
      d.fail(pollFailure())
      break
    if ready == 0: continue # the grace period is judged above
    if batchAt >= 0 and pfds[batchAt].revents != 0:
      needs = d.batchReady((pfds[batchAt].revents and
          (POLLIN or POLLERR or POLLHUP or POLLNVAL)) != 0)
    if cancelAt >= 0 and pfds[cancelAt].revents != 0 and not d.ended:
      needs = d.cancelReady()
    if pipeAt >= 0 and pfds[pipeAt].revents != 0:
      # The thread wrote its byte after sending its result, which the next
      # turn takes (above); reading the byte keeps a spurious wake-up from
      # spinning.
      var b: uint8
      discard posix.read(pipeFds[0], addr b, 1)
  if pipeFds[0] >= 0:
    if oc.receive() and not oc.threadRunning():
      oc.joinThread()
      discard posix.close(pipeFds[0])
      discard posix.close(pipeFds[1])
    else:
      # The drain ended before the thread delivered, or ended: it is freed
      # and joined at a later call (`reapLateCancels`).
      lateCancels.add LateCancel(cancel: oc, readFd: pipeFds[0],
                                 writeFd: pipeFds[1])

# Batches (core/batch.nim)

proc finishRelease(p: PgPool; c: PgConnection)

proc runWork(c: PgConnection; items: seq[BatchItem]; script: Option[string];
             deadline = noDeadline()): seq[Outcome] =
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
  ## every result up to its Sync. When it passes, the call cancels the batch
  ## on the server and reads the rest of it, or closes the connection after
  ## the cancel grace period, and then raises `PgDeadlineExceeded` (module
  ## header, Deadlines): such a batch may have run all, some or none of its
  ## statements.
  ##
  ## A row callback or a notification handler of the batch that releases
  ## its connection abandons the batch the same way: the call cancels it
  ## and reads the rest of it, or closes the connection after the grace
  ## period, gives the connection back to its pool, and raises
  ## `PgCancelled` (module header, Releasing from a callback). One that
  ## closes the connection ends the batch with `PgConnectionError` (08003).
  c.checkUse(adapterName)
  if deadline.at.isSome and millisUntil(deadline.at.get) <= 0:
    raise c.deadlinePassed("before the batch was sent")
  let b = blockingBinding(c)
  let run = c.beginBatch(items, deadline.at, script)
  b.inFlight = true
  try:
    var readable = false
    while true:
      var need: Need
      try:
        need = run.step(readable)
      except CatchableError as e:
        # A row callback or a notification handler raised: the batch is
        # abandoned, and drained before the call returns, before its error
        # reaches the caller, unchanged (core/batch.nim, A RAISING CALLBACK).
        if run.callerRaised:
          let d = run.abandon()
          if d != nil: driveDrain(d)
        raise e
      if b.pendingRelease != nil:
        # Asked for during the step, by the caller's code it ran: the batch
        # is abandoned now that the step has returned, and drained before
        # the call returns; the release is finished below, once it has.
        let d = run.abandon()
        if d != nil: driveDrain(d)
        raise cancelledError("the batch was abandoned by the release of its " &
                             "connection: it was cancelled on the server and " &
                             "the rest of it read, or its connection closed, " &
                             "before the call returned")
      if need.wait == waitNone:
        return run.outcomes()
      case waitReady(need.fd, need.wait, need.deadline)
      of wokeReadable: readable = true
      of wokeWritable: readable = false
      of wokeLate:
        # The deadline (only a batch given one has a need that carries it):
        # the batch is cancelled and drained before the call returns.
        let e = run.timedOut()
        let d = run.abandon()
        if d != nil: driveDrain(d)
        raise e
      of wokeFailed:
        let msg = pollFailure()
        run.abort()
        raise connectionError(msg, "08006")
  finally:
    b.inFlight = false
    let pool = b.pendingRelease
    if pool != nil:
      # The batch has ended or been drained; or a step raised (the holder's
      # code failed after its release, or the connection did), leaving the
      # rest of the batch unread, and the pool closes a connection with a
      # command in progress rather than reuse it.
      b.pendingRelease = nil
      pool.finishRelease(c)

proc runBatch*(c: PgConnection; items: seq[BatchItem];
               deadline = noDeadline()): seq[Outcome] =
  ## Runs the batch `items` (`runWork`, which says how).
  c.runWork(items, none(string), deadline)

proc runScript*(c: PgConnection; sql: string; deadline = noDeadline()) =
  ## Runs `sql`, a text of statements without parameters, by the simple
  ## query protocol (core/batch.nim, SCRIPTS), which runs them in order and
  ## stops at the first that fails; raises `PgServerError` for it, with
  ## every field. A deadline works as for a batch. Raises `PgUsageError`,
  ## before anything is sent, on a connection whose pool has a catalog.
  c.runWork(@[], some(sql), deadline)[0].raiseFor()

proc query*(c: PgConnection; stmt: Statement;
            args: openArray[PgParam] = []; deadline = noDeadline()): PgResult =
  ## Runs a single statement and returns its rows as an owned result. A
  ## statement the server rejects raises `PgServerError`, with the server's
  ## SQLSTATE and message; otherwise it raises as `runBatch` does,
  ## `deadline` included.
  let outcomes = c.runBatch(@[item(stmt, args)], deadline)
  outcomes[0].raiseFor()
  outcomes[0].result

proc query*(c: PgConnection; sql: string;
            args: openArray[PgParam] = []; deadline = noDeadline()): PgResult =
  c.query(statement(sql), args, deadline)

proc forEachRow*(c: PgConnection; stmt: Statement; args: openArray[PgParam];
                 onRow: proc (row: PgRowBorrowed) {.closure.};
                 deadline = noDeadline()): int64 =
  ## Runs a single statement in single-row mode and calls `onRow` for each
  ## row with a borrowed view, valid only during that call (core/types.nim,
  ## READING ROWS). Returns the number of rows. Raises as `query` does.
  let outcomes = c.runBatch(@[item(stmt, args, onRow)], deadline)
  outcomes[0].raiseFor()
  outcomes[0].result.rowsAffected

proc forEachRow*(c: PgConnection; sql: string; args: openArray[PgParam];
                 onRow: proc (row: PgRowBorrowed) {.closure.};
                 deadline = noDeadline()): int64 =
  c.forEachRow(statement(sql), args, onRow, deadline)

proc exec*(c: PgConnection; sql: string;
           args: openArray[PgParam] = []; deadline = noDeadline()): int64 =
  ## Runs a statement whose rows are not wanted, always as the unnamed
  ## statement whatever the profile: meant for transaction control and for
  ## statements that run once. Raises as `query` does.
  let outcomes = c.runBatch(@[item(Statement(sql: sql), args)], deadline)
  outcomes[0].raiseFor()
  outcomes[0].result.rowsAffected

# LISTEN/NOTIFY (core/connection.nim)

proc rollbackIfOpen*(c: PgConnection; deadline = noDeadline()) =
  ## Sends `ROLLBACK` only when the connection is inside a transaction, open
  ## or failed. After a `COMMIT` the server refused, it has rolled back
  ## already, and another `ROLLBACK` would only draw warning 25P01 (no
  ## transaction in progress).
  c.checkUse(adapterName)
  if c.needsRollback():
    discard c.exec("ROLLBACK", deadline = deadline)

proc listen*(c: PgConnection; channel: string; onNotify: NotifyHandler) =
  ## Adds `onNotify` to the handlers of `channel`, sending LISTEN only for
  ## the channel's first handler.
  c.checkUse(adapterName)
  let sql = c.subscribe(channel, onNotify)
  if sql.len > 0:
    discard c.exec(sql)

proc pumpNotifications*(c: PgConnection; timeoutMs: int): bool =
  ## Waits at most `timeoutMs` for data from the server and hands any
  ## notifications to their handlers. Returns true if the socket became
  ## readable.
  c.checkUse(adapterName)
  let need = c.beginNotificationWait(timeoutMs)
  case waitReady(need.fd, waitRead, need.deadline)
  of wokeReadable, wokeWritable:
    c.consume()
    true
  of wokeLate:
    false
  of wokeFailed:
    let msg = pollFailure()
    c.broken = true
    raise connectionError(msg, "08006")

# Procedures (core/procedures.nim)

proc perform(step: Step; ctx: StepContext) =
  ## Performs a step that opens a connection or runs a batch, and records
  ## its answer, or the error it failed with, in `ctx`.
  case step.kind
  of stepConnect:
    try:
      ctx.answer(connectPg(step.conninfo, step.profile, step.timeoutMs,
                           step.offLoop))
    except CatchableError as e:
      ctx.answerFailure(e)
  of stepBatch:
    try:
      ctx.answer(step.conn.runBatch(step.items))
    except CatchableError as e:
      ctx.answerFailure(e)
  of stepHook:
    try:
      BlockingHook(step.hook).run(step.hookConn)
      ctx.answerDone()
    except CatchableError as e:
      ctx.answerFailure(e)
  of stepSleep:
    os.sleep(step.ms)
    ctx.answerDone()

proc drive(p: Procedure; ctx: StepContext) =
  ## Runs a procedure to its end: performs each step it yields and records
  ## the answer in `ctx` before resuming it. A step's error is the answer
  ## too, which the procedure raises where it reads it; what the procedure
  ## itself raises leaves this call.
  while true:
    let step = p()
    if finished(p): break
    perform(step, ctx)

proc connect*(rt: RotatingTarget; profile: PoolProfile;
              timeoutMs = 10_000): PgConnection =
  ## A connection with the target; on a refused credential, one
  ## re-resolution and at most one more attempt (core/rotating_target.nim).
  ## A target that requires verified TLS and does not pass the policy is
  ## refused before anything is sent (`PgConnectionError`, 08001).
  let ctx = StepContext()
  drive(rt.connectProcedure(profile, timeoutMs, ctx), ctx)
  ctx.connected()

proc selfTest*(rt: RotatingTarget; profile: PoolProfile;
               maxHolders = 4): string =
  ## Runs the profile's self-test (core/selftest.nim) and returns "" when it
  ## passes, or the reason it failed. It opens its connections through `rt`
  ## like the pool does, so a process that starts in the middle of a
  ## credential rotation already follows the new credential here; and a
  ## connection string the verified-TLS policy refuses fails it, with the
  ## policy's reason, rather than escaping it.
  let ctx = SelfTestContext()
  drive(selfTestProcedure(rt, profile, maxHolders, ctx), ctx)
  ctx.reason

proc selfTest*(target: string; profile: PoolProfile; maxHolders = 4): string =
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
  ## every new connection's handshake runs on a helper thread, as it does
  ## anyway for a target that names a host without `hostaddr`
  ## (core/connection.nim, OPENING A CONNECTION). With `warm`, `start` opens
  ## the pool to `maxSize`, `refill` replaces what it closed, and `acquire`
  ## never opens a connection (module header, Pools). `cancelGraceMs`
  ## bounds the cancel and the drain of a batch whose deadline passes,
  ## after which its connection is closed (module header, Deadlines).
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
             offLoopConnect, warm, BlockingPool(adapter: adapterName),
             cancelGraceMs, onNotice, catalog,
             (if onConnect == nil: nil else: BlockingHook(run: onConnect)))

proc handshake(p: PgPool; timeoutMs = 10_000): PgConnection =
  ## Opens one new connection for the pool, counted (core/pool.nim), waiting
  ## at most `timeoutMs` for it.
  let ctx = StepContext()
  drive(p.handshakeProcedure(ctx, timeoutMs), ctx)
  ctx.connected()

proc refill*(p: PgPool) =
  ## Runs a warm pool's refill (core/pool.nim, ON DEMAND OR WARM) in the
  ## call: it opens replacements one after another until the pool is back
  ## at its size. When one fails, the refill waits a random part of its step
  ## before the next attempt, as on every adapter, but without blocking: the
  ## call returns, and a later `refill` goes on once that wait is over.
  ## Does nothing for an on-demand or closed pool, for a full one, and while
  ## the refill waits.
  p.checkUse(adapterName)
  let bp = blockingPool(p)
  if bp.refilling == nil:
    # Count it scheduled where that is warranted (a warm, open pool that is
    # not refilling), then ask whether to run it.
    discard p.requestRefill()
    if not p.warm or not p.refillDue(): return
    bp.refillCtx = StepContext()
    bp.refilling = p.refillProcedure(bp.refillCtx)
  elif getMonoTime() < bp.resumeAt:
    return # it waits after a failed replacement
  else:
    bp.refillCtx.answerDone() # its wait is over
  let refilling = bp.refilling
  while true:
    let step = refilling()
    if finished(refilling):
      bp.refilling = nil
      return
    if step.kind == stepSleep:
      when defined(faststreamsPgTestSwitches):
        # The fault `refill_sleeps`: the call sleeps through the wait.
        if switchValue(blockingSwitch) == "refill_sleeps":
          os.sleep(step.ms)
          bp.refillCtx.answerDone()
          continue
      bp.resumeAt = getMonoTime() + initDuration(milliseconds = step.ms)
      return
    perform(step, bp.refillCtx)

proc start*(p: PgPool) =
  ## Runs the self-test. If it fails, for any reason the self-test reports,
  ## the verified-TLS policy's refusal of a connection string included, the
  ## pool refuses every `acquire` with the reason (`PgPoolRefused`), and
  ## `start` raises `PgPoolRefused` carrying it; a later `start` that passes
  ## makes it serve again. A warm pool is then filled to its size
  ## (`refill`). A withheld pool is left alone: no self-test, no connection,
  ## and it keeps refusing.
  p.checkUse(adapterName)
  if p.withheld: return
  let ctx = SelfTestContext()
  drive(p.startProcedure(ctx), ctx)
  p.finishStart(ctx)
  p.refill()

proc acquire*(p: PgPool; deadline = noDeadline()): PgConnection =
  ## Returns an idle connection; an on-demand pool that is not full opens a
  ## connection instead, and raises what opening it raised,
  ## `PgDeadlineExceeded` when `deadline` ended the handshake (core/pool.nim,
  ## DEADLINES), and a warm pool never does. When neither applies, the call
  ## waits until `deadline`, or until the pool's `acquireTimeoutMs` has
  ## passed when it is given none, and raises `PgDeadlineExceeded`, since
  ## nothing on the calling thread can release a connection meanwhile
  ## (module header, Pools). A pool that refuses to serve raises
  ## `PgPoolRefused`.
  p.checkUse(adapterName)
  let d = p.beginAcquire(deadline.at)
  if d.refill:
    # A warm pool dropped an idle connection that had failed: the refill
    # replaces it at the program's next `refill`, never here.
    discard p.requestRefill()
  case d.kind
  of acquireIdle:
    return d.conn
  of acquireOpen:
    var failure: ref CatchableError = nil
    try:
      return p.handshake(d.openTimeoutMs)
    except CatchableError as e:
      failure = e
    raise p.acquireOpenFailed(d, failure)
  of acquireWait:
    when defined(faststreamsPgTestSwitches):
      # The fault `refill_in_acquire`: a warm pool's refill runs here.
      if switchValue(blockingSwitch) == "refill_in_acquire":
        p.refill()
        let again = p.beginAcquire()
        if again.kind == acquireIdle: return again.conn
    sleepUntil(d.deadline)
    raise p.acquireTimedOut(d)

proc finishRelease(p: PgPool; c: PgConnection) =
  ## The pool takes the connection back (core/pool.nim, `beginRelease`).
  let d = p.beginRelease(c)
  if d.refill: discard p.requestRefill()
  if d.reopenFor != nil:
    # No caller of this facade waits in a pool's queue (`acquire`), so no
    # replacement is owed to anyone: give back what the pool counted for it.
    d.reopenFor.abandoned = true
    p.openFailed()

proc release*(p: PgPool; c: PgConnection) =
  ## Gives a connection back. A connection that failed, is retired or is
  ## still inside a transaction is closed instead of reused; a warm pool
  ## replaces it at the program's next `refill`. Released from a row
  ## callback or a notification handler of its own batch, the connection
  ## goes back once that batch, abandoned by the release, has been
  ## cancelled and read to its end, before the call that runs the batch
  ## returns, which raises `PgCancelled` (module header, Releasing from a
  ## callback).
  p.checkUse(adapterName)
  c.checkUse(adapterName)
  let b = blockingBinding(c)
  var inFlight = b.inFlight
  when defined(faststreamsPgTestSwitches):
    # The fault `release_ignores_flight` (private/test_switches.nim): the
    # connection goes back to its pool at once, inside its batch's step,
    # and the pool closes it under that step.
    if switchValue(cancelSwitch) == "release_ignores_flight": inFlight = false
  if inFlight:
    b.pendingRelease = p # finished by `runBatch`
    # The step that runs the caller's code runs none of it again, and
    # returns (core/connection.nim, `abandonAsked`).
    c.askAbandon()
    return
  p.finishRelease(c)
