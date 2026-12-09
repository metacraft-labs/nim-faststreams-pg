# SPDX-License-Identifier: Apache-2.0

## Cancelling a batch on the server and reading the rest of it before its
## connection is used again: the DRAIN, a state machine that never waits
## (core/connection.nim, NO WAITING), which the adapter drives.
##
## WHY. A batch whose caller has gone, because its deadline passed
## (core/types.nim, DEADLINES), may still be running on the server, and what
## the server sends for it must never reach the connection's next batch as
## that batch's results. So the library asks the server to cancel the
## batch, reads the rest of it (core/batch.nim, DEADLINES AND DRAINS), and
## only then uses the connection again; or it closes the connection.
## `abandon` turns a batch that has not ended into a drain; the batch's
## caller has its error by then, and does not wait for the drain.
##
## THE CANCEL. A cancel request goes over a cancel connection of its own
## (`PQcancelCreate`, https://www.postgresql.org/docs/17/libpq-cancel.html),
## which libpq opens to the address the connection uses, with the
## connection's `sslmode` and `gssencmode`: a cancel to a server reached
## over TLS is sent over TLS. It is sent without blocking: `PQcancelStart`,
## then a `PQcancelPoll` each time the cancel connection's socket is ready,
## as a handshake on the loop does (`cancelReady`). libpq applies no
## `connect_timeout` to such a cancel, so the grace period below bounds it.
## The socket can change between two polls (libpq says so of
## `PQcancelSocket`), so the adapter takes it from every need, registers it
## for that wait only, and takes it off its loop before it calls the core
## again. A connection whose handshake ran on a helper thread
## (core/connection.nim, OPENING A CONNECTION) sends its cancels from a
## helper thread too, for the same reason: the CPU work of a TLS handshake
## stays off the loop. That thread runs `PQcancelBlocking`, which libpq
## bounds with the connection's own `connect_timeout` (an off-loop
## connection always carries one), and hands its result back as an
## off-loop handshake does (`OffLoopCancel`): the adapter starts it with a
## `WakeProc` of its own (`startCancelThread`), waits for the wake-up, and
## takes the result (`receiveCancel`). The cancel connection is created on
## the loop's thread, which owns the connection it copies, and belongs to
## the helper thread until the result is in. A drain that ends first leaves
## the thread to finish: the cancel connection is freed when its result
## arrives (`finishLate`), and the thread joined once it has ended. The
## library never calls `PQcancel` or `PQrequestCancel`, which
## block, and never encrypt the request. No cancel is sent for a batch that
## has read every statement's results and waits only for its Sync's: the
## server has nothing of it left to stop.
##
## WHEN THE CONNECTION IS USED AGAIN. Only once both of these have
## happened, in either order:
## 1. the cancel request completed: `PQcancelPoll` reported
##    `PGRES_POLLING_OK`, which libpq does only once the server has closed
##    the cancel connection, the server's way of saying it has acted on the
##    request. No cancel of this connection can then still be on its way,
##    and PostgreSQL discards a cancel that finds the backend waiting for a
##    command (https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-CANCELING-REQUESTS),
##    so no late cancel reaches a later batch;
## 2. every result of the batch has been read, up to and including its
##    Sync.
## If both have not happened by the end of the connection's cancel grace
## period, counted from when the batch was abandoned
## (core/connection.nim, `cancelGraceMs`), the connection is closed
## (`expire`); so is a connection whose cancel cannot be started or fails,
## one that fails while it drains, and one whose adapter cannot wait for it
## any more (`fail`). A connection closed so never reaches another caller.
## Until the drain ends the connection is DRAINING (core/connection.nim):
## nothing else may use it.
##
## THE ADAPTER'S PART. The adapter waits on two things at once: the
## connection's socket, for the batch, and the cancel connection's socket.
## Each call returns `DrainNeeds`, the need of each (`waitNone` when there is
## nothing to wait for on it) and the end of the grace period: `begin`
## first, with nothing armed on the connection's socket; `batchReady` when
## the connection's socket is ready, saying whether it became readable;
## `cancelReady` when the cancel connection's socket is ready; and `expire`
## when the grace period ends first. The drain has `ended` once it kept the
## connection (`kept`) or closed it.
##
## ABANDONING A BATCH. Besides its deadline, a caller abandons a batch in
## one of two ways, each of which takes the batch to the same drain: it
## triggers the `Canceller` it gave the batch (`cancel`), for instance when
## its own client has gone; or it releases the batch's connection while the
## batch is in flight, for instance while it unwinds an exception. Either
## fails the batch with `PgCancelled`. (On chronos, cancelling the batch's
## future abandons it too, and the future ends as cancelled.) A `Canceller`
## can be given to any number of batches, at once or one after another;
## once triggered it stays so, and a batch given it afterwards fails at once,
## before anything is sent. So does a batch that has not started yet
## because it waits for an earlier batch's drain on its connection: that
## wait ends as soon as the canceller is triggered (the adapter waits with
## a `CancelListener` of its own), and the drain goes on. It reaches each
## batch in flight through the
## batch's adapter (`CancelListener`, `wake`), which abandons the batch once
## its own step has returned: `cancel` may be called from a row callback,
## inside that step, which then calls no row callback and no notification
## handler again, reads nothing more and returns (core/connection.nim,
## `abandonAsked`), as it does after a release from such code. A
## `Canceller` belongs to the thread that created it, as
## connections do (core/ownership.nim): `cancel` raises `PgUsageError` on
## another thread, and an adapter refuses a batch given another thread's
## canceller with `PgUsageError`, before anything is sent (`checkOwner`),
## since that thread's `cancel` would otherwise complete the batch's future
## from outside the batch's own loop.
##
## COUNTERS (core/pool.nim, COUNTERS): a drain counts its connection in
## `draining` while it lasts, a cancel it sends in `cancelsSent`, and a
## connection it closes in `closedAfterCancel`; what it read is kept on the
## connection (`DrainRecord`).
##
## TEST BUILDS (private/test_switches.nim) read `FASTSTREAMS_PG_TEST_CANCEL`:
## `no_drain` lets the connection be used again as soon as its cancel has
## completed, with the rest of the batch unread; `no_cancel` sends no
## cancel, and only reads the rest of the batch; `keep_after_grace` keeps a
## connection whose drain did not end within the grace period; and
## `ignore_canceller` triggers a `Canceller` without waking the batches it
## was given; `cancel_on_loop` sends the cancel of a connection opened off
## the loop on the loop, as for any other; `canceller_checked_early`
## looks at a batch's `Canceller` only before the batch waits for an
## earlier drain, and lets a batch subscribe to a canceller triggered
## already without waking it; `foreign_canceller` lets an adapter
## accept a batch given a `Canceller` another thread created
## (`checkOwner`); and, in the adapters, `drain_wait_ignores_canceller` has
## a batch wait out an earlier batch's drain although its `Canceller` was
## triggered meanwhile; and in the core, `callbacks_after_abandon` lets a
## batch's step go on calling its row callbacks and notification handlers
## after a release or its `Canceller` asked for it to be abandoned
## (core/connection.nim, `abandonAsked`); and `cancel_other_connection`
## sends a batch's cancel with the cancel key of another connection, the
## one this thread created most recently that is still open
## (`createCancelConnection`); and `cancel_unawaited` sends every cancel
## from a helper thread and keeps the connection once the batch is read to
## its end, without waiting for the cancel to complete
## (`startCancelThread`).

import std/[monotimes, options, strutils, times]
import ../private/libpq
import ./[connection, batch, ownership]
when defined(faststreamsPgTestSwitches):
  import std/os
  import ../private/test_switches

type
  DrainNeeds* = object
    ## What a drain waits for (module header, THE ADAPTER'S PART).
    batch*: Need        ## the connection's socket; `waitNone` once the batch
                        ## has read its Sync's result, or the drain ended
    cancel*: Need       ## the cancel connection's socket; `waitNone` when
                        ## there is no cancel to wait for
    deadline*: MonoTime ## the end of the grace period: `expire` then

  CancelOutcome = object
    ## What a helper thread's `PQcancelBlocking` reported.
    ok: bool
    error: string

  CancelThreadArgs = object
    cc: PGcancelConn
    ch: ptr Channel[CancelOutcome]
    wake: WakeProc
    wakeCtx: pointer
    testDelayMs: int ## test builds only: how long to block first

  OffLoopCancel* = ref object
    ## A cancel request sent from a helper thread with `PQcancelBlocking`
    ## (module header, THE CANCEL), from its preparation until the thread's
    ## result has been taken and the thread joined.
    cc: PGcancelConn ## the helper thread's until the result is in
    ch: ptr Channel[CancelOutcome]
    thread: Thread[CancelThreadArgs]
    started: bool
    received: bool
    outcome: CancelOutcome
    abandoned*: bool ## the drain ended first: the cancel connection is freed
                       ## when the result arrives (`finishLate`)

  Drain* = ref object
    ## An abandoned batch being cancelled and read to its end (module
    ## header), from `abandon` until it has ended.
    c: PgConnection
    run: BatchRun
    offLoop: OffLoopCancel ## the cancel sent from a helper thread; nil for
                             ## one polled on the loop
    cc: PGcancelConn ## the cancel connection; nil before it is created and
                       ## once it is finished
    polled: PostgresPollingStatusType ## libpq's last polling status for it
    cancelSent: bool ## a cancel request was started
    cancelDone: bool ## it completed, or no cancel is needed
    batchDone: bool ## the batch has read its Sync's result
    batchNeed: Need ## what the batch waits for
    cancelNeed: Need ## what the cancel waits for
    deadline: MonoTime ## the end of the grace period
    ended: bool
    kept: bool ## it ended with the connection kept
    reason: string ## why it closed the connection

type
  CancelListener* = ref object of RootObj
    ## A batch in flight that a `Canceller` abandons, as its adapter holds it
    ## (module header, ABANDONING A BATCH).

  Canceller* = ref object
    ## Abandons the batches it was given, once it is triggered (`cancel`):
    ## each fails with `PgCancelled`, and is cancelled on the server and read
    ## to its end before its connection is used again (module header,
    ## ABANDONING A BATCH).
    cancelled: bool
    listeners: seq[CancelListener]
    owner: Owner

method wake*(l: CancelListener) {.base, gcsafe, raises: [].} =
  ## The `Canceller` the batch was given was triggered: the adapter abandons
  ## the batch once its step has returned. It raises nothing, so that
  ## `cancel` reaches every batch.
  discard

proc newCanceller*(): Canceller =
  ## A `Canceller`, not triggered, for the calling thread (module header,
  ## ABANDONING A BATCH).
  Canceller(owner: currentOwner())

proc cancel*(c: Canceller) =
  ## Triggers the canceller: every batch in flight that was given it fails
  ## with `PgCancelled`, and a batch given it later fails at once, before
  ## anything is sent. Does nothing more the second time. Raises
  ## `PgUsageError` on another thread than the one that created it.
  checkOwner(c.owner, "the canceller")
  if c.cancelled: return
  c.cancelled = true
  when defined(faststreamsPgTestSwitches):
    # The fault `ignore_canceller` (module header, TEST BUILDS).
    if switchValue(cancelSwitch) == "ignore_canceller": return
  let listeners = move(c.listeners)
  for l in listeners: l.wake()

proc cancelled*(c: Canceller): bool = c.cancelled
  ## The canceller was triggered.

proc checkOwner*(c: Canceller) =
  ## Raises `PgUsageError` unless the caller is the thread, in the process,
  ## that created the canceller (module header, ABANDONING A BATCH). An
  ## adapter calls it for a batch given the canceller, before it sends
  ## anything: another thread's `cancel` would wake the batch from that
  ## thread, and complete its future outside the loop it belongs to.
  when defined(faststreamsPgTestSwitches):
    # The fault `foreign_canceller` (module header, TEST BUILDS).
    if switchValue(cancelSwitch) == "foreign_canceller": return
  checkOwner(c.owner, "the canceller")

proc listen*(c: Canceller; l: CancelListener) =
  ## Has `cancel` wake `l`, a batch in flight that was given the canceller;
  ## wakes it at once when the canceller was triggered already, so that no
  ## batch misses it.
  var late = c.cancelled
  when defined(faststreamsPgTestSwitches):
    # The fault `canceller_checked_early` (module header, TEST BUILDS).
    if switchValue(cancelSwitch) == "canceller_checked_early": late = false
  if late: l.wake()
  else: c.listeners.add l

proc unlisten*(c: Canceller; l: CancelListener) =
  ## The batch `l` stands for has ended: `cancel` no longer wakes it.
  for i in countdown(c.listeners.high, 0):
    if c.listeners[i] == l: c.listeners.del(i)

proc noNeed(): Need = Need(wait: waitNone, fd: -1)

proc freeChannel(oc: OffLoopCancel) =
  if oc.ch != nil:
    oc.ch[].close()
    deallocShared(oc.ch)
    oc.ch = nil

proc finishLate*(oc: OffLoopCancel) =
  ## Frees the cancel connection of a cancel whose drain ended before its
  ## result arrived, once that result has been taken (`receive`); does
  ## nothing before.
  if oc.received and not oc.cc.isNil:
    PQcancelFinish(oc.cc)
    oc.cc = PGcancelConn(nil)

proc finishCancelConnection(d: Drain) =
  ## Closes the cancel connection, if it is open; a helper thread's is
  ## closed when the thread's result has arrived (`finishLate`).
  if not d.cc.isNil:
    PQcancelFinish(d.cc)
    d.cc = PGcancelConn(nil)
  let oc = d.offLoop
  if oc != nil:
    if not oc.started:
      # The thread never ran: the cancel connection is still the loop's.
      if not oc.cc.isNil:
        PQcancelFinish(oc.cc)
        oc.cc = PGcancelConn(nil)
      oc.freeChannel()
    elif oc.received: oc.finishLate()
    else: oc.abandoned = true

proc endDrain(d: Drain; kept: bool; reason: string) =
  ## Ends the drain: frees the connection for its next operation when
  ## `kept`, and otherwise closes it, saying why (module header, WHEN THE
  ## CONNECTION IS USED AGAIN).
  if d.ended: return
  d.ended = true
  d.kept = kept
  d.reason = reason
  d.finishCancelConnection()
  d.batchNeed = noNeed()
  d.cancelNeed = noNeed()
  let c = d.c
  c.busy = false
  c.draining = false
  dec c.counters.draining
  if not kept: inc c.counters.closedAfterCancel
  # Recorded before the connection is closed, so that an operation that
  # finds it closed can say why (core/connection.nim, `closedError`).
  c.lastDrain = DrainRecord(ended: true, kept: kept, cancelSent: d.cancelSent,
                            cancelCompleted: d.cancelSent and d.cancelDone,
                            cancelOffLoop: d.offLoop != nil,
                            results: d.run.drainResults,
                            sqlState: d.run.drainSqlState, reason: reason)
  if not kept: c.closeConnection()

proc settle(d: Drain) =
  ## Keeps the connection once both conditions hold (module header).
  var batchDone = d.batchDone
  when defined(faststreamsPgTestSwitches):
    # The fault `no_drain`: the cancel's completion alone keeps it.
    if switchValue(cancelSwitch) == "no_drain": batchDone = true
  if not d.ended and batchDone and d.cancelDone:
    d.endDrain(true, "")

proc createCancelConnection(d: Drain): PGcancelConn =
  ## The cancel connection for the drain's connection, created on the
  ## loop's thread; nil, having closed the connection, when it cannot be.
  let c = d.c
  if c.libpqConn.isNil or c.broken:
    d.endDrain(false, "the connection failed before its cancel request " &
               "could be sent")
    return PGcancelConn(nil)
  var keyed = c
  when defined(faststreamsPgTestSwitches):
    # The fault `cancel_other_connection` (module header, TEST BUILDS): the
    # cancel carries another connection's cancel key.
    keyed = otherConnectionForCancel(c)
  result = PQcancelCreate(keyed.libpqConn)
  if result.isNil:
    d.endDrain(false, "libpq could not allocate a cancel connection")
  elif PQcancelStatus(result) == CONNECTION_BAD:
    let msg = ($PQcancelErrorMessage(result)).strip
    PQcancelFinish(result)
    result = PGcancelConn(nil)
    d.endDrain(false, "the cancel request could not be prepared: " & msg)

proc prepareOffLoopCancel(d: Drain) =
  ## A cancel for a helper thread (module header, THE CANCEL), which the
  ## adapter starts (`startCancelThread`); a failure closes the connection.
  let cc = d.createCancelConnection()
  if cc.isNil: return
  let oc = OffLoopCancel(cc: cc)
  oc.ch = createShared(Channel[CancelOutcome])
  oc.ch[].open()
  d.offLoop = oc

proc startCancel(d: Drain) =
  ## Creates the cancel connection and starts the cancel request without
  ## blocking (module header, THE CANCEL); a failure closes the connection.
  let c = d.c
  when defined(faststreamsPgTestSwitches):
    let delay = testCancelDelayMs()
    if delay > 0: sleep(delay) # on the loop, where this cancel does its work
  d.cc = d.createCancelConnection()
  if d.cc.isNil: return
  if PQcancelStart(d.cc) != 1:
    let msg = ($PQcancelErrorMessage(d.cc)).strip
    d.endDrain(false, "the cancel request could not be started: " & msg)
    return
  d.cancelSent = true
  inc c.counters.cancelsSent
  # Before the first `PQcancelPoll`, libpq has the caller behave as if it
  # had returned `PGRES_POLLING_WRITING`.
  d.polled = PGRES_POLLING_WRITING

proc followCancel(d: Drain) =
  ## What the cancel waits for after libpq's last polling status: its
  ## socket, readable or writable; nothing once it has completed; and a
  ## failure closes the connection. Only a cancel polled on the loop has a
  ## status to follow: an off-loop cancel's result comes from its thread
  ## (`cancelArrived`).
  if d.cc.isNil: return
  while not d.ended and not d.cancelDone:
    case d.polled
    of PGRES_POLLING_OK:
      d.cancelDone = true
      d.finishCancelConnection()
      d.cancelNeed = noNeed()
    of PGRES_POLLING_FAILED:
      let msg = ($PQcancelErrorMessage(d.cc)).strip
      d.endDrain(false, "the cancel request failed: " & msg)
    of PGRES_POLLING_READING, PGRES_POLLING_WRITING:
      let fd = PQcancelSocket(d.cc)
      if fd < 0:
        d.endDrain(false, "the cancel connection has no socket")
        return
      let wait = if d.polled == PGRES_POLLING_READING: waitRead else: waitWrite
      d.cancelNeed = Need(wait: wait, fd: fd, deadline: some(d.deadline))
      return
    of PGRES_POLLING_ACTIVE:
      d.polled = PQcancelPoll(d.cc)

proc stepBatch(d: Drain; readable: bool) =
  ## Goes on reading the batch; a connection that fails, or was closed by
  ## its holder meanwhile, ends the drain.
  if d.ended or d.batchDone: return
  when defined(faststreamsPgTestSwitches):
    # The fault `no_drain`: the rest of the batch is left unread.
    if switchValue(cancelSwitch) == "no_drain": return
  if d.c.libpqConn.isNil:
    d.endDrain(false, "the connection was closed while it drained")
    return
  var need: Need
  try:
    need = d.run.step(readable)
  except CatchableError as e:
    # A draining batch runs none of the caller's code, so this is the
    # connection failing (core/batch.nim, DEADLINES AND DRAINS).
    d.endDrain(false, "the connection failed while it drained: " & e.msg)
    return
  if need.wait == waitNone:
    d.batchDone = true
    d.batchNeed = noNeed()
  else:
    d.batchNeed = Need(wait: need.wait, fd: need.fd, deadline: some(d.deadline))

proc needs(d: Drain): DrainNeeds =
  DrainNeeds(batch: d.batchNeed, cancel: d.cancelNeed, deadline: d.deadline)

proc abandon*(r: BatchRun): Drain =
  ## The batch's caller has gone before it ended, between two steps: turns
  ## it into a drain, which sends the cancel at once, and returns it for the
  ## adapter to drive (module header); nil when the batch has ended, which
  ## leaves nothing to do. The connection is draining from then on, and is
  ## counted in its pool's `draining`. Either way the request to abandon it
  ## (core/connection.nim, `abandonAsked`) has been met.
  r.conn.clearAbandon()
  if r.ended: return nil
  let c = r.conn
  r.startDraining()
  c.draining = true
  inc c.counters.draining
  result = Drain(c: c, run: r, batchNeed: noNeed(), cancelNeed: noNeed(),
                 deadline: getMonoTime() + initDuration(
                     milliseconds = c.cancelGraceMs))
  var cancel = not r.awaitsOnlySync
  var offLoop = c.openedOffLoop
  when defined(faststreamsPgTestSwitches):
    # The faults `no_cancel` and `cancel_on_loop` (module header, TEST
    # BUILDS).
    if switchValue(cancelSwitch) == "no_cancel": cancel = false
    if switchValue(cancelSwitch) == "cancel_on_loop": offLoop = false
    if switchValue(cancelSwitch) == "cancel_unawaited": offLoop = true
  if not cancel: result.cancelDone = true
  elif offLoop: result.prepareOffLoopCancel()
  else: result.startCancel()

proc begin*(d: Drain): DrainNeeds =
  ## The drain's first needs: the batch is stepped once, with nothing armed
  ## on the connection's socket, and the cancel's socket is named.
  d.stepBatch(false)
  d.followCancel()
  d.settle()
  d.needs()

proc batchReady*(d: Drain; readable: bool): DrainNeeds =
  ## The connection's socket is ready: goes on reading the batch.
  ## `readable` says whether it became readable.
  d.stepBatch(readable)
  d.settle()
  d.needs()

proc cancelReady*(d: Drain): DrainNeeds =
  ## The cancel connection's socket is ready: polls the cancel request.
  if not d.ended and not d.cancelDone and not d.cc.isNil:
    d.polled = PQcancelPoll(d.cc)
    d.followCancel()
  d.settle()
  d.needs()

proc cancelThread(a: CancelThreadArgs) {.thread.} =
  ## Runs on the helper thread: a blocking cancel request, whose result is
  ## sent to the loop before the loop is woken. It raises nothing.
  var o: CancelOutcome
  when defined(faststreamsPgTestSwitches):
    if a.testDelayMs > 0: sleep(a.testDelayMs)
  o.ok = PQcancelBlocking(a.cc) == 1
  if not o.ok: o.error = ($PQcancelErrorMessage(a.cc)).strip
  a.ch[].send(o)
  a.wake(a.wakeCtx)

proc offLoopCancel*(d: Drain): OffLoopCancel = d.offLoop
  ## The cancel to send from a helper thread (module header, THE CANCEL);
  ## nil when the cancel is polled on the loop, or there is none.

proc startCancelThread*(d: Drain; wake: WakeProc; wakeCtx: pointer) =
  ## Starts the helper thread of the drain's off-loop cancel, which calls
  ## `wake(wakeCtx)` once its result is in (module header, THE CANCEL);
  ## counted in its pool's `cancelsSent`. When the thread cannot be
  ## created, the drain closes the connection.
  let oc = d.offLoop
  if d.ended or oc == nil or oc.started: return
  try:
    createThread(oc.thread, cancelThread, CancelThreadArgs(cc: oc.cc,
        ch: oc.ch, wake: wake, wakeCtx: wakeCtx,
        testDelayMs: testCancelDelayMs()))
  except CatchableError as e:
    d.endDrain(false, "cannot start the cancel request's thread: " & e.msg)
    return
  oc.started = true
  d.cancelSent = true
  inc d.c.counters.cancelsSent
  when defined(faststreamsPgTestSwitches):
    # The fault `cancel_unawaited` (module header, TEST BUILDS): the cancel
    # counts as completed once its thread has started, so the drain keeps
    # the connection as soon as the batch has read its Sync's result, and
    # the thread's request may reach the server after that.
    if switchValue(cancelSwitch) == "cancel_unawaited": d.cancelDone = true

proc receive*(oc: OffLoopCancel): bool =
  ## Takes the helper thread's result from the channel, once the loop was
  ## woken, and frees the channel; false when there is no result yet.
  if oc.received: return true
  if oc.ch == nil: return false
  let (ok, outcome) =
    try:
      oc.ch[].tryRecv()
    except ValueError as e:
      # Raised only for a message of another type than the channel's; this
      # channel carries a single type.
      raiseAssert e.msg
  if not ok: return false
  oc.outcome = outcome
  oc.received = true
  oc.freeChannel()
  true

proc threadRunning*(oc: OffLoopCancel): bool = oc.started and running(oc.thread)

proc joinThread*(oc: OffLoopCancel) =
  ## Joins the helper thread; call it once `threadRunning` is false.
  if oc.started: joinThread(oc.thread)

proc cancelArrived*(d: Drain): DrainNeeds =
  ## The helper thread's result has been taken (`receive`): the cancel
  ## completed, or failed, which closes the connection. The cancel
  ## connection is freed here.
  let oc = d.offLoop
  if oc != nil and oc.received and not d.ended and not d.cancelDone:
    if not oc.cc.isNil:
      PQcancelFinish(oc.cc)
      oc.cc = PGcancelConn(nil)
    if oc.outcome.ok: d.cancelDone = true
    else: d.endDrain(false, "the cancel request failed: " & oc.outcome.error)
  d.settle()
  d.needs()

proc expire*(d: Drain) =
  ## The grace period ended before the drain did: closes the connection,
  ## counted in its pool's `closedAfterCancel`.
  if d.ended: return
  var keep = false
  when defined(faststreamsPgTestSwitches):
    # The fault `keep_after_grace` (module header, TEST BUILDS).
    keep = switchValue(cancelSwitch) == "keep_after_grace"
  if keep:
    d.endDrain(true, "")
    return
  let what =
    if not d.batchDone and not d.cancelDone:
      "its abandoned batch was not read to its end, nor did its cancel " &
        "request complete,"
    elif not d.batchDone: "its abandoned batch was not read to its end"
    else: "the cancel request of its abandoned batch did not complete"
  d.endDrain(false, what & " within the cancel grace period of " &
             $d.c.cancelGraceMs & " ms")

proc fail*(d: Drain; why: string) =
  ## The adapter cannot wait for the drain any more (its event loop refused
  ## to watch a socket): closes the connection, saying `why`.
  d.endDrain(false, why)

proc ended*(d: Drain): bool = d.ended
  ## The drain has kept the connection (`kept`) or closed it.

proc kept*(d: Drain): bool = d.kept
  ## The drain ended with the connection kept, free for its next operation.

proc conn*(d: Drain): PgConnection = d.c
  ## The connection that drains.
