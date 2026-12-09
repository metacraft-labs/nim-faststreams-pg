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
## again. The library never calls `PQcancel` or `PQrequestCancel`, which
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
## COUNTERS (core/pool.nim, COUNTERS): a drain counts its connection in
## `draining` while it lasts, a cancel it sends in `cancelsSent`, and a
## connection it closes in `closedAfterCancel`; what it read is kept on the
## connection (`DrainRecord`).
##
## TEST BUILDS (private/test_switches.nim) read `FASTSTREAMS_PG_TEST_CANCEL`:
## `no_drain` lets the connection be used again as soon as its cancel has
## completed, with the rest of the batch unread; `no_cancel` sends no
## cancel, and only reads the rest of the batch; `keep_after_grace` keeps a
## connection whose drain did not end within the grace period.

import std/[monotimes, options, strutils, times]
import ../private/libpq
import ./[connection, batch]
when defined(faststreamsPgTestSwitches):
  import ../private/test_switches

type
  DrainNeeds* = object
    ## What a drain waits for (module header, THE ADAPTER'S PART).
    batch*: Need        ## the connection's socket; `waitNone` once the batch
                        ## has read its Sync's result, or the drain ended
    cancel*: Need       ## the cancel connection's socket; `waitNone` when
                        ## there is no cancel to wait for
    deadline*: MonoTime ## the end of the grace period: `expire` then

  Drain* = ref object
    ## An abandoned batch being cancelled and read to its end (module
    ## header), from `abandon` until it has ended.
    c: PgConnection
    run: BatchRun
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

proc noNeed(): Need = Need(wait: waitNone, fd: -1)

proc finishCancelConnection(d: Drain) =
  ## Closes the cancel connection, if it is open.
  if not d.cc.isNil:
    PQcancelFinish(d.cc)
    d.cc = PGcancelConn(nil)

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

proc startCancel(d: Drain) =
  ## Creates the cancel connection and starts the cancel request without
  ## blocking (module header, THE CANCEL); a failure closes the connection.
  let c = d.c
  if c.libpqConn.isNil or c.broken:
    d.endDrain(false, "the connection failed before its cancel request " &
               "could be sent")
    return
  d.cc = PQcancelCreate(c.libpqConn)
  if d.cc.isNil:
    d.endDrain(false, "libpq could not allocate a cancel connection")
    return
  if PQcancelStatus(d.cc) == CONNECTION_BAD or PQcancelStart(d.cc) != 1:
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
  ## failure closes the connection.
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
  ## counted in its pool's `draining`.
  if r.ended: return nil
  let c = r.conn
  r.startDraining()
  c.draining = true
  inc c.counters.draining
  result = Drain(c: c, run: r, batchNeed: noNeed(), cancelNeed: noNeed(),
                 deadline: getMonoTime() + initDuration(
                     milliseconds = c.cancelGraceMs))
  var cancel = not r.awaitsOnlySync
  when defined(faststreamsPgTestSwitches):
    # The fault `no_cancel` (module header, TEST BUILDS).
    if switchValue(cancelSwitch) == "no_cancel": cancel = false
  if cancel: result.startCancel()
  else: result.cancelDone = true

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
