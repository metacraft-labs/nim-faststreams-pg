# SPDX-License-Identifier: Apache-2.0

## What the deadline and cancellation scenarios saw, as plain values that
## no event loop owns, so that the test programs (t_deadlines.nim,
## t_cancel_grace.nim, t_cancel_tls.nim) assert them alike for every
## adapter. Each adapter's module (cancel_asyncdispatch.nim) runs the
## scenarios with that adapter's own procedures and fills these in; the
## scenarios themselves are described in the test programs' headers.
##
## Stand-ins: none here.

import std/[monotimes, times]
import faststreams_pg/core/[surface, connection]

export PoolStats, DrainRecord

type
  Raised* = object
    ## What an operation raised; `kind` is "" when it returned.
    kind*: string
    sqlState*: string
    msg*: string

  DeadlineSeen* = object
    ## A batch whose deadline passes while the server runs its statement,
    ## on a pooled connection, then the next batch on that connection.
    pid*: int ## the server process that ran the batch's statement
    activeBefore*: bool ## it ran the statement before the deadline
    raised*: Raised ## what the batch raised
    elapsedMs*: float ## from starting the batch until its error
    drainingAfter*: bool ## the connection drained right after the error
    statsAfter*: PoolStats ## the pool's counters right after the error
    next*: string ## what the next batch returned, or what it raised
    drain*: DrainRecord ## the drain's record, once the next batch ran
    callbacks*: int ## the runs of the first statement's row callback
    stateAfter*: string ## that server process's state afterwards
    statsReleased*: PoolStats ## the pool's counters after the release

  ReleaseSeen* = object
    ## A connection released right after its batch's deadline passed: while
    ## it drains, on an event loop.
    raised*: Raised ## what the batch raised
    idleAtRelease*: int ## the pool's idle connections right after the release
    drainingAtRelease*: int ## and its draining ones
    idleLater*: bool ## the connection came back to the pool, idle
    sameConnection*: bool ## the next `acquire` lends that same connection
    serves*: bool ## and it serves
    statsEnd*: PoolStats

  AcquireSeen* = object
    ## An `acquire` with a short deadline on a pool whose every connection
    ## is taken: on an event loop, each runs a long statement.
    taken*: int ## the pool's connections lent when it began
    running*: int ## the long statements running then; -1 where none can run
    raised*: Raised
    elapsedMs*: float
    deadlinesExpired*: int ## the pool's count right after it
    recovered*: bool ## both connections came back idle after their drains

  GraceSeen* = object
    ## A batch whose deadline passes while the network to the server is
    ## partitioned, so that its drain cannot end.
    activeBefore*: bool ## the server ran the statement before the partition
    raised*: Raised
    closed*: bool ## the drain closed the connection
    closedAfterMs*: float ## from the batch's deadline until the drain ended
    drain*: DrainRecord
    statsAfter*: PoolStats ## after the release of the closed connection
    replaced*: bool ## a new connection opens and serves afterwards

  TlsSeen* = object
    ## A batch whose deadline passes on a connection through a recording
    ## relay, whose cancel the relay sees.
    raised*: Raised
    next*: string ## the next batch on the connection
    drain*: DrainRecord
    accepted*: int ## the connections the relay accepted meanwhile
    connectionFirst*: int64 ## the first message's code of the connection
    cancelFirst*: int64 ## and of the cancel connection

  AbandonSeen* = object
    ## A batch running `pg_sleep(3)` that its caller abandons, without a
    ## deadline, on a pool of one connection.
    pid*: int ## the server process that ran its statement
    raised*: Raised ## what the batch's future ended with
    endedAfterMs*: float ## from abandoning it until its future ended
    idleInGrace*: bool ## that server process was idle within the
                         ## cancel grace period
    drain*: DrainRecord
    back*: bool ## the same connection came back to the pool
    serves*: bool ## and served the next batch

  LateCancelSeen* = object
    ## A batch given a `Canceller` that is triggered while the batch waits
    ## for an earlier batch's drain (t_abandonment.nim).
    drainingBefore*: bool ## the connection drained when the batch started
    raised*: Raised ## what the batch raised
    drainingAtFailure*: bool ## the earlier drain still ran when it failed
    failedAfterMs*: float ## from triggering the canceller until it failed
    created*: bool ## its statement ran: the temporary table exists
    drain*: DrainRecord ## the earlier drain's record, once it had ended

  ForeignCancellerSeen* = object
    ## A batch given a `Canceller` that another thread created
    ## (t_abandonment.nim), then the same batch given one of this thread.
    raised*: Raised ## what the first batch raised
    created*: bool ## its statement ran: its temporary table exists
    ownCreated*: bool ## the second batch's statement ran: its table exists

  CallbackSeen* = object
    ## A batch whose row callback releases or closes the batch's own
    ## connection at its first row, on a pool of one connection
    ## (t_callback_release.nim).
    inFlight*: bool ## the batch was in flight when the callback did so
    callbacks*: int ## the runs of the row callback
    raised*: Raised ## what the batch raised
    endedAfterMs*: float ## from the release or the close until it ended
    closed*: bool ## the connection was closed once the batch had ended
    drain*: DrainRecord ## the connection's last drain, once it had ended
    back*: bool ## release: the connection came back to the pool, idle
    statsAfter*: PoolStats ## the pool's counters once the connection came
                             ## back (release) or was released (close)
    serves*: bool ## the pool's next connection serves: the same one after
                    ## a release, a new one after a close
    next*: string ## raise: the next batch's result, or what it raised
    runningAfter*: int ## server processes still running the statement then

  ClosedSeen* = object
    ## A batch waiting on the server, whose connection another task of the
    ## loop closes (t_close_in_flight.nim).
    pid*: int ## the server process that ran its statement
    waiting*: bool ## the batch was in flight, its future pending, at the close
    raised*: Raised ## what the batch's future ended with
    endedAfterMs*: float ## from the close until its future ended; -1 if never
    closed*: bool ## the connection is closed afterwards
    reused*: bool ## the next connection's socket got the closed one's number
    serves*: bool ## that connection, on the same loop, serves

  HandlerCloseSeen* = object
    ## A wait for notifications on the blocking facade whose first handler
    ## closes the connection (t_close_in_flight.nim).
    pumped*: Raised ## what the wait raised; "" when it returned
    returned*: bool ## it returned true: the socket became readable
    firstCalls*: int ## the runs of the handler that closes
    laterCalls*: int ## the runs of the handler subscribed after it
    closed*: bool ## the connection is closed afterwards
    nextWait*: Raised ## what a later wait for notifications raised

  ControlSeen* = object
    ## A batch whose future is dropped without any of the ways to abandon it.
    pid*: int
    runningLater*: bool ## its statement still ran 300 ms later

  OffLoopSeen* = object
    ## A batch whose deadline passes on a connection of a pool that opens its
    ## connections off the loop, or on it, while the thread sending the cancel
    ## is held up (t_cancel_offloop.nim).
    openedOffLoop*: bool ## the connection was opened on a helper thread
    raised*: Raised
    drain*: DrainRecord
    next*: string ## the next batch on the connection
    maxLateMs*: float ## the loop's timer meanwhile; -1 where not measured

  BouncerCancelSeen* = object
    ## A batch whose deadline passes on a connection through PgBouncer,
    ## while other clients of the same PgBouncer run long statements on
    ## server connections of their own (t_cancel_pgbouncer.nim).
    pid*: int ## the server process that ran the batch's statement
    otherPids*: seq[int] ## the server processes running the other clients'
    otherRunningAtDeadline*: int ## the others' statements still running
                                   ## right after the batch's deadline
    raised*: Raised ## what the batch raised
    drain*: DrainRecord ## its drain's record, once the drain had ended
    stateAfter*: string ## its server process's state afterwards
    others*: seq[string] ## what each other client's statement returned
    next*: string ## the next batch on the connection

  BouncerControlSeen* = object
    ## The negative controls of t_cancel_pgbouncer.nim.
    clientPid*: int           ## the process id a client sees through PgBouncer
    serverPid*: int           ## the server process that ran its statement
    clientPidIsAServer*: bool ## a server process has the id the client sees
    byClientPid*: string      ## what `pg_cancel_backend` of that id returned
    afterClientPid*: string   ## what the client's statement returned then
    otherPid*: int            ## the server process another client's statement ran on
    byOtherPid*: string       ## what `pg_cancel_backend` of that process returned
    otherRaised*: Raised      ## what that client's statement raised then

  RaceIteration* = object
    ## One iteration of t_cancel_race.nim: client A's batch, whose deadline
    ## races the batch's end, then the next statement on the same server
    ## connection.
    deadlineMs*: float ## A's deadline, from the start of its batch
    aValue*: string ## what A's batch returned, or what it raised
    aPid*: int ## the server process A's batch ran on, when it returned
    cancelSent*: bool ## a cancel was sent for A's batch
    drain*: DrainRecord ## A's drain, after a deadline
    next*: string ## what the next statement returned, or what it raised
    nextPid*: int ## the server process it ran on, when it returned
    after*: string ## A's next batch: what it returned, or what it raised

  RaceSeen* = object
    ## The iterations of t_cancel_race.nim on one target.
    calibratedMs*: float ## how long A's batch takes, with no deadline
    iterations*: seq[RaceIteration]

  RaceControlSeen* = object
    ## The negative control of t_cancel_race.nim.
    pid*: int           ## the server process A's batch reported
    nextPid*: int       ## the server process the next client's statement ran on
    cancelled*: string  ## what `pg_cancel_backend` of A's process returned
    nextRaised*: Raised ## what the next client's statement raised then

const
  SslRequestCode* = 80877103'i64    ## an SSLRequest's code
  CancelRequestCode* = 80877102'i64 ## a CancelRequest's code
  StartupCode* = 196608'i64         ## a StartupMessage's: protocol 3.0

type CallbackFailure* = object of CatchableError
  ## What a row callback of t_callback_release.nim raises: the caller's own
  ## error, which no part of the library defines.

proc raisedBy*(e: ref CatchableError): Raised =
  result.kind = $e.name
  result.msg = e.msg
  if e of PgError: result.sqlState = (ref PgError)(e).sqlState

proc `$`*(r: Raised): string =
  if r.kind.len == 0: "nothing" else: r.kind & " " & r.sqlState & " " & r.msg

proc msSince*(t: MonoTime): float =
  float((getMonoTime() - t).inMicroseconds) / 1000.0

proc msBetween*(a, b: MonoTime): float =
  float((b - a).inMicroseconds) / 1000.0

proc sleepTag*(tag: string): string =
  ## A statement that sleeps 30 s under a column alias `tag`, by which an
  ## observer finds it in `pg_stat_activity`.
  "SELECT pg_sleep(30) AS " & tag

proc rowsThenSleep*(tag: string): string =
  ## A statement that returns 100 rows of 1000 bytes, and then sleeps 30 s
  ## on its 101st row, under a column alias `tag` that names it in
  ## `pg_stat_activity`. PostgreSQL sends its output whenever its
  ## 8 kB output buffer fills (`PQ_SEND_BUFFER_SIZE`,
  ## https://github.com/postgres/postgres/blob/REL_17_STABLE/src/backend/libpq/pqcomm.c),
  ## not only at the pipeline's Sync, so the first rows reach the client
  ## while the statement still runs: a batch of it is in flight when its
  ## row callback sees them.
  "SELECT CASE WHEN g <= 100 THEN repeat('x', 1000) ELSE " &
    "pg_sleep(30)::text END AS " & tag & " FROM generate_series(1, 101) AS g"

proc makeCanceller(slot: ptr Canceller) {.thread.} =
  ## Runs on a thread of its own: creates a `Canceller`, which belongs to
  ## that thread (src/faststreams_pg/core/cancel.nim).
  slot[] = newCanceller()

proc cancellerOfAnotherThread*(): Canceller =
  ## A `Canceller` created on another thread, which has ended by the time
  ## this returns: the two threads never touch it at once.
  var t: Thread[ptr Canceller]
  createThread(t, makeCanceller, addr result)
  joinThread(t)
