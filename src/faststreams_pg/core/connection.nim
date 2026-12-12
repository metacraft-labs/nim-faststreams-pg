# SPDX-License-Identifier: Apache-2.0

## PostgreSQL connections over libpq, as the core holds them: how one is
## opened (on the event loop's thread or on a helper thread), switched to
## non-blocking pipeline mode, watched for notifications and closed.
##
## NO WAITING. A connection is put into libpq's non-blocking mode
## (`PQsetnonblocking`), and nothing here ever waits. An operation that
## would have to wait for its socket reports what it needs instead (`Need`):
## the socket readable, the socket writable, or nothing because it has
## finished; which socket, since the socket can change while a connection is
## being opened (libpq says so of `PQsocket`,
## https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-PQCONNECTSTARTPARAMS);
## and, when time bounds the operation, the instant by which it must be
## resumed whatever the socket does. The adapter (asyncdispatch.nim) waits
## for that in its own loop's way and calls the core again. The adapter
## also holds the socket's registration with its loop (`ConnBinding`).
## Reference: https://www.postgresql.org/docs/17/libpq-async.html
##
## THE ADAPTER'S HOLD ON THE SOCKET. The core removes it (`unbind`) before
## libpq closes the socket when the library closes a connection. libpq also
## closes the socket by itself: when the server drops the connection (it
## reads the end of the stream, or the connection is reset, and marks the
## connection `CONNECTION_BAD`; `PQsocket` then reports -1, "no server
## connection is currently open",
## https://www.postgresql.org/docs/17/libpq-status.html#LIBPQ-PQSOCKET), and
## while a connection opens, when it moves on to another address and opens
## another socket in place of the first.
## The operating system gives a closed descriptor's number to the next
## descriptor opened anywhere in the process (socket(2), "the lowest-numbered
## file descriptor not currently open",
## https://man7.org/linux/man-pages/man2/socket.2.html), and an event loop
## that is asked to register a number it still holds fails an assertion,
## which ends the process (std/selectors and chronos's selector alike). So
## the core checks, wherever it gives control back to the adapter or runs
## the caller's code, that the socket it last named to the adapter is still
## libpq's and the connection has not failed (`followSocket`); if not, it
## calls `unbind` there and then, before any other socket can be
## registered. Once the socket is gone, the connection names no socket
## again: an operation that would wait on it fails with `PgConnectionError`
## (08006, `waitOn`), and the adapter never touches the old number.
##
## OPENING A CONNECTION. Even without any waiting, a handshake costs CPU
## time: libpq does the authentication's computation inside `PQconnectPoll`,
## synchronously. For SCRAM-SHA-256 that means PBKDF2 over the password, by
## default 4096 rounds of HMAC-SHA-256 (RFC 5802 §3, RFC 7677;
## https://www.postgresql.org/docs/17/sasl-authentication.html), and for TLS
## the key exchange and the certificate checks; a single `PQconnectPoll` call
## has been measured taking 1.7 to 2.3 ms on a 32-CPU host. A connection
## therefore opens in one of two ways:
## * ON THE LOOP (`OnLoopOpen`): `PQconnectStart` and then `PQconnectPoll`,
##   each step reporting the socket it waits on. Nothing blocks, but the loop
##   pays for the work of every `PQconnectPoll` call.
## * OFF THE LOOP (`OffLoopOpen`): a helper thread runs the entire
##   handshake, name resolution included, with a blocking `PQconnectdb`, and
##   passes the finished connection back to the loop over a channel, waking
##   the loop through the adapter's own means (`WakeProc`). The loop then
##   turns on non-blocking pipeline mode and treats the connection like any
##   other. libpq permits handing a connection from one thread to another
##   provided only one thread uses it at any time
##   (https://www.postgresql.org/docs/17/libpq-threading.html).
## * A TARGET THAT NAMES A HOST, rather than an address or a socket
##   directory, and gives it no `hostaddr`, opens off the loop whatever the
##   caller asked (`opensOffLoop`): libpq looks the name up synchronously,
##   inside `PQconnectStart` and `PQconnectPoll`, which then block for as long
##   as the lookup takes; libpq's documentation says that `hostaddr` must be
##   used to keep them from making DNS queries
##   (https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-PQCONNECTSTARTPARAMS).
##   With `hostaddr`, libpq connects to the address, verifies the name, and
##   the connection may open on the loop (`resolvesHostName` tells the two
##   apart).
## Either way the loop waits no longer than the connect timeout. If the
## helper thread finishes after that, the loop closes the late connection
## when it arrives. A program whose loop must answer within a latency bound
## opens its connections off the loop. A pool counts a connection being
## opened as open, so its size also bounds the helper threads the loop is
## waiting for. Once the loop has given up on a handshake, though, nothing
## counts it any more, and libpq itself has to bring it to an end: the
## helper thread's connection string carries a `connect_timeout`
## (`withConnectTimeout`), the loop's timeout in whole seconds, rounded down
## but never below libpq's minimum of 2. libpq counts it from the start of
## the handshake, so the thread finishes by about the time the loop gives up
## or, when the loop's timeout is below that minimum, about 2 seconds after
## the handshake began. Without it, a server that accepts the TCP connection
## but never replies would keep the thread forever, and an unreachable one
## would keep it for the operating system's TCP connect timeout: one more
## stuck thread for every retry while an outage lasts. And when the thread
## finished in time, but its result reaches the loop in the same turn as
## the deadline, the deadline wins: the loop closes the connection the
## thread delivered as it gives up (`timedOut`).
##
## THE LIBPQ FLOOR. The library runs with libpq 17 or later, the first
## libpq that cancels a running statement without blocking (`PQcancelStart`,
## https://www.postgresql.org/docs/17/libpq-cancel.html) and closes a
## prepared statement at the protocol level (`PQsendClosePrepared`,
## https://www.postgresql.org/docs/17/libpq-async.html#LIBPQ-PQSENDCLOSEPREPARED),
## as the `session` profile's cache of statements does (core/batch.nim,
## PROFILES). Before the library does anything for a new connection (parses
## its connection string, judges it against the verified-TLS policy, or
## asks libpq to connect), it asks libpq which version it is
## (`PQlibVersion`,
## https://www.postgresql.org/docs/17/libpq-misc.html#LIBPQ-PQLIBVERSION)
## and refuses an older one with `PgUsageError` (`requireLibpqFloor`). Every
## operation that reaches a server opens a connection first, so the first
## of them (`connectPg`, a rotating target's `connect`, a pool's self-test,
## `start` or `acquire`) is refused, and nothing is ever sent through an
## older libpq; what reaches no server (creating a pool, withholding it)
## needs no libpq and is not refused. The check keeps no state: it asks
## libpq again for each connection, at the cost of one call. It is what a
## program sees whose dynamic loader binds libpq's functions when they are
## first called, and it keeps such a program from calling one that an older
## libpq lacks. A program whose loader binds them all at start (linked with
## `-z now`) never gets that far with an older libpq: the loader refuses to
## start it, since that libpq lacks `PQsendClosePrepared`, which a program
## that runs batches links; and such a program does not link against an
## older libpq at all.
##
## A connection belongs to the thread and the process that opened it
## (core/ownership.nim): its operations raise `PgUsageError` anywhere else.
## The only time the library itself moves a connection between threads is
## while a helper thread opens it, and libpq allows that only when it was
## built thread-safe, which the library checks before it starts the thread
## (`PQisthreadsafe`, https://www.postgresql.org/docs/17/libpq-threading.html).
##
## A connection error names the target as libpq reads it, with the password
## and every other secret masked (private/conninfo.nim), so that it can be
## logged. A connection string libpq cannot parse is refused before anything
## is sent, without libpq's message about it, which can quote the string,
## the password included.
##
## DEADLINES AND DRAINS. A batch whose deadline passes is cancelled on the
## server and read to its end before its connection is used again
## (core/cancel.nim). Meanwhile the connection is DRAINING (`draining`): no
## other operation may use it, and an adapter makes one that is started
## then wait for the drain to end. How long a drain may take is the
## connection's cancel grace period (`cancelGraceMs`); what its deadlines
## and drains did is counted into its pool's counters (`CancelCounters`),
## which a connection outside a pool keeps for itself; and what its last
## drain read is kept on it (`DrainRecord`).
##
## CLOSING A CONNECTION. `close` finishes the libpq connection (`PQfinish`),
## which frees it. A batch runs the caller's code inside its step (a row
## callback or a notification handler, core/batch.nim), between two calls
## to libpq, and goes on with the connection once that code returns; so
## `close`, called from that code on the batch's own connection, only asks
## for the connection to be closed (`closeAsked`). The step reads nothing
## more once that code has returned, closes the connection on its way out,
## and fails the batch with `PgConnectionError` (08003, `closedInStep`), on
## every adapter alike, since none of them is involved: nothing touches the
## libpq connection once it is freed. No drain follows: the connection is
## closed, and its pool replaces it on release.
## Called by other code of the thread while the batch waits for its socket
## (another task on an event loop), `close` closes the connection at once:
## it takes the socket off the adapter's loop (`unbind`), which wakes the
## batch's wait, and the batch's next step finds the connection closed and
## fails with `PgConnectionError` (08003, `closedInFlight`), promptly and on
## every adapter alike. A wait for notifications that the close wakes fails
## the same way.
##
## NOTICES. A server notice (a NoticeResponse: NOTICE, WARNING and the
## other severities below ERROR,
## https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-ASYNC) is
## never written to stderr, which libpq's default notice processor does
## (https://www.postgresql.org/docs/17/libpq-notice-processing.html). Each
## connection installs a notice receiver of its own (`PQsetNoticeReceiver`)
## as soon as libpq has created it, which copies every field of the notice
## (core/types.nim, SERVER ERROR FIELDS) into the connection's queue. libpq
## calls the receiver in the middle of reading what the server sent, so the
## receiver runs none of the caller's code: the queue is handed to the
## connection's `onNotice` handler where notifications are
## (`dispatchNotifications`), as the caller's code, which may raise or close
## the connection as a notification handler may. A connection without a
## handler counts each notice it drops (`noticesDropped`, in its pool's
## counters). A pool gives its handler to every connection it opens
## (core/pool.nim).
##
## LISTEN/NOTIFY. `subscribe` adds a channel to the session's
## subscriptions. libpq collects notifications whenever it reads from the
## connection (`consume`), while a batch runs or while a notification wait
## (`beginNotificationWait`) lasts, and each one goes to the handlers
## subscribed to its channel. Subscriptions need a session of their own (the
## `session` profile), because a transaction pooler moves a client between
## server connections (https://www.postgresql.org/docs/17/sql-listen.html).

import std/[monotimes, options, os, sequtils, sets, strutils, tables, times]
from std/net import isIpAddress
import ../private/[conninfo, libpq]
import ./[types, ownership]
when defined(faststreamsPgTestSwitches):
  import ../private/test_switches

type
  Wait* = enum
    ## What an operation waits for before the core can go on with it.
    waitNone      ## nothing: the operation has finished
    waitRead      ## the socket readable
    waitWrite     ## the socket writable
    waitReadWrite ## either: a flush, which must also read what the server sends

  Need* = object
    ## What the core needs before it is called again (module header, NO
    ## WAITING).
    wait*: Wait
    fd*: cint ## the socket to wait on
    deadline*: Option[MonoTime] ## resume by then, ready or not

  ConnBinding* = ref object of RootObj
    ## An adapter's hold on a connection's socket: its registration with the
    ## adapter's event loop. The core calls `unbind` before libpq closes the
    ## socket, and as soon as it finds that libpq has closed it (module
    ## header, THE ADAPTER'S HOLD ON THE SOCKET).
    adapter*: string ## the adapter module that opened the connection, through
                       ## which alone it is used (core/ownership.nim)

  CancelCounters* = ref object
    ## What the deadlines and the drains of a pool's connections did
    ## (core/pool.nim, COUNTERS): the pool and each of its connections share
    ## one, into which the connections count (core/cancel.nim). A
    ## connection outside a pool has one of its own.
    draining*: int ## connections draining an abandoned batch now
    cancelsSent*: int ## cancel requests sent
    deadlinesExpired*: int ## deadlines that passed, of batches and of `acquire`
    closedAfterCancel*: int ## connections closed because their drain did not
                              ## end with the connection kept
    noticesDropped*: int ## server notices that reached a connection without a
                           ## notice handler (module header, NOTICES)

  DrainRecord* = object
    ## What a connection's last drain did (core/cancel.nim). The library
    ## counts what the drain read, and reports none of it to the batch's
    ## caller, who has gone; tests and status pages read it here.
    ended*: bool ## a drain has ended
    kept*: bool ## it kept the connection; otherwise it closed it
    cancelSent*: bool ## a cancel request was sent
    cancelCompleted*: bool ## libpq reported the cancel request complete
    cancelOffLoop*: bool ## it was sent from a helper thread (core/cancel.nim)
    results*: int ## the results the drain read
    sqlState*: string ## the SQLSTATE of the first error among them; "" for none
    reason*: string ## why it closed the connection; "" when it kept it

  Catalog* = ref object
    ## The statements a pool's connections may run (core/batch.nim,
    ## CATALOGS), by `catalogKey`.
    keys*: HashSet[string]

  TypeOids* = ref object
    ## The OID of each parameter type name a pool's self-test resolved
    ## (core/selftest.nim), for its own database.
    oids*: Table[string, Oid]

  PgConnection* = ref object
    conn: PGconn
    binding: ConnBinding
    socket: cint    ## the socket last named to the adapter, which its loop may
                    ## hold; -1 for none (module header, THE ADAPTER'S HOLD ON
                    ## THE SOCKET)
    profile*: PoolProfile
    target*: string ## its connection string, every secret masked
    prepared: OrderedTable[string, bool] ## statement names this connection prepared, oldest first
    busy: bool
    broken*: bool   ## set once the connection has failed; it is not used again
    retire*: bool   ## its holder may go on using it, but the pool closes it on release
    subscribers: Table[string, seq[NotifyHandler]]
    preparedLimit: int
    owner: Owner    ## the thread and process that opened it (core/ownership.nim)
    offLoop: bool   ## its handshake ran on a helper thread
    # Its deadlines and drains (module header, DEADLINES AND DRAINS): whether
    # an abandoned batch is being read to its end, how long that may take,
    # the counters it counts into (its pool's, or its own), and what its last
    # drain did.
    draining: bool
    cancelGraceMs: int
    counters: CancelCounters
    lastDrain: DrainRecord
    # The caller's code that a batch runs inside its step (module header,
    # CLOSING A CONNECTION): whether such a step runs now, and whether that
    # code asked for the connection to be closed, which the step does once
    # the code has returned.
    stepping: bool
    closeAsked: bool
    # A release or the batch's `Canceller` asked for the batch in flight to
    # be abandoned (core/cancel.nim, ABANDONING A BATCH): its step runs none
    # of the caller's code from then on.
    abandonAsked: bool
    # A row callback or a notification handler runs now, or raised: what a
    # step raises is then that code's (core/batch.nim, `callerRaised`).
    inCallerCode: bool
    # The notices received and not yet handed to `onNotice` (module header,
    # NOTICES).
    notices: seq[ServerFields]
    onNotice: NoticeHandler
    # What its pool allows and knows (core/pool.nim, CATALOGS AND TYPE
    # NAMES): the statements it may run, nil for any; and the OIDs of the
    # parameter type names its pool's self-test resolved, nil for none.
    catalog: Catalog
    typeOids: TypeOids

method unbind*(b: ConnBinding) {.base, gcsafe, raises: [].} =
  ## Removes the socket from the adapter's event loop, without closing it:
  ## libpq closes it right after, or has closed it already (module header,
  ## THE ADAPTER'S HOLD ON THE SOCKET). It raises nothing, so that closing a
  ## connection always goes on to close it.
  discard

const DefaultCancelGraceMs* = 2_000
  ## The cancel grace period of a connection whose pool, or whose caller of
  ## `connectPg`, sets none: how long the cancel of an abandoned batch and
  ## the reading of the rest of it may take before the connection is closed
  ## (core/cancel.nim).

proc millisUntil*(deadline: MonoTime): int =
  ## The milliseconds left until `deadline`, rounded up, so that a wait of
  ## that length never ends before the deadline; 0 or less once it has
  ## passed.
  let ns = (deadline - getMonoTime()).inNanoseconds
  if ns <= 0: int(ns div 1_000_000)
  else: int((ns + 999_999) div 1_000_000)

# The adapter's hold on the socket (module header)

proc followSocket*(c: PgConnection) =
  ## Calls `unbind` as soon as the socket last named to the adapter is no
  ## longer libpq's, because libpq closed it or opened another in its place,
  ## or the connection has failed; the connection then names no socket until
  ## a handshake names another (module header, THE ADAPTER'S HOLD ON THE
  ## SOCKET). The core calls it wherever it gives control back to the
  ## adapter or runs the caller's code, after any libpq call that can close
  ## the socket.
  if c.socket < 0: return
  if PQsocket(c.conn) == c.socket and PQstatus(c.conn) != CONNECTION_BAD:
    return
  c.socket = -1
  when defined(faststreamsPgTestSwitches):
    # The fault `keep_dropped` (private/test_switches.nim): the adapter
    # keeps its hold on the socket until the connection is closed.
    if switchValue(socketSwitch) == "keep_dropped": return
  if c.binding != nil: c.binding.unbind()

proc named(c: PgConnection; need: Need): Need =
  ## `need`, whose socket the adapter is to wait on and may register:
  ## recorded as the socket the adapter holds (`followSocket`).
  c.socket = need.fd
  need

# Errors

proc lost*(c: PgConnection; what: string): ref PgConnectionError =
  ## The error of a connection that failed while in use (08006): it is
  ## marked broken and is not used again. If libpq closed its socket, the
  ## adapter's hold on it is removed first (`followSocket`).
  c.broken = true
  c.followSocket()
  connectionError(what & ": " & ($PQerrorMessage(c.conn)).strip, "08006")

proc waitOn*(c: PgConnection; wait: Wait;
             deadline = none(MonoTime)): Need =
  ## The need to wait for `wait` on the connection's socket, the one the
  ## adapter holds. Raises `PgConnectionError` (08006; the connection is
  ## then broken) when libpq no longer has that socket, so that the adapter
  ## never waits on a descriptor whose number may already be another
  ## socket's (module header, THE ADAPTER'S HOLD ON THE SOCKET).
  c.followSocket()
  if c.socket < 0:
    raise c.lost("the connection to the server is lost")
  Need(wait: wait, fd: c.socket, deadline: deadline)

proc closedError*(c: PgConnection): ref PgConnectionError =
  ## The error of an operation that finds the connection closed (08003),
  ## saying why when a drain closed it.
  let why = c.lastDrain.reason
  connectionError(if why.len > 0: "the connection is closed: " & why
                  else: "the connection is closed", "08003")

proc closedInStep*(c: PgConnection): ref PgConnectionError =
  ## The error of a batch whose connection the caller's code it ran closed
  ## (08003; module header, CLOSING A CONNECTION).
  connectionError("the connection is closed: it was closed while its batch " &
                  "ran, from a row callback or a notification handler of " &
                  "that batch, which may have run all, some or none of its " &
                  "statements", "08003")

proc closedInFlight*(c: PgConnection): ref PgConnectionError =
  ## The error of a batch or a wait for notifications whose connection was
  ## closed while it waited for the socket (08003; module header, CLOSING A
  ## CONNECTION).
  connectionError("the connection is closed: it was closed while an " &
                  "operation on it waited for the server; a batch may " &
                  "have run all, some or none of its statements", "08003")

proc closeStrands*(): bool =
  ## Test builds only: the fault `close_strands_batch`
  ## (private/test_switches.nim), under which a close leaves an operation
  ## that waits on the connection as it is: it finds the connection closed
  ## only by failing to read from it (08006), or never wakes. Always false
  ## in other builds.
  when defined(faststreamsPgTestSwitches):
    switchValue(cancelSwitch) == "close_strands_batch"
  else:
    false

proc deadlinePassed*(c: PgConnection; what: string): ref PgDeadlineExceeded =
  ## The error of a deadline that passed while the caller waited for `what`
  ## on the connection, counted in its pool's `deadlinesExpired` (module
  ## header, DEADLINES AND DRAINS).
  inc c.counters.deadlinesExpired
  deadlineExceeded("the deadline passed " & what)

proc openError*(c: PgConnection; msg: string): ref PgConnectionError =
  ## The error of a connection that could not be opened (08001), naming its
  ## target with every secret masked (module header).
  connectionError("cannot connect to PostgreSQL (" & c.target & "): " & msg,
                  "08001")

# The libpq floor (module header)

const LibpqFloor = 170000
  ## The oldest libpq the library runs with, 17.0, as `PQlibVersion()`
  ## reports it.

proc libpqRelease(version: int): string =
  ## A `PQlibVersion()` number as libpq's release is named: "16.13" for
  ## 160013, and for a libpq older than 10, whose number gives two digits
  ## to each of three parts, "9.6.3" for 90603
  ## (https://www.postgresql.org/docs/17/libpq-misc.html#LIBPQ-PQLIBVERSION).
  if version >= 100000:
    $(version div 10000) & "." & $(version mod 10000)
  else:
    $(version div 10000) & "." & $(version div 100 mod 100) & "." &
      $(version mod 100)

proc requireLibpqFloor*() =
  ## Raises `PgUsageError` when the program runs with a libpq older than 17,
  ## naming the version it found and the version it needs (module header,
  ## THE LIBPQ FLOOR). It is called before anything else is done for a new
  ## connection: first in `newConnection`, and in a rotating target's
  ## connection before the verified-TLS policy reads the connection string
  ## (core/rotating_target.nim).
  var version = int(PQlibVersion())
  when defined(faststreamsPgTestSwitches):
    # The stand-in for an older libpq, and the fault of
    # test_libpq_below_17_is_refused: the library does not ask
    # (private/test_switches.nim).
    let standIn = switchValue(libpqVersionSwitch)
    if standIn.len > 0:
      try:
        version = parseInt(standIn)
      except ValueError:
        discard # not a number: the real version stands
    if switchValue(guardSwitch) == "no_version_check": return
  if version < LibpqFloor:
    raise usageError("the library needs libpq 17 or later, but the program " &
                     "runs with libpq " & libpqRelease(version) &
                     " (PQlibVersion() returns " & $version & ", below " &
                     $LibpqFloor & ")")

# The connection as the core and its adapter see it

when defined(faststreamsPgTestSwitches):
  var testConnections {.threadvar.}: seq[PgConnection]
    ## Under the fault `cancel_other_connection` of `FASTSTREAMS_PG_TEST_CANCEL`
    ## only: every connection this thread created, oldest first.

  proc otherConnectionForCancel*(c: PgConnection): PgConnection =
    ## Under the fault `cancel_other_connection` (private/test_switches.nim):
    ## the connection this thread created most recently, other than `c`,
    ## that is still open, whose cancel key a cancel of `c` then carries
    ## (core/cancel.nim); `c` itself when there is none, and always outside
    ## that fault.
    result = c
    if switchValue(cancelSwitch) != "cancel_other_connection": return
    for i in countdown(testConnections.high, 0):
      let other = testConnections[i]
      if other != c and not other.conn.isNil and not other.broken:
        return other

when defined(faststreamsPgTestSwitches):
  var handshakeWaits {.threadvar.}: seq[(string, cint)]
    ## Test builds only: each wait a handshake on the loop on this thread
    ## named to its adapter, as the port of the host libpq was trying
    ## (`PQport`) and the socket's number, oldest first (`advance`).

  proc recordedHandshakeWaits*(): seq[(string, cint)] =
    ## Test builds only: the waits recorded since the last
    ## `forgetHandshakeWaits`, for a test to show that libpq replaced a
    ## connection's socket while it opened, and whether the new socket got
    ## the old one's number.
    handshakeWaits

  proc forgetHandshakeWaits*() =
    ## Test builds only: clears the record of `recordedHandshakeWaits`.
    handshakeWaits.setLen(0)

proc newConnection*(conninfo: string; profile: PoolProfile;
                    binding: ConnBinding): PgConnection =
  ## A connection to `conninfo`, not yet opened, whose socket the adapter
  ## holds through `binding`. Raises `PgUsageError`, before anything else,
  ## when the program runs with a libpq older than 17 (module header, THE
  ## LIBPQ FLOOR); and `PgConnectionError` with SQLSTATE 08001 if libpq
  ## cannot parse `conninfo` (module header).
  requireLibpqFloor()
  let shown = redactedConnInfo(conninfo)
  if shown.isNone:
    # libpq would refuse it too, with a message that can quote the string,
    # the password included (private/conninfo.nim).
    raise connectionError("cannot connect to PostgreSQL: libpq cannot parse " &
                          "the connection string (its message is not " &
                          "shown, since it can quote the string, the " &
                          "password included)", "08001")
  result = PgConnection(profile: profile, target: shown.get,
                        binding: binding, socket: -1,
                        preparedLimit: (if profile ==
                            session: SessionStatementCache else: high(int)),
                        owner: currentOwner(),
                        cancelGraceMs: DefaultCancelGraceMs,
                        counters: CancelCounters())
  when defined(faststreamsPgTestSwitches):
    # The fault `cancel_other_connection` (`otherConnectionForCancel`).
    if switchValue(cancelSwitch) == "cancel_other_connection":
      testConnections.add result

proc checkOwner*(c: PgConnection) =
  ## Raises `PgUsageError` unless the caller is the thread, in the process,
  ## that opened `c` (core/ownership.nim). Every operation that reaches
  ## libpq or the adapter's loop checks it first.
  checkOwner(c.owner, "the connection to " & c.target)

proc checkUse*(c: PgConnection; adapter: string) =
  ## Raises `PgUsageError` unless the caller is the thread, in the process,
  ## that opened `c` (`checkOwner`), and calls through `adapter`, the
  ## adapter module that opened it (core/ownership.nim). Each operation of
  ## an adapter checks it first.
  c.checkOwner()
  checkAdapter(c.binding.adapter, adapter, "the connection to " & c.target)

proc binding*(c: PgConnection): ConnBinding = c.binding
  ## The adapter's hold on the connection's socket.

proc libpqConn*(c: PgConnection): PGconn = c.conn
  ## The libpq connection, for the core's batches (core/batch.nim).

proc busy*(c: PgConnection): bool = c.busy
  ## A batch or a notification wait is using the connection.

proc `busy=`*(c: PgConnection; value: bool) = c.busy = value

proc draining*(c: PgConnection): bool = c.draining
  ## An abandoned batch is being read to its end: no other operation may use
  ## the connection until the drain has ended (module header, DEADLINES AND
  ## DRAINS).

proc `draining=`*(c: PgConnection; value: bool) = c.draining = value

proc cancelGraceMs*(c: PgConnection): int = c.cancelGraceMs
  ## How long a drain of the connection may take.

proc `cancelGraceMs=`*(c: PgConnection; ms: int) = c.cancelGraceMs = ms

proc counters*(c: PgConnection): CancelCounters = c.counters
  ## The counters its deadlines and drains count into: its pool's, or its
  ## own.

proc `counters=`*(c: PgConnection; counters: CancelCounters) =
  c.counters = counters

proc lastDrain*(c: PgConnection): DrainRecord = c.lastDrain
  ## What the connection's last drain did; `ended` is false when it never
  ## drained.

proc `lastDrain=`*(c: PgConnection; r: DrainRecord) = c.lastDrain = r

proc stepping*(c: PgConnection): bool = c.stepping
  ## A batch's step, which may run the caller's code, runs on the
  ## connection now (module header, CLOSING A CONNECTION).

proc `stepping=`*(c: PgConnection; value: bool) = c.stepping = value

proc closeAsked*(c: PgConnection): bool = c.closeAsked
  ## The caller's code that a step ran asked for the connection to be
  ## closed (`close`), which the step does once that code has returned.

proc `closeAsked=`*(c: PgConnection; value: bool) = c.closeAsked = value

proc abandonAsked*(c: PgConnection): bool =
  ## A release or the batch's `Canceller` asked for the batch in flight to
  ## be abandoned, which its adapter does once the batch's step has returned
  ## (core/cancel.nim, ABANDONING A BATCH). From then on the step calls no
  ## row callback and no notification handler, reads nothing more, and
  ## returns; `abandon` clears it. Always false in a test build under the
  ## fault `callbacks_after_abandon` (private/test_switches.nim), under
  ## which the step goes on running that code.
  when defined(faststreamsPgTestSwitches):
    if switchValue(cancelSwitch) == "callbacks_after_abandon": return false
  c.abandonAsked

proc askAbandon*(c: PgConnection) =
  ## An adapter records that the batch in flight on `c` is to be abandoned
  ## (`abandonAsked`).
  c.abandonAsked = true

proc clearAbandon*(c: PgConnection) =
  ## The batch the request was for has been abandoned, or has ended.
  c.abandonAsked = false

proc inCallerCode*(c: PgConnection): bool = c.inCallerCode
  ## A row callback or a notification handler runs now, or left by raising
  ## (core/batch.nim, `callerRaised`).

proc `inCallerCode=`*(c: PgConnection; value: bool) = c.inCallerCode = value

proc onNotice*(c: PgConnection): NoticeHandler = c.onNotice
  ## The handler of the connection's notices; nil when they are counted and
  ## dropped (module header, NOTICES).

proc `onNotice=`*(c: PgConnection; handler: NoticeHandler) =
  ## Sets the handler of the connection's notices; nil counts and drops
  ## them (module header, NOTICES). A pool sets its own on every connection
  ## it opens.
  c.onNotice = handler

proc catalog*(c: PgConnection): Catalog = c.catalog
  ## The statements the connection may run; nil for any (core/batch.nim,
  ## CATALOGS).

proc `catalog=`*(c: PgConnection; catalog: Catalog) = c.catalog = catalog

proc typeOids*(c: PgConnection): TypeOids = c.typeOids
  ## The parameter type names the connection's pool resolved; nil for none.

proc `typeOids=`*(c: PgConnection; t: TypeOids) = c.typeOids = t

proc noticesDropped*(c: PgConnection): int = c.counters.noticesDropped
  ## The notices dropped for want of a handler, counted where the
  ## connection counts (its pool's counters, or its own).

proc heldSocket*(c: PgConnection): cint = c.socket
  ## The socket last named to the adapter; -1 for none.

proc preparedSet*(c: PgConnection): var OrderedTable[string, bool] =
  ## The statement names the connection has prepared, oldest first: the
  ## record a batch keeps exact (core/batch.nim, BATCHES).
  c.prepared

proc preparedLimit*(c: PgConnection): int = c.preparedLimit
  ## How many named statements the connection keeps prepared at most.

proc closeConnection*(c: PgConnection) =
  ## Removes the socket from the adapter's loop, then closes the libpq
  ## connection. Does nothing when it is closed already.
  if c.conn.isNil: return
  if c.binding != nil: c.binding.unbind()
  c.socket = -1
  PQfinish(c.conn)
  c.conn = PGconn(nil)
  c.broken = true

proc close*(c: PgConnection) =
  ## Closes the connection; it is not used again. Raises `PgUsageError` on
  ## another thread, or in a forked child, whose closing it would end the
  ## parent's session (core/ownership.nim). Called from a row callback or a
  ## notification handler of a batch on the connection, it only asks for
  ## that: the batch reads nothing more once that code returns, closes the
  ## connection, and fails with `PgConnectionError` (08003; module header,
  ## CLOSING A CONNECTION).
  c.checkOwner()
  var later = c.stepping
  when defined(faststreamsPgTestSwitches):
    # The fault `close_at_once` (private/test_switches.nim): the connection
    # is closed inside the step, which goes on with the libpq connection
    # that frees.
    if switchValue(cancelSwitch) == "close_at_once": later = false
  if later:
    c.closeAsked = true
    return
  c.closeConnection()

proc isOpen*(c: PgConnection): bool = not c.conn.isNil and not c.broken

proc backendPid*(c: PgConnection): int =
  ## The backend process id the server reported when the connection opened.
  ## Through PgBouncer it is not a server process's id; ask
  ## `SELECT pg_backend_pid()` for that.
  c.checkOwner()
  int(PQbackendPID(c.conn))

proc transactionStatus*(c: PgConnection): PGTransactionStatusType =
  c.checkOwner()
  PQtransactionStatus(c.conn)

proc needsRollback*(c: PgConnection): bool =
  ## Whether `rollbackIfOpen` sends `ROLLBACK`: the connection is inside a
  ## transaction, open or failed (`PQtransactionStatus`,
  ## https://www.postgresql.org/docs/17/libpq-status.html#LIBPQ-PQTRANSACTIONSTATUS).
  ## A connection whose batch is in flight reports `PQTRANS_ACTIVE`, which
  ## the batch's own checks refuse.
  when defined(faststreamsPgTestSwitches):
    # The fault `rollback_always` (private/test_switches.nim).
    if switchValue(settingsSwitch) == "rollback_always": return true
  c.transactionStatus in {PQTRANS_INTRANS, PQTRANS_INERROR}

proc preparedNames*(c: PgConnection): seq[string] =
  for k in c.prepared.keys: result.add k

proc openedOffLoop*(c: PgConnection): bool = c.offLoop
  ## Whether the connection's handshake ran on a helper thread (module
  ## header, OPENING A CONNECTION).

# Notices (module header, NOTICES)

proc receiveNotice(arg: pointer; res: libpq.PGresult) {.cdecl, gcsafe,
    raises: [].} =
  ## libpq's notice receiver: queues the notice's fields on the connection
  ## `arg` points at, to be handed to its handler later
  ## (`dispatchNotifications`). It runs inside a libpq call, so it runs none
  ## of the caller's code. libpq frees `res` after it returns.
  let c = cast[PgConnection](arg)
  {.cast(gcsafe).}:
    c.notices.add readServerFields(res)

proc receiveNotices(c: PgConnection) =
  ## Installs the connection's notice receiver on its libpq connection,
  ## which replaces libpq's default, which writes each notice to stderr
  ## (module header, NOTICES). `c` outlives its libpq connection: the
  ## receiver is called only from libpq calls on that connection, and
  ## `closeConnection` finishes it.
  var install = true
  when defined(faststreamsPgTestSwitches):
    # The fault `notices_to_stderr` (private/test_switches.nim): libpq's
    # default receiver stays, which writes every notice to stderr.
    install = switchValue(errorsSwitch) != "notices_to_stderr"
  if install and not c.conn.isNil:
    discard PQsetNoticeReceiver(c.conn, receiveNotice, cast[pointer](c))

# On the loop or off it (module header, OPENING A CONNECTION)

proc resolvesHostName*(conninfo: string): bool =
  ## Whether libpq looks a host name up to connect with `conninfo`, which it
  ## does inside `PQconnectStart` and `PQconnectPoll` (module header). It
  ## judges the parameters libpq will use, following libpq's own reading of
  ## them (https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-PARAMKEYWORDS):
  ## each entry of the `host` list is looked up unless the matching entry of
  ## `hostaddr` gives its address, or it names a socket directory (an
  ## absolute path) or an abstract socket (`@...`), or it is an IPv4 or IPv6
  ## address, which the lookup reads without a query; no host at all means
  ## libpq's default socket directory. PGHOST and PGHOSTADDR stand for the
  ## keywords a string leaves out (https://www.postgresql.org/docs/17/libpq-envars.html).
  ## A service (`service=`, or PGSERVICE) may name the host in its file,
  ## which is not read here, so a string that leaves the host out to a
  ## service counts as looking one up, unless every entry has an address. A
  ## string libpq cannot parse looks nothing up: it is refused before any
  ## connection.
  var err: cstring = nil
  let opts = PQconninfoParse(conninfo.cstring, addr err)
  if opts == nil:
    # Its message is not read: it can quote the string (private/conninfo.nim).
    if err != nil: PQfreemem(err)
    return false
  var host, hostaddr: string
  var hostGiven, hostaddrGiven, serviceGiven = false
  try:
    var i = 0
    while opts[i].keyword != nil:
      let o = opts[i]
      inc i
      if o.val == nil: continue # a keyword the string does not set
      case $o.keyword
      of "host":
        host = $o.val
        hostGiven = true
      of "hostaddr":
        hostaddr = $o.val
        hostaddrGiven = true
      of "service":
        serviceGiven = true
      else: discard
  finally:
    PQconninfoFree(opts)
  let service = serviceGiven or existsEnv("PGSERVICE")
  if not hostaddrGiven and not service: hostaddr = getEnv("PGHOSTADDR")
  # libpq splits both lists at each comma, without trimming, and counts the
  # entries of `hostaddr` when it has any.
  let addresses = if hostaddr.len > 0: hostaddr.split(',') else: @[]
  if not hostGiven and service:
    # The service file may name the host: only an address for every entry
    # rules a lookup out.
    return addresses.len == 0 or addresses.anyIt(it.len == 0)
  if not hostGiven: host = getEnv("PGHOST")
  let hosts = host.split(',')
  let entries = if addresses.len > 0: addresses.len else: hosts.len
  for i in 0 ..< entries:
    if i < addresses.len and addresses[i].len > 0: continue
    let name = if i < hosts.len: hosts[i] else: ""
    if name.len == 0 or name[0] in {'/', '@'} or isIpAddress(name): continue
    return true
  false

proc opensOffLoop*(conninfo: string; offLoop: bool): bool =
  ## Whether a connection to `conninfo` opens off the loop: when the caller
  ## asks, and whenever libpq would look a host name up for it (module
  ## header, OPENING A CONNECTION).
  if offLoop: return true
  when defined(faststreamsPgTestSwitches):
    # The fault of test_host_name_opens_off_the_loop: a host name opens on
    # the loop, as the caller asked.
    if switchValue(offLoopSwitch) == "names_on_loop": return false
  resolvesHostName(conninfo)

# Opening on the loop (module header, OPENING A CONNECTION)

const
  MinConnectTimeoutS = 2
    ## libpq treats a `connect_timeout` of 1 as 2 seconds
    ## (https://www.postgresql.org/docs/16/libpq-connect.html#LIBPQ-CONNECT-CONNECT-TIMEOUT),
    ## so 2 is the smallest value it applies as given.

proc withConnectTimeout*(conninfo: string; timeoutMs: int): string =
  ## Returns `conninfo` with libpq's `connect_timeout` added: `timeoutMs` in
  ## whole seconds, rounded down so that libpq never waits longer than the
  ## caller, but never below `MinConnectTimeoutS` (module header, OPENING A
  ## CONNECTION). When a keyword appears twice libpq uses the last one, so
  ## appending it bounds the handshake whatever `conninfo` already contains.
  ## A URI gets it as a query parameter.
  let seconds = max(MinConnectTimeoutS, timeoutMs div 1000)
  if conninfo.startsWith("postgresql://") or conninfo.startsWith("postgres://"):
    conninfo & (if '?' in conninfo: "&" else: "?") & "connect_timeout=" & $seconds
  elif conninfo.len == 0:
    "connect_timeout=" & $seconds
  else:
    conninfo & " connect_timeout=" & $seconds

proc testCancelDelayMs*(): int =
  ## Test builds only: the delay `FASTSTREAMS_PG_TEST_CANCEL_MS` asks for
  ## before a cancel request is sent (private/test_switches.nim), spent on
  ## the loop for a cancel sent on the loop and on the helper thread for one
  ## sent off it (core/cancel.nim). Always 0 in other builds.
  when defined(faststreamsPgTestSwitches):
    try: max(0, parseInt(switchValue(cancelDelaySwitch)))
    except ValueError: 0
  else:
    0

proc testHandshakeDelayMs(): int =
  ## Test builds only: the delay `FASTSTREAMS_PG_TEST_HANDSHAKE_MS` asks for
  ## before a handshake (private/test_switches.nim), spent on the loop for an
  ## on-loop connect and on the helper thread for an off-loop one. Always 0
  ## in other builds.
  when defined(faststreamsPgTestSwitches):
    try: max(0, parseInt(switchValue(handshakeDelaySwitch)))
    except ValueError: 0
  else:
    0

proc enterPipelineMode(c: PgConnection): string =
  ## Switches a finished handshake's connection to non-blocking pipeline
  ## mode; "" when that worked, otherwise what failed.
  if PQsetnonblocking(c.conn, 1) != 0:
    return "cannot switch to non-blocking mode"
  if PQenterPipelineMode(c.conn) != 1:
    return "cannot enter pipeline mode"
  ""

type
  OnLoopOpen* = ref object
    ## A handshake on the loop: `PQconnectStart`, then a `PQconnectPoll` each
    ## time the socket it waits on is ready, until the deadline.
    c: PgConnection
    timeoutMs: int
    deadline: MonoTime
    status: PostgresPollingStatusType

proc fail(o: OnLoopOpen; msg: string): ref PgConnectionError =
  ## Closes the half-open connection and returns its error.
  result = o.c.openError(msg)
  o.c.closeConnection()

proc advance(o: OnLoopOpen): Need =
  ## Follows libpq's polling status until the handshake waits on its socket
  ## or has finished. A `PQconnectPoll` may have closed the socket named
  ## before and opened another, which the adapter is then named instead,
  ## having let go of the old one (`followSocket`).
  while true:
    o.c.followSocket()
    case o.status
    of PGRES_POLLING_OK:
      let problem = o.c.enterPipelineMode()
      if problem.len > 0: raise o.fail(problem)
      return o.c.named(Need(wait: waitNone, fd: PQsocket(o.c.conn)))
    of PGRES_POLLING_FAILED:
      raise o.fail(($PQerrorMessage(o.c.conn)).strip)
    of PGRES_POLLING_READING, PGRES_POLLING_WRITING:
      let fd = PQsocket(o.c.conn)
      if fd < 0: raise o.fail("no socket")
      let wait = if o.status == PGRES_POLLING_READING: waitRead else: waitWrite
      when defined(faststreamsPgTestSwitches):
        handshakeWaits.add ($PQport(o.c.conn), fd)
      return o.c.named(Need(wait: wait, fd: fd, deadline: some(o.deadline)))
    of PGRES_POLLING_ACTIVE:
      discard
    o.status = PQconnectPoll(o.c.conn)

proc startOnLoop*(c: PgConnection; conninfo: string;
                  timeoutMs: int): (OnLoopOpen, Need) =
  ## Starts `c`'s handshake on the calling thread and returns it with what
  ## it needs first: the socket writable (libpq's first polling status), or,
  ## once `timeoutMs` has passed, `timedOut`. Raises `PgConnectionError`
  ## (08001) when libpq refuses at once.
  c.conn = PQconnectStart(conninfo.cstring)
  if c.conn.isNil:
    raise connectionError("libpq could not allocate a connection", "08001")
  c.receiveNotices()
  when defined(faststreamsPgTestSwitches):
    let delay = testHandshakeDelayMs()
    if delay > 0: sleep(delay) # on the loop, where this mode does the handshake's work
  let o = OnLoopOpen(c: c, timeoutMs: timeoutMs, status: PGRES_POLLING_WRITING,
                     deadline: getMonoTime() + initDuration(
                         milliseconds = timeoutMs))
  if PQstatus(c.conn) == CONNECTION_BAD:
    raise o.fail(($PQerrorMessage(c.conn)).strip)
  (o, o.advance())

proc resume*(o: OnLoopOpen): Need =
  ## Goes on with the handshake once the socket is ready, and returns what
  ## it needs next; `waitNone` once the connection is open, in non-blocking
  ## pipeline mode, on the socket the need names. Raises
  ## `PgConnectionError` (08001), having closed the connection, when the
  ## handshake fails.
  o.status = PQconnectPoll(o.c.conn)
  o.advance()

proc timedOut*(o: OnLoopOpen): ref PgConnectionError =
  ## The deadline passed before the handshake finished: closes the
  ## connection, which also takes its socket off the adapter's loop, and
  ## returns the error to raise.
  o.fail("timed out after " & $o.timeoutMs & " ms")

proc abandon*(o: OnLoopOpen) =
  ## The adapter stops waiting for the handshake before it finished, for a
  ## reason of its own (its caller's future was cancelled, or it could not
  ## wait for the socket): closes the half-open connection, which also takes
  ## its socket off the adapter's loop. The adapter raises its own error.
  o.c.closeConnection()

# Opening off the loop (module header, OPENING A CONNECTION)

type
  WakeProc* = proc (ctx: pointer) {.nimcall, gcsafe.}
    ## Wakes the adapter's loop from the helper thread once the handshake's
    ## result is in the channel; `ctx` is what the adapter passed with it.

  HandshakeOutcome = object
    ## The result of a helper thread's handshake: the connection, or nil and
    ## libpq's error message.
    conn: pointer
    error: string

  HandshakeArgs = object
    conninfo: string
    ch: ptr Channel[HandshakeOutcome]
    wake: WakeProc
    wakeCtx: pointer
    testDelayMs: int ## test builds only: how long to block first (`testHandshakeDelayMs`)

  OffLoopOpen* = ref object
    ## A handshake running on a helper thread, tracked from its start until
    ## the loop has joined the thread.
    c: PgConnection
    conninfo: string ## what the thread connects with: the caller's, bounded by `connect_timeout`
    timeoutMs: int
    deadline*: MonoTime ## when the loop stops waiting for it (`timedOut`)
    thread: Thread[HandshakeArgs]
    ch: ptr Channel[HandshakeOutcome]
    outcome: HandshakeOutcome
    abandoned*: bool ## the loop gave up waiting; a connection that arrives later is closed

proc handshakeThread(a: HandshakeArgs) {.thread.} =
  ## Runs on the helper thread: a blocking handshake (name resolution, TLS,
  ## authentication), whose result is sent to the loop before the loop is
  ## woken. It raises nothing.
  var o: HandshakeOutcome
  when defined(faststreamsPgTestSwitches):
    if a.testDelayMs > 0: sleep(a.testDelayMs)
  let conn = PQconnectdb(a.conninfo.cstring)
  if conn.isNil:
    o.error = "libpq could not allocate a connection"
  elif PQstatus(conn) != CONNECTION_OK:
    o.error = ($PQerrorMessage(conn)).strip
    PQfinish(conn)
  else:
    o.conn = pointer(conn)
  a.ch[].send(o)
  a.wake(a.wakeCtx)

proc requireThreadSafeLibpq() =
  ## Raises `PgUsageError` when libpq was built without thread safety, with
  ## which a connection must not be handed from one thread to another
  ## (module header).
  var threadSafe = PQisthreadsafe() == 1
  when defined(faststreamsPgTestSwitches):
    # The stand-in for a libpq that is not thread-safe, and the fault of
    # test_ownership_guard: the library does not ask
    # (private/test_switches.nim).
    if switchValue(libpqThreadsafeSwitch) == "0": threadSafe = false
    if switchValue(guardSwitch) == "no_threadsafe_check": threadSafe = true
  if not threadSafe:
    raise usageError("libpq reports that it is not thread-safe " &
                     "(PQisthreadsafe), so no helper thread can open a " &
                     "connection for the loop: open it on the loop, or link " &
                     "a thread-safe libpq")

proc prepareOffLoop*(c: PgConnection; conninfo: string;
                     timeoutMs: int): OffLoopOpen =
  ## A handshake of `c` for a helper thread, with its channel; `startThread`
  ## starts it. Raises `PgUsageError`, before anything else, when libpq is
  ## not thread-safe (module header). The thread's connection string carries
  ## libpq's own time limit as well, so the handshake still ends after the
  ## loop stops waiting for it (module header, OPENING A CONNECTION).
  requireThreadSafeLibpq()
  var bounded = withConnectTimeout(conninfo, timeoutMs)
  when defined(faststreamsPgTestSwitches):
    # The fault of test_off_loop_handshake_ends_after_its_loop_gave_up:
    # libpq is not told to give up.
    if switchValue(offLoopSwitch) == "no_connect_timeout":
      bounded = conninfo
  result = OffLoopOpen(c: c, conninfo: bounded, timeoutMs: timeoutMs,
                       deadline: getMonoTime() + initDuration(
                           milliseconds = timeoutMs))
  result.ch = createShared(Channel[HandshakeOutcome])
  result.ch[].open()

proc freeChannel(o: OffLoopOpen) =
  if o.ch != nil:
    o.ch[].close()
    deallocShared(o.ch)
    o.ch = nil

proc dispose*(o: OffLoopOpen) =
  ## Frees the channel of a handshake whose thread was never started.
  o.freeChannel()

proc startThread*(o: OffLoopOpen; wake: WakeProc; wakeCtx: pointer) =
  ## Starts the handshake on a new helper thread, which calls
  ## `wake(wakeCtx)` once its result is in the channel. Raises, having freed
  ## the channel, when the thread cannot be created.
  try:
    createThread(o.thread, handshakeThread, HandshakeArgs(
        conninfo: o.conninfo, ch: o.ch, wake: wake, wakeCtx: wakeCtx,
        testDelayMs: testHandshakeDelayMs()))
  except CatchableError as e:
    o.freeChannel()
    raise e

proc receive*(o: OffLoopOpen): bool =
  ## Takes the thread's result from the channel, once the loop was woken,
  ## and frees the channel (sending it was the last thing the thread did
  ## with it); false when there is no result yet.
  if o.ch == nil: return false
  let (ok, outcome) =
    try:
      o.ch[].tryRecv()
    except ValueError as e:
      # Raised only for a message of another type than the channel's; this
      # channel carries a single type.
      raiseAssert e.msg
  if not ok: return false
  o.outcome = outcome
  o.freeChannel()
  true

proc closeLate*(o: OffLoopOpen) =
  ## Closes the connection of a handshake the loop gave up on, which
  ## arrived after all; does nothing while none has arrived (`receive`).
  if o.outcome.conn != nil:
    PQfinish(PGconn(o.outcome.conn))
    o.outcome.conn = nil

proc timedOut*(o: OffLoopOpen): ref PgConnectionError =
  ## The loop gives up waiting for the handshake, and gets the error to
  ## raise. A connection that has arrived already is closed now: the loop
  ## can take the thread's result in the same turn as the deadline, which
  ## wins (module header, OPENING A CONNECTION). One that arrives later is
  ## closed then (`closeLate`).
  o.abandoned = true
  var close = true
  when defined(faststreamsPgTestSwitches):
    # The fault `keep_at_deadline` (private/test_switches.nim): a
    # connection that arrived in the deadline's turn is left open.
    close = switchValue(offLoopSwitch) != "keep_at_deadline"
  if close: o.closeLate()
  o.c.openError("timed out after " & $o.timeoutMs & " ms")

proc threadRunning*(o: OffLoopOpen): bool = running(o.thread)

proc joinThread*(o: OffLoopOpen) =
  ## Joins the helper thread; call it once `threadRunning` is false.
  joinThread(o.thread)

proc adopt*(o: OffLoopOpen): cint =
  ## Makes the thread's connection `c`'s, in non-blocking pipeline mode, and
  ## returns its socket for the adapter's loop. Raises `PgConnectionError`
  ## (08001) when the handshake failed, or when the connection cannot be
  ## switched, having closed it.
  if o.outcome.error.len > 0:
    raise o.c.openError(o.outcome.error)
  let c = o.c
  c.conn = PGconn(o.outcome.conn)
  c.offLoop = true
  o.outcome.conn = nil
  c.receiveNotices()
  if PQsetnonblocking(c.conn, 1) != 0 or PQenterPipelineMode(c.conn) != 1:
    let msg = ($PQerrorMessage(c.conn)).strip
    c.closeConnection()
    raise c.openError("cannot switch to non-blocking pipeline mode: " & msg)
  c.socket = PQsocket(c.conn)
  c.socket

# LISTEN/NOTIFY (module header)

proc dispatchNotices(c: PgConnection) =
  ## Hands the notices received so far to the connection's handler, oldest
  ## first, or counts them dropped when it has none (module header,
  ## NOTICES); as `dispatchNotifications` does, none after the caller's code
  ## asked for the connection to be closed or its batch to be abandoned.
  while c.notices.len > 0 and not c.closeAsked and not abandonAsked(c) and
      not c.conn.isNil:
    let notice = c.notices[0]
    c.notices.delete(0)
    if c.onNotice == nil:
      inc c.counters.noticesDropped
      continue
    c.inCallerCode = true # left set when the handler raises
    c.onNotice(notice)
    c.inCallerCode = false

proc dispatchNotifications*(c: PgConnection) =
  ## Hands the notices received so far to the connection's notice handler
  ## (`dispatchNotices`), then every notification libpq has collected to the
  ## handlers of its channel; inside a batch's step, none after a handler asked for the
  ## connection to be closed or for its batch to be abandoned
  ## (`abandonAsked`), and none once a handler closed it (module header,
  ## CLOSING A CONNECTION). The request to abandon is read through
  ## `abandonAsked(c)`, the procedure, not the field, as for row callbacks
  ## (core/batch.nim), so that the test fault that procedure reads covers
  ## both.
  c.dispatchNotices()
  while not c.closeAsked and not abandonAsked(c) and not c.conn.isNil:
    let n = PQnotifies(c.conn)
    if n.isNil: break
    let channel = $n.relname
    let payload = $n.extra
    let pid = int(n.be_pid)
    PQfreemem(n)
    # `PQnotifies` parses what libpq has read, and libpq closes the socket
    # when that breaks the protocol: the adapter lets go of it before a
    # handler, the caller's code, runs (module header, THE ADAPTER'S HOLD ON
    # THE SOCKET).
    c.followSocket()
    for h in c.subscribers.getOrDefault(channel):
      if c.closeAsked or abandonAsked(c) or c.conn.isNil: break
      c.inCallerCode = true # left set when the handler raises
      h(channel, payload, pid)
      c.inCallerCode = false

proc consumeInput*(c: PgConnection) =
  ## Reads what the server has sent, once the socket is readable, and keeps
  ## the notifications among it in libpq's queue: what a drain reads, which
  ## runs none of the caller's code (core/cancel.nim). Raises
  ## `PgConnectionError`, 08003 when the connection was closed while the
  ## caller waited (module header, CLOSING A CONNECTION) and 08006 when
  ## reading fails.
  if c.conn.isNil and not closeStrands():
    raise c.closedInFlight()
  if PQconsumeInput(c.conn) == 0:
    raise c.lost("reading from the server failed")

proc consume*(c: PgConnection) =
  ## Reads what the server has sent, once the socket is readable, and
  ## dispatches the notifications among it.
  c.consumeInput()
  c.dispatchNotifications()

proc quoteChannel(channel: string): string =
  "\"" & channel.replace("\"", "\"\"") & "\""

proc subscribe*(c: PgConnection; channel: string;
                onNotify: NotifyHandler): string =
  ## Adds `onNotify` to the handlers of `channel` and returns the `LISTEN`
  ## the adapter sends for it: only for the channel's first handler, "" for
  ## the others. Raises `PgUsageError`, before anything is sent, for a
  ## connection that is not a session.
  if c.profile != session:
    raise usageError("LISTEN needs a session connection, not a " &
                     $c.profile & " pool")
  let first = not c.subscribers.hasKey(channel)
  c.subscribers.mgetOrPut(channel, @[]).add onNotify
  if first: "LISTEN " & quoteChannel(channel) else: ""

proc channels*(c: PgConnection): seq[string] =
  for k in c.subscribers.keys: result.add k

proc beginNotificationWait*(c: PgConnection; timeoutMs: int): Need =
  ## Starts waiting at most `timeoutMs` for data from the server: hands the
  ## notifications collected so far to their handlers, and returns the wait
  ## for the socket to become readable. Once it does, `consume` reads what
  ## arrived; when the deadline passes first, there is nothing to do.
  ## Raises `PgConnectionError`, 08003 when the connection is closed or
  ## broken and 08006 when libpq has closed its socket (`waitOn`); and
  ## `PgUsageError` when another operation is using it, a drain included
  ## (module header, DEADLINES AND DRAINS), which an adapter waits out
  ## first.
  if c.conn.isNil or c.broken:
    raise c.closedError()
  if c.busy or c.draining:
    raise usageError("the connection is in use by another operation")
  c.dispatchNotifications()
  c.waitOn(waitRead, some(getMonoTime() + initDuration(
      milliseconds = timeoutMs)))
