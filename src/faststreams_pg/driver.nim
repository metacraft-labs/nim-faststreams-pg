# SPDX-License-Identifier: Apache-2.0

## PostgreSQL connections over libpq, used without blocking the
## std/asyncdispatch event loop that drives them: how a connection is opened
## (on the loop or on a helper thread), how statements travel in batches, the
## two ways of reading rows, and LISTEN/NOTIFY.
##
## NO WAITING ON THE THREAD. A connection is put into libpq's non-blocking
## mode (`PQsetnonblocking`). Commands are queued with the `PQsend*`
## functions and pushed out with `PQflush`; results are taken in with
## `PQconsumeInput`, `PQisBusy` and `PQgetResult`. Whenever libpq would have
## to wait, the connection instead waits for its socket to become readable or
## writable through the dispatcher.
## Reference: https://www.postgresql.org/docs/17/libpq-async.html
##
## OPENING A CONNECTION. Even without any waiting, a handshake costs CPU
## time: libpq does the authentication's computation inside `PQconnectPoll`,
## synchronously. For SCRAM-SHA-256 that means PBKDF2 over the password, by
## default 4096 rounds of HMAC-SHA-256 (RFC 5802 §3, RFC 7677;
## https://www.postgresql.org/docs/17/sasl-authentication.html), and for TLS
## the key exchange and the certificate checks; a single `PQconnectPoll` call
## has been measured taking 1.7 to 2.3 ms on a 32-CPU host. `connectPg`
## therefore offers two ways:
## * ON THE LOOP (`offLoop = false`, the default): `PQconnectStart` and then
##   `PQconnectPoll`, waiting for the socket through the dispatcher. Nothing
##   blocks, but the loop pays for the work of every `PQconnectPoll` call.
## * OFF THE LOOP (`offLoop = true`): a helper thread runs the entire
##   handshake, name resolution included, with a blocking `PQconnectdb`, and
##   passes the finished connection back to the loop over a channel, waking
##   it with an `AsyncEvent`. The loop then turns on non-blocking pipeline
##   mode and treats the connection like any other. libpq permits handing a
##   connection from one thread to another provided only one thread uses it
##   at any time (https://www.postgresql.org/docs/17/libpq-threading.html).
## Either way the loop waits no longer than `timeoutMs`. If the helper
## thread finishes after that, the loop closes the late connection when it
## arrives. A program whose loop must answer within a latency bound opens its
## connections off the loop. A pool counts a connection being opened as open,
## so its size also bounds the helper threads the loop is waiting for. Once
## the loop has given up on a handshake, though, nothing counts it any more,
## and libpq itself has to bring it to an end: the helper thread's connection
## string carries a `connect_timeout` (`withConnectTimeout`), the loop's
## timeout in whole seconds, rounded down but never below libpq's minimum of
## 2. libpq counts it from the start of the handshake, so the thread finishes
## by about the time the loop gives up or, when the loop's timeout is below
## that minimum, about 2 seconds after the handshake began. Without it, a
## server that accepts the TCP connection but never replies would keep the
## thread forever, and an unreachable one would keep it for the operating
## system's TCP connect timeout: one more stuck thread for every retry while
## an outage lasts.
##
## A connection error names the target as libpq reads it, with the password
## and every other secret masked (private/conninfo.nim), so that it can be
## logged. A connection string libpq cannot parse is refused before anything
## is sent, without libpq's message about it, which can quote the string,
## the password included.
##
## BATCHES. All traffic is in batches, in libpq's pipeline mode
## (https://www.postgresql.org/docs/17/libpq-pipeline-mode.html): the
## statements of a batch and a single Sync go out in one write, and their
## results come back in the same order, so a transaction's `BEGIN` together
## with its first statements costs a single round trip. Once a statement
## fails, the server ignores the rest of its batch, which libpq reports as
## `PGRES_PIPELINE_ABORTED`, so nothing after a failed statement runs. The
## statement that failed has the server's error as its outcome, and those
## after it are aborted, with that error's SQLSTATE.
## A named statement (see PROFILES) that the connection has not prepared yet
## is prepared in the batch that first uses it, right before that use, and
## only once: a later use, in the same batch or another, only binds and
## executes it. A second Parse of a name the connection has prepared would
## fail (42P05; named statements must be closed before they are defined
## again, https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY),
## and through PgBouncer it ends the client's connection. So the connection
## keeps the set of statements it has prepared exact: a statement counts
## once the server has run its Parse, and a Parse the server refused or
## skipped leaves nothing behind. Under `txPrepared` such a Parse also
## retires the connection (`retire`), since PgBouncer records the name all
## the same. A named statement can fail in the Parse that prepares it (a
## syntax error, a table that does not exist) as well as when it runs: a
## Parse the server refused is the error of the statement it prepares, which
## failed rather than being aborted.
##
## PROFILES. Each connection has one, fixed: the statement mode, chosen by
## whatever stands between the connection and PostgreSQL.
## * `txPrepared`: named statements at the protocol level (`PQsendPrepare`,
##   then `PQsendQueryPrepared`). A statement's name is computed from its
##   text (`stmtName`), so every process uses the same name for it. In
##   transaction pooling, PgBouncer 1.21 and later remembers each client's
##   named statements and prepares them again on whichever server connection
##   runs the client's next transaction
##   (https://www.pgbouncer.org/config.html#max_prepared_statements). SQL
##   `PREPARE`, `DEALLOCATE` and `DISCARD` are never sent, since PgBouncer
##   does not follow them.
## * `txUnnamed`: only the unnamed statement (`PQsendQueryParams`), which the
##   server parses again for every execution.
## * `session`: named statements, at most 256 per connection; when a new one
##   needs room, the least recently used one is dropped with `DEALLOCATE`,
##   which is safe because the connection is a real server session.
## A pool checks, when it starts, that the profile it was given works against
## its target (the self-test in pool.nim).
##
## READING ROWS. `query` copies the whole result into strings the caller owns
## before its future completes; they stay valid across any number of awaits.
## `forEachRow` runs its statement in libpq's single-row mode
## (https://www.postgresql.org/docs/17/libpq-single-row-mode.html) and calls
## the callback once per row with a `PgRowBorrowed`: a view into the libpq
## result holding that single row, which is freed the moment the callback
## returns. Whatever the callback wants to keep it must copy (`toString`,
## `copyBytes`), and it cannot await, since it is not an async procedure. In
## a test build (`-d:pgPoisonBorrowed`) the library overwrites a row's bytes
## after its callback, so that a view kept too long reads garbage in the
## tests rather than passing by chance.
##
## LISTEN/NOTIFY. `listen` adds a channel to the session's subscriptions.
## libpq collects notifications whenever it reads from the connection, while
## a batch runs or while `pumpNotifications` waits, and each one goes to the
## handlers subscribed to its channel. Subscriptions need a session of their
## own (the `session` profile), because a transaction pooler moves a client
## between server connections
## (https://www.postgresql.org/docs/17/sql-listen.html).

import std/[asyncdispatch, options, strutils, tables, times]
from faststreams/outputs import OutputStream, write
import ./private/[conninfo, libpq, sha256]
when defined(faststreamsPgTestSwitches):
  import std/os
  import ./private/test_switches

export options
export libpq.Oid, libpq.PGTransactionStatusType

type
  PoolProfile* = enum
    txPrepared = "txPrepared" ## transaction pooling, with PgBouncer tracking named statements
    txUnnamed = "txUnnamed" ## transaction pooling without that tracking
    session = "session"     ## session pooling, or PostgreSQL itself

  PgParam* = object
    ## A parameter value, sent as text; with `isNull` it is SQL NULL instead.
    isNull*: bool
    value*: string

  PgRowOwned* = object
    values*: seq[Option[string]]

  PgResult* = object
    columns*: seq[string]
    rows*: seq[PgRowOwned]
    rowsAffected*: int64

  PgRowBorrowed* = object
    ## The row a `forEachRow` callback receives: it reads libpq's result
    ## directly and is valid only until the callback returns (module header,
    ## READING ROWS).
    res: libpq.PGresult
    row: cint

  PgDriverError* = object of CatchableError
    ## Raised when a statement or the connection fails. `sqlState` holds the
    ## server's SQLSTATE, or `08006` when the connection was lost and `08001`
    ## when it could not be made.
    sqlState*: string

  PgPipelineAborted* = object of PgDriverError
    ## A statement the server did not run because one before it in the same
    ## batch failed; `sqlState` is that earlier statement's.

  NotifyHandler* = proc (channel, payload: string; backendPid: int) {.closure, gcsafe.}

  Statement* = object
    ## What is sent for a statement: the SQL text, the parameter types
    ## announced to the server (as OIDs, where 0 leaves a type to the server)
    ## and, under the profiles that name statements, the name.
    sql*: string
    paramTypes*: seq[Oid]
    name*: string

  CommandKind = enum ckQuery, ckPrepare, ckDeallocate

  Command = object
    kind: CommandKind
    stmt: Statement
    params: seq[PgParam]
    onRow: proc (row: PgRowBorrowed) {.closure.}
    resultIndex: int ## the batch item this command answers: for a Parse,
                     ## the item whose statement it prepares, whose outcome
                     ## a failed Parse is; -1 for a DEALLOCATE, the
                     ## library's own

  Outcome* = object
    ## The result of one statement in a batch. With `ok`, the statement ran,
    ## and `result` holds its rows and row count. Otherwise `sqlState` and
    ## `message` are the server's error for it, whether it failed when it ran
    ## or in the Parse that prepared it in this batch; or, with `aborted`,
    ## the server did not run it because a statement before it in the batch
    ## failed, and `sqlState` is that statement's.
    ok*: bool
    aborted*: bool
    result*: PgResult
    sqlState*: string
    message*: string

  PgConnection* = ref object
    conn: PGconn
    fd: AsyncFD
    registered: bool
    profile*: PoolProfile
    target*: string ## its connection string, every secret masked
    prepared: OrderedTable[string, bool] ## statement names this connection prepared, oldest first
    busy: bool
    broken*: bool   ## set once the connection has failed; it is not used again
    retire*: bool   ## its holder may go on using it, but the pool closes it on release
    subscribers: Table[string, seq[NotifyHandler]]
    preparedLimit: int
    pendingRead: Future[void]
    pendingWrite: Future[void]

when defined(pgPoisonBorrowed):
  var borrowedReleaseHook* {.threadvar.}: proc (values: seq[(pointer,
      int)]) {.closure.}
    ## Only in builds with `-d:pgPoisonBorrowed`: receives the address and
    ## length of each value of a borrowed row once its bytes have been
    ## overwritten, before libpq frees them.

const
  SessionStatementCache* = 256
  # The OIDs of built-in types, which are the same in every PostgreSQL
  # version (`SELECT oid FROM pg_type WHERE typname = '...'`).
  UuidOid* = Oid(2950)
  TextOid* = Oid(25)
  Int4Oid* = Oid(23)
  Int8Oid* = Oid(20)
  BoolOid* = Oid(16)
  JsonbOid* = Oid(3802)
  TimestamptzOid* = Oid(1184)

# Parameters and statements

proc param*(v: string): PgParam = PgParam(value: v)
proc param*(v: int | int32 | int64): PgParam = PgParam(value: $v)
proc param*(v: bool): PgParam = PgParam(value: (if v: "t" else: "f"))
proc param*(v: float): PgParam = PgParam(value: $v)
proc param*[T](v: Option[T]): PgParam =
  if v.isSome: param(v.get) else: PgParam(isNull: true)
proc nullParam*(): PgParam = PgParam(isNull: true)

proc stmtName*(sql: string; paramTypes: openArray[Oid] = []): string =
  ## The name a statement gets at the protocol level. It hashes the
  ## statement's text and declared parameter types, so all processes agree on
  ## it and an edited statement always gets a new one: "s" followed by the
  ## first 24 hexadecimal digits of the SHA-256 of the text, where each
  ## parameter type adds a NUL byte and its OID in decimal. At 25 characters
  ## it is far below PostgreSQL's limit of 63 bytes for an identifier
  ## (https://www.postgresql.org/docs/17/sql-syntax-lexical.html#SQL-SYNTAX-IDENTIFIERS).
  var key = sql
  for t in paramTypes: key.add "\0" & $t
  "s" & sha256Hex(key)[0 ..< 24]

proc statement*(sql: string; paramTypes: openArray[Oid] = []): Statement =
  Statement(sql: sql, paramTypes: @paramTypes, name: stmtName(sql, paramTypes))

# Errors

proc driverError(msg, sqlState: string): ref PgDriverError =
  result = newException(PgDriverError, msg)
  result.sqlState = sqlState

proc lost(c: PgConnection; what: string): ref PgDriverError =
  c.broken = true
  driverError(what & ": " & ($PQerrorMessage(c.conn)).strip, "08006")

# Waiting on the socket

proc register(c: PgConnection; fd: cint) =
  if c.registered and c.fd == AsyncFD(fd): return
  if c.registered:
    unregister(c.fd)
    c.registered = false
    c.pendingRead = nil
    c.pendingWrite = nil
  c.fd = AsyncFD(fd)
  register(c.fd)
  c.registered = true

proc waitReadable(c: PgConnection): Future[void] =
  ## A connection has at most one read callback registered at a time. A
  ## wait that gave up early (`pumpNotifications`, a connect timeout) leaves
  ## its callback in place, and the next wait shares it rather than
  ## registering a second one.
  if c.pendingRead != nil and not c.pendingRead.finished:
    return c.pendingRead
  let fut = newFuture[void]("pg.readable")
  c.pendingRead = fut
  addRead(c.fd, proc (fd: AsyncFD): bool =
    if not fut.finished: fut.complete()
    true)
  fut

proc waitWritable(c: PgConnection): Future[void] =
  if c.pendingWrite != nil and not c.pendingWrite.finished:
    return c.pendingWrite
  let fut = newFuture[void]("pg.writable")
  c.pendingWrite = fut
  addWrite(c.fd, proc (fd: AsyncFD): bool =
    if not fut.finished: fut.complete()
    true)
  fut

proc dispatchNotifications(c: PgConnection) =
  while true:
    let n = PQnotifies(c.conn)
    if n.isNil: break
    let channel = $n.relname
    let payload = $n.extra
    let pid = int(n.be_pid)
    PQfreemem(n)
    for h in c.subscribers.getOrDefault(channel):
      h(channel, payload, pid)

proc consume(c: PgConnection) =
  if PQconsumeInput(c.conn) == 0:
    raise c.lost("reading from the server failed")
  c.dispatchNotifications()

proc flushAll(c: PgConnection) {.async.} =
  ## Pushes out everything libpq has queued. While it waits to write, it
  ## also reads whatever the server sends back, as libpq requires of a
  ## non-blocking flush
  ## (https://www.postgresql.org/docs/17/libpq-async.html#LIBPQ-PQFLUSH);
  ## otherwise the server and the client could each wait for the other to
  ## read.
  while true:
    let r = PQflush(c.conn)
    if r == 0: return
    if r < 0: raise c.lost("sending to the server failed")
    let w = c.waitWritable()
    let rd = c.waitReadable()
    await w or rd
    if rd.finished: c.consume()

proc nextResult(c: PgConnection): Future[libpq.PGresult] {.async.} =
  while PQisBusy(c.conn) == 1:
    await c.waitReadable()
    c.consume()
  result = PQgetResult(c.conn)

# Off the loop (module header, OPENING A CONNECTION)

type
  HandshakeOutcome = object
    ## The result of a helper thread's handshake: the connection, or nil and
    ## libpq's error message.
    conn: pointer
    error: string

  HandshakeArgs = object
    conninfo: string
    ch: ptr Channel[HandshakeOutcome]
    ev: AsyncEvent
    testDelayMs: int ## test builds only: how long to block first (`testHandshakeDelayMs`)

  Handshake = ref object
    ## A handshake running on a helper thread, tracked from its start until
    ## the loop has joined the thread.
    thread: Thread[HandshakeArgs]
    ch: ptr Channel[HandshakeOutcome]
    ev: AsyncEvent
    done: Future[HandshakeOutcome]
    abandoned: bool ## the caller gave up waiting; a connection that arrives later is closed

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
  a.ev.trigger()

proc startHandshake(conninfo: string; testDelayMs = 0): Handshake =
  ## Starts a handshake on a new helper thread. Its `done` future completes
  ## on the loop once the thread has sent its result. Raises if the thread,
  ## the channel or the event cannot be created.
  let h = Handshake(done: newFuture[HandshakeOutcome]("pg.handshake"))
  h.ch = createShared(Channel[HandshakeOutcome])
  h.ch[].open()
  try:
    h.ev = newAsyncEvent()
  except CatchableError:
    h.ch[].close()
    deallocShared(h.ch)
    raise
  # When the event fires on the loop: receive the thread's result, release
  # the channel and the event (triggering the event is the last thing the
  # thread does with either), and join the thread once it has finished,
  # polling rather than blocking the loop. These callbacks keep `h` alive
  # until then, even when the caller is no longer waiting.
  proc joinWhenEnded(h: Handshake) {.gcsafe.} =
    if running(h.thread):
      sleepAsync(1).addCallback(proc () {.gcsafe.} = joinWhenEnded(h))
    else:
      joinThread(h.thread)
  addEvent(h.ev, proc (fd: AsyncFD): bool {.gcsafe.} =
    let (ok, o) = h.ch[].tryRecv()
    if not ok:
      return false # woken without a result: keep listening
    h.ch[].close()
    deallocShared(h.ch)
    unregister(h.ev)
    close(h.ev)
    if h.abandoned:
      if o.conn != nil: PQfinish(PGconn(o.conn))
    else:
      h.done.complete(o)
    joinWhenEnded(h)
    true)
  try:
    createThread(h.thread, handshakeThread, HandshakeArgs(conninfo: conninfo,
        ch: h.ch, ev: h.ev, testDelayMs: testDelayMs))
  except CatchableError:
    unregister(h.ev)
    close(h.ev)
    h.ch[].close()
    deallocShared(h.ch)
    raise
  h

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

proc connectPg*(conninfo: string; profile: PoolProfile;
                timeoutMs = 10_000; offLoop = false): Future[
                    PgConnection] {.async.} =
  ## Opens a connection without blocking the calling thread. Raises
  ## `PgDriverError` with SQLSTATE 08001 if libpq cannot parse `conninfo`,
  ## the server is unreachable or refuses the credentials, or the connection
  ## is not ready within `timeoutMs`; the error names the target with every
  ## secret masked. With `offLoop`, the handshake and its CPU work happen on
  ## a helper thread instead of the loop (module header, OPENING A
  ## CONNECTION).
  let shown = redactedConnInfo(conninfo)
  if shown.isNone:
    # libpq would refuse it too, with a message that can quote the string,
    # the password included (private/conninfo.nim).
    raise driverError("cannot connect to PostgreSQL: libpq cannot parse the " &
                      "connection string (its message is not shown, since " &
                      "it can quote the string, the password included)",
                      "08001")
  let c = PgConnection(profile: profile, target: shown.get,
                       preparedLimit: (if profile ==
                           session: SessionStatementCache else: high(int)))
  if offLoop:
    # libpq gets the time limit as well, so the handshake still ends after
    # this loop stops waiting for it (module header, OPENING A CONNECTION).
    var bounded = withConnectTimeout(conninfo, timeoutMs)
    when defined(faststreamsPgTestSwitches):
      # The fault of test_off_loop_handshake_ends_after_its_loop_gave_up:
      # libpq is not told to give up.
      if switchValue(offLoopSwitch) == "no_connect_timeout":
        bounded = conninfo
    let h = try: startHandshake(bounded, testHandshakeDelayMs())
            except CatchableError as e:
              raise driverError("cannot connect to PostgreSQL (" & c.target &
                                "): cannot start the handshake thread: " &
                                e.msg, "08001")
    if not await finishedWithin(h.done, timeoutMs):
      h.abandoned = true
      raise driverError("cannot connect to PostgreSQL (" & c.target &
                        "): timed out after " & $timeoutMs & " ms", "08001")
    let o = h.done.read
    if o.error.len > 0:
      raise driverError("cannot connect to PostgreSQL (" & c.target & "): " &
                        o.error, "08001")
    c.conn = PGconn(o.conn)
    c.register(PQsocket(c.conn))
    if PQsetnonblocking(c.conn, 1) != 0 or PQenterPipelineMode(c.conn) != 1:
      let msg = ($PQerrorMessage(c.conn)).strip
      unregister(c.fd)
      c.registered = false
      PQfinish(c.conn)
      c.conn = PGconn(nil)
      c.broken = true
      raise driverError("cannot connect to PostgreSQL (" & c.target &
                        "): cannot switch to non-blocking pipeline mode: " &
                        msg, "08001")
    return c
  c.conn = PQconnectStart(conninfo.cstring)
  if c.conn.isNil:
    raise driverError("libpq could not allocate a connection", "08001")
  when defined(faststreamsPgTestSwitches):
    let delay = testHandshakeDelayMs()
    if delay > 0: sleep(delay) # on the loop, where this mode does the handshake's work
  let deadline = epochTime() + timeoutMs / 1000
  proc failConnect(msg: string): ref PgDriverError =
    result = driverError("cannot connect to PostgreSQL (" & c.target & "): " &
                         msg, "08001")
    if c.registered:
      unregister(c.fd)
      c.registered = false
    PQfinish(c.conn)
    c.conn = PGconn(nil)
    c.broken = true
  if PQstatus(c.conn) == CONNECTION_BAD:
    raise failConnect(($PQerrorMessage(c.conn)).strip)
  var status = PGRES_POLLING_WRITING
  while true:
    case status
    of PGRES_POLLING_OK: break
    of PGRES_POLLING_FAILED:
      raise failConnect(($PQerrorMessage(c.conn)).strip)
    of PGRES_POLLING_READING, PGRES_POLLING_WRITING:
      let fd = PQsocket(c.conn)
      if fd < 0: raise failConnect("no socket")
      c.register(fd)
      let w = if status == PGRES_POLLING_READING: c.waitReadable() else: c.waitWritable()
      let remaining = int((deadline - epochTime()) * 1000)
      if remaining <= 0 or not await withTimeout(w, remaining):
        # failConnect unregisters the descriptor, which also removes the
        # callback still waiting on it.
        raise failConnect("timed out after " & $timeoutMs & " ms")
    of PGRES_POLLING_ACTIVE: discard
    status = PQconnectPoll(c.conn)
  c.register(PQsocket(c.conn))
  if PQsetnonblocking(c.conn, 1) != 0:
    raise failConnect("cannot switch to non-blocking mode")
  if PQenterPipelineMode(c.conn) != 1:
    raise failConnect("cannot enter pipeline mode")
  return c

proc close*(c: PgConnection) =
  if c.conn.isNil: return
  if c.registered:
    unregister(c.fd)
    c.registered = false
  PQfinish(c.conn)
  c.conn = PGconn(nil)
  c.broken = true

proc isOpen*(c: PgConnection): bool = not c.conn.isNil and not c.broken

proc backendPid*(c: PgConnection): int =
  ## The backend process id the server reported when the connection opened.
  ## Through PgBouncer it is not a server process's id; ask
  ## `SELECT pg_backend_pid()` for that.
  int(PQbackendPID(c.conn))

proc transactionStatus*(c: PgConnection): PGTransactionStatusType =
  PQtransactionStatus(c.conn)

proc preparedNames*(c: PgConnection): seq[string] =
  for k in c.prepared.keys: result.add k

# Rows read through a callback

proc len*(r: PgRowBorrowed): int = int(PQnfields(r.res))
proc isNull*(r: PgRowBorrowed; col: int): bool = PQgetisnull(r.res, r.row,
    cint(col)) == 1
proc byteLen*(r: PgRowBorrowed; col: int): int = int(PQgetlength(r.res, r.row,
    cint(col)))
proc rawValue*(r: PgRowBorrowed; col: int): pointer =
  ## Where the value lies in libpq's result buffer: the memory a view reads.
  ## Public so that tests can check how long that memory lives.
  cast[pointer](PQgetvalue(r.res, r.row, cint(col)))

template getStringView*(r: PgRowBorrowed; col: int): untyped =
  ## The value's bytes as an `openArray[byte]` that reads libpq's buffer
  ## directly. It is valid only inside the callback: hand it on, but do not
  ## store it.
  toOpenArray(cast[ptr UncheckedArray[byte]](rawValue(r, col)), 0, byteLen(r,
      col) - 1)

proc toString*(r: PgRowBorrowed; col: int): string =
  ## A copy of the value that the caller owns; "" for NULL.
  let n = r.byteLen(col)
  result = newString(n)
  if n > 0: copyMem(addr result[0], r.rawValue(col), n)

proc copyBytes*(r: PgRowBorrowed; col: int): seq[byte] =
  let n = r.byteLen(col)
  result = newSeq[byte](n)
  if n > 0: copyMem(addr result[0], r.rawValue(col), n)

proc getOptString*(r: PgRowBorrowed; col: int): Option[string] =
  if r.isNull(col): none(string) else: some(r.toString(col))

proc getInt64*(r: PgRowBorrowed; col: int): int64 =
  if r.isNull(col): raise driverError("column " & $col & " is NULL", "22004")
  parseBiggestInt($PQgetvalue(r.res, r.row, cint(col)))

proc getBool*(r: PgRowBorrowed; col: int): bool =
  if r.isNull(col): raise driverError("column " & $col & " is NULL", "22004")
  PQgetvalue(r.res, r.row, cint(col))[0] == 't'

proc streamColumnTo*(r: PgRowBorrowed; col: int; output: OutputStream) =
  ## Writes the value into a faststreams output stream
  ## (https://github.com/status-im/nim-faststreams), through an owned copy of
  ## it; a NULL writes nothing. A failing stream raises its `IOError`.
  if not r.isNull(col):
    output.write(r.toString(col))

# Owned results

proc collect(res: libpq.PGresult; into: var PgResult) =
  let nCols = PQnfields(res)
  if into.columns.len == 0:
    for col in 0 ..< nCols: into.columns.add $PQfname(res, col)
  for row in 0 ..< PQntuples(res):
    var owned = PgRowOwned(values: newSeq[Option[string]](nCols))
    for col in 0 ..< nCols:
      if PQgetisnull(res, row, col) == 0:
        let n = PQgetlength(res, row, col)
        var s = newString(n)
        if n > 0: copyMem(addr s[0], PQgetvalue(res, row, col), n)
        owned.values[col] = some(s)
    into.rows.add owned

proc affected(res: libpq.PGresult): int64 =
  let t = $PQcmdTuples(res)
  if t.len > 0: parseBiggestInt(t) else: 0

# Batches

proc sendCommand(c: PgConnection; cmd: Command): bool =
  # libpq copies the parameter values into its own output buffer before the
  # call returns, so passing pointers into our strings is safe.
  var cvals = newSeq[cstring](cmd.params.len)
  var lengths = newSeq[cint](cmd.params.len)
  for i, p in cmd.params:
    if not p.isNull:
      cvals[i] = cstring(p.value)
      lengths[i] = cint(p.value.len)
  let cvalues = if cvals.len > 0: cast[cstringArray](addr cvals[0]) else: nil
  let types = if cmd.stmt.paramTypes.len > 0: unsafeAddr cmd.stmt.paramTypes[
      0] else: nil
  let lens = if lengths.len > 0: addr lengths[0] else: nil
  case cmd.kind
  of ckPrepare:
    PQsendPrepare(c.conn, cmd.stmt.name.cstring, cmd.stmt.sql.cstring,
                  cint(cmd.stmt.paramTypes.len), types) == 1
  of ckDeallocate:
    PQsendQueryParams(c.conn, ("DEALLOCATE " & cmd.stmt.name).cstring, 0, nil,
        nil, nil, nil, 0) == 1
  of ckQuery:
    if c.profile == txUnnamed or cmd.stmt.name.len == 0:
      PQsendQueryParams(c.conn, cmd.stmt.sql.cstring, cint(cmd.params.len),
          types, cvalues, lens, nil, 0) == 1
    else:
      PQsendQueryPrepared(c.conn, cmd.stmt.name.cstring, cint(cmd.params.len),
          cvalues, lens, nil, 0) == 1

type
  BatchItem* = object
    ## A statement queued in a batch (`runBatch`).
    stmt*: Statement
    params*: seq[PgParam]
    onRow*: proc (row: PgRowBorrowed) {.closure.} ## nil: return the rows as an owned result

proc item*(stmt: Statement; params: openArray[PgParam] = [];
           onRow: proc (row: PgRowBorrowed) {.closure.} = nil): BatchItem =
  BatchItem(stmt: stmt, params: @params, onRow: onRow)

proc item*(sql: string; params: openArray[PgParam] = []): BatchItem =
  BatchItem(stmt: statement(sql), params: @params)

proc runBatchBody(c: PgConnection; items: seq[BatchItem]): Future[seq[
    Outcome]] {.async.} =
  result = newSeq[Outcome](items.len)
  # The commands, queued in order, and `c.prepared` updated as each one is
  # queued, as though the server will run them all: while the batch is being
  # built, the set says what the server will have prepared at that point of
  # the batch. A statement prepared earlier in the batch is therefore only
  # bound and executed when the batch uses it again (module header,
  # BATCHES). Once the outcomes are in, whatever the server did not run is
  # undone (below).
  var commands: seq[Command] = @[]
  when defined(faststreamsPgTestSwitches):
    # The faults of test_batch_prepares_a_statement_once
    # (private/test_switches.nim).
    let fault = switchValue(prepareSwitch)
    var preparedHere: seq[string] = @[] # the names this batch prepares
  for i, it in items:
    var stmt = it.stmt
    if c.profile == txUnnamed: stmt.name = ""
    if stmt.name.len > 0:
      var known = c.prepared.hasKey(stmt.name)
      when defined(faststreamsPgTestSwitches):
        # The fault `per_use`: a statement this batch prepared already is
        # prepared again.
        if fault == "per_use" and stmt.name in preparedHere: known = false
      if known:
        # Prepared before this batch, or earlier in it: mark it as the most
        # recently used.
        c.prepared.del(stmt.name)
        c.prepared[stmt.name] = true
      else:
        if c.prepared.len >= c.preparedLimit:
          # The session's cache is full: drop its least recently used
          # statement. One this batch used already has run by the time the
          # server reaches the DEALLOCATE, and a later use prepares it again.
          var oldest = ""
          for k in c.prepared.keys:
            oldest = k
            break
          c.prepared.del(oldest)
          let evicted = Statement(name: oldest)
          commands.add Command(kind: ckDeallocate, stmt: evicted,
              resultIndex: -1)
        c.prepared[stmt.name] = true
        commands.add Command(kind: ckPrepare, stmt: stmt, resultIndex: i)
        when defined(faststreamsPgTestSwitches):
          preparedHere.add stmt.name
    commands.add Command(kind: ckQuery, stmt: stmt, params: it.params,
        onRow: it.onRow, resultIndex: i)
  for cmd in commands:
    if not c.sendCommand(cmd):
      raise c.lost("queueing a command failed")
  if PQpipelineSync(c.conn) != 1:
    raise c.lost("queueing the sync failed")
  await c.flushAll()
  var succeeded = newSeq[bool](commands.len) # the server ran the command, without an error
  var parseFailed = newSeq[bool](items.len) # the item's own Parse failed: that error is its outcome
  var firstError = ""
  for ci, cmd in commands:
    # This command's results, until libpq returns NULL.
    if cmd.onRow != nil:
      discard PQsetSingleRowMode(c.conn)
    var outcome = Outcome(ok: true)
    var any = false
    while true:
      let res = await c.nextResult()
      if res.isNil:
        if any: break
        else: continue
      any = true
      let st = PQresultStatus(res)
      case st
      of PGRES_SINGLE_TUPLE:
        if outcome.result.columns.len == 0:
          for col in 0 ..< PQnfields(res): outcome.result.columns.add $PQfname(
              res, col)
        var view = res
        when defined(faststreamsPgTestSwitches):
          # The fault of test_borrowed_views_poisoned_after_callback: the
          # callback reads a copy of the row instead of libpq's result.
          if switchValue(borrowedSwitch) == "copy":
            let copy = PQcopyResult(res, PG_COPYRES_TUPLES)
            if not copy.isNil: view = copy
        try:
          cmd.onRow(PgRowBorrowed(res: view, row: 0))
        finally:
          when defined(faststreamsPgTestSwitches):
            if pointer(view) != pointer(res): PQclear(view)
          when defined(pgPoisonBorrowed):
            # Only with -d:pgPoisonBorrowed: zero the row's bytes once its
            # callback has returned, before libpq frees them, and show them
            # to the test's hook in that state
            # (test_borrowed_views_poisoned_after_callback).
            var released: seq[(pointer, int)] = @[]
            for col in 0 ..< PQnfields(res):
              let n = PQgetlength(res, 0, col)
              let p = cast[pointer](PQgetvalue(res, 0, col))
              if n > 0: zeroMem(p, n)
              released.add (p, int(n))
            if borrowedReleaseHook != nil: borrowedReleaseHook(released)
          PQclear(res)
        inc outcome.result.rowsAffected
      of PGRES_TUPLES_OK, PGRES_COMMAND_OK, PGRES_EMPTY_QUERY:
        if cmd.onRow == nil:
          collect(res, outcome.result)
          outcome.result.rowsAffected = affected(res)
        elif st == PGRES_COMMAND_OK:
          outcome.result.rowsAffected = affected(res)
        PQclear(res)
      of PGRES_PIPELINE_ABORTED:
        outcome.ok = false
        outcome.aborted = true
        outcome.sqlState = firstError
        outcome.message = "not run: an earlier statement of the batch failed"
        PQclear(res)
      of PGRES_FATAL_ERROR, PGRES_BAD_RESPONSE, PGRES_NONFATAL_ERROR:
        outcome.ok = false
        outcome.sqlState = $PQresultErrorField(res, PG_DIAG_SQLSTATE)
        outcome.message = ($PQresultErrorMessage(res)).strip
        if firstError.len == 0: firstError = outcome.sqlState
        PQclear(res)
      of PGRES_PIPELINE_SYNC:
        PQclear(res)
        raise c.lost("the server answered the sync before the batch's commands")
      else:
        PQclear(res)
        raise c.lost("unexpected result status " & $st)
    succeeded[ci] = outcome.ok
    case cmd.kind
    of ckPrepare:
      if not outcome.ok and not outcome.aborted:
        # The Parse itself failed (a syntax error, a table that does not
        # exist): the server's error is the outcome of the statement it
        # prepares, which therefore cannot run. That statement's Bind and
        # Execute come back aborted, and so do the statements after it,
        # with this error's SQLSTATE (`firstError`; module header, BATCHES).
        var attribute = true
        when defined(faststreamsPgTestSwitches):
          # The fault `drop_parse_error`: the Parse's error is dropped, and
          # its statement is reported aborted.
          attribute = fault != "drop_parse_error"
        if attribute:
          parseFailed[cmd.resultIndex] = true
          result[cmd.resultIndex] = outcome
    of ckQuery:
      if not parseFailed[cmd.resultIndex]:
        result[cmd.resultIndex] = outcome
    of ckDeallocate:
      discard
  # The batch ends with the result of its Sync.
  while true:
    let res = await c.nextResult()
    if res.isNil: continue
    let st = PQresultStatus(res)
    PQclear(res)
    if st == PGRES_PIPELINE_SYNC: break
    raise c.lost("unexpected result before the sync: " & $st)
  # The server ran the commands in order up to the first that failed, and
  # skipped every command after it up to the Sync
  # (https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-PIPELINING).
  # A command that failed or was skipped changed nothing, so its change to
  # `c.prepared` is undone, newest first, which leaves the set holding
  # exactly the statements the server has prepared. A statement prepared
  # before the failure stays: a prepared statement lasts as long as the
  # session (https://www.postgresql.org/docs/17/sql-prepare.html), and the
  # rollback of the batch's transaction does not take it away. The order
  # matters when two skipped commands name the same statement: one batch
  # can evict a statement and prepare it again (its DEALLOCATE, then its
  # Parse), or prepare a new statement and evict it again, and undoing the
  # later command first and the earlier one last leaves the statement as it
  # was before the batch.
  for newestFirst in countdown(commands.high, 0):
    var ci = newestFirst
    when defined(faststreamsPgTestSwitches):
      # The fault `undo_oldest_first`: oldest first instead.
      if fault == "undo_oldest_first": ci = commands.high - newestFirst
    if succeeded[ci]: continue
    let cmd = commands[ci]
    case cmd.kind
    of ckPrepare:
      c.prepared.del(cmd.stmt.name)
      if c.profile == txPrepared:
        # PgBouncer records a client's statement name as soon as it sees the
        # Parse, whether the server then executed it or not: the Parse may
        # have been skipped because something earlier in the batch failed,
        # or may have failed itself. The library cannot tell which, and a
        # second Parse with that name makes PgBouncer disconnect the client
        # ("prepared statement name is already in use"), so the connection
        # is retired and the pool closes it when it is released.
        c.retire = true
    of ckDeallocate:
      when defined(faststreamsPgTestSwitches):
        # The fault `evict_early`: an evicted statement is forgotten even
        # when the server did not run its DEALLOCATE.
        if fault == "evict_early": continue
      # The server still holds the statement, now the most recently used.
      c.prepared[cmd.stmt.name] = true
    of ckQuery:
      discard
  c.dispatchNotifications()

proc runBatch*(c: PgConnection; items: seq[BatchItem]): Future[seq[
    Outcome]] {.async.} =
  ## Writes the batch's statements and a single Sync at once, then reads
  ## each statement's outcome in order. Statements after a failed one do not
  ## run, and their outcomes say `aborted`. A failing statement is reported
  ## in its outcome, with the server's error, also when what failed is the
  ## Parse that prepared it; `PgDriverError` is raised only when the
  ## connection itself fails. A named statement the connection has not
  ## prepared yet is prepared once, before its first use, however often the
  ## batch uses it (module header, BATCHES).
  if c.conn.isNil or c.broken:
    raise driverError("the connection is closed", "08003")
  if c.busy:
    raise driverError("the connection is in use by another operation", "55000")
  c.busy = true
  try:
    result = await c.runBatchBody(items)
  finally:
    c.busy = false

proc raiseFor*(o: Outcome) =
  if o.ok: return
  if o.aborted:
    var e = newException(PgPipelineAborted, o.message)
    e.sqlState = o.sqlState
    raise e
  raise driverError(o.message, o.sqlState)

proc queryImpl(c: PgConnection; stmt: Statement; args: seq[PgParam]): Future[
    PgResult] {.async.} =
  let outcomes = await c.runBatch(@[item(stmt, args)])
  outcomes[0].raiseFor()
  return outcomes[0].result

proc query*(c: PgConnection; stmt: Statement; args: openArray[PgParam] = []): Future[PgResult] =
  ## Runs a single statement and returns its rows as an owned result, safe
  ## to keep across awaits.
  c.queryImpl(stmt, @args)

proc query*(c: PgConnection; sql: string; args: openArray[PgParam] = []): Future[PgResult] =
  c.queryImpl(statement(sql), @args)

proc forEachRowImpl(c: PgConnection; stmt: Statement; args: seq[PgParam];
                    onRow: proc (row: PgRowBorrowed) {.closure.}): Future[
                        int64] {.async.} =
  let outcomes = await c.runBatch(@[item(stmt, args, onRow)])
  outcomes[0].raiseFor()
  return outcomes[0].result.rowsAffected

proc forEachRow*(c: PgConnection; stmt: Statement; args: openArray[PgParam];
                 onRow: proc (row: PgRowBorrowed) {.closure.}): Future[int64] =
  ## Runs a single statement in single-row mode and calls `onRow` for each
  ## row with a borrowed view, valid only during that call. Returns the
  ## number of rows.
  c.forEachRowImpl(stmt, @args, onRow)

proc forEachRow*(c: PgConnection; sql: string; args: openArray[PgParam];
                 onRow: proc (row: PgRowBorrowed) {.closure.}): Future[int64] =
  c.forEachRowImpl(statement(sql), @args, onRow)

proc execImpl(c: PgConnection; sql: string; args: seq[PgParam]): Future[
    int64] {.async.} =
  let outcomes = await c.runBatch(@[item(Statement(sql: sql), args)])
  outcomes[0].raiseFor()
  return outcomes[0].result.rowsAffected

proc exec*(c: PgConnection; sql: string; args: openArray[PgParam] = []): Future[int64] =
  ## Runs a statement whose rows are not wanted, always as the unnamed
  ## statement whatever the profile: meant for transaction control and for
  ## statements that run once.
  c.execImpl(sql, @args)

# LISTEN/NOTIFY

proc quoteChannel(channel: string): string =
  "\"" & channel.replace("\"", "\"\"") & "\""

proc listen*(c: PgConnection; channel: string;
    onNotify: NotifyHandler) {.async.} =
  ## Adds `onNotify` to the handlers of `channel`, sending LISTEN only for
  ## the channel's first handler.
  if c.profile != session:
    raise driverError("LISTEN needs a session connection, not a " &
                      $c.profile & " pool", "0A000")
  let first = not c.subscribers.hasKey(channel)
  c.subscribers.mgetOrPut(channel, @[]).add onNotify
  if first:
    discard await c.exec("LISTEN " & quoteChannel(channel))

proc channels*(c: PgConnection): seq[string] =
  for k in c.subscribers.keys: result.add k

proc pumpNotifications*(c: PgConnection; timeoutMs: int): Future[
    bool] {.async.} =
  ## Waits at most `timeoutMs` for data from the server and hands any
  ## notifications to their handlers. Returns true if the socket became
  ## readable.
  if c.busy:
    raise driverError("the connection is in use by another operation", "55000")
  c.dispatchNotifications()
  let r = c.waitReadable()
  if await withTimeout(r, timeoutMs):
    c.consume()
    return true
  return false
