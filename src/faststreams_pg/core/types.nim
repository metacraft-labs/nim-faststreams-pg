# SPDX-License-Identifier: Apache-2.0

## The values every part of the library shares, whichever event loop runs
## it: capability profiles, statements and their parameters, the items and
## outcomes of a batch, owned results and borrowed rows, deadlines, and the
## errors the library raises. None of them holds a future, a timer or a
## socket, so the core (the rest of core/) and every adapter
## (asyncdispatch.nim) build on them alike.
##
## DEADLINES. A deadline (`Deadline`) is an absolute instant on the monotonic
## clock (std/monotimes), or none, so that one deadline can bound a whole
## request: the wait for a connection (`acquire`) and every batch after it.
## A batch's deadline covers sending it, the server's work and reading every
## result up to its Sync. When it passes, the caller's batch fails with
## `PgDeadlineExceeded`, and the library cancels the batch on the server and
## reads the rest of it before the connection is used again, or closes the
## connection (core/cancel.nim). A batch that failed so may have run all,
## some or none of its statements, and a `COMMIT` in it may have committed:
## a caller that writes treats it as it treats a lost connection.
##
## READING ROWS. An owned result (`PgResult`) is a copy of the whole result
## in strings the caller owns, complete before the batch's future completes,
## so it stays valid across any number of awaits. A borrowed row
## (`PgRowBorrowed`) is a view into the libpq result that holds that single
## row, which libpq's single-row mode delivers
## (https://www.postgresql.org/docs/17/libpq-single-row-mode.html): the batch
## hands it to the statement's row callback and frees it the moment the
## callback returns. Whatever the callback wants to keep it must copy
## (`toString`, `copyBytes`), and it cannot await, since it is not an async
## procedure. In a test build (`-d:pgPoisonBorrowed`) the library overwrites
## a row's bytes after its callback (core/batch.nim), so that a view kept too
## long reads garbage in the tests rather than passing by chance.
##
## ERRORS. Every error the library raises derives from `PgError`, a
## `CatchableError` that carries a SQLSTATE
## (https://www.postgresql.org/docs/17/errcodes-appendix.html), and is of
## one of the kinds below, each derived from `PgError` directly. A caller
## catches a kind to handle one condition, or `PgError` to handle them all.
## Two kinds carry the server's SQLSTATE (`PgServerError`,
## `PgPipelineAborted`), and `PgConnectionError` carries one of the SQL
## standard's connection exceptions (class 08). The other kinds are
## conditions of the client, which have no SQLSTATE of their own: their
## `sqlState` is empty, and their type tells them apart. The library builds
## its errors with the constructors under "Errors" below, so that each kind,
## and the SQLSTATE it carries, is decided in one place. What the caller's own
## code raises (a row callback, a notification handler, a re-resolver)
## reaches the caller unchanged, and is the caller's.
##
## SERVER ERROR FIELDS. A statement the server rejects, and a notice it
## sends, carry every field of PostgreSQL's ErrorResponse or
## NoticeResponse (`ServerFields`,
## https://www.postgresql.org/docs/17/protocol-error-fields.html), read with
## `PQresultErrorField`
## (https://www.postgresql.org/docs/17/libpq-exec.html#LIBPQ-PQRESULTERRORFIELD):
## the severity, localized and not, the SQLSTATE, the primary message, the
## detail, the hint, the position in the statement, the position in and text
## of an internal query, the context, the names of the schema, table,
## column, data type and constraint the error concerns, and the source file,
## line and routine of the server that raised it. A field the server did not
## send is empty. The library neither rewords nor drops them: an
## application reads them to tell its refusals apart (a constraint's name,
## the detail of a unique violation), which is its business, not the
## library's. A statement's outcome carries them (`Outcome.error`), and so
## does the `PgServerError` that `raiseFor` raises for it (`fields`).

import std/[monotimes, options, strutils, times]
# faststreams is imported selectively, for its synchronous output stream
# only: faststreams exports the async layer that its own build-wide define
# selects (std/asyncdispatch, chronos, or one an embedding host supplies),
# and those names must never reach a module that imports the library, which
# chooses its event loop by the adapter module it imports
# (docs/contributors/core-and-adapters.md).
from faststreams/outputs import OutputStream, write
import ../private/[libpq, sha256]

when defined(faststreamsPgTestSwitches):
  const faststreamsPgTestSelection {.strdefine.} = ""
    ## A compile-time test switch (private/test_switches.nim): the faults of
    ## tests/matrix/t_adapter_matrix.nim, which break rules decided when a
    ## program is built.
  when faststreamsPgTestSelection == "export_faststreams":
    # The fault `export_faststreams`: faststreams imported whole, and
    # exported, so its async names reach every module that imports the
    # library.
    import faststreams
    export faststreams
  elif faststreamsPgTestSelection == "read_loop_define":
    # The fault `read_loop_define`: the library reads faststreams' build-wide
    # define, under a name built here, which no scan of the source text can
    # see, and refuses to build unless it is unset.
    import std/macros
    macro readLoopDefine(name: static string): untyped =
      let value = ident("faststreamsPgLoopDefine")
      result = newStmtList(
        nnkConstSection.newTree(nnkConstDef.newTree(
          nnkPragmaExpr.newTree(value, nnkPragma.newTree(
            nnkExprColonExpr.newTree(ident"strdefine", newLit(name)))),
          newEmptyNode(), newLit("none"))),
        quote do:
        when `value` != "none":
          {.error: "faststreams_pg reads faststreams' build-wide define".})
    readLoopDefine("async" & "Backend")
  import ../private/test_switches

export options
export libpq.Oid, libpq.PGTransactionStatusType

type
  PoolProfile* = enum
    ## How statements are sent, chosen by whatever stands between a
    ## connection and PostgreSQL (core/batch.nim, PROFILES).
    txPrepared = "txPrepared" ## transaction pooling, with PgBouncer tracking named statements
    txUnnamed = "txUnnamed" ## transaction pooling without that tracking
    session = "session" ## session pooling, or PostgreSQL itself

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
    ## The row a row callback receives: it reads libpq's result directly
    ## and is valid only until the callback returns (module header, READING
    ## ROWS).
    res: libpq.PGresult
    row: cint

  PgError* = object of CatchableError
    ## The base of every error the library raises (module header, ERRORS).
    ## `sqlState` is the server's SQLSTATE for `PgServerError` and
    ## `PgPipelineAborted`, `08001`, `08006` or `08003` for
    ## `PgConnectionError`, and empty for every other kind.
    sqlState*: string

  ServerFields* = object
    ## Every field of a server's ErrorResponse or NoticeResponse (module
    ## header, SERVER ERROR FIELDS), as the server sent it; "" for a field it
    ## did not send. `position` and `internalPosition` count characters from
    ## 1, and `sourceLine` is a line number, each in decimal as the server
    ## sends it.
    severity*: string ## ERROR, FATAL, PANIC, WARNING, NOTICE, DEBUG, INFO or LOG, maybe localized
    severityNonLocalized*: string ## the same, never localized
    sqlState*: string
    message*: string ## the primary message
    detail*, hint*: string
    position*: string ## where in the statement's text the error is
    internalPosition*: string ## where in `internalQuery` it is
    internalQuery*: string ## the text of a command the server generated, such as a PL/pgSQL query
    context*: string ## the call stack, one line per level, innermost first
    schemaName*, tableName*, columnName*, dataTypeName*, constraintName*: string
    sourceFile*, sourceLine*, sourceRoutine*: string ## where in the server's source it was raised

  NoticeHandler* = proc (notice: ServerFields) {.closure, gcsafe.}
    ## Receives a notice the server sent (a NoticeResponse: NOTICE, WARNING
    ## and the other severities below ERROR), with all its fields
    ## (core/connection.nim, NOTICES).

  PgServerError* = object of PgError
    ## The server rejected a statement. The one-statement procedures
    ## (`query`, `forEachRow`, `exec`) raise it, and `raiseFor` raises it for
    ## a statement's outcome; in a batch, a statement the server rejects has
    ## the error as its outcome instead, and the batch does not raise.
    ## `sqlState` and the message are the server's, and `fields` holds every
    ## field the server sent (module header, SERVER ERROR FIELDS). An error
    ## the library raises itself from a server's answer (a pool's self-test)
    ## may carry only `sqlState` there.
    fields*: ServerFields

  PgPipelineAborted* = object of PgError
    ## A statement the server did not run because one before it in the same
    ## batch failed, which `raiseFor` raises for that statement's outcome.
    ## `sqlState` is the earlier statement's.

  PgConnectionError* = object of PgError
    ## The connection could not be made, was lost, or is closed. `sqlState`
    ## says which, as the SQL standard's connection exceptions do:
    ## * `08001`: it could not be made. The server cannot be reached, refuses
    ##   the connection or its credential, or does not answer within the
    ##   connect timeout; or the connection string is refused before anything
    ##   is sent, because libpq cannot parse it or because the verified-TLS
    ##   policy refuses it (core/verified_tls.nim); or the event loop cannot
    ##   watch its socket (asyncdispatch.nim and chronos.nim, ERRORS). The
    ##   message names the target with every secret masked.
    ## * `08006`: it failed while in use, the event loop's failure to watch
    ##   its socket included, and is broken: it is not used again.
    ## * `08003`: an operation found it closed.

  PgDeadlineExceeded* = object of PgError
    ## A deadline passed while the caller waited (module header,
    ## DEADLINES): `acquire` found no connection before its deadline, or
    ## within the pool's acquire timeout when it was given none; or a batch
    ## did not end before its deadline, and is cancelled on the server.
    ## `sqlState` is empty.

  PgCancelled* = object of PgError
    ## The caller abandoned a batch: through the `Canceller` it gave the
    ## batch (core/cancel.nim), or by releasing its connection while the
    ## batch was in flight. The batch is cancelled on the server and read to
    ## its end before the connection is used again, as after a deadline
    ## (module header, DEADLINES), and may have run all, some or none of its
    ## statements. A cancelled chronos future ends as cancelled, with
    ## chronos's own `CancelledError`, which is not a library error.
    ## `sqlState` is empty.

  PgResultTooLarge* = object of PgError
    ## An owned result grew past the pool's limit on its size. Nothing
    ## raises it yet: pools set no such limit yet. `sqlState` is empty.

  PgPoolRefused* = object of PgError
    ## A pool refuses to serve: its self-test failed, it is withheld, or it
    ## was not started (core/pool.nim). `start` raises it when the
    ## self-test fails, and every `acquire` raises it, with the same reason,
    ## until a later `start` passes. `sqlState` is empty.

  PgUsageError* = object of PgError
    ## A programming error. These misuses are refused before anything
    ## reaches the server: a connection or a pool used from a thread other
    ## than the one that created it, in a process forked from the one that
    ## created it, or through another adapter's module than the one that
    ## created it (core/ownership.nim); a `Canceller` triggered on, or given
    ## to a batch on, another thread than the one that created it
    ## (core/cancel.nim); a connection opened with a libpq
    ## older than 17 (core/connection.nim, THE LIBPQ FLOOR); a helper thread
    ## needed from a libpq that is not thread-safe; `LISTEN` on a connection
    ## that is not a session; a batch or a wait for notifications on a
    ## connection that another operation is using. So is a borrowed row's
    ## value read as what it does not hold: NULL as an integer or a boolean
    ## (`getInt64`, `getBool`), or a value that is not an integer as one
    ## (`getInt64`). `sqlState` is empty.

  NotifyHandler* = proc (channel, payload: string; backendPid: int) {.closure, gcsafe.}

  Deadline* = object
    ## When an operation must have ended: an absolute instant on the
    ## monotonic clock, or none (module header, DEADLINES).
    at*: Option[MonoTime]

  Statement* = object
    ## What is sent for a statement: the SQL text, the parameter types
    ## announced to the server (as OIDs, where 0 leaves a type to the server)
    ## and, under the profiles that name statements, the name.
    ##
    ## The parameter types may be given by name instead
    ## (`paramTypeNames`, such as `int8` or `timestamp with time zone`),
    ## which a pool resolves to its own database's OIDs in its self-test
    ## (core/pool.nim, CATALOGS AND TYPE NAMES); a statement typed by name
    ## runs only on a connection of a pool that resolved its names. An
    ## `external` statement is one the session prepared itself, under
    ## `name`, such as with an SQL `PREPARE` script (core/batch.nim,
    ## EXTERNAL STATEMENTS): it has no text, and runs only on a `session`
    ## connection.
    sql*: string
    paramTypes*: seq[Oid]
    paramTypeNames*: seq[string]
    settings*: seq[(string, string)] ## transaction-scoped (core/batch.nim, SETTINGS)
    name*: string
    external*: bool

  BatchItem* = object
    ## A statement queued in a batch.
    stmt*: Statement
    params*: seq[PgParam]
    onRow*: proc (row: PgRowBorrowed) {.closure.} ## nil: return the rows as an owned result

  Outcome* = object
    ## The result of one statement in a batch. With `ok`, the statement ran,
    ## and `result` holds its rows and row count. Otherwise `sqlState` and
    ## `message` are the server's error for it, whether it failed when it ran
    ## or in the Parse that prepared it in this batch, and `error` holds
    ## every field of that error (module header, SERVER ERROR FIELDS);
    ## `message` is libpq's whole report of it, which begins with the
    ## severity and the primary message. Or, with `aborted`, the server did
    ## not run it because a statement before it in the batch failed:
    ## `sqlState` is that statement's, and `error` is empty, since the
    ## server sent no error for this one.
    ok*: bool
    aborted*: bool
    result*: PgResult
    sqlState*: string
    message*: string
    error*: ServerFields

when defined(pgPoisonBorrowed):
  var borrowedReleaseHook* {.threadvar.}: proc (values: seq[(pointer,
      int)]) {.closure.}
    ## Only in builds with `-d:pgPoisonBorrowed`: receives the address and
    ## length of each value of a borrowed row once its bytes have been
    ## overwritten, before libpq frees them. A test hook, and the only state
    ## the library keeps outside its objects.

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

# Deadlines (module header)

proc noDeadline*(): Deadline = Deadline()
  ## No deadline: the operation waits as long as it takes (`acquire`: the
  ## pool's acquire timeout).

proc deadlineAt*(t: MonoTime): Deadline = Deadline(at: some(t))
  ## The deadline at the instant `t` of the monotonic clock.

proc deadlineIn*(d: times.Duration): Deadline = deadlineAt(getMonoTime() + d)
  ## The deadline `d` from now.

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

proc stmtName*(sql: string; paramTypeNames: openArray[string]): string =
  ## The name of a statement whose parameter types are given by name: as
  ## `stmtName` above, where each type adds a NUL byte, a `t` and its name,
  ## so that it never equals the name of a statement typed by OID. Every
  ## process derives it alike, whichever OIDs its pool resolves.
  if paramTypeNames.len == 0: return stmtName(sql)
  var key = sql
  for t in paramTypeNames: key.add "\0t" & t
  "s" & sha256Hex(key)[0 ..< 24]

proc statement*(sql: string; paramTypeNames: openArray[string]): Statement =
  ## A statement whose parameter types are given by name (`Statement`),
  ## resolved by the pool it runs through.
  Statement(sql: sql, paramTypeNames: @paramTypeNames,
            name: stmtName(sql, paramTypeNames))

proc withSettings*(s: Statement;
                   settings: openArray[(string, string)]): Statement =
  ## `s` carrying `settings`, each a parameter name and a value, which hold
  ## for the transaction it runs in (core/batch.nim, SETTINGS), such as
  ## `("plan_cache_mode", "force_custom_plan")`. They do not change its
  ## name: they are sent beside it, never in its text.
  result = s
  result.settings = @settings

proc external*(name: string): Statement =
  ## A statement the session prepared itself under `name` (`Statement`):
  ## run by that name, never prepared by the library, and refused, before
  ## anything is sent, on a connection that is not a `session`'s.
  Statement(name: name, external: true)

proc catalogKey*(s: Statement): string =
  ## What identifies a statement in a pool's catalog (core/batch.nim,
  ## CATALOGS): its text, or the name of an external statement.
  if s.external: "external\0" & s.name else: "sql\0" & s.sql

proc isTransactionControl*(sql: string): bool =
  ## Whether `sql` is a statement that only controls the transaction
  ## (`BEGIN`, `START TRANSACTION`, `COMMIT`, `END`, `ROLLBACK`, `ABORT`,
  ## `SAVEPOINT`, `RELEASE`, with their options), which a catalog never
  ## refuses (core/batch.nim, CATALOGS). It reads the first word only: a
  ## statement sent with the extended query protocol holds one command,
  ## which the server enforces ("cannot insert multiple commands into a
  ## prepared statement").
  var word = ""
  for ch in sql.strip:
    if ch in {'a' .. 'z', 'A' .. 'Z'}: word.add ch.toLowerAscii
    else: break
  word in ["begin", "start", "commit", "end", "rollback", "abort",
           "savepoint", "release"]

proc item*(stmt: Statement; params: openArray[PgParam] = [];
           onRow: proc (row: PgRowBorrowed) {.closure.} = nil): BatchItem =
  BatchItem(stmt: stmt, params: @params, onRow: onRow)

proc item*(sql: string; params: openArray[PgParam] = []): BatchItem =
  BatchItem(stmt: statement(sql), params: @params)

# Errors (module header, ERRORS). The library's own constructors, which the
# adapters' modules do not export.

proc connectionError*(msg, sqlState: string): ref PgConnectionError =
  ## A `PgConnectionError`: `sqlState` is `08001`, `08006` or `08003`, as
  ## the type says.
  result = newException(PgConnectionError, msg)
  result.sqlState = sqlState
  when defined(faststreamsPgTestSwitches):
    # The fault `connection_without_sqlstate` (private/test_switches.nim): a
    # connection error carries no SQLSTATE, as though it were one of the
    # client's own conditions, which have none.
    if switchValue(errorsSwitch) == "connection_without_sqlstate":
      result.sqlState = ""

proc serverError*(msg, sqlState: string): ref PgServerError =
  ## A `PgServerError`, with the server's message and SQLSTATE, and no other
  ## field: what the library raises itself from a server's answer.
  result = newException(PgServerError, msg)
  result.sqlState = sqlState
  result.fields.sqlState = sqlState

proc serverError*(msg: string; fields: ServerFields): ref PgServerError =
  ## A `PgServerError` with every field of the server's error (module
  ## header, SERVER ERROR FIELDS) and libpq's report of it as its message.
  result = newException(PgServerError, msg)
  result.sqlState = fields.sqlState
  result.fields = fields

proc readServerFields*(res: libpq.PGresult): ServerFields =
  ## Every field of the error or notice `res` holds
  ## (`PQresultErrorField`, module header, SERVER ERROR FIELDS); "" for a
  ## field the server did not send.
  template field(code: char): string =
    $PQresultErrorField(res, cint(code))
  result = ServerFields(
    severity: field('S'), severityNonLocalized: field('V'),
    sqlState: field('C'), message: field('M'))
  var all = true
  when defined(faststreamsPgTestSwitches):
    # The fault `drop_fields` (private/test_switches.nim): only the SQLSTATE,
    # the severity and the primary message are kept, as the library did
    # before it carried every field.
    all = switchValue(errorsSwitch) != "drop_fields"
  if not all: return
  result.detail = field('D')
  result.hint = field('H')
  result.position = field('P')
  result.internalPosition = field('p')
  result.internalQuery = field('q')
  result.context = field('W')
  result.schemaName = field('s')
  result.tableName = field('t')
  result.columnName = field('c')
  result.dataTypeName = field('d')
  result.constraintName = field('n')
  result.sourceFile = field('F')
  result.sourceLine = field('L')
  result.sourceRoutine = field('R')

proc pipelineAborted*(msg, sqlState: string): ref PgPipelineAborted =
  ## A `PgPipelineAborted`, with the SQLSTATE of the statement whose failure
  ## made the server skip this one.
  result = newException(PgPipelineAborted, msg)
  result.sqlState = sqlState

proc poolRefused*(msg: string): ref PgPoolRefused =
  ## A `PgPoolRefused`, whose message says why the pool refuses to serve.
  when defined(faststreamsPgTestSwitches):
    # The fault `outside` (private/test_switches.nim) raises an error that
    # does not derive from `PgError` instead.
    raiseOutsideOnFault(msg)
  newException(PgPoolRefused, msg)

proc deadlineExceeded*(msg: string): ref PgDeadlineExceeded =
  ## A `PgDeadlineExceeded`, whose message says what the caller waited for.
  when defined(faststreamsPgTestSwitches):
    # The fault `outside`, as in `poolRefused`.
    raiseOutsideOnFault(msg)
  newException(PgDeadlineExceeded, msg)

proc cancelledError*(msg: string): ref PgCancelled =
  ## A `PgCancelled`, whose message says how the caller abandoned the
  ## batch.
  newException(PgCancelled, msg)

proc usageError*(msg: string): ref PgUsageError =
  ## A `PgUsageError`, whose message says what was misused.
  newException(PgUsageError, msg)

proc raiseFor*(o: Outcome) =
  ## Raises the statement's error when its outcome is not `ok`:
  ## `PgPipelineAborted` when the server did not run it, `PgServerError`
  ## otherwise, each with the outcome's SQLSTATE and message, and the
  ## `PgServerError` with every field of the server's error (`fields`).
  if o.ok: return
  if o.aborted: raise pipelineAborted(o.message, o.sqlState)
  when defined(faststreamsPgTestSwitches):
    # The fault `server_as_connection` (private/test_switches.nim): the
    # server's rejection is raised as a connection error, with its
    # SQLSTATE, as though one kind served for both.
    if switchValue(errorsSwitch) == "server_as_connection":
      raise connectionError(o.message, o.sqlState)
  var fields = o.error
  if fields.sqlState.len == 0: fields.sqlState = o.sqlState
  raise serverError(o.message, fields)

# Rows read through a callback

proc borrowedRow*(res: libpq.PGresult; row: cint): PgRowBorrowed =
  ## The view of row `row` of `res` that a row callback receives
  ## (core/batch.nim).
  PgRowBorrowed(res: res, row: row)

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
  ## The value as a 64-bit integer. Raises `PgUsageError` for NULL (ask
  ## `isNull` first, or read it with `getOptString`), and for a value that is
  ## not a 64-bit integer, which the message does not quote.
  if r.isNull(col): raise usageError("column " & $col & " is NULL")
  try:
    parseBiggestInt($PQgetvalue(r.res, r.row, cint(col)))
  except ValueError:
    raise usageError("column " & $col & " does not hold a 64-bit integer")

proc getBool*(r: PgRowBorrowed; col: int): bool =
  ## The value as a boolean: true for PostgreSQL's `t`. Raises
  ## `PgUsageError` for NULL.
  if r.isNull(col): raise usageError("column " & $col & " is NULL")
  PQgetvalue(r.res, r.row, cint(col))[0] == 't'

proc streamColumnTo*(r: PgRowBorrowed; col: int; output: OutputStream) =
  ## Writes the value into a faststreams output stream
  ## (https://github.com/status-im/nim-faststreams), through an owned copy of
  ## it; a NULL writes nothing. A failing stream raises its `IOError`.
  if not r.isNull(col):
    output.write(r.toString(col))
