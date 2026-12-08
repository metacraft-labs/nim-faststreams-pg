# SPDX-License-Identifier: Apache-2.0

## The values every part of the library shares, whichever event loop runs
## it: capability profiles, statements and their parameters, the items and
## outcomes of a batch, owned results and borrowed rows, and the errors the
## library raises. None of them holds a future, a timer or a socket, so the
## core (the rest of core/) and every adapter (asyncdispatch.nim) build on
## them alike.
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

import std/[options, strutils]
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
    ## The base of the library's own errors. `sqlState` is the server's
    ## SQLSTATE, one the library assigns, or empty.
    sqlState*: string

  PgDriverError* = object of PgError
    ## Raised when a statement or the connection fails. `sqlState` holds the
    ## server's SQLSTATE, or `08006` when the connection was lost and `08001`
    ## when it could not be made.

  PgUsageError* = object of PgError
    ## A programming error, raised before anything reaches libpq: a
    ## connection or a pool used from a thread other than the one that
    ## created it, or in a process forked from the one that created it
    ## (core/ownership.nim), or a helper thread needed from a libpq that is
    ## not thread-safe. `sqlState` is empty.

  PgPipelineAborted* = object of PgDriverError
    ## A statement the server did not run because one before it in the same
    ## batch failed; `sqlState` is that earlier statement's.

  PoolSelfTestError* = object of CatchableError
    ## A pool's self-test failed (core/pool.nim).
  PoolRefused* = object of CatchableError
    ## A pool refuses to serve: its self-test failed, it is withheld, or it
    ## was not started.
  PoolTimeout* = object of CatchableError
    ## No connection of the pool became free in time.

  NotifyHandler* = proc (channel, payload: string; backendPid: int) {.closure, gcsafe.}

  Statement* = object
    ## What is sent for a statement: the SQL text, the parameter types
    ## announced to the server (as OIDs, where 0 leaves a type to the server)
    ## and, under the profiles that name statements, the name.
    sql*: string
    paramTypes*: seq[Oid]
    name*: string

  BatchItem* = object
    ## A statement queued in a batch.
    stmt*: Statement
    params*: seq[PgParam]
    onRow*: proc (row: PgRowBorrowed) {.closure.} ## nil: return the rows as an owned result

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

proc item*(stmt: Statement; params: openArray[PgParam] = [];
           onRow: proc (row: PgRowBorrowed) {.closure.} = nil): BatchItem =
  BatchItem(stmt: stmt, params: @params, onRow: onRow)

proc item*(sql: string; params: openArray[PgParam] = []): BatchItem =
  BatchItem(stmt: statement(sql), params: @params)

# Errors

proc driverError*(msg, sqlState: string): ref PgDriverError =
  result = newException(PgDriverError, msg)
  result.sqlState = sqlState

proc usageError*(msg: string): ref PgUsageError =
  newException(PgUsageError, msg)

proc raiseFor*(o: Outcome) =
  ## Raises the statement's error when its outcome is not `ok`:
  ## `PgPipelineAborted` when the server did not run it, `PgDriverError`
  ## otherwise.
  if o.ok: return
  if o.aborted:
    var e = newException(PgPipelineAborted, o.message)
    e.sqlState = o.sqlState
    raise e
  raise driverError(o.message, o.sqlState)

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
