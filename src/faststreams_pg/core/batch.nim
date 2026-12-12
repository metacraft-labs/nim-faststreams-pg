# SPDX-License-Identifier: Apache-2.0

## Batches, as a state machine that never waits (core/connection.nim, NO
## WAITING): `beginBatch` queues a batch's commands, and each `step` does
## what it can without waiting and reports what it needs next, until the
## batch's outcomes are in.
##
## BATCHES. All traffic is in batches, in libpq's pipeline mode
## (https://www.postgresql.org/docs/17/libpq-pipeline-mode.html): the
## statements of a batch and a single Sync go out in one write, and their
## results come back in the same order, so a transaction's `BEGIN` together
## with its first statements costs a single round trip. The write is pushed
## out with `PQflush`, which on a non-blocking connection must also read
## whatever the server sends meanwhile
## (https://www.postgresql.org/docs/17/libpq-async.html#LIBPQ-PQFLUSH), so a
## step that flushes waits for the socket to become writable or readable;
## the results are taken in with `PQconsumeInput`, `PQisBusy` and
## `PQgetResult`. Once a statement fails, the server ignores the rest of its
## batch, which libpq reports as `PGRES_PIPELINE_ABORTED`, so nothing after a
## failed statement runs. The statement that failed has the server's error
## as its outcome, and those after it are aborted, with that error's
## SQLSTATE.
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
## * `session`: named statements, at most 256 per connection. When a new one
##   needs room, the least recently used one is closed at the protocol level
##   (`PQsendClosePrepared`, a Close message,
##   https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY),
##   queued in the batch right before the Parse that needs the room, which
##   is safe because the connection is a real server session. The server
##   runs a Close even inside a transaction that has already failed, where
##   it refuses every statement but one that ends the transaction (25P02,
##   "current transaction is aborted"); so the statement that needed the
##   room has its own outcome there, and a `ROLLBACK` runs, as they would
##   with room in the cache. SQL `DEALLOCATE` would be refused there, being
##   a statement, and the server would then skip the rest of the batch: the
##   caller's statements would be reported aborted, although none of them
##   failed. tests/integration/t_profiles.nim shows the first on PostgreSQL
##   16 and 17 (case 9), and the second under the fault `deallocate`.
## A pool checks, when it starts, that the profile it was given works against
## its target (the self-test, core/selftest.nim).
##
## READING ROWS (core/types.nim). A statement without a row callback is
## collected into an owned result. One with a callback runs in libpq's
## single-row mode, and the callback receives each row as a view into the
## result that holds it, freed when the callback returns; in a test build
## (`-d:pgPoisonBorrowed`) its bytes are overwritten first.
##
## DEADLINES AND DRAINS (core/types.nim, DEADLINES). A batch may have a
## deadline, which every need it returns carries, so that the adapter calls
## it again by then; when it passes, the adapter calls `timedOut`, which
## counts it and returns the error its caller gets, and then abandons the
## batch (core/cancel.nim, `abandon`). An abandoned batch goes on in DRAIN
## MODE (`startDraining`) until it has read the result of its Sync: what the
## server sends is read and discarded, and no row callback and no
## notification handler runs, since the batch's caller has gone; the
## notifications stay in libpq's queue for the connection's next batch or
## wait. Each statement still counts as run or not as the server reports
## it, so the connection's record of prepared statements stays exact
## (BATCHES): a Parse of the batch may have run before the cancel. Each
## statement read in drain mode is read in single-row mode, so that a large
## result the cancel came too late to stop is never held whole. The batch
## counts the results it read in drain mode and keeps the SQLSTATE of the
## first error among them (`drainResults`, `drainSqlState`): after an
## effective cancel, 57014 (query_canceled,
## https://www.postgresql.org/docs/17/errcodes-appendix.html).
##
## WHAT A BATCH REFUSES BEFORE ANYTHING IS SENT. A batch first checks every
## statement, and raises `PgUsageError` before it queues anything, for:
## * EXTERNAL STATEMENTS (core/types.nim, `external`) on a connection that
##   is not a `session`'s. An external statement is one the session
##   prepared itself, such as with an SQL `PREPARE` script run by
##   `runScript`; it is run by its name (`PQsendQueryPrepared`), since SQL
##   `PREPARE` and protocol-level preparation share one namespace per
##   session (https://www.postgresql.org/docs/17/libpq-exec.html#LIBPQ-PQEXECPREPARED).
##   The library never prepares or closes it, and keeps no record of it.
##   Through a transaction pool it would reach a server connection that
##   may not hold it, so it is refused there.
## * PARAMETER TYPES BY NAME that the connection's pool did not resolve in
##   its self-test (core/pool.nim, CATALOGS AND TYPE NAMES); a resolved
##   statement is sent with its pool's OIDs.
## * CATALOGS: on a connection whose pool has a catalog, a statement whose
##   text, or an external statement whose name, is not in it, unless it only
##   controls the transaction (`isTransactionControl`). The settings a
##   statement carries are the library's own, and never checked. An
##   application binds its statements to the login allowed to issue them
##   this way.
##
## SETTINGS. A statement may carry settings (core/types.nim,
## `withSettings`), each a parameter name and a value. Right before the
## statement, in the same batch, the library sends `SELECT set_config($1,
## $2, true)` for each, with the name and the value bound as parameters:
## `SET LOCAL` without building SQL text from a value
## (https://www.postgresql.org/docs/17/functions-admin.html#FUNCTIONS-ADMIN-SET).
## A setting so made lasts to the end of the statement's transaction: the
## explicit one, when the batch or the connection has one open, and
## otherwise the batch's implicit one; later statements of that
## transaction see it too. A setting the server refuses (a parameter that
## does not exist, a value it does not accept) is the error of the
## statement it was sent for, which then does not run.
##
## SCRIPTS. `runScript` sends a text of several statements without
## parameters by the simple query protocol, the only one that accepts
## several statements in one message
## (https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-MULTI-STATEMENT).
## It is a batch of its own kind (`beginBatch` with a script): the
## connection leaves pipeline mode (`PQexitPipelineMode`), which libpq allows
## only with nothing in flight, sends the text (`PQsendQuery`), reads every
## result until libpq reports the end of the query, and enters pipeline
## mode again; deadlines, cancellation and drains work as for any batch.
## The server runs the statements in order and stops at the first that
## fails, whose error, with every field, is the script's one outcome. It is
## refused while another operation uses the connection, and on a connection
## whose pool has a catalog, since a script is outside any catalog; and a
## `COPY` in it fails the connection, which the library cannot feed or read
## from a script.
##
## A RAISING CALLBACK. What a row callback or a notification handler raises
## is the caller's, and reaches the caller unchanged; but it leaves the rest
## of the batch unread, which must never reach the connection's next batch.
## So it abandons the batch, as a deadline does: the step raises it with
## the connection still busy (`callerRaised`), the adapter abandons the
## batch, which drains as above, and raises the error on. The connection is
## used again only once the drain has kept it.

import std/[monotimes, options, sets, strutils, tables]
import ../private/libpq
import ./[types, connection]
when defined(faststreamsPgTestSwitches):
  import ../private/test_switches

type
  CommandKind = enum ckQuery, ckPrepare, ckClose, ckScript, ckSetting

  Command = object
    kind: CommandKind
    stmt: Statement
    params: seq[PgParam]
    onRow: proc (row: PgRowBorrowed) {.closure.}
    resultIndex: int ## the batch item this command answers: for a Parse,
                     ## the item whose statement it prepares, whose outcome
                     ## a failed Parse is; -1 for a Close, the library's
                     ## own

  BatchPhase = enum
    bpFlush   ## pushing the commands out
    bpResults ## reading each command's results, in order
    bpSync    ## reading the result of the batch's Sync
    bpDone

  BatchRun* = ref object
    ## One batch on one connection, from `beginBatch` until its last `step`.
    c: PgConnection
    commands: seq[Command]
    outcomes: seq[Outcome]
    succeeded: seq[bool] ## per command: the server ran it, without an error
    parseFailed: seq[bool] ## per item: its own Parse failed, and that error is its outcome
    firstError: string   ## the SQLSTATE the aborted statements carry
    phase: BatchPhase
    ci: int              ## the command whose results are being read
    entered: bool        ## its results have begun (single-row mode set, `outcome` reset)
    any: bool            ## a result of it has arrived
    outcome: Outcome     ## its outcome so far
    when defined(faststreamsPgTestSwitches):
      fault: string      ## the fault of `FASTSTREAMS_PG_TEST_PREPARE`, read once per batch
    # Its deadline and its drain (module header, DEADLINES AND DRAINS): when
    # the batch must have ended, which its needs carry (none for no
    # deadline); whether it was abandoned, and is read to its end and
    # discarded; and the results it read since, with the SQLSTATE of the
    # first error among them.
    deadline: Option[MonoTime]
    draining: bool
    drainResults: int
    drainSqlState: string
    callerRaised: bool ## a step ended in what the caller's code raised
    script: bool ## a script, sent by the simple query protocol (module header, SCRIPTS)

# Owned results

proc collect(res: libpq.PGresult; into: var types.PgResult) =
  # (`types.PgResult`: Nim reads `PgResult` and libpq's `PGresult` as one
  # name, https://nim-lang.org/docs/manual.html#lexical-analysis-identifier-equality)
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

# Writing the batch

proc sendCommand(r: BatchRun; cmd: Command): bool =
  # libpq copies the parameter values into its own output buffer before the
  # call returns, so passing pointers into our strings is safe.
  let c = r.c
  let conn = c.libpqConn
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
    PQsendPrepare(conn, cmd.stmt.name.cstring, cmd.stmt.sql.cstring,
                  cint(cmd.stmt.paramTypes.len), types) == 1
  of ckClose:
    # A Close at the protocol level (module header, PROFILES), which the
    # server answers with CloseComplete, libpq's `PGRES_COMMAND_OK`, also
    # for a name it does not hold.
    var bySql = false
    when defined(faststreamsPgTestSwitches):
      # The fault `deallocate`: the statement is dropped with SQL
      # `DEALLOCATE`, a statement of the batch, which the server refuses
      # inside a transaction that has failed.
      bySql = r.fault == "deallocate"
    if bySql:
      PQsendQueryParams(conn, ("DEALLOCATE " & cmd.stmt.name).cstring, 0, nil,
          nil, nil, nil, 0) == 1
    else:
      PQsendClosePrepared(conn, cmd.stmt.name.cstring) == 1
  of ckScript:
    PQsendQuery(conn, cmd.stmt.sql.cstring) == 1
  of ckSetting:
    PQsendQueryParams(conn, cmd.stmt.sql.cstring, cint(cmd.params.len),
        types, cvalues, lens, nil, 0) == 1
  of ckQuery:
    if cmd.stmt.external:
      # Prepared by the session itself (module header, WHAT A BATCH
      # REFUSES): run by its name.
      PQsendQueryPrepared(conn, cmd.stmt.name.cstring, cint(cmd.params.len),
          cvalues, lens, nil, 0) == 1
    elif c.profile == txUnnamed or cmd.stmt.name.len == 0:
      PQsendQueryParams(conn, cmd.stmt.sql.cstring, cint(cmd.params.len),
          types, cvalues, lens, nil, 0) == 1
    else:
      PQsendQueryPrepared(conn, cmd.stmt.name.cstring, cint(cmd.params.len),
          cvalues, lens, nil, 0) == 1

proc queueCommands(r: BatchRun; items: seq[BatchItem]) =
  ## The commands, queued in order, and the connection's record of prepared
  ## statements updated as each one is queued, as though the server will run
  ## them all: while the batch is being built, the record says what the
  ## server will have prepared at that point of the batch. A statement
  ## prepared earlier in the batch is therefore only bound and executed when
  ## the batch uses it again (module header, BATCHES). Once the outcomes are
  ## in, whatever the server did not run is undone (`undo`).
  let c = r.c
  when defined(faststreamsPgTestSwitches):
    # The faults of test_batch_prepares_a_statement_once
    # (private/test_switches.nim).
    var preparedHere: seq[string] = @[] # the names this batch prepares
  var local = "true"
  when defined(faststreamsPgTestSwitches):
    # The fault `session_wide` (private/test_switches.nim): the setting
    # outlives its transaction.
    if switchValue(settingsSwitch) == "session_wide": local = "false"
  for i, it in items:
    var stmt = it.stmt
    for (name, value) in stmt.settings:
      # The statement's settings, right before it (module header, SETTINGS).
      r.commands.add Command(kind: ckSetting, stmt: Statement(
          sql: "SELECT set_config($1, $2, " & local & ")",
          paramTypes: @[TextOid, TextOid]),
          params: @[param(name), param(value)], resultIndex: i)
    if stmt.external:
      r.commands.add Command(kind: ckQuery, stmt: stmt, params: it.params,
          onRow: it.onRow, resultIndex: i)
      continue
    if stmt.paramTypeNames.len > 0 and stmt.paramTypes.len == 0:
      # Resolved by the connection's pool (`checkItems` saw that it was).
      for n in stmt.paramTypeNames: stmt.paramTypes.add c.typeOids.oids[n]
    if c.profile == txUnnamed: stmt.name = ""
    if stmt.name.len > 0:
      var known = c.preparedSet.hasKey(stmt.name)
      when defined(faststreamsPgTestSwitches):
        # The fault `per_use`: a statement this batch prepared already is
        # prepared again.
        if r.fault == "per_use" and stmt.name in preparedHere: known = false
      if known:
        # Prepared before this batch, or earlier in it: mark it as the most
        # recently used.
        c.preparedSet.del(stmt.name)
        c.preparedSet[stmt.name] = true
      else:
        if c.preparedSet.len >= c.preparedLimit:
          # The session's cache is full: close its least recently used
          # statement (module header, PROFILES). One this batch used already
          # has run by the time the server reaches the Close, and a later use
          # prepares it again.
          var oldest = ""
          for k in c.preparedSet.keys:
            oldest = k
            break
          c.preparedSet.del(oldest)
          let evicted = Statement(name: oldest)
          r.commands.add Command(kind: ckClose, stmt: evicted,
              resultIndex: -1)
        c.preparedSet[stmt.name] = true
        r.commands.add Command(kind: ckPrepare, stmt: stmt, resultIndex: i)
        when defined(faststreamsPgTestSwitches):
          preparedHere.add stmt.name
    r.commands.add Command(kind: ckQuery, stmt: stmt, params: it.params,
        onRow: it.onRow, resultIndex: i)

proc checkItems(c: PgConnection; items: seq[BatchItem]; script: bool) =
  ## Raises `PgUsageError` for what a batch refuses before anything is sent
  ## (module header, WHAT A BATCH REFUSES BEFORE ANYTHING IS SENT).
  var checkCatalog = c.catalog != nil
  var externalAnywhere = false
  when defined(faststreamsPgTestSwitches):
    # The faults `catalog_unchecked` and `external_anywhere`
    # (private/test_switches.nim).
    if switchValue(statementsSwitch) == "catalog_unchecked":
      checkCatalog = false
    externalAnywhere = switchValue(statementsSwitch) == "external_anywhere"
  if script and checkCatalog:
    raise usageError("a script is outside any catalog, and this " &
                     "connection's pool has one: run its statements as " &
                     "statements of the catalog")
  for it in items:
    let s = it.stmt
    if s.external:
      if s.name.len == 0:
        raise usageError("an external statement needs the name the " &
                         "session prepared it under")
      if c.profile != session and not externalAnywhere:
        raise usageError("the external statement " & s.name & " needs a " &
                         "session connection, not a " & $c.profile & " one: " &
                         "a transaction pool may run it on a server " &
                         "connection that never prepared it")
    elif s.paramTypeNames.len > 0 and s.paramTypes.len == 0:
      for n in s.paramTypeNames:
        if c.typeOids == nil or not c.typeOids.oids.hasKey(n):
          raise usageError("the parameter type " & n & " was not resolved: " &
                           "a statement typed by name runs only through a " &
                           "pool whose catalog holds it, which resolves its " &
                           "types when it starts")
    if checkCatalog and catalogKey(s) notin c.catalog.keys and
        not (not s.external and it.params.len == 0 and
             isTransactionControl(s.sql)):
      raise usageError("the statement is not in the catalog of this " &
                       "connection's pool, so it was not sent: " &
                       (if s.external: "external " & s.name
                        else: s.sql.strip.splitLines[0]))

proc beginBatch*(c: PgConnection; items: seq[BatchItem];
                 deadline = none(MonoTime);
                 script = none(string)): BatchRun =
  ## Queues the batch's statements and a single Sync on `c`, which it marks
  ## busy until the batch ends. Nothing is sent yet: the first `step`
  ## flushes. Every need of the batch carries `deadline` (module header,
  ## DEADLINES AND DRAINS). Raises `PgConnectionError`, 08003 when the
  ## connection is closed and 08006 when libpq cannot queue a command (the
  ## connection is then broken); and `PgUsageError`, before anything is
  ## queued, when another operation is using the connection, a drain
  ## included, which an adapter waits out first, and for what the module
  ## header lists (WHAT A BATCH REFUSES BEFORE ANYTHING IS SENT). With
  ## `script`, the batch is that script instead of `items` (module header,
  ## SCRIPTS), and has one outcome.
  if c.libpqConn.isNil or c.broken:
    raise c.closedError()
  if c.busy or c.draining:
    raise usageError("the connection is in use by another operation")
  c.checkItems(items, script.isSome)
  c.busy = true
  c.clearAbandon()
  var queued = false
  try:
    let n = if script.isSome: 1 else: items.len
    let r = BatchRun(c: c, outcomes: newSeq[Outcome](n),
                     parseFailed: newSeq[bool](n), phase: bpFlush,
                     deadline: deadline, script: script.isSome)
    when defined(faststreamsPgTestSwitches):
      r.fault = switchValue(prepareSwitch)
    if script.isSome:
      var leave = true
      when defined(faststreamsPgTestSwitches):
        # The fault `script_in_pipeline` (private/test_switches.nim).
        leave = switchValue(statementsSwitch) != "script_in_pipeline"
      if leave and PQexitPipelineMode(c.libpqConn) != 1:
        raise c.lost("leaving pipeline mode for a script failed")
      r.commands = @[Command(kind: ckScript, stmt: Statement(sql: script.get),
                             resultIndex: 0)]
      r.succeeded = @[false]
      if not r.sendCommand(r.commands[0]):
        raise c.lost("sending the script failed")
      queued = true
      return r
    r.queueCommands(items)
    r.succeeded = newSeq[bool](r.commands.len)
    for cmd in r.commands:
      if not r.sendCommand(cmd):
        raise c.lost("queueing a command failed")
    if PQpipelineSync(c.libpqConn) != 1:
      raise c.lost("queueing the sync failed")
    queued = true
    result = r
  finally:
    if not queued: c.busy = false

# Reading the results

proc process(r: BatchRun; res: libpq.PGresult) =
  ## One result of the command being read, into its outcome. In drain mode
  ## (module header, DEADLINES AND DRAINS) its rows are discarded and no
  ## row callback runs, but whether the command ran is recorded as always.
  template cmd: untyped = r.commands[r.ci]
  let st = PQresultStatus(res)
  if r.draining:
    inc r.drainResults
    case st
    of PGRES_SINGLE_TUPLE, PGRES_TUPLES_OK, PGRES_COMMAND_OK,
        PGRES_EMPTY_QUERY:
      PQclear(res)
      return
    of PGRES_FATAL_ERROR, PGRES_BAD_RESPONSE, PGRES_NONFATAL_ERROR:
      if r.drainSqlState.len == 0:
        r.drainSqlState = $PQresultErrorField(res, PG_DIAG_SQLSTATE)
    else:
      discard # an abort, or what fails the connection: handled below
  case st
  of PGRES_SINGLE_TUPLE:
    if cmd.onRow == nil:
      # libpq delivers single rows only to a statement read in single-row
      # mode, which only a statement with a row callback is outside drain
      # mode: a row for another one is not this batch's, and the connection
      # is out of step with its server.
      PQclear(res)
      raise r.c.lost("a single row arrived for a statement read whole")
    if r.outcome.result.columns.len == 0:
      for col in 0 ..< PQnfields(res): r.outcome.result.columns.add $PQfname(
          res, col)
    var view = res
    when defined(faststreamsPgTestSwitches):
      # The fault of test_borrowed_views_poisoned_after_callback: the
      # callback reads a copy of the row instead of libpq's result.
      if switchValue(borrowedSwitch) == "copy":
        let copy = PQcopyResult(res, PG_COPYRES_TUPLES)
        if not copy.isNil: view = copy
    try:
      r.c.inCallerCode = true # left set when the callback raises (`step`)
      cmd.onRow(borrowedRow(view, 0))
      r.c.inCallerCode = false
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
    inc r.outcome.result.rowsAffected
  of PGRES_TUPLES_OK, PGRES_COMMAND_OK, PGRES_EMPTY_QUERY:
    if cmd.onRow == nil:
      collect(res, r.outcome.result)
      r.outcome.result.rowsAffected = affected(res)
    elif st == PGRES_COMMAND_OK:
      r.outcome.result.rowsAffected = affected(res)
    PQclear(res)
  of PGRES_PIPELINE_ABORTED:
    r.outcome.ok = false
    r.outcome.aborted = true
    r.outcome.sqlState = r.firstError
    r.outcome.message = "not run: an earlier statement of the batch failed"
    PQclear(res)
  of PGRES_FATAL_ERROR, PGRES_BAD_RESPONSE, PGRES_NONFATAL_ERROR:
    r.outcome.ok = false
    r.outcome.error = readServerFields(res)
    r.outcome.sqlState = r.outcome.error.sqlState
    r.outcome.message = ($PQresultErrorMessage(res)).strip
    if r.firstError.len == 0: r.firstError = r.outcome.sqlState
    PQclear(res)
  of PGRES_PIPELINE_SYNC:
    PQclear(res)
    raise r.c.lost("the server answered the sync before the batch's commands")
  else:
    PQclear(res)
    raise r.c.lost("unexpected result status " & $st)

proc processScript(r: BatchRun; res: libpq.PGresult) =
  ## One result of a script (module header, SCRIPTS): its rows are not
  ## kept, and its first error is the script's outcome. In drain mode it is
  ## counted, as any result is.
  let st = PQresultStatus(res)
  if r.draining:
    inc r.drainResults
    if st in {PGRES_FATAL_ERROR, PGRES_BAD_RESPONSE, PGRES_NONFATAL_ERROR} and
        r.drainSqlState.len == 0:
      r.drainSqlState = $PQresultErrorField(res, PG_DIAG_SQLSTATE)
  case st
  of PGRES_FATAL_ERROR, PGRES_BAD_RESPONSE, PGRES_NONFATAL_ERROR:
    if r.outcome.ok:
      r.outcome.ok = false
      r.outcome.error = readServerFields(res)
      r.outcome.sqlState = r.outcome.error.sqlState
      r.outcome.message = ($PQresultErrorMessage(res)).strip
    PQclear(res)
  of PGRES_COPY_IN, PGRES_COPY_OUT, PGRES_COPY_BOTH:
    PQclear(res)
    raise r.c.lost("a script cannot run COPY")
  else:
    if st == PGRES_COMMAND_OK or st == PGRES_TUPLES_OK:
      r.outcome.result.rowsAffected = affected(res)
    PQclear(res)

proc finishCommand(r: BatchRun) =
  ## The command's results are all in: its outcome goes to the item it
  ## answers.
  template cmd: untyped = r.commands[r.ci]
  r.succeeded[r.ci] = r.outcome.ok
  case cmd.kind
  of ckPrepare:
    if not r.outcome.ok and not r.outcome.aborted:
      # The Parse itself failed (a syntax error, a table that does not
      # exist): the server's error is the outcome of the statement it
      # prepares, which therefore cannot run. That statement's Bind and
      # Execute come back aborted, and so do the statements after it,
      # with this error's SQLSTATE (`firstError`; module header, BATCHES).
      var attribute = true
      when defined(faststreamsPgTestSwitches):
        # The fault `drop_parse_error`: the Parse's error is dropped, and
        # its statement is reported aborted.
        attribute = r.fault != "drop_parse_error"
      if attribute:
        r.parseFailed[cmd.resultIndex] = true
        r.outcomes[cmd.resultIndex] = move(r.outcome)
  of ckQuery:
    if not r.parseFailed[cmd.resultIndex]:
      r.outcomes[cmd.resultIndex] = move(r.outcome)
  of ckSetting:
    if not r.outcome.ok and not r.outcome.aborted:
      # The server refused the setting: that is the statement's error, and
      # the statement, after it, is aborted (module header, SETTINGS).
      r.parseFailed[cmd.resultIndex] = true
      r.outcomes[cmd.resultIndex] = move(r.outcome)
  of ckClose, ckScript:
    discard
  inc r.ci
  r.entered = false

proc undo(r: BatchRun) =
  ## The server ran the commands in order up to the first that failed, and
  ## skipped every command after it up to the Sync
  ## (https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-PIPELINING).
  ## A command that failed or was skipped changed nothing, so its change to
  ## the connection's record of prepared statements is undone, newest
  ## first, which leaves the record holding exactly the statements the
  ## server has prepared. A statement prepared before the failure stays: a
  ## prepared statement lasts as long as the session
  ## (https://www.postgresql.org/docs/17/sql-prepare.html), and the rollback
  ## of the batch's transaction does not take it away. Nor does it bring
  ## back a statement a Close dropped: a Close the server ran stays done,
  ## also inside a transaction that then fails or is rolled back. The order
  ## matters when two skipped commands name the same statement: one batch
  ## can evict a statement and prepare it again (its Close, then its Parse),
  ## or prepare a new statement and evict it again, and undoing the later
  ## command first and the earlier one last leaves the statement as it was
  ## before the batch.
  let c = r.c
  for newestFirst in countdown(r.commands.high, 0):
    var ci = newestFirst
    when defined(faststreamsPgTestSwitches):
      # The fault `undo_oldest_first`: oldest first instead.
      if r.fault == "undo_oldest_first": ci = r.commands.high - newestFirst
    if r.succeeded[ci]: continue
    let cmd = r.commands[ci]
    case cmd.kind
    of ckPrepare:
      c.preparedSet.del(cmd.stmt.name)
      if c.profile == txPrepared:
        # PgBouncer records a client's statement name as soon as it sees the
        # Parse, whether the server then executed it or not: the Parse may
        # have been skipped because something earlier in the batch failed,
        # or may have failed itself. The library cannot tell which, and a
        # second Parse with that name makes PgBouncer disconnect the client
        # ("prepared statement name is already in use"), so the connection
        # is retired and the pool closes it when it is released.
        c.retire = true
    of ckScript, ckSetting:
      discard
    of ckClose:
      when defined(faststreamsPgTestSwitches):
        # The fault `evict_early`: an evicted statement is forgotten even
        # when the server did not run its Close.
        if r.fault == "evict_early": continue
      # The server still holds the statement, now the most recently used.
      c.preparedSet[cmd.stmt.name] = true
    of ckQuery:
      discard

proc waitDeadline(r: BatchRun): Option[MonoTime] =
  ## The deadline the batch's needs carry: its own, and none in drain mode,
  ## whose grace period the drain's needs carry (core/cancel.nim).
  if r.draining: none(MonoTime) else: r.deadline

proc advance(r: BatchRun; readable: bool): Need =
  let c = r.c
  let conn = c.libpqConn
  # Other code of the thread may have closed the connection while the batch
  # waited for its socket, which woke the wait (core/connection.nim, CLOSING
  # A CONNECTION): nothing of libpq's is left to read.
  if conn.isNil and not closeStrands(): raise c.closedInFlight()
  # What arrived while the batch waited: read before anything else. A
  # draining batch runs no notification handler (module header, DEADLINES
  # AND DRAINS).
  if readable:
    if r.draining: c.consumeInput() else: c.consume()
  while true:
    # The caller's code that ran since the last call to libpq (a
    # notification handler above, a row callback or a handler below) may
    # have asked for the connection to be closed: nothing more is read, and
    # `step` closes it on its way out (core/connection.nim, CLOSING A
    # CONNECTION).
    if c.closeAsked: raise c.closedInStep()
    # Or for the batch to be abandoned (a release, or the batch's
    # `Canceller`; core/cancel.nim, ABANDONING A BATCH): the step returns
    # without calling the caller's code again, for the rows or the
    # notifications libpq has already read, and its adapter abandons the
    # batch, whose drain reads the rest. A batch that has read its Sync has
    # ended, and is left to end.
    if c.abandonAsked and not r.draining and r.phase != bpDone:
      return Need(wait: waitRead, fd: c.heldSocket, deadline: r.waitDeadline)
    case r.phase
    of bpFlush:
      # Push out everything libpq has queued, reading meanwhile (module
      # header, BATCHES): otherwise the server and the client could each
      # wait for the other to read.
      let flushed = PQflush(conn)
      if flushed < 0: raise c.lost("sending to the server failed")
      if flushed > 0:
        return c.waitOn(waitReadWrite, r.waitDeadline)
      r.phase = bpResults
    of bpResults:
      if r.script:
        # A script's results, until libpq reports the end of the query, after
        # which the connection enters pipeline mode again (module header,
        # SCRIPTS).
        if not r.entered:
          r.outcome = Outcome(ok: true)
          r.entered = true
        if PQisBusy(conn) == 1:
          return c.waitOn(waitRead, r.waitDeadline)
        let res = PQgetResult(conn)
        if not res.isNil:
          r.processScript(res)
          continue
        r.succeeded[0] = r.outcome.ok
        r.outcomes[0] = move(r.outcome)
        if PQenterPipelineMode(conn) != 1:
          raise c.lost("entering pipeline mode after a script failed")
        r.phase = bpDone
        if not r.draining: c.dispatchNotifications()
        continue
      # Each command's results, in order, until libpq returns NULL after
      # them.
      if r.ci >= r.commands.len:
        r.phase = bpSync
        continue
      if not r.entered:
        if r.commands[r.ci].onRow != nil or
            (r.draining and r.commands[r.ci].kind == ckQuery):
          discard PQsetSingleRowMode(conn)
        r.outcome = Outcome(ok: true)
        r.any = false
        r.entered = true
      if PQisBusy(conn) == 1:
        return c.waitOn(waitRead, r.waitDeadline)
      let res = PQgetResult(conn)
      if res.isNil:
        if r.any: r.finishCommand()
        continue
      r.any = true
      r.process(res)
    of bpSync:
      # The batch ends with the result of its Sync.
      if PQisBusy(conn) == 1:
        return c.waitOn(waitRead, r.waitDeadline)
      let res = PQgetResult(conn)
      if res.isNil: continue
      let st = PQresultStatus(res)
      PQclear(res)
      if st != PGRES_PIPELINE_SYNC:
        raise c.lost("unexpected result before the sync: " & $st)
      r.undo()
      # Ended before the handlers run, so that one that raises leaves a
      # batch with nothing left to read (`callerRaised`).
      r.phase = bpDone
      if not r.draining: c.dispatchNotifications()
    of bpDone:
      return Need(wait: waitNone, fd: PQsocket(conn))

proc step*(r: BatchRun; readable: bool): Need =
  ## Goes on with the batch as far as it can without waiting, and returns
  ## what it needs next; `waitNone` once every outcome is in (`outcomes`).
  ## `readable` says that the socket became readable since the last step:
  ## what arrived is read first. Raises `PgConnectionError` (08006, the
  ## connection is then broken) when the connection fails, and whatever a
  ## row callback or a notification handler raises; the connection is no
  ## longer busy once the batch has ended or raised, unless the batch
  ## drains, whose end frees it (core/cancel.nim). A step that finds that
  ## libpq has closed the socket removes the adapter's hold on it before it
  ## returns or raises (core/connection.nim, THE ADAPTER'S HOLD ON THE
  ## SOCKET). A row callback or a notification handler that closes the
  ## connection only asks for it (`close`): the step reads nothing more
  ## once that code has returned, closes the connection on its way out, and
  ## raises `PgConnectionError` (08003), or what that code raised after it
  ## asked; the batch has then ended (core/connection.nim, CLOSING A
  ## CONNECTION). Once a release or the batch's `Canceller` has asked for
  ## the batch to be abandoned (`abandonAsked`), the step calls no row
  ## callback and no notification handler, reads nothing more, and returns
  ## a need that its adapter does not wait for: it abandons the batch
  ## (core/cancel.nim, ABANDONING A BATCH). A row callback or a notification
  ## handler that raises leaves the rest of the batch unread: the step
  ## raises what it raised, unchanged, and the connection stays busy, the
  ## batch in flight (`callerRaised`), for its adapter to abandon it, as at
  ## a deadline, before it raises the error on; the drain reads the rest
  ## and frees the connection. A step that finds the connection closed by other code
  ## while the batch waited raises `PgConnectionError` (08003) too, and the
  ## batch has ended.
  let c = r.c
  let callerCode = not r.draining # a draining batch runs none
  var returned = false
  if callerCode: c.stepping = true
  c.inCallerCode = false
  try:
    result = r.advance(readable)
    returned = true
  finally:
    if callerCode: c.stepping = false
    let raisedByCaller = not returned and c.inCallerCode
    c.inCallerCode = false
    if c.closeAsked:
      # `advance` raised once the caller's code that asked had returned, so
      # nothing of libpq's is in use any more.
      c.closeAsked = false
      r.phase = bpDone
      c.closeConnection()
    elif c.libpqConn.isNil:
      # Closed while the batch waited (`closedInFlight`): the batch has
      # ended, and there is nothing to drain.
      r.phase = bpDone
    c.followSocket()
    var abandoning = raisedByCaller and not r.draining and r.phase != bpDone
    when defined(faststreamsPgTestSwitches):
      # The fault `raising_callback_frees` (private/test_switches.nim): the
      # connection is freed with the rest of the batch unread.
      if switchValue(cancelSwitch) == "raising_callback_frees":
        abandoning = false
    if abandoning:
      # The caller's code raised with the batch still on the connection:
      # its adapter abandons it before it raises that error on
      # (`callerRaised`), and the drain frees the connection.
      r.callerRaised = true
    elif not r.draining and (not returned or result.wait == waitNone):
      c.busy = false
      c.clearAbandon() # the batch has ended: nothing is left to abandon

proc callerRaised*(r: BatchRun): bool = r.callerRaised
  ## The last step raised what a row callback or a notification handler
  ## raised, before the batch ended: its adapter abandons the batch
  ## (core/cancel.nim, `abandon`), which drains it, and then raises that
  ## error, unchanged, to the batch's caller.

proc timedOut*(r: BatchRun): ref PgDeadlineExceeded =
  ## The batch's deadline passed before it ended: returns the error its
  ## caller gets, counted in its pool's `deadlinesExpired`. The adapter
  ## then abandons the batch (core/cancel.nim, `abandon`), which cancels it
  ## on the server and reads the rest of it before the connection is used
  ## again (module header, DEADLINES AND DRAINS).
  r.c.deadlinePassed("before the batch ended: it is cancelled on the " &
                     "server, and the rest of it is read before the " &
                     "connection is used again")

proc abort*(r: BatchRun) =
  ## The adapter can no longer wait for the batch's socket (its event loop
  ## refused to watch it, or poll(2) failed), so it cannot read the rest of
  ## the batch either: the connection is closed, so that nothing the server
  ## sends for the batch reaches the connection's next batch as that batch's
  ## results. It is not used again, and its pool replaces it on release.
  ## Does nothing once the batch has ended.
  if r.phase == bpDone: return
  r.phase = bpDone
  r.c.busy = false
  r.c.closeConnection()

proc conn*(r: BatchRun): PgConnection = r.c
  ## The connection the batch runs on.

proc ended*(r: BatchRun): bool = r.phase == bpDone
  ## The batch has read the result of its Sync, or was aborted.

proc awaitsOnlySync*(r: BatchRun): bool = r.phase == bpSync
  ## Every statement's results are in, and the batch waits only for the
  ## result of its Sync: the server has nothing of it left to run.

proc startDraining*(r: BatchRun) =
  ## Turns the batch to drain mode (module header, DEADLINES AND DRAINS):
  ## its caller has gone, and the rest of it is read and discarded.
  r.draining = true

proc drainResults*(r: BatchRun): int = r.drainResults
  ## The results the batch read in drain mode.

proc drainSqlState*(r: BatchRun): string = r.drainSqlState
  ## The SQLSTATE of the first error the batch read in drain mode.

proc outcomes*(r: BatchRun): seq[Outcome] =
  ## Each statement's outcome, in the order of the batch's items, once
  ## `step` has returned `waitNone`.
  move(r.outcomes)
