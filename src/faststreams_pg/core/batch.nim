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

import std/[strutils, tables]
import ../private/libpq
import ./[types, connection]
when defined(faststreamsPgTestSwitches):
  import ../private/test_switches

type
  CommandKind = enum ckQuery, ckPrepare, ckClose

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
  of ckQuery:
    if c.profile == txUnnamed or cmd.stmt.name.len == 0:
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
  for i, it in items:
    var stmt = it.stmt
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

proc beginBatch*(c: PgConnection; items: seq[BatchItem]): BatchRun =
  ## Queues the batch's statements and a single Sync on `c`, which it marks
  ## busy until the batch ends. Nothing is sent yet: the first `step`
  ## flushes. Raises `PgConnectionError`, 08003 when the connection is
  ## closed and 08006 when libpq cannot queue a command (the connection is
  ## then broken); and `PgUsageError`, before anything is queued, when
  ## another operation is using the connection.
  if c.libpqConn.isNil or c.broken:
    raise connectionError("the connection is closed", "08003")
  if c.busy:
    raise usageError("the connection is in use by another operation")
  c.busy = true
  var queued = false
  try:
    let r = BatchRun(c: c, outcomes: newSeq[Outcome](items.len),
                     parseFailed: newSeq[bool](items.len), phase: bpFlush)
    when defined(faststreamsPgTestSwitches):
      r.fault = switchValue(prepareSwitch)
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
  ## One result of the command being read, into its outcome.
  template cmd: untyped = r.commands[r.ci]
  let st = PQresultStatus(res)
  case st
  of PGRES_SINGLE_TUPLE:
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
      cmd.onRow(borrowedRow(view, 0))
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
    r.outcome.sqlState = $PQresultErrorField(res, PG_DIAG_SQLSTATE)
    r.outcome.message = ($PQresultErrorMessage(res)).strip
    if r.firstError.len == 0: r.firstError = r.outcome.sqlState
    PQclear(res)
  of PGRES_PIPELINE_SYNC:
    PQclear(res)
    raise r.c.lost("the server answered the sync before the batch's commands")
  else:
    PQclear(res)
    raise r.c.lost("unexpected result status " & $st)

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
  of ckClose:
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
    of ckClose:
      when defined(faststreamsPgTestSwitches):
        # The fault `evict_early`: an evicted statement is forgotten even
        # when the server did not run its Close.
        if r.fault == "evict_early": continue
      # The server still holds the statement, now the most recently used.
      c.preparedSet[cmd.stmt.name] = true
    of ckQuery:
      discard

proc advance(r: BatchRun; readable: bool): Need =
  let c = r.c
  let conn = c.libpqConn
  # What arrived while the batch waited: read before anything else.
  if readable: c.consume()
  while true:
    case r.phase
    of bpFlush:
      # Push out everything libpq has queued, reading meanwhile (module
      # header, BATCHES): otherwise the server and the client could each
      # wait for the other to read.
      let flushed = PQflush(conn)
      if flushed < 0: raise c.lost("sending to the server failed")
      if flushed > 0:
        return c.waitOn(waitReadWrite)
      r.phase = bpResults
    of bpResults:
      # Each command's results, in order, until libpq returns NULL after
      # them.
      if r.ci >= r.commands.len:
        r.phase = bpSync
        continue
      if not r.entered:
        if r.commands[r.ci].onRow != nil:
          discard PQsetSingleRowMode(conn)
        r.outcome = Outcome(ok: true)
        r.any = false
        r.entered = true
      if PQisBusy(conn) == 1:
        return c.waitOn(waitRead)
      let res = PQgetResult(conn)
      if res.isNil:
        if r.any: r.finishCommand()
        continue
      r.any = true
      r.process(res)
    of bpSync:
      # The batch ends with the result of its Sync.
      if PQisBusy(conn) == 1:
        return c.waitOn(waitRead)
      let res = PQgetResult(conn)
      if res.isNil: continue
      let st = PQresultStatus(res)
      PQclear(res)
      if st != PGRES_PIPELINE_SYNC:
        raise c.lost("unexpected result before the sync: " & $st)
      r.undo()
      c.dispatchNotifications()
      r.phase = bpDone
    of bpDone:
      return Need(wait: waitNone, fd: PQsocket(conn))

proc step*(r: BatchRun; readable: bool): Need =
  ## Goes on with the batch as far as it can without waiting, and returns
  ## what it needs next; `waitNone` once every outcome is in (`outcomes`).
  ## `readable` says that the socket became readable since the last step:
  ## what arrived is read first. Raises `PgConnectionError` (08006, the
  ## connection is then broken) when the connection fails, and whatever a
  ## row callback or a notification handler raises; the connection is no
  ## longer busy once the batch has ended or raised. A step that finds that
  ## libpq has closed the socket removes the adapter's hold on it before it
  ## returns or raises (core/connection.nim, THE ADAPTER'S HOLD ON THE
  ## SOCKET).
  var returned = false
  try:
    result = r.advance(readable)
    returned = true
  finally:
    r.c.followSocket()
    if not returned or result.wait == waitNone: r.c.busy = false

proc abandon*(r: BatchRun) =
  ## The adapter stops waiting for the batch before it ended, between two
  ## steps: its caller's future was cancelled, or the adapter could not wait
  ## for the socket. The server may still be running the batch's statements,
  ## and what it sends for them must never reach the connection's next batch
  ## as that batch's results (core/connection.nim). The library does not yet
  ## cancel a batch on the server and read the rest of it, so the connection
  ## is closed: it is not used again, and its pool replaces it on release.
  ## Does nothing once the batch has ended.
  if r.phase == bpDone: return
  r.phase = bpDone
  r.c.busy = false
  r.c.closeConnection()

proc outcomes*(r: BatchRun): seq[Outcome] =
  ## Each statement's outcome, in the order of the batch's items, once
  ## `step` has returned `waitNone`.
  move(r.outcomes)
