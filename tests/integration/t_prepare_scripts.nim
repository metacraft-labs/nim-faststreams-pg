# SPDX-License-Identifier: Apache-2.0

## PREPARE files and scripts on every adapter (std/asyncdispatch, chronos and
## the blocking facade), on PostgreSQL 16 and 17.
##
## test_prepare_file_runs_through_a_transaction_pool. A generic file of
## three `PREPARE` statements is read (`parsePrepareScript`), each body
## checked to be the file's text byte for byte, and imported at the
## protocol level (`toStatement`). Through PgBouncer with
## `max_prepared_statements` (`txPrepared`), the three run in a transaction
## and return their rows; then other clients hold transactions open until
## the same client's next transaction lands on another server connection
## (`pg_backend_pid()` differs), where the three run again and return the
## same rows, which PgBouncer prepares there again. A file holding a
## statement other than `PREPARE` is refused.
##
## Negative control (test_sql_prepare_does_not_survive_a_move): the same
## file run in SQL, as a script inside a transaction on one server
## connection, and then run by name (`EXECUTE`) in a transaction that
## another client's open transaction has moved to another server
## connection, fails with 26000 (no such prepared statement): which is why
## the protocol-level import exists.
##
## test_external_statement_refused_on_transaction_profiles. `external(name)`
## raises `PgUsageError`, without a SQLSTATE, on `txPrepared` and
## `txUnnamed`, and the connection then runs its next batch, so nothing of
## the refused batch was sent (a statement sent and refused by the server
## would have been an outcome, not an exception). On `session`, after the
## file ran as a script in the pool's on-connect hook, it returns the
## statement's rows, and the library records no statement of its own for
## it.
##
## test_script_runs_by_the_simple_protocol. A script of several statements
## creates a table and fills it (`session`); one that fails part-way raises
## `PgServerError` with the failing statement's fields, and the connection
## runs its next batch in pipeline mode; on each profile.
##
## Set-up: a table of three rows in each cluster. Targets: each cluster
## directly (`session`), and through PgBouncer `tx256` (`txPrepared`) and
## `tx0` (`txUnnamed`).
##
## Vacuity guards: the import test fails unless the two transactions
## really ran on different server connections, which it reads from the
## server; and the negative control shows that the move is what breaks an
## SQL `PREPARE`, since the same transaction pool runs the imported
## statements after the same move.
##
## Falsifying mutations, each run by this program in a child process:
## - `FASTSTREAMS_PG_TEST_STATEMENTS=external_anywhere` (an external
##   statement sent on every profile): the external test fails on the two
##   transaction profiles of every adapter, while the import test passes.
## - `FASTSTREAMS_PG_TEST_STATEMENTS=body_normalized` (the bodies' white
##   space folded): the import test fails, while the script test passes.
## - `FASTSTREAMS_PG_TEST_STATEMENTS=script_in_pipeline` (a script sent
##   without leaving pipeline mode): the script test fails, while the import
##   test passes.
##
## Stand-ins: none. Real PostgreSQL 16 and 17 servers and real PgBouncer
## instances.

import std/[exitprocs, strutils, tables, unittest]
import faststreams_pg/core/surface
import faststreams_pg/private/test_switches
import ../harness, ../helpers/faults
import ../conformance/[conformance_suite, adapter_asyncdispatch,
                       adapter_chronos, adapter_blocking]

const
  schema = ["CREATE TABLE ps_items (id int8 PRIMARY KEY, label text, " &
             "qty int4)", "INSERT INTO ps_items VALUES (1, 'one', 5), " &
             "(2, 'two', 10), (3, 'three', 15)"]
    ## Run statement by statement, not as a script, so that a fault in
    ## scripts reaches the tests rather than the set-up.
  prepareFile = """-- A generic PREPARE file.

-- Reads one item's label.
PREPARE ps_read_item (int8) AS
  SELECT label FROM ps_items WHERE id = $1;
-- Counts the items above a quantity.
PREPARE ps_count_above (int4) AS SELECT count(*)::text
  FROM ps_items WHERE qty > $1;
-- Every label; a semicolon in a literal.
PREPARE ps_labels AS SELECT string_agg(label, '; ' ORDER BY id) FROM ps_items;
"""
  expectedBodies = [
    "SELECT label FROM ps_items WHERE id = $1",
    "SELECT count(*)::text\n  FROM ps_items WHERE qty > $1",
    "SELECT string_agg(label, '; ' ORDER BY id) FROM ps_items"]

proc adapters(): seq[ConformanceAdapter] =
  @[asyncdispatchAdapter(), chronosAdapter(), blockingAdapter()]

type Failures = seq[string]

proc verify(f: var Failures; what: string; ok: bool; got = "") =
  if not ok: f.add(if got.len > 0: what & ": got " & got else: what)

proc value(o: Outcome): string =
  if o.ok and o.result.rows.len > 0: o.result.rows[0].values[0].get("NULL")
  else: "(" & o.sqlState & " " & o.message & ")"

proc pidOf(a: ConformanceAdapter; c: PgConnection;
           middle: seq[BatchItem]): (string, seq[Outcome]) =
  ## Runs `middle` in a transaction with `pg_backend_pid()`, on `c`.
  let outs = a.runBatch(c, @[item(Statement(sql: "BEGIN"))] & middle &
      @[item(Statement(sql: "SELECT pg_backend_pid()::text")),
        item(Statement(sql: "COMMIT"))])
  (outs[^2].value, outs[1 .. ^3])

proc importCase(a: ConformanceAdapter; target: string): Failures =
  let decls = parsePrepareScript(prepareFile)
  result.verify("three declarations", decls.len == 3, $decls.len)
  if decls.len != 3: return
  for i, d in decls:
    result.verify("body " & d.name & " is the file's text",
                  d.body == expectedBodies[i] and
                  prepareFile.find(d.body) >= 0, d.body.escape)
  let stmts = @[decls[0].toStatement, decls[1].toStatement,
                decls[2].toStatement]
  # Types by name need a pool to resolve them; here the import is shown
  # with the OIDs written out, which the pool's own test resolves
  # (t_catalog.nim).
  var typed = stmts
  typed[0].paramTypes = @[Int8Oid]
  typed[1].paramTypes = @[Int4Oid]
  let middle = @[item(typed[0], [param(2)]), item(typed[1], [param(7)]),
                 item(typed[2])]
  let c = a.connect(target, txPrepared)
  var holders: seq[PgConnection]
  try:
    let (first, outs1) = a.pidOf(c, middle)
    result.verify("first transaction's rows",
                  outs1.len == 3 and outs1[0].value == "two" and
                  outs1[1].value == "2" and
                  outs1[2].value == "one; two; three",
                  $outs1.len & " " & (if outs1.len == 3: outs1[0].value &
                  " " & outs1[1].value & " " & outs1[2].value else: ""))
    var moved = false
    for attempt in 1 .. 4:
      let h = a.connect(target, txPrepared)
      holders.add h
      discard a.runBatch(h, @[item(Statement(sql: "BEGIN")),
                              item(Statement(sql: "SELECT 1"))])
      let (second, outs2) = a.pidOf(c, middle)
      if second == first: continue
      moved = true
      result.verify("after the move, the same rows",
                    outs2.len == 3 and outs2[0].value == "two" and
                    outs2[1].value == "2" and
                    outs2[2].value == "one; two; three",
                    (if outs2.len == 3: outs2[0].value & " " &
                     outs2[1].value & " " & outs2[2].value else: $outs2.len))
      break
    result.verify("the second transaction moved to another server connection",
                  moved)
  finally:
    for h in holders: h.close()
    c.close()
  try:
    discard parsePrepareScript(prepareFile & "DELETE FROM ps_items;\n")
    result.add "a file with a DELETE was not refused"
  except PgUsageError:
    discard

proc negativeControl(a: ConformanceAdapter; target: string): Failures =
  let c = a.connect(target, txPrepared)
  var holders: seq[PgConnection]
  try:
    # The file prepared in SQL, on the server connection this open
    # transaction holds.
    a.runScript(c, "BEGIN; " & prepareFile)
    let outs = a.runBatch(c, @[item(Statement(
        sql: "SELECT pg_backend_pid()::text")), item(Statement(sql: "COMMIT"))])
    let prepared = outs[0].value
    # Hold that server connection, so the next transaction runs elsewhere.
    var held = false
    for attempt in 1 .. 4:
      let h = a.connect(target, txPrepared)
      holders.add h
      let ho = a.runBatch(h, @[item(Statement(sql: "BEGIN")), item(Statement(
          sql: "SELECT pg_backend_pid()::text"))])
      if ho[1].value == prepared:
        held = true
        break
    result.verify("another client holds the server connection that ran " &
                  "the script", held)
    let run = a.runBatch(c, @[item(Statement(sql: "BEGIN")),
                              item(Statement(sql: "EXECUTE ps_read_item(1)")),
                              item(Statement(sql: "COMMIT"))])
    result.verify("run by name elsewhere, it is unknown: 26000",
                  not run[1].ok and run[1].sqlState == "26000",
                  run[1].value)
  finally:
    for h in holders: h.close()
    c.close()

proc externalCase(a: ConformanceAdapter; target: string;
                  profile: PoolProfile): Failures =
  if profile == session:
    # The pool's on-connect hook runs the file as a script on every new
    # connection, which then runs its statements by name.
    let p = a.newPoolWith("external", target, session, 1, PoolOptions(
        hookScript: prepareFile))
    try:
      a.start(p)
      let c = a.acquire(p)
      try:
        let outs = a.runBatch(c, @[item(external("ps_read_item"),
                                        [param(3)]),
                                   item(external("ps_labels"))])
        result.verify("the external statements' rows", outs.len == 2 and
                      outs[0].value == "three" and
                      outs[1].value == "one; two; three",
                      (if outs.len == 2: outs[0].value & " " & outs[1].value
                        else: ""))
        result.verify("the library records none of its own",
                      c.preparedNames.len == 0, $c.preparedNames)
      finally:
        a.release(p, c)
    finally:
      p.close()
    return
  let c = a.connect(target, profile)
  try:
    try:
      discard a.runBatch(c, @[item(external("ps_read_item"), [param(3)])])
      result.add "the external statement was not refused"
    except PgUsageError as e:
      result.verify("refused without a SQLSTATE", e.sqlState == "",
                    e.sqlState)
    let next = a.runBatch(c, @[item(Statement(sql: "SELECT 'next'"))])
    result.verify("the connection runs its next batch",
                  next.len == 1 and next[0].value == "next")
  finally:
    c.close()

var scriptTables = 0

proc scriptCase(a: ConformanceAdapter; target: string;
                profile: PoolProfile): Failures =
  let c = a.connect(target, profile)
  try:
    if profile == session:
      inc scriptTables
      let t = "ps_script_" & a.name & "_" & $scriptTables
      a.runScript(c, "CREATE TABLE " & t & " (x int4); INSERT INTO " & t &
                  " VALUES (1); INSERT INTO " & t & " VALUES (2)")
      let n = a.runBatch(c, @[item(Statement(
          sql: "SELECT count(*)::text FROM " & t))])
      result.verify("every statement of the script ran", n[0].value == "2",
                    n[0].value)
    try:
      a.runScript(c, "SELECT 1; SELECT 2; SELECT 1 / 0; SELECT 3")
      result.add "a failing script did not raise"
    except PgServerError as e:
      result.verify("its error's SQLSTATE", e.sqlState == "22012", e.sqlState)
      result.verify("and fields", e.fields.message == "division by zero" and
                    e.fields.sourceRoutine.len > 0, $e.fields)
    let next = a.runBatch(c, @[item(statement("SELECT $1::text || 'x'",
                                              [TextOid]), [param("pipe")]),
                               item(Statement(sql: "SELECT 2"))])
    result.verify("the next batch runs in pipeline mode", next.len == 2 and
                  next[0].value == "pipex" and next[1].value == "2",
                  (if next.len == 2: next[0].value & " " & next[1].value
                    else: $next.len))
  finally:
    c.close()

# The run

recordResultsIfChild()

proc label(major: int; profile: PoolProfile): string =
  "PostgreSQL " & $major & ", " & $profile

var h = startHarness()
try:
  let setUp = asyncdispatchAdapter()
  for cl in h.clusters:
    let su = setUp.connect(h.target(cl, unixSocket), session)
    for ddl in schema: discard setUp.exec(su, ddl)
    su.close()
  for a in adapters():
    suite "t_prepare_scripts: " & a.name:
      for cl in h.clusters:
        let direct = h.target(cl, unixSocket)
        let tx256 = h.target(h.bouncer("tx256"), poolDatabase(cl.major),
                             unixSocket)
        let tx0 = h.target(h.bouncer("tx0"), poolDatabase(cl.major),
                           unixSocket)
        for (name, run) in [
            ("test_prepare_file_runs_through_a_transaction_pool: " & a.name &
             ", " & label(cl.major, txPrepared),
             proc (): Failures = importCase(a, tx256)),
            ("test_sql_prepare_does_not_survive_a_move: " & a.name & ", " &
             label(cl.major, txPrepared),
             proc (): Failures = negativeControl(a, tx256))]:
          test name:
            let failures = run()
            for f in failures: checkpoint f
            check failures.len == 0
        for (target, profile) in [(direct, session), (tx256, txPrepared),
                                  (tx0, txUnnamed)]:
          test "test_external_statement_refused_on_transaction_profiles: " &
              a.name & ", " & label(cl.major, profile):
            let failures = externalCase(a, target, profile)
            for f in failures: checkpoint f
            check failures.len == 0
          test "test_script_runs_by_the_simple_protocol: " & a.name & ", " &
              label(cl.major, profile):
            let failures = scriptCase(a, target, profile)
            for f in failures: checkpoint f
            check failures.len == 0
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  proc named(test: string; profiles: openArray[PoolProfile]): seq[string] =
    for a in adapters():
      for major in [16, 17]:
        for p in profiles: result.add test & ": " & a.name & ", " &
            label(major, p)
  let importTests = named("test_prepare_file_runs_through_a_transaction_pool",
                          [txPrepared])
  let scriptTests = named("test_script_runs_by_the_simple_protocol",
                          [session, txPrepared, txUnnamed])
  let faults = [
    ("external_anywhere",
     named("test_external_statement_refused_on_transaction_profiles",
           [txPrepared, txUnnamed]), importTests),
    ("body_normalized", importTests, scriptTests),
    ("script_in_pipeline", scriptTests, importTests)]
  for (value, mustFail, mustPass) in faults:
    let lbl = statementsSwitch & "=" & value
    suite "t_prepare_scripts: falsifying mutation " & lbl:
      let run = runChild([(statementsSwitch, value)], timeoutMs = 300_000)
      test "the run with " & lbl & " reported its tests":
        checkpoint run.report
        check run.results.len > 0
      for name in mustFail:
        test "killed by " & lbl & ": " & name:
          check run.results.hasKey(name)
          check not run.results.getOrDefault(name, true)
      for name in mustPass:
        test "still passes under " & lbl & ": " & name:
          check run.results.getOrDefault(name, false)
