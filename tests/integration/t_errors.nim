# SPDX-License-Identifier: Apache-2.0

## Server errors and notices carry every field the server sends, on every
## adapter (std/asyncdispatch, chronos and the blocking facade), on
## PostgreSQL 16 and 17, directly and through PgBouncer.
##
## test_server_error_carries_every_field. Five errors, each run as a batch
## and read from its outcome (`Outcome.error`), and the first again through
## `query`, whose `PgServerError` must carry the same fields:
## - a unique violation: the SQLSTATE, the severity in both forms, the
##   primary message, the detail, the schema, the table and the constraint,
##   and the server's source file, line and routine;
## - a check violation: the constraint, the table and the detail;
## - `RAISE EXCEPTION ... USING` with `ERRCODE`, `DETAIL`, `HINT`, `COLUMN`,
##   `CONSTRAINT`, `DATATYPE`, `TABLE` and `SCHEMA`: each of them, and the
##   context the PL/pgSQL block adds;
## - a syntax error in the statement: its position;
## - a syntax error in a function's dynamic `EXECUTE`: the internal query,
##   the internal position and the context.
## Each field is compared with the value the server sends for it, which
## the statement determines; the source file, line and routine, which
## depend on the server's build, must have their shapes (a `.c` file, a
## decimal line, a routine's name).
##
## test_notices_reach_the_handler_not_stderr. `RAISE NOTICE` and `RAISE
## WARNING`, each with a detail and a hint, run while the process's stderr
## (descriptor 2) goes to a file: a connection's `onNotice` receives both,
## with their severity, SQLSTATE, message, detail, hint and context, in the
## order sent; a connection without a handler counts both as dropped
## (`noticesDropped`); a pool's `onNotice` receives those of its
## connections; and the file stays empty, so libpq wrote nothing to stderr.
##
## Set-up: a table with a primary key and a named check constraint, and a
## function that runs a malformed statement through `EXECUTE`, in each
## cluster. The targets are each cluster directly (`session`) and through
## the PgBouncer instance that keeps named statements (`txPrepared`).
##
## Vacuity guards: for each adapter, every field of `ServerFields` is
## non-empty in at least one of the errors (`test_every_field_was_seen`),
## so no field is checked only for being empty; and each test counts the
## cases it ran, which must be all of them. A test that checks only the
## SQLSTATE and the message (`test_errors_keep_their_sqlstate`) shows that
## a faulty run still ran its batches.
##
## Falsifying mutations, each run by this program in a child process:
## - `FASTSTREAMS_PG_TEST_ERRORS=drop_fields` (only the severity, the
##   SQLSTATE and the primary message are read): the field test, the
##   vacuity guard and the notice test (which checks the detail) fail on
##   every adapter and target, while the SQLSTATE test passes.
## - `FASTSTREAMS_PG_TEST_ERRORS=notices_to_stderr` (libpq's default
##   notice receiver left in place, which writes to stderr): the notice
##   test fails on every adapter and target, while the field test passes.
##
## Stand-ins: none. Real PostgreSQL 16 and 17 servers and a real PgBouncer.

import std/[exitprocs, os, posix, strutils, tables, unittest]
import faststreams_pg/core/surface
import faststreams_pg/private/test_switches
import ../harness, ../helpers/faults
import ../conformance/[conformance_suite, adapter_asyncdispatch,
                       adapter_chronos, adapter_blocking]

const schema = [
  "CREATE TABLE errs_items (id int4 PRIMARY KEY, qty int4 NOT NULL " &
    "CONSTRAINT errs_qty_positive CHECK (qty > 0))",
  "CREATE FUNCTION errs_dynamic() RETURNS void LANGUAGE plpgsql AS $$\n" &
    "BEGIN\n  EXECUTE 'SELECT 1 FROM WHERE';\nEND\n$$"]

proc adapters(): seq[ConformanceAdapter] =
  @[asyncdispatchAdapter(), chronosAdapter(), blockingAdapter()]

type Tgt = object
  label, conninfo: string
  profile: PoolProfile

var nextId = 0

proc freshId(): int =
  inc nextId
  nextId

proc fieldsOf(f: ServerFields): seq[(string, string)] =
  for name, value in f.fieldPairs: result.add (name, value)

proc expect(failures: var seq[string]; what: string; got, want: string) =
  if got != want: failures.add what & ": got " & got.escape & ", want " &
      want.escape

proc onlyError(a: ConformanceAdapter; c: PgConnection;
               items: seq[BatchItem]): Outcome =
  ## The outcome of the last item of a batch, which must be its failure.
  let outs = a.runBatch(c, items)
  outs[^1]

proc sourceShape(failures: var seq[string]; f: ServerFields) =
  if not f.sourceFile.endsWith(".c"):
    failures.add "source file: " & f.sourceFile.escape
  if f.sourceLine.len == 0 or not f.sourceLine.allCharsInSet(Digits):
    failures.add "source line: " & f.sourceLine.escape
  if f.sourceRoutine.len == 0: failures.add "no source routine"

proc fieldCases(a: ConformanceAdapter; t: Tgt;
                seen: var CountTable[string]): seq[string] =
  ## The five errors of the module header; what was wrong, and every field
  ## each of them carried, into `seen`.
  let c = a.connect(t.conninfo, t.profile)
  defer: c.close()
  let insert = statement("INSERT INTO errs_items (id, qty) VALUES ($1, $2)",
                         [Int4Oid, Int4Oid])
  var errors: seq[ServerFields]
  # A unique violation.
  # The first row is committed on its own: a batch is one implicit
  # transaction, which its failure would roll back.
  let id = freshId()
  discard a.query(c, insert, @[param(id), param(1)])
  let unique = a.onlyError(c, @[item(insert, [param(id), param(1)])])
  let u = unique.error
  errors.add u
  result.expect("unique: sqlState", u.sqlState, "23505")
  result.expect("unique: outcome sqlState", unique.sqlState, "23505")
  result.expect("unique: severity", u.severity, "ERROR")
  result.expect("unique: non-localized severity", u.severityNonLocalized,
                "ERROR")
  result.expect("unique: message", u.message,
                "duplicate key value violates unique constraint " &
                "\"errs_items_pkey\"")
  result.expect("unique: detail", u.detail, "Key (id)=(" & $id &
                ") already exists.")
  result.expect("unique: schema", u.schemaName, "public")
  result.expect("unique: table", u.tableName, "errs_items")
  result.expect("unique: constraint", u.constraintName, "errs_items_pkey")
  result.expect("unique: hint", u.hint, "")
  result.expect("unique: position", u.position, "")
  result.sourceShape(u)
  try:
    discard a.query(c, insert, @[param(id), param(1)])
    result.add "query did not raise"
  except PgServerError as e:
    result.expect("query: sqlState", e.sqlState, "23505")
    if e.fields.fieldsOf != u.fieldsOf:
      result.add "query's PgServerError carries other fields: " & $e.fields
  # A check violation.
  let check = a.onlyError(c, @[item(insert, [param(freshId()), param(0)])]).error
  errors.add check
  result.expect("check: sqlState", check.sqlState, "23514")
  result.expect("check: constraint", check.constraintName,
                "errs_qty_positive")
  result.expect("check: table", check.tableName, "errs_items")
  result.expect("check: schema", check.schemaName, "public")
  if not check.detail.startsWith("Failing row contains ("):
    result.add "check: detail " & check.detail.escape
  # RAISE EXCEPTION ... USING every field it can set.
  let raised = a.onlyError(c, @[item(Statement(sql: "DO $$ BEGIN " &
      "RAISE EXCEPTION 'raised by the test' USING ERRCODE = '22023', " &
      "DETAIL = 'the detail', HINT = 'the hint', COLUMN = 'the_column', " &
      "CONSTRAINT = 'the_constraint', DATATYPE = 'the_type', " &
      "TABLE = 'the_table', SCHEMA = 'the_schema'; END $$"))]).error
  errors.add raised
  for (what, got, want) in [
      ("sqlState", raised.sqlState, "22023"),
      ("message", raised.message, "raised by the test"),
      ("detail", raised.detail, "the detail"),
      ("hint", raised.hint, "the hint"),
      ("column", raised.columnName, "the_column"),
      ("constraint", raised.constraintName, "the_constraint"),
      ("datatype", raised.dataTypeName, "the_type"),
      ("table", raised.tableName, "the_table"),
      ("schema", raised.schemaName, "the_schema"),
      ("context", raised.context,
       "PL/pgSQL function inline_code_block line 1 at RAISE")]:
    result.expect("raise: " & what, got, want)
  # A syntax error in the statement, refused in its Parse.
  let syntax = a.onlyError(c, @[item(statement("SELECT 1 FROM WHERE"))]).error
  errors.add syntax
  result.expect("syntax: sqlState", syntax.sqlState, "42601")
  result.expect("syntax: message", syntax.message,
                "syntax error at or near \"WHERE\"")
  result.expect("syntax: position", syntax.position, "15")
  # A syntax error inside a function's dynamic EXECUTE.
  let dynamic = a.onlyError(c, @[item(statement(
      "SELECT errs_dynamic()"))]).error
  errors.add dynamic
  result.expect("dynamic: sqlState", dynamic.sqlState, "42601")
  result.expect("dynamic: internal query", dynamic.internalQuery,
                "SELECT 1 FROM WHERE")
  result.expect("dynamic: internal position", dynamic.internalPosition, "15")
  result.expect("dynamic: position", dynamic.position, "")
  result.expect("dynamic: context", dynamic.context,
                "PL/pgSQL function errs_dynamic() line 3 at EXECUTE")
  for f in errors:
    for (name, value) in f.fieldsOf:
      if value.len > 0: seen.inc name

proc sqlStateCase(a: ConformanceAdapter; t: Tgt): seq[string] =
  ## Only what the library carried before every field: the SQLSTATE and
  ## libpq's message.
  let c = a.connect(t.conninfo, t.profile)
  defer: c.close()
  let o = a.onlyError(c, @[item(statement("SELECT 1 / 0"))])
  result.expect("sqlState", o.sqlState, "22012")
  if "division by zero" notin o.message: result.add "message " & o.message

# Notices

const noticeBlock = "DO $$ BEGIN " &
  "RAISE NOTICE 'the notice' USING DETAIL = 'notice detail', " &
  "HINT = 'notice hint'; " &
  "RAISE WARNING 'the warning' USING DETAIL = 'warning detail', " &
  "HINT = 'warning hint'; END $$"

proc capturingStderr(scratch: string; body: proc ()): string =
  ## Runs `body` with descriptor 2 going to a file, and returns what was
  ## written to it.
  let path = scratch / "stderr.txt"
  let file = posix.open(path.cstring, O_WRONLY or O_CREAT or O_TRUNC, 0o600)
  doAssert file >= 0
  flushFile(stderr)
  let saved = dup(2)
  doAssert dup2(file, 2) >= 0
  discard posix.close(file)
  try:
    body()
  finally:
    flushFile(stderr)
    discard dup2(saved, 2)
    discard posix.close(saved)
  readFile(path)

proc checkNotices(failures: var seq[string]; got: seq[ServerFields]) =
  if got.len != 2:
    failures.add "the handler received " & $got.len & " notices: " & $got
    return
  let (n, w) = (got[0], got[1])
  for (what, value, want) in [
      ("notice: severity", n.severity, "NOTICE"),
      ("notice: non-localized severity", n.severityNonLocalized, "NOTICE"),
      ("notice: sqlState", n.sqlState, "00000"),
      ("notice: message", n.message, "the notice"),
      ("notice: detail", n.detail, "notice detail"),
      ("notice: hint", n.hint, "notice hint"),
      ("notice: context", n.context,
       "PL/pgSQL function inline_code_block line 1 at RAISE"),
      ("warning: severity", w.severity, "WARNING"),
      ("warning: sqlState", w.sqlState, "01000"),
      ("warning: message", w.message, "the warning"),
      ("warning: detail", w.detail, "warning detail"),
      ("warning: hint", w.hint, "warning hint")]:
    failures.expect(what, value, want)

proc noticeCase(a: ConformanceAdapter; t: Tgt; scratch: string): seq[string] =
  var failures: seq[string]
  let written = capturingStderr(scratch, proc () =
    # A connection with a handler.
    var got: seq[ServerFields]
    let c = a.connect(t.conninfo, t.profile)
    try:
      c.onNotice = proc (n: ServerFields) {.gcsafe.} =
        {.cast(gcsafe).}: got.add n
      discard a.exec(c, noticeBlock)
      failures.checkNotices(got)
    finally:
      c.close()
    # A connection without one: counted, dropped.
    let d = a.connect(t.conninfo, t.profile)
    try:
      discard a.exec(d, noticeBlock)
      if d.noticesDropped != 2:
        failures.add "dropped notices counted: " & $d.noticesDropped
    finally:
      d.close()
    # A pool's handler, given to its connections.
    var pooled: seq[ServerFields]
    let p = a.newPoolWith("notices", t.conninfo, t.profile, 1, PoolOptions(
        onNotice: proc (n: ServerFields) {.gcsafe.} =
      {.cast(gcsafe).}: pooled.add n))
    try:
      a.start(p)
      let pc = a.acquire(p)
      try:
        discard a.exec(pc, noticeBlock)
      finally:
        a.release(p, pc)
      failures.checkNotices(pooled)
      if p.stats.noticesDropped != 0:
        failures.add "the pool dropped " & $p.stats.noticesDropped
    finally:
      p.close())
  if written.len > 0: failures.add "stderr received: " & written.escape
  failures

# The run

recordResultsIfChild()

var h = startHarness()
var targetNames: seq[string]
try:
  let setUp = asyncdispatchAdapter()
  var targets: seq[Tgt]
  for c in h.clusters:
    let su = setUp.connect(h.target(c, unixSocket), session)
    for ddl in schema: discard setUp.exec(su, ddl)
    su.close()
    targets.add Tgt(label: "PostgreSQL " & $c.major & ", session directly",
                    conninfo: h.target(c, unixSocket), profile: session)
    targets.add Tgt(label: "PostgreSQL " & $c.major &
                    ", txPrepared through PgBouncer tx256",
                    conninfo: h.target(h.bouncer("tx256"),
                                       poolDatabase(c.major), unixSocket),
                    profile: txPrepared)
  let scratch = h.runDir / "t_errors"
  createDir(scratch)
  for a in adapters():
    var seen = initCountTable[string]()
    var ran = 0
    suite "t_errors: " & a.name:
      for t in targets:
        test "test_server_error_carries_every_field: " & a.name & ", " &
            t.label:
          let failures = fieldCases(a, t, seen)
          inc ran
          for f in failures: checkpoint f
          check failures.len == 0
        test "test_errors_keep_their_sqlstate: " & a.name & ", " & t.label:
          let failures = sqlStateCase(a, t)
          for f in failures: checkpoint f
          check failures.len == 0
        test "test_notices_reach_the_handler_not_stderr: " & a.name & ", " &
            t.label:
          let failures = noticeCase(a, t, scratch)
          for f in failures: checkpoint f
          check failures.len == 0
      test "test_every_field_was_seen: " & a.name:
        check ran == targets.len
        for name, _ in ServerFields().fieldPairs:
          checkpoint "the field " & name
          check seen[name] > 0
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  let labels = block:
    var r: seq[string]
    for major in [16, 17]:
      r.add "PostgreSQL " & $major & ", session directly"
      r.add "PostgreSQL " & $major & ", txPrepared through PgBouncer tx256"
    r
  proc named(test: string): seq[string] =
    for a in adapters():
      for l in labels: result.add test & ": " & a.name & ", " & l
  let vacuity = block:
    var r: seq[string]
    for a in adapters(): r.add "test_every_field_was_seen: " & a.name
    r
  type Fault = object
    value: string
    mustFail, mustPass: seq[string]
  let faults = [
    Fault(value: "drop_fields",
          mustFail: named("test_server_error_carries_every_field") & vacuity &
                    named("test_notices_reach_the_handler_not_stderr"),
          mustPass: named("test_errors_keep_their_sqlstate")),
    Fault(value: "notices_to_stderr",
          mustFail: named("test_notices_reach_the_handler_not_stderr"),
          mustPass: named("test_server_error_carries_every_field") & vacuity &
                    named("test_errors_keep_their_sqlstate"))]
  for fault in faults:
    let label = errorsSwitch & "=" & fault.value
    suite "t_errors: falsifying mutation " & label:
      let run = runChild([(errorsSwitch, fault.value)])
      test "the run with " & label & " reported its tests":
        checkpoint run.report
        check run.results.len > 0
      for name in fault.mustFail:
        test "killed by " & label & ": " & name:
          check run.results.hasKey(name)
          check not run.results.getOrDefault(name, true)
      for name in fault.mustPass:
        test "still passes under " & label & ": " & name:
          check run.results.getOrDefault(name, false)
