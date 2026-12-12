# SPDX-License-Identifier: Apache-2.0

## Statement catalogs and parameter types given by name, on every adapter
## (std/asyncdispatch, chronos and the blocking facade), on PostgreSQL 16
## and 17, directly (`session`) and through PgBouncer (`txPrepared`).
##
## test_statement_outside_the_catalog_is_refused_before_sending. A pool is
## given a catalog of two statements typed by name (an `INSERT` and a count).
## On one of its connections an `INSERT` outside the catalog raises
## `PgUsageError`, without a SQLSTATE, and the table holds no row of it;
## the catalog's own `INSERT`, between a `BEGIN` and a `COMMIT` that only
## control the transaction, inserts its row (the vacuity guard: the same
## insertion through the catalog's statement is not refused); and a script,
## which no catalog holds, is refused too.
##
## test_type_names_resolve_in_the_self_test. The catalog's type names are
## resolved when the pool starts, so its statements run with the right
## types: `int8` and `text` reach the server as those types
## (`pg_typeof`). A pool whose catalog names a type that does not exist
## fails its start with `PgPoolRefused` naming it. A statement typed by
## name on a connection no pool opened is refused with `PgUsageError`.
##
## Set-up: a table in each cluster; each case uses a tag of its own.
##
## Falsifying mutation, run by this program in a child process:
## `FASTSTREAMS_PG_TEST_STATEMENTS=catalog_unchecked` (no catalog checked):
## the catalog test fails on every adapter and target, while the type
## names test passes.
##
## Stand-ins: none. Real PostgreSQL 16 and 17 servers and a real PgBouncer.

import std/[exitprocs, strutils, tables, unittest]
import faststreams_pg/core/surface
import faststreams_pg/private/test_switches
import ../harness, ../helpers/faults
import ../conformance/[conformance_suite, adapter_asyncdispatch,
                       adapter_chronos, adapter_blocking]

const schema = "CREATE TABLE cat_items (id int8, tag text)"

let
  insertStmt = statement("INSERT INTO cat_items (id, tag) VALUES ($1, $2)",
                         ["int8", "text"])
  countStmt = statement("SELECT count(*)::text FROM cat_items WHERE tag = $1",
                        ["text"])
  typesStmt = statement("SELECT pg_typeof($1)::text || ' ' || " &
                        "pg_typeof($2)::text", ["int8", "text"])
  outside = statement("INSERT INTO cat_items (tag, id) VALUES ($2, $1)",
                      [Int8Oid, TextOid])

proc adapters(): seq[ConformanceAdapter] =
  @[asyncdispatchAdapter(), chronosAdapter(), blockingAdapter()]

type Failures = seq[string]

proc verify(f: var Failures; what: string; ok: bool; got = "") =
  if not ok: f.add(if got.len > 0: what & ": got " & got else: what)

proc value(o: Outcome): string =
  if o.ok and o.result.rows.len > 0: o.result.rows[0].values[0].get("NULL")
  else: "(" & o.sqlState & " " & o.message & ")"

var tags = 0

proc catalogCase(a: ConformanceAdapter; target: string;
                 profile: PoolProfile): Failures =
  inc tags
  let tag = "tag-" & a.name & "-" & $tags
  let p = a.newPoolWith("catalog", target, profile, 1, PoolOptions(
      catalog: @[insertStmt, countStmt, typesStmt]))
  try:
    a.start(p)
    let c = a.acquire(p)
    try:
      try:
        discard a.runBatch(c, @[item(outside, [param(1), param(tag)])])
        result.add "an INSERT outside the catalog was not refused"
      except PgUsageError as e:
        result.verify("refused without a SQLSTATE", e.sqlState == "",
                      e.sqlState)
      let none = a.runBatch(c, @[item(countStmt, [param(tag)])])
      result.verify("the table holds no row of it", none[0].value == "0",
                    none[0].value)
      let ins = a.runBatch(c, @[item(Statement(sql: "BEGIN")),
                                item(insertStmt, [param(2), param(tag)]),
                                item(Statement(sql: "COMMIT"))])
      result.verify("the catalog's INSERT runs, between BEGIN and COMMIT",
                    ins.len == 3 and ins[1].ok and
                    ins[1].result.rowsAffected == 1,
                    (if ins.len == 3: ins[1].value else: $ins.len))
      let one = a.runBatch(c, @[item(countStmt, [param(tag)])])
      result.verify("its row is there", one[0].value == "1", one[0].value)
      try:
        a.runScript(c, "SELECT 1")
        result.add "a script was not refused"
      except PgUsageError:
        discard
    finally:
      a.release(p, c)
  finally:
    p.close()

proc typeNamesCase(a: ConformanceAdapter; target: string;
                   profile: PoolProfile): Failures =
  let p = a.newPoolWith("types", target, profile, 1, PoolOptions(
      catalog: @[typesStmt]))
  try:
    a.start(p)
    let c = a.acquire(p)
    try:
      let r = a.runBatch(c, @[item(typesStmt, [param(7), param("x")])])
      result.verify("the types reach the server", r[0].value ==
                    "bigint text", r[0].value)
    finally:
      a.release(p, c)
  finally:
    p.close()
  let bad = a.newPoolWith("unknown-type", target, profile, 1, PoolOptions(
      catalog: @[statement("SELECT $1", ["no_such_type_here"])]))
  try:
    a.start(bad)
    result.add "a pool whose catalog names an unknown type started"
  except PgPoolRefused as e:
    result.verify("its refusal names the type", "no_such_type_here" in e.msg,
                  e.msg)
  finally:
    bad.close()
  let c = a.connect(target, profile)
  try:
    discard a.runBatch(c, @[item(typesStmt, [param(7), param("x")])])
    result.add "a statement typed by name ran without a pool"
  except PgUsageError:
    discard
  finally:
    c.close()

recordResultsIfChild()

proc label(major: int; profile: PoolProfile): string =
  "PostgreSQL " & $major & ", " & $profile

var h = startHarness()
try:
  let setUp = asyncdispatchAdapter()
  for cl in h.clusters:
    let su = setUp.connect(h.target(cl, unixSocket), session)
    discard setUp.exec(su, schema)
    su.close()
  for a in adapters():
    suite "t_catalog: " & a.name:
      for cl in h.clusters:
        for (target, profile) in [
            (h.target(cl, unixSocket), session),
            (h.target(h.bouncer("tx256"), poolDatabase(cl.major), unixSocket),
             txPrepared)]:
          test "test_statement_outside_the_catalog_is_refused_before_sending: " &
              a.name & ", " & label(cl.major, profile):
            let failures = catalogCase(a, target, profile)
            for f in failures: checkpoint f
            check failures.len == 0
          test "test_type_names_resolve_in_the_self_test: " & a.name & ", " &
              label(cl.major, profile):
            let failures = typeNamesCase(a, target, profile)
            for f in failures: checkpoint f
            check failures.len == 0
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  proc named(test: string): seq[string] =
    for a in adapters():
      for major in [16, 17]:
        for p in [session, txPrepared]:
          result.add test & ": " & a.name & ", " & label(major, p)
  let lbl = statementsSwitch & "=catalog_unchecked"
  suite "t_catalog: falsifying mutation " & lbl:
    let run = runChild([(statementsSwitch, "catalog_unchecked")])
    test "the run with " & lbl & " reported its tests":
      checkpoint run.report
      check run.results.len > 0
    for name in named(
        "test_statement_outside_the_catalog_is_refused_before_sending"):
      test "killed by " & lbl & ": " & name:
        check run.results.hasKey(name)
        check not run.results.getOrDefault(name, true)
    for name in named("test_type_names_resolve_in_the_self_test"):
      test "still passes under " & lbl & ": " & name:
        check run.results.getOrDefault(name, false)
