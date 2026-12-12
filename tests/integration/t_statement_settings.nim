# SPDX-License-Identifier: Apache-2.0

## test_statement_setting_holds_for_its_transaction_only: a statement's
## settings (`withSettings`) on every adapter (std/asyncdispatch, chronos
## and the blocking facade), on PostgreSQL 16 and 17.
##
## On a `session` connection, a primary-key lookup carrying
## `plan_cache_mode = force_custom_plan` runs ten times, each in a batch of
## its own; the server's record of the statement
## (`pg_prepared_statements`) then counts 10 custom plans and no generic
## plan, and `current_setting('plan_cache_mode')` is `auto` in the next
## transaction. Through PgBouncer (`txPrepared`), the setting is in force for
## its statement in a batch's implicit transaction, and in an explicit
## transaction, where a later statement of the same transaction sees it
## too; after either, the next transaction reads `auto`. A setting the
## server refuses is its statement's error, and the statement does not run.
##
## Vacuity guard (test_plan_cache_switches_to_generic_without_the_setting):
## without the setting, the same lookup, on another connection, switches to
## a generic plan within its first ten executions, so the counters can tell
## the two apart.
##
## Set-up: a table of 1000 rows with a primary key in each cluster,
## analyzed, so that a generic plan of the lookup costs no more than a
## custom one.
##
## Falsifying mutation, run by this program in a child process:
## `FASTSTREAMS_PG_TEST_SETTINGS=session_wide` (the setting sent with
## `set_config(name, value, false)`): the setting test fails on every
## adapter and target, as the setting leaks into the next transaction,
## while the vacuity guard passes.
##
## Stand-ins: none. Real PostgreSQL 16 and 17 servers and a real PgBouncer.

import std/[exitprocs, strutils, tables, unittest]
import faststreams_pg/core/surface
import faststreams_pg/private/test_switches
import ../harness, ../helpers/faults
import ../conformance/[conformance_suite, adapter_asyncdispatch,
                       adapter_chronos, adapter_blocking]

const
  schema = ["CREATE TABLE st_items (id int8 PRIMARY KEY, v text)",
            "INSERT INTO st_items SELECT g, 'v' || g FROM " &
              "generate_series(1, 1000) g",
            "ANALYZE st_items"]
  custom = ("plan_cache_mode", "force_custom_plan")

let
  lookup = statement("SELECT v FROM st_items WHERE id = $1", [Int8Oid])
  current = statement("SELECT current_setting('plan_cache_mode')")

proc adapters(): seq[ConformanceAdapter] =
  @[asyncdispatchAdapter(), chronosAdapter(), blockingAdapter()]

type Failures = seq[string]

proc verify(f: var Failures; what: string; ok: bool; got = "") =
  if not ok: f.add(if got.len > 0: what & ": got " & got else: what)

proc value(o: Outcome): string =
  if o.ok and o.result.rows.len > 0: o.result.rows[0].values[0].get("NULL")
  else: "(" & o.sqlState & " " & o.message & ")"

proc plans(a: ConformanceAdapter; c: PgConnection; name: string): string =
  ## The statement's generic and custom plans, as the server counts them.
  a.runBatch(c, @[item(statement("SELECT generic_plans || ' ' || " &
      "custom_plans FROM pg_prepared_statements WHERE name = $1", [TextOid]),
      [param(name)])])[0].value

proc lookups(a: ConformanceAdapter; c: PgConnection; s: Statement): Failures =
  for i in 1 .. 10:
    let o = a.runBatch(c, @[item(s, [param(i * 7)])])
    result.verify("lookup " & $i, o[0].value == "v" & $(i * 7), o[0].value)

proc sessionCase(a: ConformanceAdapter; target: string): Failures =
  let c = a.connect(target, session)
  try:
    result.add a.lookups(c, lookup.withSettings([custom]))
    result.verify("10 custom plans and no generic one",
                  a.plans(c, lookup.name) == "0 10", a.plans(c, lookup.name))
    let after = a.runBatch(c, @[item(current)])
    result.verify("the next transaction reads auto", after[0].value == "auto",
                  after[0].value)
    let bad = a.runBatch(c, @[item(current.withSettings([(
        "no_such_parameter_here", "1")]))])
    result.verify("a refused setting is its statement's error",
                  not bad[0].ok and not bad[0].aborted and
                  bad[0].sqlState == "42704", bad[0].value)
  finally:
    c.close()

proc pooledCase(a: ConformanceAdapter; target: string): Failures =
  let c = a.connect(target, txPrepared)
  try:
    let implicit = a.runBatch(c, @[item(current.withSettings([custom]))])
    result.verify("in force in the batch's implicit transaction",
                  implicit[0].value == "force_custom_plan", implicit[0].value)
    let next1 = a.runBatch(c, @[item(current)])
    result.verify("then auto", next1[0].value == "auto", next1[0].value)
    let explicit = a.runBatch(c, @[item(Statement(sql: "BEGIN")),
                                   item(current.withSettings([custom])),
                                   item(current),
                                   item(Statement(sql: "COMMIT"))])
    result.verify("in force in an explicit transaction, for later statements too",
                  explicit.len == 4 and
                  explicit[1].value == "force_custom_plan" and
                  explicit[2].value == "force_custom_plan",
                  (if explicit.len == 4: explicit[1].value & " " &
                   explicit[2].value else: $explicit.len))
    let next2 = a.runBatch(c, @[item(current)])
    result.verify("then auto again", next2[0].value == "auto", next2[0].value)
  finally:
    c.close()

proc vacuityCase(a: ConformanceAdapter; target: string): Failures =
  let c = a.connect(target, session)
  try:
    result.add a.lookups(c, lookup)
    let counted = a.plans(c, lookup.name).split(' ')
    result.verify("a generic plan within ten executions",
                  counted.len == 2 and counted[0] != "0", counted.join(" "))
  finally:
    c.close()

recordResultsIfChild()

var h = startHarness()
try:
  for cl in h.clusters:
    let su = asyncdispatchAdapter().connect(h.target(cl, unixSocket), session)
    for ddl in schema: discard asyncdispatchAdapter().exec(su, ddl)
    su.close()
  for a in adapters():
    suite "t_statement_settings: " & a.name:
      for cl in h.clusters:
        let direct = h.target(cl, unixSocket)
        let pooled = h.target(h.bouncer("tx256"), poolDatabase(cl.major),
                              unixSocket)
        let pg = "PostgreSQL " & $cl.major
        test "test_statement_setting_holds_for_its_transaction_only: " &
            a.name & ", " & pg & ", session":
          let failures = sessionCase(a, direct)
          for f in failures: checkpoint f
          check failures.len == 0
        test "test_statement_setting_holds_for_its_transaction_only: " &
            a.name & ", " & pg & ", txPrepared":
          let failures = pooledCase(a, pooled)
          for f in failures: checkpoint f
          check failures.len == 0
        test "test_plan_cache_switches_to_generic_without_the_setting: " &
            a.name & ", " & pg:
          let failures = vacuityCase(a, direct)
          for f in failures: checkpoint f
          check failures.len == 0
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  var mustFail, mustPass: seq[string]
  for a in adapters():
    for major in [16, 17]:
      let pg = "PostgreSQL " & $major
      for p in ["session", "txPrepared"]:
        mustFail.add "test_statement_setting_holds_for_its_transaction_only: " &
            a.name & ", " & pg & ", " & p
      mustPass.add "test_plan_cache_switches_to_generic_without_the_setting: " &
          a.name & ", " & pg
  let lbl = settingsSwitch & "=session_wide"
  suite "t_statement_settings: falsifying mutation " & lbl:
    let run = runChild([(settingsSwitch, "session_wide")])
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
