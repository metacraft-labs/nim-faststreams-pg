# SPDX-License-Identifier: Apache-2.0

## test_rollback_only_when_a_transaction_is_open: `rollbackIfOpen` on every
## adapter (std/asyncdispatch, chronos and the blocking facade), on
## PostgreSQL 16 and 17, directly and through PgBouncer (`txPrepared`).
##
## Scenarios:
## - A transaction inserts a row that breaks a deferred foreign key, and its
##   `COMMIT`, in a batch of its own, is refused (23503): the server has
##   rolled the transaction back already. `rollbackIfOpen` then sends
##   nothing: no warning 25P01 ("there is no transaction in progress")
##   reaches the connection's `onNotice`, which a `ROLLBACK` sent there
##   would draw.
## - A statement fails inside an open transaction: the connection is in a
##   failed transaction, and `rollbackIfOpen` rolls it back, after which a
##   statement runs and the connection is outside any transaction.
##
## Vacuity guard: in the second scenario the handler sees no notice either,
## and the transaction status is read before and after, so the first
## scenario's silence is not a handler that never runs: under the fault
## below the same handler receives the 25P01 warning.
##
## Falsifying mutation, run by this program in a child process:
## `FASTSTREAMS_PG_TEST_SETTINGS=rollback_always` (`ROLLBACK` sent whatever
## the transaction status): the test fails on every adapter and target.
##
## Stand-ins: none. Real PostgreSQL 16 and 17 servers and a real PgBouncer.

import std/[exitprocs, tables, unittest]
import faststreams_pg/core/surface
import faststreams_pg/private/test_switches
import ../harness, ../helpers/faults
import ../conformance/[conformance_suite, adapter_asyncdispatch,
                       adapter_chronos, adapter_blocking]

const schema = [
  "CREATE TABLE tr_parent (id int4 PRIMARY KEY)",
  "CREATE TABLE tr_child (parent int4 REFERENCES tr_parent " &
    "DEFERRABLE INITIALLY DEFERRED)"]

proc adapters(): seq[ConformanceAdapter] =
  @[asyncdispatchAdapter(), chronosAdapter(), blockingAdapter()]

type Failures = seq[string]

proc verify(f: var Failures; what: string; ok: bool; got = "") =
  if not ok: f.add(if got.len > 0: what & ": got " & got else: what)

proc rollbackCase(a: ConformanceAdapter; target: string;
                  profile: PoolProfile): Failures =
  let c = a.connect(target, profile)
  var notices: seq[string]
  c.onNotice = proc (n: ServerFields) {.gcsafe.} =
    {.cast(gcsafe).}: notices.add n.sqlState & " " & n.message
  try:
    discard a.runBatch(c, @[item(Statement(sql: "BEGIN")), item(Statement(
        sql: "INSERT INTO tr_child VALUES (999)"))])
    let commit = a.runBatch(c, @[item(Statement(sql: "COMMIT"))])
    result.verify("the COMMIT is refused by the deferred constraint",
                  not commit[0].ok and commit[0].sqlState == "23503",
                  commit[0].sqlState)
    result.verify("outside a transaction after it",
                  c.transactionStatus == PQTRANS_IDLE, $c.transactionStatus)
    a.rollbackIfOpen(c)
    discard a.runBatch(c, @[item(Statement(sql: "SELECT 1"))])
    result.verify("nothing was sent: no 25P01 warning", notices.len == 0,
                  $notices)
    let failed = a.runBatch(c, @[item(Statement(sql: "BEGIN")),
                                 item(Statement(sql: "SELECT 1 / 0"))])
    result.verify("the statement fails inside the transaction",
                  failed[1].sqlState == "22012", failed[1].sqlState)
    result.verify("in a failed transaction",
                  c.transactionStatus == PQTRANS_INERROR, $c.transactionStatus)
    a.rollbackIfOpen(c)
    result.verify("rolled back", c.transactionStatus == PQTRANS_IDLE,
                  $c.transactionStatus)
    let after = a.runBatch(c, @[item(Statement(sql: "SELECT 'after'"))])
    result.verify("the next statement runs", after[0].ok)
    result.verify("still no notice", notices.len == 0, $notices)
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
    suite "t_transactions: " & a.name:
      for cl in h.clusters:
        for (target, profile) in [
            (h.target(cl, unixSocket), session),
            (h.target(h.bouncer("tx256"), poolDatabase(cl.major), unixSocket),
             txPrepared)]:
          test "test_rollback_only_when_a_transaction_is_open: " & a.name &
              ", PostgreSQL " & $cl.major & ", " & $profile:
            let failures = rollbackCase(a, target, profile)
            for f in failures: checkpoint f
            check failures.len == 0
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  var mustFail: seq[string]
  for a in adapters():
    for major in [16, 17]:
      for p in [session, txPrepared]:
        mustFail.add "test_rollback_only_when_a_transaction_is_open: " &
            a.name & ", PostgreSQL " & $major & ", " & $p
  let lbl = settingsSwitch & "=rollback_always"
  suite "t_transactions: falsifying mutation " & lbl:
    let run = runChild([(settingsSwitch, "rollback_always")])
    test "the run with " & lbl & " reported its tests":
      checkpoint run.report
      check run.results.len > 0
    for name in mustFail:
      test "killed by " & lbl & ": " & name:
        check run.results.hasKey(name)
        check not run.results.getOrDefault(name, true)
