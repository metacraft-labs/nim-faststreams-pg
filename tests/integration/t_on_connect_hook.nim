# SPDX-License-Identifier: Apache-2.0

## A pool's on-connect hook on every adapter (std/asyncdispatch, chronos and
## the blocking facade), on PostgreSQL 16 and 17, directly.
##
## The hook checks the connection's login: `session_user` must be a member
## of one group role (`hk_group_a`) and of no other (`hk_group_b`), and the
## hook raises `ValueError` with its reason otherwise.
##
## test_on_connect_hook_refusal:
## - with the wrong login (a member of both groups), the pool's `start`
##   fails with `PgPoolRefused`, whose message carries the hook's reason;
## - an on-demand pool started with the right login is then given a login
##   that a grant has made wrong, and an `acquire` that opens a connection
##   fails with the hook's own `ValueError`;
## - a warm pool whose only connection is closed after such a grant counts
##   failed replacements (`refillFailures`) and stays empty, and once the
##   grant is revoked its refill succeeds after its back-off, and the pool
##   serves again.
##
## test_on_connect_hook_runs_on_every_connection (the vacuity guard): with
## the right login the pool serves, and the hook's run count equals the
## connections the pool opened plus the self-test's two (`session`: the
## connection that runs the test, and the one that holds a transaction
## open).
##
## Set-up: the two group roles and two logins in each cluster, which
## trusts every connection; each scenario runs on a cluster of its own
## adapter's, one adapter at a time, so grants of one do not reach another.
##
## Falsifying mutations, each run by this program in a child process:
## - `FASTSTREAMS_PG_TEST_HOOK=hook_refusal_ignored` (a connection handed
##   out although its hook raised): the refusal test fails on every adapter,
##   while the run-count test passes.
## - `FASTSTREAMS_PG_TEST_HOOK=hook_skipped` (no hook runs): both tests
##   fail on every adapter.
##
## Stand-ins: none. Real PostgreSQL 16 and 17 servers.

import std/[exitprocs, strutils, tables, unittest]
import faststreams_pg/core/surface
import faststreams_pg/private/test_switches
import ../harness, ../helpers/faults
import ../conformance/[conformance_suite, adapter_asyncdispatch,
                       adapter_chronos, adapter_blocking]

const
  roles = [
    "CREATE ROLE hk_group_a NOLOGIN", "CREATE ROLE hk_group_b NOLOGIN",
    "CREATE ROLE hk_right LOGIN IN ROLE hk_group_a",
    "CREATE ROLE hk_wrong LOGIN IN ROLE hk_group_a, hk_group_b"]
  check = "SELECT CASE WHEN pg_has_role(session_user, 'hk_group_a', " &
          "'MEMBER') AND NOT pg_has_role(session_user, 'hk_group_b', " &
          "'MEMBER') THEN 'ok' ELSE 'refusing login ' || session_user || " &
          "': it is not a member of hk_group_a alone' END"

proc adapters(): seq[ConformanceAdapter] =
  @[asyncdispatchAdapter(), chronosAdapter(), blockingAdapter()]

type Failures = seq[string]

proc verify(f: var Failures; what: string; ok: bool; got = "") =
  if not ok: f.add(if got.len > 0: what & ": got " & got else: what)

proc options(runs: ref int; warm = false): PoolOptions =
  PoolOptions(hookCheck: check, hookRuns: runs, warm: warm)

proc refusalCase(a: ConformanceAdapter; h: Harness; cl: PgCluster): Failures =
  let admin = a.connect(h.target(cl, unixSocket), session)
  defer: admin.close()
  let right = h.target(cl, unixSocket, user = "hk_right")
  let wrong = h.target(cl, unixSocket, user = "hk_wrong")
  # The wrong login: the start refuses with the hook's reason.
  let refused = a.newPoolWith("hook-wrong", wrong, session, 2,
                              options(new int))
  try:
    a.start(refused)
    result.add "a pool whose hook refuses its login started"
  except PgPoolRefused as e:
    result.verify("the refusal carries the hook's reason",
                  "refusing login hk_wrong" in e.msg, e.msg)
  finally:
    refused.close()
  # An on-demand acquire: the hook's own error.
  let onDemand = a.newPoolWith("hook-on-demand", right, session, 2,
                               options(new int))
  try:
    a.start(onDemand)
    discard a.exec(admin, "GRANT hk_group_b TO hk_right")
    try:
      let c = a.acquire(onDemand)
      a.release(onDemand, c)
      result.add "acquire served a connection its hook refuses"
    except ValueError as e:
      result.verify("acquire fails with the hook's error",
                    "refusing login hk_right" in e.msg, e.msg)
    finally:
      discard a.exec(admin, "REVOKE hk_group_b FROM hk_right")
  finally:
    onDemand.close()
  # A warm pool's refill: counted failures and back-off, then recovery.
  let warm = a.newPoolWith("hook-warm", right, session, 1,
                           options(new int, warm = true))
  try:
    a.start(warm)
    a.pump(warm, 500)
    let c = a.acquire(warm)
    discard a.exec(admin, "GRANT hk_group_b TO hk_right")
    try:
      c.close()
      a.release(warm, c)
      a.refill(warm)
      var waited = 0
      while warm.stats.refillFailures == 0 and waited < 5_000:
        a.pump(warm, 100)
        waited += 100
      result.verify("the refill counts the hook's refusal",
                    warm.stats.refillFailures >= 1,
                    $warm.stats.refillFailures)
      result.verify("and hands out nothing", warm.stats.idle == 0,
                    $warm.stats.idle)
    finally:
      discard a.exec(admin, "REVOKE hk_group_b FROM hk_right")
    var waited = 0
    while warm.stats.idle == 0 and waited < 40_000:
      a.pump(warm, 200)
      waited += 200
    result.verify("after the revoke, the refill succeeds",
                  warm.stats.idle == 1 and warm.stats.refillFailures == 0,
                  $warm.stats)
    let again = a.acquire(warm)
    a.release(warm, again)
  finally:
    warm.close()

proc countCase(a: ConformanceAdapter; h: Harness; cl: PgCluster): Failures =
  let runs = new int
  let p = a.newPoolWith("hook-count", h.target(cl, unixSocket,
                        user = "hk_right"), session, 3, options(runs))
  try:
    a.start(p)
    result.verify("the self-test ran the hook on its two connections",
                  runs[] == 2, $runs[])
    let c1 = a.acquire(p)
    let c2 = a.acquire(p)
    let r = a.query(c1, statement("SELECT session_user::text"), @[])
    result.verify("the pool serves", r.rows[0].values[0].get == "hk_right")
    a.release(p, c1)
    a.release(p, c2)
    result.verify("runs = connections opened + the self-test's",
                  p.stats.opened == 2 and runs[] == p.stats.opened + 2,
                  $runs[] & " runs, " & $p.stats.opened & " opened")
  finally:
    p.close()

recordResultsIfChild()

var h = startHarness()
try:
  for cl in h.clusters:
    let su = asyncdispatchAdapter().connect(h.target(cl, unixSocket), session)
    for r in roles: discard asyncdispatchAdapter().exec(su, r)
    su.close()
  for a in adapters():
    suite "t_on_connect_hook: " & a.name:
      for cl in h.clusters:
        test "test_on_connect_hook_refusal: " & a.name & ", PostgreSQL " &
            $cl.major:
          let failures = refusalCase(a, h, cl)
          for f in failures: checkpoint f
          check failures.len == 0
        test "test_on_connect_hook_runs_on_every_connection: " & a.name &
            ", PostgreSQL " & $cl.major:
          let failures = countCase(a, h, cl)
          for f in failures: checkpoint f
          check failures.len == 0
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  proc named(test: string): seq[string] =
    for a in adapters():
      for major in [16, 17]:
        result.add test & ": " & a.name & ", PostgreSQL " & $major
  let refusal = named("test_on_connect_hook_refusal")
  let count = named("test_on_connect_hook_runs_on_every_connection")
  for (value, mustFail, mustPass) in [
      ("hook_refusal_ignored", refusal, count),
      ("hook_skipped", refusal & count, newSeq[string]())]:
    let lbl = hookSwitch & "=" & value
    suite "t_on_connect_hook: falsifying mutation " & lbl:
      let run = runChild([(hookSwitch, value)], timeoutMs = 600_000)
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
