# SPDX-License-Identifier: Apache-2.0

## test_conformance_suite_on_every_adapter: the conformance suite
## (conformance_suite.nim: batches, both kinds of results, the three profiles, LISTEN,
## errors, deadlines and cancellation) on every adapter of the library: std/asyncdispatch
## (adapter_asyncdispatch.nim), chronos (adapter_chronos.nim) and the
## blocking facade (adapter_blocking.nim).
## Each later adapter adds a module like them and an entry in `adapters`
## below, and the suite runs on it unchanged.
##
## The matrix, the same for every adapter, on PostgreSQL 16 and 17:
## `session` directly on PostgreSQL; `txPrepared` through PgBouncer in
## transaction pooling with `max_prepared_statements = 256`, and again with
## 2, which forces PgBouncer to evict statements and prepare them again;
## `txUnnamed` through PgBouncer with 0; and the negative control,
## `txPrepared` against 0, whose self-test must fail. And one target nothing
## listens on, for a connection that cannot be made.
##
## Vacuity guard: the program prints how many cases each adapter ran, and
## fails unless each adapter ran exactly the counts pinned below
## (`pinnedRuns`): each case on as many targets as its pin says, and none
## of the cases an adapter does not offer (`onlyOn`), 91 in all on
## std/asyncdispatch, 99 on chronos and 83 on the blocking facade
## (`casesPerAdapter`), and every target of the matrix ran something. The
## pins are written down, not computed from the cases' own filters, so a
## filter narrowed by mistake fails the guard instead of shrinking what it
## expects; and neither an empty matrix nor a case that applies nowhere can
## pass.
##
## Falsifying mutations, each run by this program in a child process:
## - `FASTSTREAMS_PG_TEST_PREPARE=per_use` (a statement prepared again at
##   each use in its batch), together with `FASTSTREAMS_PG_TEST_BORROWED=copy`
##   (a row callback reads a copy of its row) and
##   `FASTSTREAMS_PG_TEST_CONFORMANCE_SKIP` naming one case on one target,
##   which the runner then leaves out on every adapter: the batch case fails
##   on every target that names statements and passes on `txUnnamed`'s; the
##   borrowed views case fails on every target while the borrowed bytes case
##   passes; and the vacuity guard fails for every adapter.
## - `FASTSTREAMS_PG_TEST_PREPARE=drop_parse_error` (a refused Parse's error
##   dropped, and its statement reported aborted): the refused Parse case
##   fails on every target that names statements and passes on
##   `txUnnamed`'s, while the failing statement case and the vacuity guard
##   pass.
## - `FASTSTREAMS_PG_TEST_CANCEL=no_drain` (a connection used again as
##   soon as its cancel has completed, the rest of the abandoned batch
##   unread): the deadline, `Canceller` and cancelled-future cases fail on
##   every target of every adapter that runs them, while the batch and
##   owned-results cases and the vacuity guard pass.
## - `FASTSTREAMS_PG_TEST_CANCEL=ignore_canceller` (a `Canceller` triggered
##   without waking its batches): the `Canceller` case fails on every target
##   of both event loops, while the deadline and cancelled-future cases and
##   the vacuity guard pass.
## - `FASTSTREAMS_PG_TEST_CHRONOS=keep_batch` (a cancelled chronos batch
##   left in flight, neither cancelled on the server nor drained): the
##   cancelled-future case fails on every target, while the deadline and
##   `Canceller` cases and the vacuity guard pass.
## - `FASTSTREAMS_PG_TEST_CONFORMANCE_NARROW` naming the batch case (its
##   filter narrowed, as by mistake, to leave out PostgreSQL 16): the
##   vacuity guard fails for every adapter, although each ran every case the
##   narrowed filters select, while the batch case still passes on
##   PostgreSQL 17.
##
## Stand-ins: none. Real PostgreSQL 16 and 17 servers and real PgBouncer
## instances; the unreachable target is a port nothing listens on. The
## program is built with `-d:pgPoisonBorrowed` (t_conformance.nims), which
## the borrowed views case needs.

when not defined(pgPoisonBorrowed):
  {.error: "t_conformance needs -d:pgPoisonBorrowed, which " &
    "t_conformance.nims sets".}

import std/[exitprocs, os, sequtils, strutils, tables, unittest]
import faststreams_pg/core/surface
import faststreams_pg/private/test_switches
import ../harness, ../harness/ports, ../helpers/faults
import ./conformance_suite, ./adapter_asyncdispatch, ./adapter_chronos,
  ./adapter_blocking

const
  skipVar = "FASTSTREAMS_PG_TEST_CONFORMANCE_SKIP"
    ## names a case on a target that the runner leaves out on every
    ## adapter: the fault of the vacuity guard
  majors = [16, 17]
  schema = "CREATE TABLE conformance_items (id bigserial PRIMARY KEY, " &
           "tag text NOT NULL, qty int4 NOT NULL)"

const
  pinnedRuns = {
    "batches:": 8, "owned results:": 8,
    "borrowed rows: each row's exact bytes": 8,
    "borrowed rows: views": 8, "errors: a failing statement": 8,
    "errors: a Parse the server refuses": 8,
    "errors: a closed connection": 8,
    "errors: a server that cannot be reached": 1,
    "profiles: the self-test passes": 8,
    "profiles: a profile its pooler cannot serve": 2,
    "LISTEN: notifications arrive": 2, "LISTEN: refused": 6,
    "deadlines:": 8, "cancellation: a Canceller": 8,
    "cancellation: a cancelled future": 8}
    ## How many targets of the matrix (`plannedMatrix`) each case runs on,
    ## by the beginning of its name, on an adapter that runs it at all: the
    ## eight servers (four on each of PostgreSQL 16 and 17), the two
    ## negative controls, the port nothing listens on, and for LISTEN the
    ## two sessions and the six transaction profiles. Written down, so that
    ## a case's filter narrowed by mistake fails the vacuity guard (module
    ## header).
  onlyOn = {"cancellation: a Canceller": @["asyncdispatch", "chronos"],
            "cancellation: a cancelled future": @["chronos"]}
    ## The cases only some adapters run, by the beginning of their names,
    ## and those adapters: the blocking facade's batches take no
    ## `Canceller`, and only chronos's futures can be cancelled.
  casesPerAdapter = {"asyncdispatch": 91, "chronos": 99, "blocking": 83}
    ## The sum of `pinnedRuns` over the cases each adapter runs.

proc pinned(a: ConformanceAdapter; c: Case): int =
  ## The pinned count of `c` on adapter `a`: 0 for a case `onlyOn` keeps
  ## from `a`, and for a case nothing pins, which fails the guard, so that a
  ## new case is pinned too.
  for (prefix, adapters) in onlyOn:
    if c.name.startsWith(prefix) and a.name notin adapters: return 0
  for (prefix, n) in pinnedRuns:
    if c.name.startsWith(prefix): return n

proc pinnedCases(a: ConformanceAdapter): int =
  ## The cases adapter `a` must run (`casesPerAdapter`).
  for (name, n) in casesPerAdapter:
    if name == a.name: return n

proc keptFrom(a: ConformanceAdapter; c: Case): bool =
  ## Whether `onlyOn` keeps case `c` from adapter `a`.
  for (prefix, adapters) in onlyOn:
    if c.name.startsWith(prefix) and a.name notin adapters: return true

proc adapters(): seq[ConformanceAdapter] =
  ## Every adapter of the library, as the suite drives it.
  @[asyncdispatchAdapter(), chronosAdapter(), blockingAdapter()]

type Planned = object
  ## A target of the matrix before the harness gives it an address.
  label: string
  profile: PoolProfile
  kind: TargetKind
  major: int
  instance: string ## the PgBouncer instance; "" for PostgreSQL directly

proc plannedMatrix(): seq[Planned] =
  for major in majors:
    let pg = "PostgreSQL " & $major
    result.add Planned(label: pg & ", session directly", profile: session,
                       kind: tkServer, major: major)
    for (instance, profile) in [("tx256", txPrepared), ("tx2", txPrepared),
                                ("tx0", txUnnamed)]:
      result.add Planned(label: pg & ", " & $profile & " through PgBouncer " &
                         instance, profile: profile, kind: tkServer,
                         major: major, instance: instance)
    result.add Planned(label: pg & ", txPrepared through PgBouncer tx0 " &
                       "(negative control)", profile: txPrepared,
                       kind: tkNegativeControl, major: major,
                       instance: "tx0")
  result.add Planned(label: "a port nothing listens on", profile: session,
                     kind: tkUnreachable)

proc targetsOf(planned: seq[Planned]; h: Harness;
               deadPort: int): seq[Target] =
  for p in planned:
    let conninfo =
      case p.kind
      of tkUnreachable:
        "host=127.0.0.1 port=" & $deadPort & " dbname=postgres " &
          "user=postgres sslmode=disable gssencmode=disable connect_timeout=5"
      else:
        if p.instance.len == 0: h.target(h.cluster(p.major), tcp)
        else: h.target(h.bouncer(p.instance), poolDatabase(p.major), tcp)
    result.add Target(label: p.label, conninfo: conninfo, profile: p.profile,
                      kind: p.kind)

proc vacuityTest(a: ConformanceAdapter): string =
  "vacuity: adapter " & a.name & " ran every case the suite holds"

recordResultsIfChild()

var h = startHarness()
try:
  let setUp = asyncdispatchAdapter()
  for c in h.clusters:
    let su = setUp.connect(h.target(c, unixSocket), session)
    discard setUp.exec(su, schema)
    su.close()
  let targets = targetsOf(plannedMatrix(), h, pickPort())
  for a in adapters():
    let filtered = a.byTheirFilters(targets)
    let run = a.runSuite(targets, skip = getEnv(skipVar))
    echo "conformance: adapter ", a.name, " ran ", run.ran, " of the ",
         a.pinnedCases, " cases pinned for the matrix (", filtered,
         " by the cases' own filters)"
    suite "test_conformance_suite_on_every_adapter: vacuity":
      test vacuityTest(a):
        check a.pinnedCases > 0
        check run.ran == a.pinnedCases
        for c in cases:
          checkpoint "the case " & c.name
          check a.keptFrom(c) or a.pinned(c) > 0
          check run.perCase[c.name] == a.pinned(c)
        for t in targets:
          checkpoint "the target " & t.label
          check run.perTarget[t.label] > 0
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  let planned = plannedMatrix()
  # The tests' names do not depend on a run's servers, only on the labels.
  let named = planned.filterIt(it.kind == tkServer and it.profile != txUnnamed)
  let unnamed = planned.filterIt(it.kind == tkServer and
                                 it.profile == txUnnamed)
  let servers = planned.filterIt(it.kind == tkServer)

  proc caseNamed(prefix: string): Case =
    for c in cases:
      if c.name.startsWith(prefix): return c
    raise newException(KeyError, "no case " & prefix)

  proc names(on: seq[Planned]; c: Case): seq[string] =
    for a in adapters():
      if a.keptFrom(c): continue
      for p in on:
        result.add testName(a, Target(label: p.label), c)

  let batch = caseNamed("batches:")
  let borrowedBytes = caseNamed("borrowed rows: each row's exact bytes")
  let borrowedViews = caseNamed("borrowed rows: views")
  let failedStatement = caseNamed("errors: a failing statement")
  let refusedParse = caseNamed("errors: a Parse the server refuses")
  let owned = caseNamed("owned results:")
  let skipped = caseOnTarget(Target(label: servers[0].label), owned)
  let deadline = caseNamed("deadlines:")
  let canceller = caseNamed("cancellation: a Canceller")
  let futureCancelled = caseNamed("cancellation: a cancelled future")

  type Fault = object
    env: seq[(string, string)]
    mustFail: seq[string] ## the tests the faults must break
    mustPass: seq[string] ## tests that show the faulty run did run its cases

  let faultRuns = [
    Fault(env: @[(prepareSwitch, "per_use"), (borrowedSwitch, "copy"),
                 (skipVar, skipped)],
          mustFail: names(named, batch) & names(servers, borrowedViews) &
                    adapters().mapIt(vacuityTest(it)),
          mustPass: names(unnamed, batch) & names(servers, borrowedBytes)),
    Fault(env: @[(prepareSwitch, "drop_parse_error")],
          mustFail: names(named, refusedParse),
          mustPass: names(unnamed, refusedParse) &
                    names(servers, failedStatement) &
                    adapters().mapIt(vacuityTest(it))),
    Fault(env: @[(narrowVar, batch.name)],
          mustFail: adapters().mapIt(vacuityTest(it)),
          mustPass: names(planned.filterIt(it.kind == tkServer and
                                           it.major == 17), batch)),
    Fault(env: @[(cancelSwitch, "no_drain")],
          mustFail: names(servers, deadline) & names(servers, canceller) &
                    names(servers, futureCancelled),
          mustPass: names(servers, batch) & names(servers, owned) &
                    adapters().mapIt(vacuityTest(it))),
    Fault(env: @[(cancelSwitch, "ignore_canceller")],
          mustFail: names(servers, canceller),
          mustPass: names(servers, deadline) &
                    names(servers, futureCancelled) &
                    adapters().mapIt(vacuityTest(it))),
    Fault(env: @[(chronosSwitch, "keep_batch")],
          mustFail: names(servers, futureCancelled),
          mustPass: names(servers, deadline) & names(servers, canceller) &
                    adapters().mapIt(vacuityTest(it)))]

  for fault in faultRuns:
    var label = ""
    for (k, v) in fault.env:
      if k != skipVar: label.add (if label.len > 0: ", " else: "") & k & "=" & v
    suite "test_conformance_suite_on_every_adapter: falsifying mutation " & label:
      let run = runChild(fault.env)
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
