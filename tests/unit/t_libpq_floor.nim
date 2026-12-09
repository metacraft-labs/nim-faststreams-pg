# SPDX-License-Identifier: Apache-2.0

## test_libpq_below_17_is_refused: the library runs with libpq 17 or later,
## and refuses an older one with `PgUsageError` before it opens a
## connection (src/faststreams_pg/core/connection.nim, THE LIBPQ FLOOR): the
## error names the version found and the version needed, and nothing is
## sent.
##
## Set-up: PostgreSQL 17, over TCP without TLS; and the stand-in server of
## tests/helpers/standin_server.nim in `refusing` mode, which counts the
## connections that reach it.
##
## On each adapter (std/asyncdispatch, chronos and the blocking facade,
## each through its view in the conformance suite,
## tests/conformance/adapter_*.nim), under the stand-in
## `FASTSTREAMS_PG_TEST_LIBPQ_VERSION=160013`, libpq 16.13:
## 1. `connectPg` to the stand-in server raises PgUsageError, on the loop
##    (`host=127.0.0.1`) and off it (`host=localhost`, a host name, which
##    opens on a helper thread; core/connection.nim, OPENING A
##    CONNECTION), and the stand-in server sees no connection;
## 2. the error names libpq 16.13, the version found, and libpq 17, the
##    version needed, and carries no SQLSTATE;
## 3. a pool's self-test and its `start`, against the server, raise
##    PgUsageError: a programming error is not the self-test's verdict on
##    the profile (core/selftest.nim), so `start` raises it, and not
##    `PgPoolRefused`;
## 4. a pool that requires verified TLS, whose target the policy refuses
##    (TCP without TLS), raises PgUsageError at `start`: the version is
##    asked before the policy judges the target;
## 5. an `acquire` that opens a connection, with the self-test skipped,
##    raises PgUsageError.
## And the floor's edge, on each adapter: under the stand-in 169999, the
## last number below 17.0, a connection to the server is refused; under
## 170000, 17.0, it opens and serves a query.
##
## Vacuity guards: without the stand-in, on each adapter, the same two
## connections reach the stand-in server (which refuses them, so they
## raise PgConnectionError, 08001), the self-test passes and a pool of the
## same target starts and serves, and a pool that requires verified TLS
## fails its start with the policy's reason (PgPoolRefused). And the libpq
## the tests run with, as `PQlibVersion()` reports it, is 17 or later.
##
## Falsifying mutation: `FASTSTREAMS_PG_TEST_GUARD=no_version_check`
## (private/test_switches.nim; the library opens a connection without
## asking libpq's version) fails 1 to 5 and the refusal under 169999 on
## every adapter, while the vacuity guards and the connection under 170000
## still pass. The program runs itself again under it, in a child process
## (tests/helpers/faults.nim).
##
## Stand-ins: `FASTSTREAMS_PG_TEST_LIBPQ_VERSION` stands in for a libpq
## older than 17: the library reads `PQlibVersion()` as the number it
## gives. The test programs run with the libpq 17 they are linked against;
## loading a real libpq 16 in its place would test the dynamic loader as
## much as the library, since a program linked with immediate binding
## (`-z now`, as the dev shell links it) that calls a function libpq 16
## lacks is refused before any of its code runs. The stand-in server
## refuses every connection and counts them, so that a connection the
## library should not have opened shows; nothing of the protocol is
## simulated. PostgreSQL is real.

import std/[exitprocs, os, sequtils, strutils, tables, unittest]
import faststreams_pg/core/surface
import faststreams_pg/private/test_switches
from faststreams_pg/private/libpq import PQlibVersion
import ../harness, ../helpers/[faults, standin_server]
import ../conformance/[conformance_suite, adapter_asyncdispatch,
                       adapter_chronos, adapter_blocking]

const
  olderLibpq = "160013" ## libpq 16.13, PostgreSQL 16's in the dev shell
  belowFloor = "169999" ## the last number below 17.0
  atFloor = "170000"    ## 17.0

type
  Seen = object
    ## What one operation raised, as the test sees it.
    raised: bool     ## it raised; false when it returned
    usage: bool      ## what it raised is a PgUsageError
    name: string     ## the type of what it raised
    sqlState: string ## its `sqlState`, when it is a `PgError`
    msg: string

  Run = object
    ## What the scenarios saw on one adapter (module header).
    adapter: string
    # Under libpq 16.13 (1 to 5): what each operation raised, and how many
    # connections the stand-in server saw.
    onLoop, offLoop: Seen
    onLoopAccepts, offLoopAccepts: int
    selfTest, start, policyStart, acquire: Seen
    # The floor's edge.
    below, at: Seen
    atServed: bool
    # Without the stand-in (the vacuity guards): the same connections, the
    # self-test's verdict ("" when it passed), whether the pool started and
    # served a query, what failed instead if anything, and the policy's
    # refusal.
    realOnLoop, realOffLoop: Seen
    realOnLoopAccepts, realOffLoopAccepts: int
    realVerdict: string
    realServed: bool
    realProblem: string
    realPolicyStart: Seen

proc seen(operation: proc ()): Seen =
  ## Runs `operation`, and records what it raised, caught as any
  ## `CatchableError`, so that an error outside the library's kinds is seen
  ## too.
  try:
    operation()
  except CatchableError as e:
    result.raised = true
    result.usage = e of PgUsageError
    result.name = $e.name
    result.msg = e.msg
    if e of PgError: result.sqlState = (ref PgError)(e).sqlState

proc brief(s: Seen): string =
  if not s.raised: "returned"
  else: s.name & (if s.sqlState.len > 0: " " & s.sqlState else: "") & ": " &
      s.msg.splitLines()[0]

template underVersion(version: string; body: untyped) =
  ## Runs `body` under the stand-in for libpq `version` (module header).
  putEnv(libpqVersionSwitch, version)
  try:
    body
  finally:
    delEnv(libpqVersionSwitch)

proc served(a: ConformanceAdapter; c: PgConnection): bool =
  let r = a.query(c, statement("SELECT 'served'"), @[])
  r.rows.len == 1 and r.rows[0].values[0].get("") == "served"

proc attempt(a: ConformanceAdapter; target: string; standIn: StandInServer;
             accepts: var int): Seen =
  ## A connection to `target`, and how many connections the stand-in server
  ## saw meanwhile. It counts each before it closes it, which is what fails
  ## the connection, so the count is complete when the connection fails.
  let before = standIn.accepts
  result = seen(proc () = a.connect(target, session).close())
  accepts = standIn.accepts - before

proc scenarios(a: ConformanceAdapter; server: string;
               standIn: StandInServer): Run =
  ## Every scenario of the module header on `a`. `server` is PostgreSQL over
  ## TCP without TLS, which the verified-TLS policy refuses.
  result.adapter = a.name
  let name = "floor-" & a.name
  let onLoopTarget = standIn.target
  let offLoopTarget = onLoopTarget.replace("host=127.0.0.1", "host=localhost")

  underVersion(olderLibpq):
    # 1 and 2.
    result.onLoop = a.attempt(onLoopTarget, standIn, result.onLoopAccepts)
    result.offLoop = a.attempt(offLoopTarget, standIn, result.offLoopAccepts)
    # 3.
    result.selfTest = seen(proc () = discard a.selfTest(server, session))
    let pool = a.newPool(name & "-start", server, session, 1)
    result.start = seen(proc () = a.start(pool))
    pool.close()
    # 4.
    let policed = a.newPool(name & "-policy", server, session, 1)
    policed.rotation.requireVerifiedTls = true
    result.policyStart = seen(proc () = a.start(policed))
    policed.close()
    # 5.
    let opening = a.newPool(name & "-acquire", server, session, 1)
    opening.started = true # skips the self-test: the acquire is under test
    result.acquire = seen(proc () =
      let c = a.acquire(opening)
      a.release(opening, c))
    opening.close()

  # The floor's edge.
  underVersion(belowFloor):
    result.below = seen(proc () = a.connect(server, session).close())
  var servedAtFloor = false
  underVersion(atFloor):
    result.at = seen(proc () =
      let c = a.connect(server, session)
      try:
        servedAtFloor = a.served(c)
      finally:
        c.close())
  result.atServed = servedAtFloor

  # Without the stand-in: the vacuity guards.
  result.realOnLoop = a.attempt(onLoopTarget, standIn,
                                result.realOnLoopAccepts)
  result.realOffLoop = a.attempt(offLoopTarget, standIn,
                                 result.realOffLoopAccepts)
  let serving = a.newPool(name & "-serves", server, session, 1)
  try:
    result.realVerdict = a.selfTest(server, session)
    a.start(serving)
    let c = a.acquire(serving)
    try:
      result.realServed = a.served(c)
    finally:
      a.release(serving, c)
  except CatchableError as e:
    result.realProblem = $e.name & ": " & e.msg
  serving.close()
  let policed = a.newPool(name & "-policy-real", server, session, 1)
  policed.rotation.requireVerifiedTls = true
  result.realPolicyStart = seen(proc () = a.start(policed))
  policed.close()

const
  refusedTest = "1. under libpq 16.13, a connection raises PgUsageError, on the loop and off it, and sends nothing"
  namedTest = "2. the error names libpq 16.13, found, and libpq 17, needed"
  poolTest = "3. under libpq 16.13, a pool's self-test and start raise PgUsageError, not a refusal of the pool"
  policyTest = "4. under libpq 16.13, a pool that requires verified TLS raises PgUsageError at start, before the policy"
  acquireTest = "5. under libpq 16.13, an acquire that opens a connection raises PgUsageError"
  belowTest = "the floor's edge: under 169999 a connection raises PgUsageError"
  atTest = "the floor's edge: under 170000 a connection opens and serves"
  reachesTest = "vacuity: without the stand-in, both connections reach the stand-in server"
  poolsTest = "vacuity: without the stand-in, the pool starts and serves, and the policy refuses the other's target"
  refusalTests = [refusedTest, namedTest, poolTest, policyTest, acquireTest,
                  belowTest]
  passingTests = [atTest, reachesTest, poolsTest]
  realLibpqTest = "vacuity: the libpq the tests run with is 17 or later"

proc adapters(): seq[ConformanceAdapter] =
  @[asyncdispatchAdapter(), chronosAdapter(), blockingAdapter()]

proc testName(adapter, test: string): string = adapter & ": " & test

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
let standIn = startStandIn(refusing)
try:
  let server = h.target(h.cluster(17), tcp)
  var runs: seq[Run]
  for a in adapters():
    runs.add a.scenarios(server, standIn)
  for r in runs:
    # What each operation under the stand-in raised, in the order of the
    # module header; the messages are in the tests' checkpoints.
    echo "    ", r.adapter, ": ", [r.onLoop, r.offLoop, r.selfTest, r.start,
        r.policyStart, r.acquire, r.below, r.at].mapIt(
        if it.raised: it.name else: "returned").join(", ")

  suite "test_libpq_below_17_is_refused":
    test realLibpqTest:
      let version = int(PQlibVersion())
      checkpoint "PQlibVersion() returns " & $version
      check version >= 170000
    for r in runs:
      let run = r
      test testName(run.adapter, refusedTest):
        checkpoint run.onLoop.brief
        checkpoint run.offLoop.brief
        check run.onLoop.usage and run.offLoop.usage
        check run.onLoopAccepts == 0 and run.offLoopAccepts == 0
      test testName(run.adapter, namedTest):
        for s in [run.onLoop, run.offLoop]:
          checkpoint s.brief
          check "libpq 16.13" in s.msg
          check "libpq 17 or later" in s.msg
          check s.usage and s.sqlState == ""
      test testName(run.adapter, poolTest):
        checkpoint run.selfTest.brief
        checkpoint run.start.brief
        check run.selfTest.usage and "libpq 16.13" in run.selfTest.msg
        check run.start.usage and "libpq 16.13" in run.start.msg
      test testName(run.adapter, policyTest):
        checkpoint run.policyStart.brief
        check run.policyStart.usage and "libpq 16.13" in run.policyStart.msg
      test testName(run.adapter, acquireTest):
        checkpoint run.acquire.brief
        check run.acquire.usage and "libpq 16.13" in run.acquire.msg
      test testName(run.adapter, belowTest):
        checkpoint run.below.brief
        check run.below.usage and
          "PQlibVersion() returns 169999" in run.below.msg
      test testName(run.adapter, atTest):
        checkpoint run.at.brief
        check not run.at.raised and run.atServed
      test testName(run.adapter, reachesTest):
        checkpoint run.realOnLoop.brief
        checkpoint run.realOffLoop.brief
        check run.realOnLoopAccepts == 1 and run.realOffLoopAccepts >= 1
        check run.realOnLoop.name == "PgConnectionError" and
          run.realOnLoop.sqlState == "08001"
        check run.realOffLoop.name == "PgConnectionError" and
          run.realOffLoop.sqlState == "08001"
      test testName(run.adapter, poolsTest):
        checkpoint run.realProblem
        checkpoint run.realPolicyStart.brief
        check run.realVerdict == "" and run.realServed
        check run.realProblem == ""
        check run.realPolicyStart.name == "PgPoolRefused" and
          "refused before connecting: " in run.realPolicyStart.msg
finally:
  standIn.stop()
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  let names = adapters().mapIt(it.name)
  suite "test_libpq_below_17_is_refused: falsifying mutation no_version_check":
    let run = runChild({guardSwitch: "no_version_check"})
    test "the run with FASTSTREAMS_PG_TEST_GUARD=no_version_check reported its tests":
      checkpoint run.report
      check run.results.len ==
        1 + names.len * (refusalTests.len + passingTests.len)
    for adapter in names:
      for scenario in refusalTests:
        let name = testName(adapter, scenario)
        test "killed by no_version_check: " & name:
          check run.results.hasKey(name)
          check not run.results.getOrDefault(name, true)
      for scenario in passingTests:
        let name = testName(adapter, scenario)
        test "still passes under no_version_check: " & name:
          check run.results.getOrDefault(name, false)
    test "still passes under no_version_check: " & realLibpqTest:
      check run.results.getOrDefault(realLibpqTest, false)
