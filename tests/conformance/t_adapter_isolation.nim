# SPDX-License-Identifier: Apache-2.0

## test_another_adapters_module_is_refused: a connection and a pool belong to
## the adapter whose module created them (src/faststreams_pg/core/ownership.nim):
## one program may use several adapters, each from modules of its own, and
## a pool or a connection reached through another adapter's module raises
## `PgUsageError` before anything is sent.
##
## For each adapter (std/asyncdispatch, chronos, the blocking facade) and
## each other one, on PostgreSQL 17: a session connection and a started
## on-demand pool of the first, holding one idle connection and one lent
## out. Through the other adapter's module (its view in the conformance
## suite, adapter_*.nim), each operation on them raises `PgUsageError`:
## `runBatch`, `query`, `forEachRow` and `exec`, each with an `INSERT` of a
## row naming the pair; `listen`; a wait for notifications; and the pool's
## `start`, `acquire` and `release`. So does the first adapter's `release`
## of a connection the other adapter opened, into the first's pool.
## Nothing reached the server (no row naming the pair, read on a new
## connection; no channel subscribed), and afterwards the connection and the
## pool serve their own adapter (two queries on the connection; the pool
## still holds its idle connection, and lends one that answers).
##
## Vacuity guards: before the attempts, the connection and the pool serve
## their own adapter; each pair reports an outcome for every operation; and
## the rows are counted by a query that does see a row inserted through the
## right adapter (the first one), so a count that read nothing cannot pass.
##
## Falsifying mutation: `FASTSTREAMS_PG_TEST_GUARD=no_adapter_check`
## (private/test_switches.nim) skips the check. Run by this program in a
## child process, it fails every pair's refusals (operations run, or fail
## otherwise, where they should be refused), and the blocking facade's
## batches then reach the server on the event-loop adapters' connections,
## while the checks before the attempts still pass.
##
## Stand-ins: none. Real adapters, on a real server.

import std/[exitprocs, sequtils, strutils, tables, unittest]
import faststreams_pg/core/surface
import faststreams_pg/private/test_switches
import ../harness, ../helpers/faults
import ./conformance_suite, ./adapter_asyncdispatch, ./adapter_chronos,
  ./adapter_blocking

type
  Code = enum
    ## What one attempted operation did.
    notRun = "not run"
    refused = "raised PgUsageError"
    otherError = "raised another error"
    returned = "returned"

  Scenario = object
    owner, other: ConformanceAdapter
    source: string        ## names the pair in the rows its attempts insert
    conn: PgConnection    ## the owner's
    pool: PgPool          ## the owner's
    lent: PgConnection    ## lent by the owner's pool
    foreign: PgConnection ## the other adapter's
    codes: seq[Code]

  Operation = tuple
    name: string
    run: proc (s: Scenario) {.nimcall.}

proc marker(s: Scenario): string =
  "INSERT INTO isolation_log (source) VALUES ('" & s.source & "')"

proc onNotify(channel, payload: string; pid: int) {.gcsafe.} = discard

let operations: seq[Operation] = @[
  (name: "runBatch", run: proc (s: Scenario) {.nimcall.} =
    discard s.other.runBatch(s.conn, @[item(statement(s.marker))])),
  (name: "query", run: proc (s: Scenario) {.nimcall.} =
    discard s.other.query(s.conn, statement(s.marker & " RETURNING source"),
                          @[])),
  (name: "forEachRow", run: proc (s: Scenario) {.nimcall.} =
    discard s.other.forEachRow(s.conn, statement(s.marker &
        " RETURNING source"), @[], proc (row: PgRowBorrowed) = discard)),
  (name: "exec", run: proc (s: Scenario) {.nimcall.} =
    discard s.other.exec(s.conn, s.marker)),
  (name: "listen", run: proc (s: Scenario) {.nimcall.} =
    s.other.listen(s.conn, "isolation", onNotify)),
  (name: "a wait for notifications", run: proc (s: Scenario) {.nimcall.} =
    discard s.other.waitNotifications(s.conn, 10)),
  (name: "start", run: proc (s: Scenario) {.nimcall.} =
    s.other.start(s.pool)),
  (name: "acquire", run: proc (s: Scenario) {.nimcall.} =
    discard s.other.acquire(s.pool)),
  (name: "release", run: proc (s: Scenario) {.nimcall.} =
    s.other.release(s.pool, s.lent)),
  (name: "the owner's release of the other adapter's connection",
   run: proc (s: Scenario) {.nimcall.} =
    s.owner.release(s.pool, s.foreign))]

proc attempt(s: var Scenario) =
  s.codes = @[]
  for op in operations:
    # A faulty run lets the operation reach another adapter's binding or
    # loop, where it can fail in any way, a defect included; the test
    # records that it did not raise PgUsageError.
    var code: Code
    try:
      op.run(s)
      code = returned
    except PgUsageError:
      code = refused
    except Exception:
      code = otherError
    s.codes.add code

proc describe(codes: seq[Code]): string =
  for i, op in operations:
    let code = if i < codes.len: codes[i] else: notRun
    result.add "\n      " & op.name & ": " & $code

proc answers(a: ConformanceAdapter; c: PgConnection; value: string): bool =
  try:
    let r = a.query(c, statement("SELECT $1::text", [TextOid]), @[param(value)])
    r.rows.len == 1 and r.rows[0].values[0] == some(value)
  except CatchableError:
    false

proc serves(s: Scenario): bool =
  ## The connection answers two queries through its own adapter, and the
  ## pool, still holding its idle connection, lends one that answers.
  if not s.conn.isOpen or not s.owner.answers(s.conn, "first") or
      not s.owner.answers(s.conn, "second"):
    return false
  if s.pool.idleCount != 1: return false
  try:
    let c = s.owner.acquire(s.pool)
    result = s.owner.answers(c, "from the pool")
    s.owner.release(s.pool, c)
  except CatchableError:
    result = false

proc logged(target, source: string): int =
  ## The rows that name `source`, read on a new connection.
  let a = blockingAdapter()
  let c = a.connect(target, session)
  try:
    let r = a.query(c, statement("SELECT count(*)::int4 FROM isolation_log " &
                                 "WHERE source = $1", [TextOid]), @[param(source)])
    parseInt(r.rows[0].values[0].get)
  finally:
    c.close()

proc refusedName(s: Scenario): string =
  s.source & ": every operation raises PgUsageError"
proc reportedName(s: Scenario): string =
  "vacuity: " & s.source & ": every operation reported an outcome"
proc nothingSentName(s: Scenario): string =
  s.source & ": nothing reached the server"
proc servedBeforeName(s: Scenario): string =
  "vacuity: " & s.source & ": the connection and the pool serve their own adapter"
proc servedAfterName(s: Scenario): string =
  s.source & ": afterwards the connection and the pool still serve their own adapter"

proc adapters(): seq[ConformanceAdapter] =
  @[asyncdispatchAdapter(), chronosAdapter(), blockingAdapter()]

proc pairs(): seq[Scenario] =
  ## Every adapter with every other one, not yet set up.
  for owner in adapters():
    for other in adapters():
      if owner.name != other.name:
        result.add Scenario(owner: owner, other: other,
                            source: owner.name & " via " & other.name)

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let target = h.target(h.cluster(17), tcp)
  block:
    let a = blockingAdapter()
    let su = a.connect(target, session)
    discard a.exec(su, "CREATE TABLE isolation_log (source text NOT NULL)")
    su.close()

  # The count's own control: a row inserted through the right adapter.
  let control = blockingAdapter()
  block:
    let c = control.connect(target, session)
    discard control.exec(c, "INSERT INTO isolation_log (source) " &
                            "VALUES ('control')")
    c.close()
  let controlRows = logged(target, "control")

  for scenario in pairs():
    var s = scenario
    s.conn = s.owner.connect(target, session)
    s.pool = s.owner.newPool(s.source, target, session, 4)
    s.owner.start(s.pool)
    let idle = s.owner.acquire(s.pool)
    s.lent = s.owner.acquire(s.pool)
    s.owner.release(s.pool, idle)
    s.foreign = s.other.connect(target, session)
    let servedBefore = s.serves()
    s.attempt()
    let rows = logged(target, s.source)
    let channels = s.conn.channels
    let servedAfter = s.serves()

    suite "test_another_adapters_module_is_refused: " & s.source:
      test s.reportedName:
        checkpoint describe(s.codes)
        check s.codes.len == operations.len
        check notRun notin s.codes
      test s.refusedName:
        checkpoint describe(s.codes)
        check s.codes.len == operations.len
        for i, op in operations:
          checkpoint op.name
          check i < s.codes.len and s.codes[i] == refused
      test s.nothingSentName:
        check controlRows == 1
        check rows == 0
        check channels.len == 0
      test s.servedBeforeName:
        check servedBefore
      test s.servedAfterName:
        check servedAfter

    for c in [s.conn, s.foreign, s.lent]:
      try:
        c.close()
      except CatchableError:
        discard # a faulty run may have left them unusable
    try:
      s.pool.close()
    except CatchableError:
      discard
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  let all = pairs()
  let fromBlocking = all.filterIt(it.other.name == "blocking")
  suite "test_another_adapters_module_is_refused: falsifying mutation no_adapter_check":
    let run = runChild({guardSwitch: "no_adapter_check"})
    test "the run with FASTSTREAMS_PG_TEST_GUARD=no_adapter_check reported its tests":
      checkpoint run.report
      check run.results.len > 0
    for name in all.mapIt(it.refusedName) & fromBlocking.mapIt(
        it.nothingSentName):
      test "killed by no_adapter_check: " & name:
        check run.results.hasKey(name)
        check not run.results.getOrDefault(name, true)
    for name in all.mapIt(it.reportedName) & all.mapIt(it.servedBeforeName):
      test "still passes under no_adapter_check: " & name:
        check run.results.getOrDefault(name, false)
