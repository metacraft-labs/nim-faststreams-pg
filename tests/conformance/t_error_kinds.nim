# SPDX-License-Identifier: Apache-2.0

## test_errors_are_pg_errors_of_their_kind: every error the library raises
## derives from `PgError`, is of exactly one of its kinds, and carries the
## SQLSTATE that kind carries (src/faststreams_pg/core/types.nim, ERRORS;
## docs/users/README.md, Errors).
##
## AT COMPILE TIME (the `static` block below): every kind is public, in the
## interface each adapter exports (faststreams_pg/core/surface), and
## derives directly from `PgError`, so that no kind is another's; `PgError`
## derives from `CatchableError` and carries `sqlState`; and the error types
## the kinds replaced are no longer declared.
##
## AT RUN TIME, on each adapter (std/asyncdispatch, chronos and the blocking
## facade, each through its view in the conformance suite, adapter_*.nim),
## on PostgreSQL 17. Each scenario catches what the library raises as a
## `CatchableError`, and its test checks that the error derives from
## `PgError`, that it is of the one kind below and of no other, its
## `sqlState`, and what its message must say:
## 1. a server that cannot be reached (a port nothing listens on):
##    `PgConnectionError`, 08001, naming the target;
## 2. a connection whose backend the server terminated, given a query:
##    `PgConnectionError`, 08006;
## 3. a closed connection given a batch: `PgConnectionError`, 08003;
## 4. a statement the server rejects (`SELECT 1 / 0`): `query` raises
##    `PgServerError` with the server's SQLSTATE (22012) and message; and of
##    a batch of it and a statement after it, `raiseFor` raises the first
##    outcome as that `PgServerError` and the second as `PgPipelineAborted`,
##    with the same SQLSTATE;
## 5. pools that refuse to serve: `acquire` on a pool never started and on
##    a withheld one, and `start`, then `acquire`, on a pool whose self-test
##    fails (its target cannot be reached): `PgPoolRefused`, without a
##    SQLSTATE, the reason in the message; the reason the pool records is
##    the connection error's message, without the async traceback
##    std/asyncdispatch appends to it in these builds, and the refusal of
##    `acquire` carries it whole;
## 6. a pool of one connection, lent, whose `acquire` waits out its acquire
##    timeout of 100 ms: `PgDeadlineExceeded`, without a SQLSTATE;
## 7. programming errors: `LISTEN` on a `txUnnamed` connection; inside a row
##    callback, a batch and a wait for notifications on the connection whose
##    batch runs the callback; and, in a row callback, `getInt64` on a NULL
##    and on a text: `PgUsageError`, without a SQLSTATE;
## 8. the verified-TLS policy, on pools that require it and whose target is
##    TCP without TLS: `start` fails the self-test (`PgPoolRefused`, with the
##    policy's reason); and an `acquire` that opens a connection, the
##    self-test skipped, is refused before connecting (`PgConnectionError`,
##    08001);
## 9. a batch whose statement (`pg_sleep(2)`) still runs at its deadline,
##    200 ms away: `PgDeadlineExceeded`, without a SQLSTATE, saying that
##    the batch is cancelled on the server;
## 10. on the adapters whose batches take a `Canceller` (std/asyncdispatch
##    and chronos), a batch whose `Canceller` is triggered while its
##    statement runs: `PgCancelled`, without a SQLSTATE, naming the
##    `Canceller`;
## 11. on chronos, a batch whose future is cancelled while its statement
##    runs: chronos's own `CancelledError`, which is not an error of the
##    library: it derives from no `PgError` and is of none of its kinds.
##
## Vacuity guards, on each adapter: the connections of 2 and 3 served a
## query before they were dropped or closed, and the server reports the
## backend of 2 terminated; a pool of the same target, neither withheld nor
## under the policy, starts and serves, so that 5 and 8 are refused for
## what they set out to show; the connection of 6 was lent before the
## second `acquire`; and the row callbacks of 7 ran. A scenario that raised
## nothing fails its test. The tests of 9, 10 and 11 also check that each
## connection serves its next batch once the abandoned batch has drained,
## so that the batch was abandoned as the library abandons one, not left
## in flight.
##
## Falsifying mutations (`FASTSTREAMS_PG_TEST_ERRORS`,
## private/test_switches.nim), each run by this program in a child process
## of its own: `outside` (a pool's refusal, an acquire's deadline and the
## verified-TLS policy's refusal raised as errors that do not derive from
## `PgError`) fails 5, 6, both halves of 8 and 9 on every adapter;
## `server_as_connection` (a statement the server rejects raised as a
## `PgConnectionError`) fails 4; and `connection_without_sqlstate` (a
## `PgConnectionError` without its SQLSTATE) fails 1, 2, 3 and 8's
## `acquire`; and `keep_traceback` (the self-test's reason keeps that
## traceback) fails 5 on std/asyncdispatch only, the adapter that appends
## one. Each leaves the other scenarios and the vacuity guards passing.
## And `FASTSTREAMS_PG_TEST_CANCEL=ignore_canceller` (a `Canceller`
## triggered without waking its batches) fails 10, whose batch then
## returns, on both adapters that run it, and leaves the others passing.
##
## Stand-ins: none. Real adapters on a real server; the server that cannot
## be reached is a port nothing listens on.

import std/[exitprocs, macros, sequtils, strutils, tables, times, unittest]
import faststreams_pg/core/surface
import faststreams_pg/private/test_switches
import ../harness, ../harness/ports, ../helpers/faults
import ./conformance_suite, ./adapter_asyncdispatch, ./adapter_chronos,
  ./adapter_blocking

# At compile time (module header)

macro directParent(T: typedesc): string =
  ## The name of the type that the object type `T` derives from directly.
  let impl = getTypeInst(T)[1].getImpl
  expectKind(impl, nnkTypeDef)
  let inherit = impl[2][1]
  expectKind(inherit, nnkOfInherit)
  newLit($inherit[0])

template derivesFromPgError(T: typedesc) =
  doAssert directParent(T) == "PgError",
    $T & " derives from " & directParent(T) & ", not directly from PgError"

static:
  doAssert directParent(PgError) == "CatchableError"
  doAssert typeof(default(PgError).sqlState) is string
  derivesFromPgError(PgServerError)
  derivesFromPgError(PgPipelineAborted)
  derivesFromPgError(PgConnectionError)
  derivesFromPgError(PgDeadlineExceeded)
  derivesFromPgError(PgCancelled)
  derivesFromPgError(PgResultTooLarge)
  derivesFromPgError(PgPoolRefused)
  derivesFromPgError(PgUsageError)
  doAssert not declared(PgDriverError)
  doAssert not declared(PoolSelfTestError)
  doAssert not declared(PoolRefused)
  doAssert not declared(PoolTimeout)
  doAssert not declared(VerifiedTlsError)

# At run time

type
  Seen = object
    ## What one operation raised, as the test sees it.
    what: string       ## the operation
    raised: bool       ## it raised; false when it returned
    name: string       ## the type of what it raised
    pgError: bool      ## that derives from `PgError`
    kinds: seq[string] ## the kinds of the library it is of
    sqlState: string   ## its `sqlState`, when it is a `PgError`
    msg: string

  Run = object
    ## What the scenarios saw on one adapter (module header): what scenarios
    ## 1 to 8 raised, in order, and then what their vacuity guards found.
    adapter: string
    unreachable, dropped, closed: Seen
    query, rejected, aborted: Seen
    notStarted, withheld, failedStart, failedAcquire: Seen
    failedReason: string ## the reason the pool of 5 whose self-test failed records
    deadline: Seen
    listen, batchInUse, waitInUse, nullAsInt, textAsInt: Seen
    policyAtStart, policyAtAcquire: Seen
    batchDeadline, cancelled, futureCancelled: Seen
    droppedServed, terminated, closedServed, controlServes, lent: bool
    abandonedServe: seq[bool] ## the connections of 9 to 11, after each
    callbacks: int

proc kindsOf(e: ref CatchableError): seq[string] =
  ## The kinds of the library `e` is of; exactly one for an error of the
  ## library.
  if e of PgServerError: result.add "PgServerError"
  if e of PgPipelineAborted: result.add "PgPipelineAborted"
  if e of PgConnectionError: result.add "PgConnectionError"
  if e of PgDeadlineExceeded: result.add "PgDeadlineExceeded"
  if e of PgCancelled: result.add "PgCancelled"
  if e of PgResultTooLarge: result.add "PgResultTooLarge"
  if e of PgPoolRefused: result.add "PgPoolRefused"
  if e of PgUsageError: result.add "PgUsageError"

proc seen(what: string; operation: proc ()): Seen =
  ## Runs `operation`, and records what it raised, caught as any
  ## `CatchableError`, so that an error outside the library's kinds is seen
  ## too.
  result.what = what
  try:
    operation()
  except CatchableError as e:
    result.raised = true
    result.name = $e.name
    result.msg = e.msg
    result.pgError = e of PgError
    if result.pgError: result.sqlState = (ref PgError)(e).sqlState
    result.kinds = kindsOf(e)

proc isKind(s: Seen; kind: string; sqlState = ""): bool =
  ## `s` raised an error of the library of `kind`, and of no other kind,
  ## with `sqlState`.
  s.raised and s.pgError and s.kinds == @[kind] and s.sqlState == sqlState

proc says(s: Seen; text: string): bool = text in s.msg

proc brief(s: Seen): string =
  ## What `s` raised, in a few words, for the log.
  result = s.what & ": "
  if not s.raised: result.add "returned"
  elif s.sqlState.len > 0: result.add s.name & " " & s.sqlState
  else: result.add s.name

proc firstValue(r: PgResult): string =
  if r.rows.len > 0 and r.rows[0].values.len > 0:
    r.rows[0].values[0].get("NULL")
  else:
    "(no row)"

proc serves(a: ConformanceAdapter; c: PgConnection): bool =
  a.query(c, statement("SELECT 'served'"), @[]).firstValue == "served"

proc terminate(observer: ConformanceAdapter; oc: PgConnection;
               pid: int): bool =
  ## Has the server terminate the backend `pid`, and waits until it has
  ## exited (https://www.postgresql.org/docs/17/functions-admin.html#FUNCTIONS-ADMIN-SIGNAL):
  ## the backend sends its client a FATAL error and closes the connection.
  observer.query(oc, statement("SELECT pg_terminate_backend($1, 10000)",
                               [Int4Oid]), @[param(pid)]).firstValue == "t"

proc ignore(channel, payload: string; pid: int) {.gcsafe.} = discard

proc scenarios(a: ConformanceAdapter; target, nowhere: string;
               observer: ConformanceAdapter; oc: PgConnection): Run =
  ## Every scenario of the module header on `a`. `target` is the server,
  ## over TCP without TLS; `nowhere` a port nothing listens on; `oc` a
  ## connection of `observer`, which terminates a backend for scenario 2.
  result.adapter = a.name
  let name = "errors-" & a.name
  var runAbandonedServe: seq[bool]

  # 1. A server that cannot be reached.
  result.unreachable = seen("connect", proc () =
    a.connect(nowhere, session).close())

  # 2. A connection the server dropped.
  block:
    let c = a.connect(target, session)
    result.droppedServed = a.serves(c)
    result.terminated = observer.terminate(oc, c.backendPid)
    result.dropped = seen("query", proc () =
      discard a.query(c, statement("SELECT 1"), @[]))
    c.close()

  # 3. A closed connection.
  block:
    let c = a.connect(target, session)
    result.closedServed = a.serves(c)
    c.close()
    result.closed = seen("runBatch", proc () =
      discard a.runBatch(c, @[item(statement("SELECT 1"))]))

  # 4. A statement the server rejects.
  block:
    let c = a.connect(target, session)
    try:
      result.query = seen("query", proc () =
        discard a.query(c, statement("SELECT 1 / 0"), @[]))
      let outs = a.runBatch(c, @[item(statement("SELECT 1 / 0")),
                                 item(statement("SELECT 2"))])
      if outs.len == 2:
        result.rejected = seen("raiseFor", proc () = outs[0].raiseFor())
        result.aborted = seen("raiseFor", proc () = outs[1].raiseFor())
    finally:
      c.close()

  # The control of 5 and 8: a pool of the same target serves.
  block:
    let p = a.newPool(name & "-control", target, session, 1)
    a.start(p)
    let c = a.acquire(p)
    result.controlServes = a.serves(c)
    a.release(p, c)
    p.close()

  # 5. Pools that refuse to serve.
  block:
    let never = a.newPool(name & "-not-started", target, session, 1)
    result.notStarted = seen("acquire", proc () = discard a.acquire(never))
    never.close()
    let held = a.newPool(name & "-withheld", target, session, 1)
    held.withhold("withheld by the test")
    a.start(held) # does nothing for a withheld pool
    result.withheld = seen("acquire", proc () = discard a.acquire(held))
    held.close()
    let failing = a.newPool(name & "-self-test", nowhere, session, 1)
    result.failedStart = seen("start", proc () = a.start(failing))
    result.failedReason = failing.refused
    result.failedAcquire = seen("acquire", proc () =
      discard a.acquire(failing))
    failing.close()

  # 6. An acquire that waits out its timeout.
  block:
    let p = a.newPool(name & "-deadline", target, session, 1)
    p.acquireTimeoutMs = 100
    a.start(p)
    let c = a.acquire(p)
    result.lent = p.open == 1 and p.idleCount == 0
    result.deadline = seen("acquire", proc () = discard a.acquire(p))
    a.release(p, c)
    p.close()

  # 7. Programming errors.
  block:
    let c = a.connect(target, txUnnamed)
    try:
      result.listen = seen("listen", proc () =
        a.listen(c, "error_kinds", ignore))
      var batchInUse, waitInUse, nullAsInt, textAsInt: Seen
      var callbacks = 0
      discard a.forEachRow(c, statement("SELECT 1"), @[],
        proc (row: PgRowBorrowed) =
        inc callbacks
        batchInUse = seen("runBatch", proc () =
          discard a.runBatch(c, @[item(statement("SELECT 2"))]))
        waitInUse = seen("a wait for notifications", proc () =
          discard a.waitNotifications(c, 10)))
      discard a.forEachRow(c, statement("SELECT NULL::int8, 'text'::text"),
                           @[], proc (row: PgRowBorrowed) =
        inc callbacks
        nullAsInt = seen("getInt64 of NULL", proc () =
          discard row.getInt64(0))
        textAsInt = seen("getInt64 of a text", proc () =
          discard row.getInt64(1)))
      result.batchInUse = batchInUse
      result.waitInUse = waitInUse
      result.nullAsInt = nullAsInt
      result.textAsInt = textAsInt
      result.callbacks = callbacks
    finally:
      c.close()

  # 8. The verified-TLS policy.
  block:
    let atStart = a.newPool(name & "-policy-start", target, session, 1)
    atStart.rotation.requireVerifiedTls = true
    result.policyAtStart = seen("start", proc () = a.start(atStart))
    atStart.close()
    let atAcquire = a.newPool(name & "-policy-acquire", target, session, 1)
    atAcquire.rotation.requireVerifiedTls = true
    atAcquire.started = true # skips the self-test: acquire is under test here
    result.policyAtAcquire = seen("acquire", proc () =
      discard a.acquire(atAcquire))
    atAcquire.close()

  # 9 to 11. Batches abandoned while their statement runs; each connection
  # then serves its next batch, which waits for the drain.
  proc abandoned(what: string; abandon: proc (c: PgConnection;
                 items: seq[BatchItem]): seq[Outcome]): Seen =
    let c = a.connect(target, session)
    try:
      result = seen(what, proc () =
        discard abandon(c, @[item(statement("SELECT pg_sleep(2)"))]))
      var serves = false
      try:
        serves = a.serves(c)
      except CatchableError:
        discard # not served: the vacuity guard fails
      runAbandonedServe.add serves
    finally:
      c.close()
  result.batchDeadline = abandoned("runBatch with a deadline",
    proc (c: PgConnection; items: seq[BatchItem]): seq[Outcome] =
    a.runBatchWithin(c, items, deadlineIn(initDuration(milliseconds = 200))))
  if a.runBatchCancelled != nil:
    result.cancelled = abandoned("runBatch with a Canceller",
      proc (c: PgConnection; items: seq[BatchItem]): seq[Outcome] =
      a.runBatchCancelled(c, items, 200))
  if a.runBatchFutureCancelled != nil:
    result.futureCancelled = abandoned("a cancelled future",
      proc (c: PgConnection; items: seq[BatchItem]): seq[Outcome] =
      a.runBatchFutureCancelled(c, items, 200))
  result.abandonedServe = runAbandonedServe

const
  unreachableTest = "1. a server that cannot be reached: PgConnectionError, 08001"
  droppedTest = "2. a connection the server dropped: PgConnectionError, 08006"
  closedTest = "3. a closed connection: PgConnectionError, 08003"
  rejectedTest = "4. a statement the server rejects: PgServerError with its SQLSTATE, and PgPipelineAborted after it"
  refusedTest = "5. pools that refuse to serve: PgPoolRefused"
  deadlineTest = "6. an acquire that waits out its timeout: PgDeadlineExceeded"
  misuseTest = "7. programming errors: PgUsageError"
  policyStartTest = "8. the verified-TLS policy at start: PgPoolRefused"
  policyAcquireTest = "8. the verified-TLS policy refuses a connection: PgConnectionError, 08001"
  batchDeadlineTest = "9. a batch whose deadline passes: PgDeadlineExceeded"
  cancellerTest = "10. a batch whose Canceller is triggered: PgCancelled"
  futureTest = "11. a cancelled chronos future: CancelledError, not an error of the library"
  vacuityTest = "vacuity: the connections served first, a pool of the target serves, the callbacks ran"
  commonTests = [unreachableTest, droppedTest, closedTest, rejectedTest,
                 refusedTest, deadlineTest, misuseTest, policyStartTest,
                 policyAcquireTest, batchDeadlineTest, vacuityTest]

proc scenarioTests(a: ConformanceAdapter): seq[string] =
  ## The scenarios' tests on adapter `a`: 10 where its batches take a
  ## `Canceller`, 11 where its futures can be cancelled.
  result = @commonTests
  if a.runBatchCancelled != nil: result.add cancellerTest
  if a.runBatchFutureCancelled != nil: result.add futureTest

proc adapters(): seq[ConformanceAdapter] =
  @[asyncdispatchAdapter(), chronosAdapter(), blockingAdapter()]

proc testName(adapter, test: string): string = adapter & ": " & test

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let target = h.target(h.cluster(17), tcp)
  let nowhere = "host=127.0.0.1 port=" & $pickPort() & " dbname=postgres " &
    "user=postgres sslmode=disable gssencmode=disable connect_timeout=5"
  let observer = blockingAdapter()
  let oc = observer.connect(target, session)
  var runs: seq[Run]
  for a in adapters():
    runs.add a.scenarios(target, nowhere, observer, oc)
  oc.close()
  for r in runs:
    let raised = [r.unreachable, r.dropped, r.closed, r.query, r.rejected,
                  r.aborted, r.notStarted, r.withheld, r.failedStart,
                  r.failedAcquire, r.deadline, r.listen, r.batchInUse,
                  r.waitInUse, r.nullAsInt, r.textAsInt, r.policyAtStart,
                  r.policyAtAcquire, r.batchDeadline, r.cancelled,
                  r.futureCancelled]
    echo "    ", r.adapter, ": ", raised.mapIt(it.brief).join("; ")

  suite "test_errors_are_pg_errors_of_their_kind":
    for r in runs:
      let run = r
      test testName(run.adapter, unreachableTest):
        checkpoint $run.unreachable
        check run.unreachable.isKind("PgConnectionError", "08001")
        check run.unreachable.says("cannot connect to PostgreSQL (")
      test testName(run.adapter, droppedTest):
        checkpoint $run.dropped
        check run.dropped.isKind("PgConnectionError", "08006")
      test testName(run.adapter, closedTest):
        checkpoint $run.closed
        check run.closed.isKind("PgConnectionError", "08003")
      test testName(run.adapter, rejectedTest):
        for s in [run.query, run.rejected, run.aborted]: checkpoint $s
        check run.query.isKind("PgServerError", "22012")
        check run.query.says("division by zero")
        check run.rejected.isKind("PgServerError", "22012")
        check run.rejected.says("division by zero")
        check run.aborted.isKind("PgPipelineAborted", "22012")
      test testName(run.adapter, refusedTest):
        for s in [run.notStarted, run.withheld, run.failedStart,
                  run.failedAcquire]: checkpoint $s
        check run.notStarted.isKind("PgPoolRefused")
        check run.notStarted.says("was not started")
        check run.withheld.isKind("PgPoolRefused")
        check run.withheld.says("withheld by the test")
        check run.failedStart.isKind("PgPoolRefused")
        check run.failedStart.says("failed its self-test: cannot connect")
        check run.failedAcquire.isKind("PgPoolRefused")
        check run.failedAcquire.says("refuses to serve: cannot connect")
        checkpoint "the recorded reason: " & run.failedReason
        check run.failedReason.startsWith(
            "cannot connect: cannot connect to PostgreSQL (")
        check "Async traceback" notin run.failedReason
        check run.failedAcquire.says("refuses to serve: " & run.failedReason)
      test testName(run.adapter, deadlineTest):
        checkpoint $run.deadline
        check run.deadline.isKind("PgDeadlineExceeded")
        check run.deadline.says("no connection of pool")
      test testName(run.adapter, misuseTest):
        for s in [run.listen, run.batchInUse, run.waitInUse, run.nullAsInt,
                  run.textAsInt]: checkpoint $s
        check run.listen.isKind("PgUsageError")
        check run.listen.says("LISTEN needs a session connection")
        check run.batchInUse.isKind("PgUsageError")
        check run.batchInUse.says("in use by another operation")
        check run.waitInUse.isKind("PgUsageError")
        check run.waitInUse.says("in use by another operation")
        check run.nullAsInt.isKind("PgUsageError")
        check run.nullAsInt.says("is NULL")
        check run.textAsInt.isKind("PgUsageError")
        check run.textAsInt.says("does not hold a 64-bit integer")
      test testName(run.adapter, policyStartTest):
        checkpoint $run.policyAtStart
        check run.policyAtStart.isKind("PgPoolRefused")
        check run.policyAtStart.says("refused before connecting: ")
        check run.policyAtStart.says("sslmode=disable")
      test testName(run.adapter, policyAcquireTest):
        checkpoint $run.policyAtAcquire
        check run.policyAtAcquire.isKind("PgConnectionError", "08001")
        check run.policyAtAcquire.says("refused before connecting: ")
      test testName(run.adapter, batchDeadlineTest):
        checkpoint $run.batchDeadline
        check run.batchDeadline.isKind("PgDeadlineExceeded")
        check run.batchDeadline.says("it is cancelled on the server")
        check run.abandonedServe.len >= 1 and run.abandonedServe[0]
      if run.adapter in ["asyncdispatch", "chronos"]:
        test testName(run.adapter, cancellerTest):
          checkpoint $run.cancelled
          check run.cancelled.isKind("PgCancelled")
          check run.cancelled.says("Canceller")
          check run.abandonedServe.len >= 2 and run.abandonedServe[1]
      if run.adapter == "chronos":
        test testName(run.adapter, futureTest):
          checkpoint $run.futureCancelled
          check run.futureCancelled.raised
          check run.futureCancelled.name == "CancelledError"
          check not run.futureCancelled.pgError
          check run.futureCancelled.kinds.len == 0
          check run.abandonedServe.len >= 3 and run.abandonedServe[2]
      test testName(run.adapter, vacuityTest):
        check run.droppedServed and run.terminated
        check run.closedServed
        check run.controlServes
        check run.lent
        check run.callbacks == 2
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  type Fault = tuple
    name: string
    breaks: seq[string] ## the scenarios whose tests it must fail
    only: string ## the one adapter on which it fails them; "" for every one

  type FaultRun = tuple
    switch: string ## the variable that sets it
    fault: Fault

  let faults: seq[FaultRun] = @[
    (switch: errorsSwitch, fault: (name: "outside", breaks: @[refusedTest,
        deadlineTest, policyStartTest, policyAcquireTest, batchDeadlineTest],
        only: "")),
    (switch: errorsSwitch, fault: (name: "server_as_connection",
                                   breaks: @[rejectedTest], only: "")),
    (switch: errorsSwitch, fault: (name: "connection_without_sqlstate",
     breaks: @[unreachableTest, droppedTest, closedTest, policyAcquireTest],
     only: "")),
    (switch: errorsSwitch, fault: (name: "keep_traceback",
                                   breaks: @[refusedTest],
                                   only: "asyncdispatch")),
    (switch: cancelSwitch, fault: (name: "ignore_canceller",
                                   breaks: @[cancellerTest], only: ""))]
  var testCount = 0
  for a in adapters(): testCount += a.scenarioTests.len

  for (switch, fault) in faults:
    suite "test_errors_are_pg_errors_of_their_kind: falsifying mutation " &
        fault.name:
      let run = runChild({switch: fault.name})
      test "the run with " & switch & "=" & fault.name &
          " reported its tests":
        checkpoint run.report
        check run.results.len == testCount
      for a in adapters():
        let adapter = a.name
        for scenario in a.scenarioTests:
          let name = testName(adapter, scenario)
          if scenario in fault.breaks and
              (fault.only.len == 0 or fault.only == adapter):
            test "killed by " & fault.name & ": " & name:
              check run.results.hasKey(name)
              check not run.results.getOrDefault(name, true)
          else:
            test "still passes under " & fault.name & ": " & name:
              check run.results.getOrDefault(name, false)
