# SPDX-License-Identifier: Apache-2.0

## The conformance suite: what every adapter of the library must do alike,
## written once, against no event loop (docs/contributors/core-and-adapters.md).
##
## The suite drives an adapter through a `ConformanceAdapter`: one procedure
## per operation, which runs the adapter's operation to its end and returns
## its result or raises its error, whatever the adapter's futures are. Each
## adapter has a small module that builds one (adapter_asyncdispatch.nim);
## t_conformance.nim runs the suite on each of them. The suite itself imports
## only the library's shared interface (faststreams_pg/core/surface), never
## an adapter.
##
## A case runs on each target it applies to and returns what it found wrong
## (`Failures`); the runner (`runSuite`) runs each as a test of its own,
## named after the adapter, the target and the case, and counts the cases it
## ran. How many it must run is pinned by the program that runs the suite
## (t_conformance.nim), not computed from the cases' own filters, which a
## mistake can narrow (`appliesTo`).
##
## The cases:
## * BATCHES: a transaction's statements in one batch, in order, with their
##   row counts; a named statement used twice in it, prepared once under the
##   profiles that name statements, and none named under `txUnnamed`.
## * OWNED RESULTS: column names, rows and values, NULL apart from the empty
##   string, intact after later batches on the same connection.
## * BORROWED ROWS: each row's exact bytes inside its callback, and, in the
##   poisoned build (`-d:pgPoisonBorrowed`), views into libpq's buffer that
##   are overwritten when the callback returns.
## * ERRORS: a failing statement has the server's error as its outcome and
##   the later ones are aborted with its SQLSTATE, and `query` raises it as
##   the statement's error (`PgServerError`); a Parse the server refuses is
##   its statement's error; a closed connection refuses a batch
##   (`PgConnectionError`, 08003); a server that cannot be reached fails the
##   connection (`PgConnectionError`, 08001).
## * PROFILES: the self-test passes on each profile's pooler, a pool of it
##   starts and serves, and a named statement runs in the profile's
##   statement mode; and the negative control, `txPrepared` against
##   PgBouncer with `max_prepared_statements = 0`, fails its self-test and
##   its pool refuses to serve.
## * LISTEN: on a session, a notification reaches its handler during a wait
##   and during a batch; on a transaction profile, LISTEN is refused before
##   anything is sent (`PgUsageError`, which carries no SQLSTATE).
## * DEADLINES AND CANCELLATION: a batch whose statement still runs on the
##   server is abandoned in each way the adapter offers: by its deadline,
##   on every adapter (`PgDeadlineExceeded`); by its `Canceller`, on the
##   adapters that take one (`PgCancelled`); and by cancelling its future,
##   on chronos, where it ends with chronos's own `CancelledError`, which is
##   not an error of the library. Neither error carries a SQLSTATE. Each
##   time the statement is cancelled on the server and the batch read to its
##   end: the connection's last drain read 57014, its cancel completed and
##   it kept the connection, whose next batch returns its own result. A
##   case that an adapter does not offer is not run on it (`Case.needs`),
##   and the program that runs the suite pins its count per adapter. This
##   reads the drain's record from the core (`lastDrain`), which is the
##   same on every adapter.

import std/[monotimes, options, os, sequtils, strutils, tables, times, unittest]
import faststreams_pg/core/surface
from faststreams_pg/core/connection import lastDrain, DrainRecord

type
  PoolOptions* = object
    ## What a pool is configured with beyond its target, profile and size,
    ## for the tests of each option on every adapter (`newPoolWith`).
    onNotice*: NoticeHandler
    catalog*: seq[Statement]
    warm*: bool
    hookScript*: string
      ## The on-connect hook, described rather than written, so that each
      ## adapter builds its own: when `hookScript` or `hookCheck` is set,
      ## the hook counts its run in `hookRuns`, runs `hookScript` as a script
      ## when it is not empty, then `hookCheck`, a query of one value, and
      ## raises `ValueError` with that value unless it is `ok`.
    hookCheck*: string
    hookRuns*: ref int

  ConformanceAdapter* = object
    ## An adapter as the suite drives it. Each procedure runs one operation
    ## to its end, then returns what it returned or raises what it raised.
    name*: string
    connect*: proc (target: string; profile: PoolProfile): PgConnection
    runBatch*: proc (c: PgConnection; items: seq[BatchItem]): seq[Outcome]
    query*: proc (c: PgConnection; stmt: Statement;
                  params: seq[PgParam]): PgResult
    forEachRow*: proc (c: PgConnection; stmt: Statement; params: seq[PgParam];
                       onRow: proc (row: PgRowBorrowed) {.closure.}): int64
    exec*: proc (c: PgConnection; sql: string): int64
    runScript*: proc (c: PgConnection; sql: string)
    rollbackIfOpen*: proc (c: PgConnection)
    refill*: proc (p: PgPool)
    pump*: proc (p: PgPool; ms: int)
      ## Lets `ms` milliseconds pass on the adapter's loop, so that a warm
      ## pool's refill runs; the blocking facade, which has no loop, calls
      ## its pool's `refill` meanwhile.
    listen*: proc (c: PgConnection; channel: string; onNotify: NotifyHandler)
    waitNotifications*: proc (c: PgConnection; timeoutMs: int): bool
    selfTest*: proc (target: string; profile: PoolProfile): string
    newPool*: proc (name, target: string; profile: PoolProfile;
                    maxSize: int): PgPool
    newPoolWith*: proc (name, target: string; profile: PoolProfile;
                        maxSize: int; options: PoolOptions): PgPool
      ## `newPool` with the options of `PoolOptions`.
    start*: proc (p: PgPool)
    acquire*: proc (p: PgPool): PgConnection
    release*: proc (p: PgPool; c: PgConnection)
    runBatchWithin*: proc (c: PgConnection; items: seq[BatchItem];
                           deadline: Deadline): seq[Outcome]
      ## `runBatch` with a deadline.
    runBatchCancelled*: proc (c: PgConnection; items: seq[BatchItem];
                              afterMs: int): seq[Outcome]
      ## `runBatch` given a `Canceller`, which is triggered `afterMs` after
      ## the batch starts; nil for an adapter whose batches take none.
    runBatchFutureCancelled*: proc (c: PgConnection; items: seq[BatchItem];
                                    afterMs: int): seq[Outcome]
      ## `runBatch`, whose future is cancelled `afterMs` after the batch
      ## starts; nil for an adapter whose futures cannot be cancelled.

  TargetKind* = enum
    tkServer          ## a profile against the pooler it is made for
    tkNegativeControl ## a profile against a pooler that cannot serve it
    tkUnreachable     ## nothing listens there

  Target* = object
    label*: string
    conninfo*: string
    profile*: PoolProfile
    kind*: TargetKind

  Failures* = seq[string]

  Case* = object
    name*: string
    applies*: proc (t: Target): bool {.nimcall.}
    run*: proc (a: ConformanceAdapter; t: Target): Failures {.nimcall.}
    needs*: proc (a: ConformanceAdapter): bool {.nimcall.}
      ## Whether the adapter offers what the case tests; nil for a case
      ## every adapter runs.

var tagCount = 0

proc freshTag(t: Target): string =
  ## A value no other case writes, so cases never see each other's rows.
  inc tagCount
  t.label.replace(" ", "-") & "-" & $tagCount

proc verify(failures: var Failures; what: string; ok: bool; got = "") =
  ## Records `what` as a failure unless `ok`, with what was found instead.
  if not ok: failures.add(if got.len > 0: what & ": got " & got else: what)

proc value(r: PgResult; row = 0; col = 0): string =
  if row < r.rows.len and col < r.rows[row].values.len:
    r.rows[row].values[col].get("NULL")
  else:
    "(no row " & $row & ")"

proc describe(outs: seq[Outcome]): string =
  $outs.mapIt(if it.ok: "ok" else: (if it.aborted: "aborted " else: "") &
      it.sqlState & " " & it.message)

template withConnection(a: ConformanceAdapter; t: Target; c, body: untyped) =
  let c = a.connect(t.conninfo, t.profile)
  try:
    body
  finally:
    c.close()

proc onServer(t: Target): bool = t.kind == tkServer

# Batches

proc batchCase(a: ConformanceAdapter; t: Target): Failures =
  let tag = freshTag(t)
  let insert = statement("INSERT INTO conformance_items (tag, qty) " &
                         "VALUES ($1, $2)", [TextOid, Int4Oid])
  let total = statement("SELECT sum(qty)::text FROM conformance_items " &
                        "WHERE tag = $1", [TextOid])
  withConnection(a, t, c):
    let outs = a.runBatch(c, @[item(Statement(sql: "BEGIN")),
                               item(insert, [param(tag), param(2)]),
                               item(insert, [param(tag), param(3)]),
                               item(total, [param(tag)]),
                               item(Statement(sql: "COMMIT"))])
    result.verify("five outcomes, all ok", outs.len == 5 and
                  outs.allIt(it.ok), describe(outs))
    if outs.len == 5:
      result.verify("each insert counts one row",
                    outs[1].result.rowsAffected == 1 and
                    outs[2].result.rowsAffected == 1)
      result.verify("the sum sees both inserts", outs[3].result.value == "5",
                    outs[3].result.value)
    let committed = a.query(c, total, @[param(tag)])
    result.verify("committed", committed.value == "5", committed.value)
    case t.profile
    of txUnnamed:
      result.verify("no named statement", c.preparedNames.len == 0,
                    $c.preparedNames)
    of txPrepared, session:
      result.verify("the statement used twice is prepared",
                    insert.name in c.preparedNames, $c.preparedNames)

# Owned and borrowed results

proc ownedCase(a: ConformanceAdapter; t: Target): Failures =
  withConnection(a, t, c):
    let r = a.query(c, statement(
        "SELECT g, CASE WHEN g = 2 THEN NULL WHEN g = 3 THEN '' " &
        "ELSE 'v' || g END AS v FROM generate_series(1, 4) g"), @[])
    for round in 1 .. 3:
      discard a.query(c, statement("SELECT repeat('x', 1000) " &
                                   "FROM generate_series(1, 50)"), @[])
    result.verify("the columns", r.columns == @["g", "v"], $r.columns)
    result.verify("four rows", r.rows.len == 4, $r.rows.len)
    if r.rows.len == 4:
      result.verify("a value", r.rows[0].values == @[some("1"), some("v1")],
                    $r.rows[0].values)
      result.verify("NULL", r.rows[1].values[1].isNone, $r.rows[1].values)
      result.verify("the empty string", r.rows[2].values[1] == some(""),
                    $r.rows[2].values)
      result.verify("the last row", r.rows[3].values[0] == some("4"),
                    $r.rows[3].values)

proc expectedRow(i: int): string = "row-" & $i & "-" & repeat('b', i * 5)

const borrowedRows = 20

proc borrowedBytesCase(a: ConformanceAdapter; t: Target): Failures =
  var exact = 0
  var seen = 0
  withConnection(a, t, c):
    let rows = a.forEachRow(c, statement(
        "SELECT 'row-' || g || '-' || repeat('b', g * 5) " &
        "FROM generate_series(1, " & $borrowedRows & ") g"), @[],
      proc (row: PgRowBorrowed) =
      inc seen
      if row.toString(0) == expectedRow(seen) and
          row.byteLen(0) == expectedRow(seen).len:
        inc exact)
    result.verify("every row counted", rows == borrowedRows, $rows)
    result.verify("each row's exact bytes inside its callback",
                  exact == borrowedRows, $exact)

proc borrowedViewsCase(a: ConformanceAdapter; t: Target): Failures =
  when defined(pgPoisonBorrowed):
    # The library overwrites a row's bytes once its callback has returned
    # and then shows them to this hook: a view that pointed at them was a
    # view into libpq's buffer, and dead after its callback.
    var lastAddress: pointer = nil
    var lastLen = 0
    var hookRuns, aliased, overwritten = 0
    borrowedReleaseHook = proc (values: seq[(pointer, int)]) =
      inc hookRuns
      let (p, n) = values[0]
      if p == lastAddress and n == lastLen:
        inc aliased
        var zero = true
        for k in 0 ..< n:
          if cast[ptr UncheckedArray[byte]](p)[k] != 0: zero = false
        if zero: inc overwritten
    try:
      withConnection(a, t, c):
        discard a.forEachRow(c, statement(
            "SELECT 'view-' || g FROM generate_series(1, " & $borrowedRows &
            ") g"), @[],
          proc (row: PgRowBorrowed) =
          lastAddress = row.rawValue(0)
          lastLen = row.byteLen(0))
    finally:
      borrowedReleaseHook = nil
    result.verify("the hook ran for every row", hookRuns == borrowedRows,
                  $hookRuns)
    result.verify("every view pointed into libpq's buffer",
                  aliased == borrowedRows, $aliased)
    result.verify("and that buffer was overwritten after the callback",
                  overwritten == borrowedRows, $overwritten)
  else:
    result.add "this case needs the poisoned build (-d:pgPoisonBorrowed)"

# Errors

proc failedStatementCase(a: ConformanceAdapter; t: Target): Failures =
  withConnection(a, t, c):
    let outs = a.runBatch(c, @[item(statement("SELECT 1 / 0")),
                               item(statement("SELECT 1 AS after_failure"))])
    result.verify("two outcomes", outs.len == 2, describe(outs))
    if outs.len == 2:
      result.verify("the failing statement has the server's error",
                    not outs[0].ok and not outs[0].aborted and
                    outs[0].sqlState == "22012", describe(outs))
      result.verify("the statement after it is aborted with that SQLSTATE",
                    outs[1].aborted and outs[1].sqlState == "22012",
                    describe(outs))
    try:
      discard a.query(c, statement("SELECT 1 / 0"), @[])
      result.add "query did not raise"
    except PgPipelineAborted as e:
      result.add "query raised the statement's error as aborted: " & e.msg
    except PgServerError as e:
      result.verify("query raises the statement's error", e.sqlState ==
                    "22012", e.sqlState)
    let after = a.query(c, statement("SELECT 'still serving'"), @[])
    result.verify("the connection serves the next batch",
                  after.value == "still serving", after.value)

proc refusedParseCase(a: ConformanceAdapter; t: Target): Failures =
  withConnection(a, t, c):
    let outs = a.runBatch(c, @[item(statement("SELEC 1 AS conformance_typo"))])
    result.verify("one outcome: the server's syntax error, not an abort",
                  outs.len == 1 and not outs[0].ok and not outs[0].aborted and
                  outs[0].sqlState == "42601", describe(outs))

proc closedConnectionCase(a: ConformanceAdapter; t: Target): Failures =
  let c = a.connect(t.conninfo, t.profile)
  c.close()
  result.verify("closed", not c.isOpen)
  try:
    discard a.runBatch(c, @[item(statement("SELECT 1"))])
    result.add "a batch on a closed connection did not raise"
  except PgConnectionError as e:
    result.verify("refused with 08003", e.sqlState == "08003", e.sqlState)

proc unreachableCase(a: ConformanceAdapter; t: Target): Failures =
  try:
    let c = a.connect(t.conninfo, t.profile)
    c.close()
    result.add "connected to a port nothing listens on"
  except PgConnectionError as e:
    result.verify("08001", e.sqlState == "08001", e.sqlState)
    result.verify("the error names the target",
                  "cannot connect to PostgreSQL (" in e.msg, e.msg)

# Profiles

proc profileCase(a: ConformanceAdapter; t: Target): Failures =
  let reason = a.selfTest(t.conninfo, t.profile)
  result.verify("the self-test passes", reason == "", reason)
  let p = a.newPool("conformance-" & t.label, t.conninfo, t.profile, 2)
  try:
    a.start(p)
    result.verify("the pool serves", p.refused == "", p.refused)
    let c = a.acquire(p)
    try:
      let s = statement("SELECT $1::int4 + 1 AS conformance_mode", [Int4Oid])
      for i in 1 .. 2:
        let r = a.query(c, s, @[param(i)])
        result.verify("the statement's result", r.value == $(i + 1), r.value)
      case t.profile
      of txUnnamed:
        result.verify("no named statement", c.preparedNames.len == 0,
                      $c.preparedNames)
      of txPrepared, session:
        result.verify("a named statement", s.name in c.preparedNames,
                      $c.preparedNames)
    finally:
      a.release(p, c)
  finally:
    p.close()

proc negativeControlCase(a: ConformanceAdapter; t: Target): Failures =
  let reason = a.selfTest(t.conninfo, t.profile)
  result.verify("the self-test fails, naming max_prepared_statements",
                "max_prepared_statements" in reason, reason)
  let p = a.newPool("conformance-refused-" & t.label, t.conninfo, t.profile, 2)
  try:
    try:
      a.start(p)
      result.add "start passed"
    except PgPoolRefused:
      discard
    try:
      let c = a.acquire(p)
      a.release(p, c)
      result.add "acquire served a connection"
    except PgPoolRefused as e:
      result.verify("acquire is refused with the reason",
                    "max_prepared_statements" in e.msg, e.msg)
  finally:
    p.close()

# LISTEN

proc notificationsCase(a: ConformanceAdapter; t: Target): Failures =
  let channel = "conformance_" & $tagCount
  inc tagCount
  var received: seq[string]
  let listener = a.connect(t.conninfo, session)
  let notifier = a.connect(t.conninfo, session)
  try:
    a.listen(listener, channel, proc (ch, payload: string;
        pid: int) {.gcsafe.} =
      received.add payload)
    result.verify("subscribed", listener.channels == @[channel],
                  $listener.channels)
    discard a.exec(notifier, "NOTIFY " & channel & ", 'during a wait'")
    for _ in 1 .. 50:
      if "during a wait" in received: break
      discard a.waitNotifications(listener, 100)
    result.verify("a notification arrives during a wait",
                  "during a wait" in received, $received)
    # Sent while the listener is idle, so the server delivers it at once;
    # the batch, which takes 200 ms, reads it among its results.
    discard a.exec(notifier, "NOTIFY " & channel & ", 'during a batch'")
    discard a.runBatch(listener, @[item(Statement(
        sql: "SELECT pg_sleep(0.2)"))])
    result.verify("a notification arrives during a batch",
                  "during a batch" in received, $received)
  finally:
    listener.close()
    notifier.close()

proc listenRefusedCase(a: ConformanceAdapter; t: Target): Failures =
  withConnection(a, t, c):
    try:
      a.listen(c, "conformance_refused", proc (ch, payload: string;
          pid: int) {.gcsafe.} = discard)
      result.add "LISTEN was not refused"
    except PgUsageError as e:
      result.verify("refused as a usage error, without a SQLSTATE",
                    e.sqlState == "", e.sqlState)
    result.verify("no channel subscribed", c.channels.len == 0, $c.channels)
    let r = a.query(c, statement("SELECT 'nothing was sent'"), @[])
    result.verify("the connection serves the next batch",
                  r.value == "nothing was sent", r.value)

# Deadlines and cancellation

const abandonedSleep = "SELECT pg_sleep(2) AS conformance_abandoned"
  ## The statement the abandoned batches run: long enough to be running
  ## when the batch is abandoned, short enough that a faulty run which
  ## never abandons it ends soon.

proc abandonedCase(a: ConformanceAdapter; t: Target;
                   abandon: proc (c: PgConnection;
                                  items: seq[BatchItem]): seq[Outcome];
                   judge: proc (e: ref CatchableError): string): Failures =
  ## A batch of `SELECT 1` and `abandonedSleep` that `abandon` runs and
  ## abandons; `judge` says what is wrong with what it raised, "" for
  ## nothing. Then the drain and the next batch, as the module header says.
  withConnection(a, t, c):
    let started = getMonoTime()
    try:
      discard abandon(c, @[item(statement("SELECT 1 AS conformance_first")),
                           item(statement(abandonedSleep))])
      result.add "the abandoned batch returned"
    except CatchableError as e:
      let wrong = judge(e)
      result.verify("what the batch raised", wrong.len == 0, wrong)
    let elapsedMs = (getMonoTime() - started).inMilliseconds
    result.verify("it ended before its statement would have",
                  elapsedMs < 1500, $elapsedMs & " ms")
    let next = a.query(c, statement("SELECT 'after the drain'"), @[])
    result.verify("the next batch returns its own result",
                  next.value == "after the drain", next.value)
    let d = c.lastDrain
    result.verify("the statement was cancelled on the server and drained",
                  d.ended and d.kept and d.cancelSent and
                  d.cancelCompleted and d.sqlState == "57014", $d)

proc pgErrorOf(e: ref CatchableError; kind: string): string =
  ## What is wrong with `e` as a `kind` of the library without a SQLSTATE.
  if $e.name != kind: return $e.name & ": " & e.msg
  if not (e of PgError): return $e.name & " is not a PgError"
  if (ref PgError)(e).sqlState.len > 0:
    return "SQLSTATE " & (ref PgError)(e).sqlState

proc deadlineCase(a: ConformanceAdapter; t: Target): Failures =
  abandonedCase(a, t, proc (c: PgConnection;
                            items: seq[BatchItem]): seq[Outcome] =
    a.runBatchWithin(c, items, deadlineIn(initDuration(milliseconds = 300))),
    proc (e: ref CatchableError): string = pgErrorOf(e, "PgDeadlineExceeded"))

proc cancellerCase(a: ConformanceAdapter; t: Target): Failures =
  abandonedCase(a, t, proc (c: PgConnection;
                            items: seq[BatchItem]): seq[Outcome] =
    a.runBatchCancelled(c, items, 300),
    proc (e: ref CatchableError): string = pgErrorOf(e, "PgCancelled"))

proc futureCancelledCase(a: ConformanceAdapter; t: Target): Failures =
  abandonedCase(a, t, proc (c: PgConnection;
                            items: seq[BatchItem]): seq[Outcome] =
    a.runBatchFutureCancelled(c, items, 300),
    proc (e: ref CatchableError): string =
      if $e.name != "CancelledError": $e.name & ": " & e.msg
      elif e of PgError: "CancelledError is a PgError"
      else: "")

let cases*: seq[Case] = @[
  Case(name: "batches: a transaction's statements in one batch, a statement used twice in it",
       applies: onServer, run: batchCase),
  Case(name: "owned results: rows and values, NULL apart from the empty string, kept across batches",
       applies: onServer, run: ownedCase),
  Case(name: "borrowed rows: each row's exact bytes inside its callback",
       applies: onServer, run: borrowedBytesCase),
  Case(name: "borrowed rows: views into libpq's buffer that die with their callback",
       applies: onServer, run: borrowedViewsCase),
  Case(name: "errors: a failing statement's outcome, the later ones aborted with its SQLSTATE",
       applies: onServer, run: failedStatementCase),
  Case(name: "errors: a Parse the server refuses is its statement's error",
       applies: onServer, run: refusedParseCase),
  Case(name: "errors: a closed connection refuses a batch",
       applies: onServer, run: closedConnectionCase),
  Case(name: "errors: a server that cannot be reached fails the connection",
       applies: proc (t: Target): bool = t.kind == tkUnreachable,
       run: unreachableCase),
  Case(name: "profiles: the self-test passes and statements run in the profile's mode",
       applies: onServer, run: profileCase),
  Case(name: "profiles: a profile its pooler cannot serve fails its self-test",
       applies: proc (t: Target): bool = t.kind == tkNegativeControl,
       run: negativeControlCase),
  Case(name: "LISTEN: notifications arrive during a wait and during a batch",
       applies: proc (t: Target): bool = t.kind == tkServer and
         t.profile == session,
       run: notificationsCase),
  Case(name: "LISTEN: refused on a transaction profile before anything is sent",
       applies: proc (t: Target): bool = t.kind == tkServer and
         t.profile != session,
       run: listenRefusedCase),
  Case(name: "deadlines: a batch's deadline fails it with PgDeadlineExceeded, and it is cancelled and drained",
       applies: onServer, run: deadlineCase),
  Case(name: "cancellation: a Canceller fails its batch with PgCancelled, and it is cancelled and drained",
       applies: onServer, run: cancellerCase,
       needs: proc (a: ConformanceAdapter): bool = a.runBatchCancelled != nil),
  Case(name: "cancellation: a cancelled future ends with CancelledError, and its batch is cancelled and drained",
       applies: onServer, run: futureCancelledCase,
       needs: proc (a: ConformanceAdapter): bool =
  a.runBatchFutureCancelled != nil)]

proc offers*(a: ConformanceAdapter; c: Case): bool =
  ## Whether adapter `a` runs case `c` at all (`Case.needs`).
  c.needs == nil or c.needs(a)

proc caseOnTarget*(t: Target; c: Case): string =
  ## Names a case on a target, whatever the adapter.
  t.label & ": " & c.name

proc testName*(a: ConformanceAdapter; t: Target; c: Case): string =
  a.name & ": " & caseOnTarget(t, c)

const narrowVar* = "FASTSTREAMS_PG_TEST_CONFORMANCE_NARROW"
  ## Names a case whose filter is narrowed, as by mistake, to leave out the
  ## targets on PostgreSQL 16: the fault of the count's pin
  ## (t_conformance.nim). Unset outside that fault's run.

proc appliesTo*(c: Case; t: Target): bool =
  ## Whether `c` runs on `t`: the case's own filter, which the fault
  ## `narrowVar` narrows.
  if not c.applies(t): return false
  not (getEnv(narrowVar) == c.name and t.label.startsWith("PostgreSQL 16"))

proc byTheirFilters*(a: ConformanceAdapter; targets: seq[Target]): int =
  ## How many cases the cases' own filters say run on `targets` on adapter
  ## `a`: what a count computed from them expects, which narrowing a filter
  ## shrinks with the runs (t_conformance.nim prints it beside the pinned
  ## count).
  for t in targets:
    for c in cases:
      if a.offers(c) and c.appliesTo(t): inc result

type SuiteRun* = object
  ## What `runSuite` ran on one adapter.
  ran*: int                      ## cases run
  perCase*: CountTable[string]   ## runs of each case, by its name
  perTarget*: CountTable[string] ## cases run on each target, by its label

proc runSuite*(a: ConformanceAdapter; targets: seq[Target];
               skip = ""): SuiteRun =
  ## Runs every case on every target it applies to, each as a test named
  ## by `testName`, and counts them. `skip` names one case on one target
  ## (`caseOnTarget`) not to run, on whichever adapter: the falsifying fault
  ## of the count (t_conformance.nim).
  for t in targets:
    suite "test_conformance_suite_on_every_adapter: " & a.name & ", " &
        t.label:
      for c in cases:
        if not a.offers(c) or not c.appliesTo(t): continue
        if caseOnTarget(t, c) == skip: continue
        let name = testName(a, t, c)
        test name:
          var failures: Failures
          try:
            failures = c.run(a, t)
          except CatchableError as e:
            failures.add "raised " & $e.name & ": " & e.msg
          inc result.ran
          result.perCase.inc c.name
          result.perTarget.inc t.label
          for f in failures: checkpoint f
          check failures.len == 0
