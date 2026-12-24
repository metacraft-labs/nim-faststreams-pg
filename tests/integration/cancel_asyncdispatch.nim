# SPDX-License-Identifier: Apache-2.0

## The deadline and cancellation scenarios (cancel_scenarios.nim) on the
## std/asyncdispatch adapter (src/faststreams_pg/asyncdispatch.nim). Each
## runs the adapter's own procedures on the calling thread's dispatcher,
## and an observer connection of the same adapter reads `pg_stat_activity`
## while a batch runs. The scenarios are described in the headers of the
## test programs that run them.
##
## Stand-ins: none here; the relay a scenario is given is one
## (tests/helpers/relay.nim), and the test program that uses it says why.

import std/[algorithm, asyncdispatch, monotimes, os, random, strutils, times]
import faststreams_pg/asyncdispatch
import faststreams_pg/core/connection
import faststreams_pg/private/test_switches
from faststreams_pg/private/libpq import PQsocket
import ./cancel_scenarios, ./descriptors, ./running_statement,
  ../helpers/[quiet, relay]

proc ms(n: int): Duration = initDuration(milliseconds = n)

proc eventually(cond: proc (): bool; seconds: float): bool =
  ## Runs the loop until `cond` holds, for at most `seconds`.
  let until = getMonoTime() + initDuration(milliseconds = int(seconds * 1000))
  while getMonoTime() < until:
    if cond(): return true
    waitFor sleepAsync(10)
  cond()

proc stateOf(observer: PgConnection; pid: int): string =
  ## The state of server process `pid`; "gone" when it has no row in
  ## `pg_stat_activity`.
  let r = waitFor observer.query(statement("SELECT coalesce((SELECT state " &
      "FROM pg_stat_activity WHERE pid = $1), 'gone')", [Int4Oid]),
      [param(pid)])
  r.rows[0].values[0].get

proc runningPid(observer: PgConnection; tag: string): int =
  ## The server process running a statement tagged `tag` now; 0 for none.
  ## (A batch's own results cannot say it: PostgreSQL keeps what it sends
  ## for a pipeline until the pipeline's Sync, so they reach the client
  ## only when the batch has ended,
  ## https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-PIPELINING.)
  let r = waitFor observer.query(statement("SELECT coalesce(max(pid), 0) " &
      "FROM pg_stat_activity WHERE state = 'active' AND " &
      "pid <> pg_backend_pid() AND position($1 in query) > 0", [TextOid]),
      [param(tag)])
  parseInt(r.rows[0].values[0].get)

proc runningBefore(observer: PgConnection; tag: string; started: MonoTime;
                   deadlineMs: float): int =
  ## The server process running a statement tagged `tag`, looked for every
  ## 5 ms until the deadline, `deadlineMs` after `started`; 0, said on the
  ## output, when the observer has not seen it by then. Only a look that
  ## has returned by the deadline counts, so a pid found is that of a
  ## statement the server ran before it; and the looking goes on until
  ## then, so a statement that reaches the server late on a busy host is
  ## still seen.
  while true:
    let pid = observer.runningPid(tag)
    if msSince(started) > deadlineMs: break
    if pid > 0: return pid
    waitFor sleepAsync(5)
  echo "    the observer did not see the statement tagged ", tag,
       " running before the deadline"
  0

proc runningCount(observer: PgConnection; tag: string): int =
  ## The server processes running a statement tagged `tag` now.
  let r = waitFor observer.query(statement("SELECT count(*)::int4 FROM " &
      "pg_stat_activity WHERE state = 'active' AND pid <> pg_backend_pid() " &
      "AND position($1 in query) > 0", [TextOid]), [param(tag)])
  parseInt(r.rows[0].values[0].get)

proc settle(fut: Future[seq[Outcome]]; failedAt: var MonoTime): Raised =
  ## Waits for the batch's future, and says what it raised and when.
  try:
    discard waitFor fut
  except CatchableError as e:
    result = raisedBy(e)
  failedAt = getMonoTime()

proc deadlineAndRelease*(target: string; profile: PoolProfile;
                         observerTarget, tag: string): (DeadlineSeen,
                             ReleaseSeen) =
  ## Scenarios D and R (t_deadlines.nim) on one target.
  var d: DeadlineSeen
  var r: ReleaseSeen
  let observer = waitFor connectPg(observerTarget, session)
  let p = newPgPool("deadline-" & tag, target, profile, maxSize = 1)
  waitFor p.start()
  let c = waitFor p.acquire()
  var callbacks = 0
  let items = @[
    item(statement("SELECT 1 AS first_of_" & tag),
         onRow = proc (row: PgRowBorrowed) = inc callbacks),
    item(statement(sleepTag(tag)))]
  let started = getMonoTime()
  var failedAt = started
  let fut = c.runBatch(items, deadlineIn(ms(200)))
  fut.addCallback(proc () = failedAt = getMonoTime())
  d.pid = observer.runningBefore(tag, started, 200.0)
  d.activeBefore = d.pid > 0
  var ignored: MonoTime
  d.raised = settle(fut, ignored)
  d.elapsedMs = msBetween(started, failedAt)
  d.drainingAfter = c.draining
  d.statsAfter = p.stats
  try:
    d.next = (waitFor c.query("SELECT 'next'")).rows[0].values[0].get("NULL")
  except CatchableError as e:
    d.next = "raised " & $raisedBy(e)
  # The next batch waited for the drain; should it not have, the drain is
  # still waited for here, so that its record is read once it has ended.
  discard eventually(proc (): bool = not c.draining, 3.0)
  d.drain = c.lastDrain
  d.callbacks = callbacks
  if d.pid > 0: d.stateAfter = observer.stateOf(d.pid)
  p.release(c)
  d.statsReleased = p.stats

  # R: a release while the connection drains.
  let c2 = waitFor p.acquire()
  let fut2 = c2.runBatch(@[item(statement(sleepTag(tag & "_r")))],
                         deadlineIn(ms(200)))
  r.raised = settle(fut2, ignored)
  p.release(c2)
  r.idleAtRelease = p.stats.idle
  r.drainingAtRelease = p.stats.draining
  r.idleLater = eventually(proc (): bool = p.stats.idle == 1, 3.0)
  try:
    let c3 = waitFor p.acquire(deadlineIn(ms(1000)))
    r.sameConnection = c3 == c2
    r.serves = (waitFor c3.query("SELECT 'served'")).rows[0].values[0] ==
        some("served")
    p.release(c3)
  except CatchableError as e:
    echo "    R: the next acquire failed: ", raisedBy(e)
  r.statsEnd = p.stats
  p.close()
  observer.close()
  (d, r)

proc acquireDeadline*(target, observerTarget, tag: string): AcquireSeen =
  ## Scenario A (t_deadlines.nim): a pool of two whose connections both run
  ## `pg_sleep(5)`, each bounded by a deadline of 1.5 s so that the scenario
  ## ends soon after.
  let observer = waitFor connectPg(observerTarget, session)
  let p = newPgPool("acquire-" & tag, target, session, maxSize = 2)
  waitFor p.start()
  let c1 = waitFor p.acquire()
  let c2 = waitFor p.acquire()
  let sleep = statement("SELECT pg_sleep(5) AS " & tag)
  let f1 = c1.runBatch(@[item(sleep)], deadlineIn(ms(1500)))
  let f2 = c2.runBatch(@[item(sleep)], deadlineIn(ms(1500)))
  discard eventually(proc (): bool = observer.runningCount(tag) == 2, 1.0)
  result.running = observer.runningCount(tag)
  result.taken = p.stats.open - p.stats.idle
  let started = getMonoTime()
  try:
    let c = waitFor p.acquire(deadlineIn(ms(50)))
    p.release(c)
  except CatchableError as e:
    result.raised = raisedBy(e)
  result.elapsedMs = msSince(started)
  result.deadlinesExpired = p.stats.deadlinesExpired
  var ignored: MonoTime
  discard settle(f1, ignored)
  discard settle(f2, ignored)
  p.release(c1)
  p.release(c2)
  result.recovered = eventually(proc (): bool = p.stats.idle == 2, 3.0)
  p.close()
  observer.close()

proc grace*(relayTarget, observerTarget: string; r: Relay;
            tag: string): GraceSeen =
  ## The scenario of t_cancel_grace.nim, through `r`, a relay to the
  ## server, with a grace period of 500 ms.
  let observer = waitFor connectPg(observerTarget, session)
  let p = newPgPool("grace-" & tag, relayTarget, session, maxSize = 1,
                    cancelGraceMs = 500)
  waitFor p.start()
  let c = waitFor p.acquire()
  let started = getMonoTime()
  let fut = c.runBatch(@[item(statement(sleepTag(tag)))], deadlineIn(ms(200)))
  result.activeBefore = observer.runningBefore(tag, started, 200.0) > 0
  r.stall()
  var failedAt: MonoTime
  result.raised = settle(fut, failedAt)
  discard eventually(proc (): bool = not c.draining, 3.0)
  result.closedAfterMs = msSince(started) - 200.0
  result.closed = not c.isOpen
  result.drain = c.lastDrain
  p.release(c)
  result.statsAfter = p.stats
  r.resume()
  try:
    let fresh = waitFor p.acquire(deadlineIn(ms(5000)))
    result.replaced = fresh != c and
        (waitFor fresh.query("SELECT 'fresh'")).rows[0].values[0] ==
        some("fresh")
    p.release(fresh)
  except CatchableError as e:
    echo "    the replacement failed: ", raisedBy(e)
  p.close()
  observer.close()

proc tlsCancel*(target: string; r: Relay; tag: string): TlsSeen =
  ## The scenario of t_cancel_tls.nim: a connection through `r`, a recording
  ## relay to the server, whose batch's deadline passes.
  let accepted = r.accepts
  let c = waitFor connectPg(target, session)
  try:
    var failedAt: MonoTime
    result.raised = settle(c.runBatch(@[item(statement(sleepTag(tag)))],
                                      deadlineIn(ms(200))), failedAt)
    try:
      result.next = (waitFor c.query("SELECT 'next'")).rows[0].values[0].get(
          "NULL")
    except CatchableError as e:
      result.next = "raised " & $raisedBy(e)
    result.drain = c.lastDrain
  finally:
    c.close()
  result.accepted = r.accepts - accepted
  result.connectionFirst = r.firstCode(accepted)
  result.cancelFirst = r.firstCode(accepted + 1)

proc abandoned(target, observerTarget, tag: string; releases: bool;
               abandon: proc (p: PgPool; c: PgConnection;
                              fut: Future[seq[Outcome]];
                              canceller: Canceller)): AbandonSeen =
  ## A batch running `pg_sleep(3)` on a pool of one connection, which
  ## `abandon` abandons once the server runs it (t_abandonment.nim); the
  ## connection is then released, unless `abandon` `releases` it.
  let observer = waitFor connectPg(observerTarget, session)
  let p = newPgPool("abandon-" & tag, target, session, maxSize = 1)
  waitFor p.start()
  let c = waitFor p.acquire()
  let canceller = newCanceller()
  let fut = c.runBatch(@[item(statement("SELECT pg_sleep(3) AS " & tag))],
                       canceller = canceller)
  var endedAt: MonoTime
  fut.addCallback(proc () = endedAt = getMonoTime())
  discard eventually(proc (): bool = observer.runningPid(tag) > 0, 2.0)
  result.pid = observer.runningPid(tag)
  let abandonedAt = getMonoTime()
  abandon(p, c, fut, canceller)
  if eventually(proc (): bool = fut.finished, 5.0):
    try:
      discard waitFor fut
    except CatchableError as e:
      result.raised = raisedBy(e)
    result.endedAfterMs = msBetween(abandonedAt, endedAt)
  else:
    result.raised = Raised(kind: "nothing: the batch's future did not end")
  let pid = result.pid
  result.idleInGrace = pid > 0 and eventually(proc (): bool =
    observer.stateOf(pid) == "idle", DefaultCancelGraceMs / 1000)
  if not releases: p.release(c) # while it drains: taken back once drained
  result.back = eventually(proc (): bool = p.stats.idle == 1, 5.0)
  result.drain = c.lastDrain
  try:
    let again = waitFor p.acquire(deadlineIn(ms(1000)))
    result.serves = again == c and
        (waitFor again.query("SELECT 'served'")).rows[0].values[0] ==
        some("served")
    p.release(again)
  except CatchableError as e:
    echo "    the next acquire failed: ", raisedBy(e)
  p.close()
  observer.close()

proc byCanceller*(target, observerTarget, tag: string): AbandonSeen =
  ## The batch's `Canceller` is triggered (t_abandonment.nim).
  abandoned(target, observerTarget, tag, false, proc (p: PgPool;
      c: PgConnection; fut: Future[seq[Outcome]]; canceller: Canceller) =
    canceller.cancel())

proc byRelease*(target, observerTarget, tag: string): AbandonSeen =
  ## The batch's connection is released while it runs (t_abandonment.nim).
  abandoned(target, observerTarget, tag, true, proc (p: PgPool;
      c: PgConnection; fut: Future[seq[Outcome]]; canceller: Canceller) =
    p.release(c))

proc droppedFuture*(target, observerTarget, tag: string): ControlSeen =
  ## The negative control of t_abandonment.nim: a batch running
  ## `pg_sleep(1)` whose future its caller drops runs on.
  let observer = waitFor connectPg(observerTarget, session)
  let c = waitFor connectPg(target, session)
  let fut = c.runBatch(@[item(statement("SELECT pg_sleep(1) AS " & tag))])
  discard eventually(proc (): bool = observer.runningPid(tag) > 0, 2.0)
  result.pid = observer.runningPid(tag)
  waitFor sleepAsync(300)
  result.runningLater = result.pid > 0 and
      observer.runningPid(tag) == result.pid
  discard eventually(proc (): bool = fut.finished, 3.0) # it ends by itself
  c.close()
  observer.close()

proc offLoopCancel*(target: string; offLoop: bool; tag: string): OffLoopSeen =
  ## The scenario of t_cancel_offloop.nim on a pool that opens its
  ## connections off the loop, or on it, with the stand-in delay of 600 ms
  ## before the cancel is sent, and the loop's timer measured meanwhile.
  let p = newPgPool("offloop-" & tag, target, session, maxSize = 1,
                    offLoopConnect = offLoop)
  waitFor p.start()
  let c = waitFor p.acquire()
  result.openedOffLoop = c.openedOffLoop
  putEnv(cancelDelaySwitch, "600")
  let meter = startLagMeter()
  try:
    var ignored: MonoTime
    result.raised = settle(c.runBatch(@[item(statement(sleepTag(tag)))],
                                      deadlineIn(ms(200))), ignored)
    discard eventually(proc (): bool = not c.draining, 5.0)
  finally:
    meter.stop()
    delEnv(cancelDelaySwitch)
  result.maxLateMs = meter.maxLateMs
  result.drain = c.lastDrain
  try:
    result.next = (waitFor c.query("SELECT 'next'")).rows[0].values[0].get(
        "NULL")
  except CatchableError as e:
    result.next = "raised " & $raisedBy(e)
  p.release(c)
  p.close()

proc cancelledWhileDraining*(target, tag: string): LateCancelSeen =
  ## The batch of t_abandonment.nim whose `Canceller` is triggered while it
  ## waits for the drain of an earlier batch, whose deadline passed; its
  ## statement would create a temporary table. The connection is opened
  ## off the loop, so that the earlier batch's cancel is sent from a helper
  ## thread, which the stand-in delay holds up for 600 ms: the earlier
  ## drain lasts at least that long, with the loop free meanwhile.
  let c = waitFor connectPg(target, session, offLoop = true)
  var ignored: MonoTime
  putEnv(cancelDelaySwitch, "600")
  try:
    discard settle(c.runBatch(@[item(statement(sleepTag(tag)))],
                              deadlineIn(ms(200))), ignored)
  finally:
    delEnv(cancelDelaySwitch) # read once, as the drain started its thread
  result.drainingBefore = c.draining
  let canceller = newCanceller()
  let probe = "probe_" & tag
  let fut = c.runBatch(@[item(Statement(sql: "CREATE TEMP TABLE " & probe &
                                        " ()"))], canceller = canceller)
  var drainingAtFailure = false
  var failedAt: MonoTime
  fut.addCallback(proc () =
    failedAt = getMonoTime()
    drainingAtFailure = c.draining)
  let cancelledAt = getMonoTime()
  canceller.cancel() # while the batch waits for the drain
  result.raised = settle(fut, ignored)
  result.drainingAtFailure = drainingAtFailure
  result.failedAfterMs = msBetween(cancelledAt, failedAt)
  discard eventually(proc (): bool = not c.draining, 3.0)
  result.drain = c.lastDrain
  let r = waitFor c.query("SELECT (to_regclass('pg_temp." & probe &
                          "') IS NOT NULL)::text")
  result.created = r.rows[0].values[0].get == "true"
  c.close()

proc foreignCanceller*(target, tag: string): ForeignCancellerSeen =
  ## The batch of t_abandonment.nim given a `Canceller` another thread
  ## created; its statement would create a temporary table. Then the same
  ## statement, under another table's name, given a canceller of this
  ## thread.
  let c = waitFor connectPg(target, session)
  let probe = "probe_" & tag
  var ignored: MonoTime
  result.raised = settle(c.runBatch(@[item(Statement(sql: "CREATE TEMP " &
      "TABLE " & probe & " ()"))], canceller = cancellerOfAnotherThread()),
      ignored)
  let own = probe & "_own"
  discard settle(c.runBatch(@[item(Statement(sql: "CREATE TEMP TABLE " &
      own & " ()"))], canceller = newCanceller()), ignored)
  let r = waitFor c.query("SELECT (to_regclass('pg_temp." & probe &
                          "') IS NOT NULL)::text, (to_regclass('pg_temp." &
                          own & "') IS NOT NULL)::text")
  result.created = r.rows[0].values[0].get == "true"
  result.ownCreated = r.rows[0].values[1].get == "true"
  c.close()

proc notifyingBatch(c: PgConnection; target, tag: string;
                    handler: NotifyHandler;
                    canceller: Canceller): Future[seq[Outcome]] =
  ## The batch of a notification handler's scenario (t_callback_release.nim):
  ## `c` listens on a channel with `handler` twice; another connection sends
  ## two notifications on it, which reach `c`'s socket while `c` is idle;
  ## then `c` runs `pg_sleep(30)`, whose first read of the socket hands
  ## both notifications to the handlers inside the batch's step, while the
  ## statement runs.
  let channel = "notify_" & tag
  waitFor c.listen(channel, handler)
  waitFor c.listen(channel, handler)
  let notifier = waitFor connectPg(target, session)
  discard waitFor notifier.exec("SELECT pg_notify('" & channel &
                                "', 'one'), pg_notify('" & channel & "', 'two')")
  notifier.close()
  waitFor sleepAsync(100)
  c.runBatch(@[item(statement(sleepTag(tag)))], canceller = canceller)

proc endedFromCallback*(target, way, tag: string): CallbackSeen =
  ## The scenario of t_callback_release.nim: on a pool of one connection,
  ## the row callback of a batch in flight releases the batch's connection
  ## at the first row (`way` "release"), closes it ("close"), triggers the
  ## batch's `Canceller` ("cancel") or raises ("raise"); after the last two,
  ## the connection is released while it drains. With `way` "notify-release"
  ## or "notify-cancel" a notification handler does the same instead, at
  ## its first run (`notifyingBatch`), once the server runs the batch's
  ## statement (running_statement.nim).
  let p = newPgPool("callback-" & tag, target, session, maxSize = 1)
  waitFor p.start()
  let c = waitFor p.acquire()
  let canceller = newCanceller()
  var calls = 0
  var inFlight = false
  var askedAt, endedAt: MonoTime
  let action = way.replace("notify-", "")
  let act = proc () =
    inc calls
    if calls == 1:
      inFlight = c.busy
      askedAt = getMonoTime()
      case action
      of "release": p.release(c)
      of "cancel": canceller.cancel()
      of "raise":
        raise newException(CallbackFailure, "the callback failed at its first row")
      else: c.close()
  let fut =
    if way.startsWith("notify-"):
      notifyingBatch(c, target, tag, proc (ch, payload: string;
                                           pid: int) {.gcsafe.} =
        {.cast(gcsafe).}:
          if calls == 0: awaitRunning(target, tag)
          act(), canceller)
    else:
      c.runBatch(@[item(statement(rowsThenSleep(tag)), [],
                        proc (row: PgRowBorrowed) = act())],
                 canceller = canceller)
  fut.addCallback(proc () = endedAt = getMonoTime())
  try:
    discard waitFor fut
  except CatchableError as e:
    result.raised = raisedBy(e)
  result.inFlight = inFlight
  result.callbacks = calls
  result.endedAfterMs = msBetween(askedAt, endedAt)
  if way == "close":
    result.closed = not c.isOpen
    p.release(c)
  else:
    if way == "raise":
      # On the same connection, while the raising batch drains: it waits for
      # the drain, then runs.
      try:
        result.next = (waitFor c.query("SELECT 'next'")).rows[0].values[0].get(
            "NULL")
      except CatchableError as e:
        result.next = "raised " & $raisedBy(e)
    if action in ["cancel", "raise"]:
      p.release(c) # while it drains: taken back once drained
    result.back = eventually(proc (): bool = p.stats.idle == 1, 5.0)
  result.drain = c.lastDrain
  result.statsAfter = p.stats
  try:
    let next = waitFor p.acquire(deadlineIn(ms(5000)))
    # After an abandonment the same connection, after a close a new one.
    let expected = if way == "close": next != c else: next == c
    result.serves = expected and
        (waitFor next.query("SELECT 'served'")).rows[0].values[0] ==
        some("served")
    let running = waitFor next.query(statement("SELECT count(*)::int4 FROM " &
        "pg_stat_activity WHERE state = 'active' AND " &
        "pid <> pg_backend_pid() AND position($1 in query) > 0", [TextOid]),
        [param(tag)])
    result.runningAfter = parseInt(running.rows[0].values[0].get)
    p.release(next)
  except CatchableError as e:
    echo "    the next acquire failed: ", raisedBy(e)
  p.close()

proc closedFromAnotherTask*(target, tag: string): ClosedSeen =
  ## The scenario of t_close_in_flight.nim: a batch without a deadline runs
  ## `pg_sleep(30)`, and once the server runs it another task of the loop,
  ## here the scenario's own code between two turns of the loop, closes the
  ## connection. The batch's future is waited for with a bound, so that a
  ## batch that never wakes is reported rather than awaited forever.
  let observer = waitFor connectPg(target, session)
  let c = waitFor connectPg(target, session)
  let fut = c.runBatch(@[item(statement(sleepTag(tag)))])
  var endedAt: MonoTime
  fut.addCallback(proc () = endedAt = getMonoTime())
  discard eventually(proc (): bool = observer.runningPid(tag) > 0, 2.0)
  result.pid = observer.runningPid(tag)
  result.waiting = not fut.finished and c.busy
  let n = PQsocket(c.libpqConn)
  let closedAt = getMonoTime()
  c.close()
  result.endedAfterMs = -1.0
  if eventually(proc (): bool = fut.finished, 5.0):
    try:
      discard waitFor fut
    except CatchableError as e:
      result.raised = raisedBy(e)
    result.endedAfterMs = msBetween(closedAt, endedAt)
  else:
    result.raised = Raised(kind: "nothing: the batch's future did not end")
  result.closed = not c.isOpen
  # The closed socket's number goes to the next connection, which the same
  # loop registers: a registration of the old socket left behind would make
  # the loop refuse it (t_dropped_connection.nim).
  let placeholders = occupyBelow(n)
  var next: PgConnection = nil
  try:
    next = waitFor connectPg(target, session)
  except CatchableError as e:
    echo "    the next connection failed: ", raisedBy(e)
  except Defect as e:
    echo "    the next connection failed: ", e.name, ": ", e.msg
  finally:
    release(placeholders)
  if next != nil:
    result.reused = PQsocket(next.libpqConn) == n
    try:
      result.serves = (waitFor next.query("SELECT 'served'")).rows[0].values[
          0] == some("served")
    except CatchableError as e:
      echo "    the next connection did not serve: ", raisedBy(e)
    next.close()
  observer.close()

proc otherClientsStatement(tag: string; i: int): string =
  ## Another client's statement for t_cancel_pgbouncer.nim: 1.5 s of sleep,
  ## then its own name, under a column alias that names it in
  ## `pg_stat_activity`.
  "SELECT 'other " & $i & "' AS other_" & $i & "_" & tag &
    " FROM pg_sleep(1.5)"

proc firstValue(fut: Future[PgResult]): string =
  ## The first value the statement returned, or what it raised.
  try:
    (waitFor fut).rows[0].values[0].get("NULL")
  except CatchableError as e:
    "raised " & $raisedBy(e)

proc cancelThroughBouncer*(target: string; profile: PoolProfile;
                           observerTarget, tag: string): BouncerCancelSeen =
  ## The scenario of t_cancel_pgbouncer.nim: two other clients of the
  ## PgBouncer that `target` names run 1.5 s statements on server
  ## connections of their own, while a pooled connection's batch of
  ## `pg_sleep(30)` has a deadline 400 ms away. The connections are
  ## created in that order, the observer's first and the other clients'
  ## last, which is what the fault `cancel_other_connection` reads.
  let observer = waitFor connectPg(observerTarget, session)
  let p = newPgPool("bouncer-" & tag, target, profile, maxSize = 1)
  waitFor p.start()
  let c = waitFor p.acquire()
  var others: seq[PgConnection]
  var otherFuts: seq[Future[PgResult]]
  for i in 1 .. 2:
    others.add waitFor connectPg(target, profile)
  for i in 1 .. 2:
    otherFuts.add others[i - 1].query(otherClientsStatement(tag, i))
  discard eventually(proc (): bool =
    observer.runningCount("_" & tag & " FROM") == 2, 1.0)
  var ignored: MonoTime
  let fut = c.runBatch(@[item(statement(sleepTag(tag)))], deadlineIn(ms(400)))
  discard eventually(proc (): bool =
    observer.runningPid(sleepTag(tag)) > 0, 0.3)
  result.pid = observer.runningPid(sleepTag(tag))
  for i in 1 .. 2:
    result.otherPids.add observer.runningPid("other_" & $i & "_" & tag)
  result.raised = settle(fut, ignored)
  result.otherRunningAtDeadline = observer.runningCount("_" & tag & " FROM")
  discard eventually(proc (): bool = not c.draining, 5.0)
  result.drain = c.lastDrain
  if result.pid > 0: result.stateAfter = observer.stateOf(result.pid)
  for f in otherFuts:
    result.others.add firstValue(f)
  try:
    result.next = (waitFor c.query("SELECT 'next'")).rows[0].values[0].get(
        "NULL")
  except CatchableError as e:
    result.next = "raised " & $raisedBy(e)
  p.release(c)
  p.close()
  for o in others: o.close()
  observer.close()

proc bouncerControls*(target: string; profile: PoolProfile;
                      observerTarget, tag: string): BouncerControlSeen =
  ## The negative controls of t_cancel_pgbouncer.nim: `pg_cancel_backend`
  ## of the process id a client sees through PgBouncer, while its statement
  ## runs; then `pg_cancel_backend` of the server process that runs another
  ## client's statement.
  let observer = waitFor connectPg(observerTarget, session)
  let a = waitFor connectPg(target, profile)
  let b = waitFor connectPg(target, profile)
  proc cancelBackend(pid: int): string =
    let r = waitFor observer.query(statement(
        "SELECT pg_cancel_backend($1)::text", [Int4Oid]), [param(pid)])
    r.rows[0].values[0].get("NULL")
  result.clientPid = a.backendPid
  let aTag = "a_" & tag
  let aFut = a.query("SELECT 'done' AS " & aTag & " FROM pg_sleep(1)")
  discard eventually(proc (): bool = observer.runningPid(aTag) > 0, 1.0)
  result.serverPid = observer.runningPid(aTag)
  let seen = waitFor observer.query(statement("SELECT count(*)::text FROM " &
      "pg_stat_activity WHERE pid = $1", [Int4Oid]), [param(result.clientPid)])
  result.clientPidIsAServer = seen.rows[0].values[0].get != "0"
  result.byClientPid = cancelBackend(result.clientPid)
  result.afterClientPid = firstValue(aFut)
  let bTag = "b_" & tag
  let bFut = b.query("SELECT 'done' AS " & bTag & " FROM pg_sleep(1)")
  discard eventually(proc (): bool = observer.runningPid(bTag) > 0, 1.0)
  result.otherPid = observer.runningPid(bTag)
  result.byOtherPid = cancelBackend(result.otherPid)
  try:
    discard waitFor bFut
  except CatchableError as e:
    result.otherRaised = raisedBy(e)
  a.close()
  b.close()
  observer.close()

proc pidAndName(value: string; name: string): int =
  ## The server process id of a value "<pid> <name>" a race statement
  ## returned; 0 when the value is not of that form.
  let parts = value.split(' ')
  if parts.len == 2 and parts[1] == name:
    try:
      result = parseInt(parts[0])
    except ValueError:
      discard

proc raceStatement(name: string; sleepSeconds: float): string =
  ## A statement of t_cancel_race.nim: it sleeps, then returns its server
  ## process's id and `name`.
  "SELECT pg_backend_pid()::text || ' " & name & "' FROM pg_sleep(" &
    $sleepSeconds & ")"

proc cancelRace*(aTarget: string; profile: PoolProfile; nextTarget: string;
                 iterations: int; seed: int64): RaceSeen =
  ## The race of t_cancel_race.nim. Client A, a pool of one connection to
  ## `aTarget`, runs a batch that sleeps 20 ms with a deadline drawn
  ## around the batch's own duration (calibrated first, with no deadline).
  ## The next statement on the same server connection is another client's,
  ## connected to `nextTarget` and started at once, which PgBouncer runs
  ## once A's transaction has ended; or, with `nextTarget` empty, A's own
  ## next statement, started right after A's batch ended, which waits for
  ## its drain. Either sleeps, so that a cancel that reaches it finds it
  ## running. Then A runs one more batch, with a deadline of 5 s.
  var rng = initRand(seed)
  let p = newPgPool("race-" & $seed, aTarget, profile, maxSize = 1)
  waitFor p.start()
  let other =
    if nextTarget.len > 0: waitFor connectPg(nextTarget, profile)
    else: nil
  let nextSleep = if other != nil: 0.2 else: 0.05
  var durations: seq[float]
  block calibrate:
    let c = waitFor p.acquire(deadlineIn(ms(5000)))
    for i in 0 ..< 10:
      let started = getMonoTime()
      discard waitFor c.query(raceStatement("calibration", 0.02))
      durations.add msSince(started)
    p.release(c)
  durations.sort()
  result.calibratedMs = durations[durations.len div 2]
  for i in 0 ..< iterations:
    var it: RaceIteration
    let aName = "a" & $i
    let nextName = "next" & $i
    it.deadlineMs = result.calibratedMs * rng.rand(0.4 .. 1.2)
    try:
      let c = waitFor p.acquire(deadlineIn(ms(5000)))
      let sentBefore = p.stats.cancelsSent
      let fut = c.query(raceStatement(aName, 0.02),
          deadline = deadlineIn(initDuration(
              microseconds = int64(it.deadlineMs * 1000))))
      var nextFut: Future[PgResult] = nil
      if other != nil:
        # A moment after A's batch was sent, so that PgBouncer has linked
        # A to the server connection and queues the other client behind it.
        waitFor sleepAsync(3)
        nextFut = other.query(raceStatement(nextName, nextSleep))
      it.aValue = firstValue(fut)
      it.aPid = pidAndName(it.aValue, aName)
      it.cancelSent = p.stats.cancelsSent > sentBefore
      if nextFut == nil:
        nextFut = c.query(raceStatement(nextName, nextSleep))
      it.next = firstValue(nextFut)
      it.nextPid = pidAndName(it.next, nextName)
      discard eventually(proc (): bool = not c.draining, 5.0)
      if it.aPid == 0: it.drain = c.lastDrain
      try:
        let after = waitFor c.query("SELECT 'after " & $i & "'",
                                    deadline = deadlineIn(ms(5000)))
        it.after = after.rows[0].values[0].get("NULL")
      except CatchableError as e:
        it.after = "raised " & $raisedBy(e)
      p.release(c)
    except CatchableError as e:
      it.after = "raised " & $raisedBy(e)
    result.iterations.add it
  if other != nil: other.close()
  p.close()

proc raceControl*(aTarget: string; profile: PoolProfile; nextTarget,
                  observerTarget, tag: string): RaceControlSeen =
  ## The negative control of t_cancel_race.nim: A's batch returns the
  ## server process it ran on; then another client's statement, which
  ## sleeps 1 s, runs on the same server connection, and the observer sends
  ## `pg_cancel_backend` of A's process once it runs.
  let observer = waitFor connectPg(observerTarget, session)
  let a = waitFor connectPg(aTarget, profile)
  let b = waitFor connectPg(nextTarget, profile)
  result.pid = pidAndName(firstValue(a.query(raceStatement("a", 0.0))), "a")
  let bFut = b.query("SELECT pg_backend_pid() AS " & tag & " FROM pg_sleep(1)")
  discard eventually(proc (): bool = observer.runningPid(tag) > 0, 1.0)
  result.nextPid = observer.runningPid(tag)
  let r = waitFor observer.query(statement(
      "SELECT pg_cancel_backend($1)::text", [Int4Oid]), [param(result.pid)])
  result.cancelled = r.rows[0].values[0].get("NULL")
  try:
    discard waitFor bFut
  except CatchableError as e:
    result.nextRaised = raisedBy(e)
  a.close()
  b.close()
  observer.close()
