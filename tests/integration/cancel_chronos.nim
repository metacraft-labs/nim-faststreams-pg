# SPDX-License-Identifier: Apache-2.0

## The deadline and cancellation scenarios (cancel_scenarios.nim) on the
## chronos adapter (src/faststreams_pg/chronos.nim). Each runs the adapter's
## own procedures on the calling thread's chronos dispatcher, and an
## observer connection of the same adapter reads `pg_stat_activity` while a
## batch runs. The scenarios are described in the headers of the test
## programs that run them.
##
## Stand-ins: none here; the relay a scenario is given is one
## (tests/helpers/relay.nim), and the test program that uses it says why.

import std/[monotimes, os, strutils]
import pkg/chronos
import faststreams_pg/chronos
import faststreams_pg/core/connection
import faststreams_pg/private/test_switches
from faststreams_pg/private/libpq import PQsocket
import ./cancel_scenarios, ./descriptors, ./running_statement,
  ../helpers/relay

proc eventually(cond: proc (): bool; seconds: float): bool =
  ## Runs the loop until `cond` holds, for at most `seconds`.
  let until = Moment.now() + int(seconds * 1000).milliseconds
  while Moment.now() < until:
    if cond(): return true
    waitFor sleepAsync(10.milliseconds)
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
  ## for a pipeline until the pipeline's Sync.)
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
    waitFor sleepAsync(5.milliseconds)
  echo "    the observer did not see the statement tagged ", tag,
       " running before the deadline"
  0

proc runningCount(observer: PgConnection; tag: string): int =
  ## The server processes running a statement tagged `tag` now.
  let r = waitFor observer.query(statement("SELECT count(*)::int4 FROM " &
      "pg_stat_activity WHERE state = 'active' AND pid <> pg_backend_pid() " &
      "AND position($1 in query) > 0", [TextOid]), [param(tag)])
  parseInt(r.rows[0].values[0].get)

proc settle(fut: Future[seq[Outcome]].Raising([CatchableError])): Raised =
  ## Waits for the batch's future, and says what it raised.
  try:
    discard waitFor fut
  except CatchableError as e:
    result = raisedBy(e)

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
  let fut = c.runBatch(items, deadlineIn(200.milliseconds))
  fut.addCallback(proc (udata: pointer) {.gcsafe, raises: [].} =
    {.cast(gcsafe).}:
      failedAt = getMonoTime())
  d.pid = observer.runningBefore(tag, started, 200.0)
  d.activeBefore = d.pid > 0
  d.raised = settle(fut)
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
  r.raised = settle(c2.runBatch(@[item(statement(sleepTag(tag & "_r")))],
                                deadlineIn(200.milliseconds)))
  p.release(c2)
  r.idleAtRelease = p.stats.idle
  r.drainingAtRelease = p.stats.draining
  r.idleLater = eventually(proc (): bool = p.stats.idle == 1, 3.0)
  try:
    let c3 = waitFor p.acquire(deadlineIn(1000.milliseconds))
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
  let f1 = c1.runBatch(@[item(sleep)], deadlineIn(1500.milliseconds))
  let f2 = c2.runBatch(@[item(sleep)], deadlineIn(1500.milliseconds))
  discard eventually(proc (): bool = observer.runningCount(tag) == 2, 1.0)
  result.running = observer.runningCount(tag)
  result.taken = p.stats.open - p.stats.idle
  let started = getMonoTime()
  try:
    let c = waitFor p.acquire(deadlineIn(50.milliseconds))
    p.release(c)
  except CatchableError as e:
    result.raised = raisedBy(e)
  result.elapsedMs = msSince(started)
  result.deadlinesExpired = p.stats.deadlinesExpired
  discard settle(f1)
  discard settle(f2)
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
  let fut = c.runBatch(@[item(statement(sleepTag(tag)))],
                       deadlineIn(200.milliseconds))
  result.activeBefore = observer.runningBefore(tag, started, 200.0) > 0
  r.stall()
  result.raised = settle(fut)
  discard eventually(proc (): bool = not c.draining, 3.0)
  result.closedAfterMs = msSince(started) - 200.0
  result.closed = not c.isOpen
  result.drain = c.lastDrain
  p.release(c)
  result.statsAfter = p.stats
  r.resume()
  try:
    let fresh = waitFor p.acquire(deadlineIn(5000.milliseconds))
    result.replaced = fresh != c and
        (waitFor fresh.query("SELECT 'fresh'")).rows[0].values[0] ==
        some("fresh")
    p.release(fresh)
  except CatchableError as e:
    echo "    the replacement failed: ", raisedBy(e)
  p.close()
  observer.close()

proc abandoned(target, observerTarget, tag: string; releases: bool;
               abandon: proc (p: PgPool; c: PgConnection;
                              fut: Future[seq[Outcome]].Raising(
                                  [CatchableError]);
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
  fut.addCallback(proc (udata: pointer) {.gcsafe, raises: [].} =
    {.cast(gcsafe).}:
      endedAt = getMonoTime())
  discard eventually(proc (): bool = observer.runningPid(tag) > 0, 2.0)
  result.pid = observer.runningPid(tag)
  let abandonedAt = getMonoTime()
  abandon(p, c, fut, canceller)
  if eventually(proc (): bool = fut.finished, 5.0):
    if fut.cancelled:
      result.raised = Raised(kind: "CancelledError")
    else:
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
    let again = waitFor p.acquire(deadlineIn(1000.milliseconds))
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
      c: PgConnection; fut: Future[seq[Outcome]].Raising([CatchableError]);
      canceller: Canceller) = canceller.cancel())

proc byRelease*(target, observerTarget, tag: string): AbandonSeen =
  ## The batch's connection is released while it runs (t_abandonment.nim).
  abandoned(target, observerTarget, tag, true, proc (p: PgPool;
      c: PgConnection; fut: Future[seq[Outcome]].Raising([CatchableError]);
      canceller: Canceller) = p.release(c))

proc byCancelledFuture*(target, observerTarget, tag: string): AbandonSeen =
  ## The batch's chronos future is cancelled (t_abandonment.nim).
  abandoned(target, observerTarget, tag, false, proc (p: PgPool;
      c: PgConnection; fut: Future[seq[Outcome]].Raising([CatchableError]);
      canceller: Canceller) = fut.cancelSoon())

proc offLoopCancel*(target: string; offLoop: bool; tag: string): OffLoopSeen =
  ## The scenario of t_cancel_offloop.nim, without the loop's timer.
  let p = newPgPool("offloop-" & tag, target, session, maxSize = 1,
                    offLoopConnect = offLoop)
  waitFor p.start()
  let c = waitFor p.acquire()
  result.openedOffLoop = c.openedOffLoop
  result.maxLateMs = -1.0
  putEnv(cancelDelaySwitch, "600")
  try:
    result.raised = settle(c.runBatch(@[item(statement(sleepTag(tag)))],
                                      deadlineIn(200.milliseconds)))
    discard eventually(proc (): bool = not c.draining, 5.0)
  finally:
    delEnv(cancelDelaySwitch)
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
  putEnv(cancelDelaySwitch, "600")
  try:
    discard settle(c.runBatch(@[item(statement(sleepTag(tag)))],
                              deadlineIn(200.milliseconds)))
  finally:
    delEnv(cancelDelaySwitch) # read once, as the drain started its thread
  result.drainingBefore = c.draining
  let canceller = newCanceller()
  let probe = "probe_" & tag
  let fut = c.runBatch(@[item(Statement(sql: "CREATE TEMP TABLE " & probe &
                                        " ()"))], canceller = canceller)
  var drainingAtFailure = false
  var failedAt: MonoTime
  fut.addCallback(proc (udata: pointer) {.gcsafe, raises: [].} =
    {.cast(gcsafe).}:
      failedAt = getMonoTime()
      drainingAtFailure = c.draining)
  let cancelledAt = getMonoTime()
  canceller.cancel() # while the batch waits for the drain
  result.raised = settle(fut)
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
  result.raised = settle(c.runBatch(@[item(Statement(sql: "CREATE TEMP " &
      "TABLE " & probe & " ()"))], canceller = cancellerOfAnotherThread()))
  let own = probe & "_own"
  discard settle(c.runBatch(@[item(Statement(sql: "CREATE TEMP TABLE " &
      own & " ()"))], canceller = newCanceller()))
  let r = waitFor c.query("SELECT (to_regclass('pg_temp." & probe &
                          "') IS NOT NULL)::text, (to_regclass('pg_temp." &
                          own & "') IS NOT NULL)::text")
  result.created = r.rows[0].values[0].get == "true"
  result.ownCreated = r.rows[0].values[1].get == "true"
  c.close()

proc notifyingBatch(c: PgConnection; target, tag: string;
                    handler: NotifyHandler; canceller: Canceller): auto =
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
  waitFor sleepAsync(100.milliseconds)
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
  fut.addCallback(proc (udata: pointer) {.gcsafe, raises: [].} =
    {.cast(gcsafe).}:
      endedAt = getMonoTime())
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
    let next = waitFor p.acquire(deadlineIn(5000.milliseconds))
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
  fut.addCallback(proc (udata: pointer) {.gcsafe, raises: [].} =
    {.cast(gcsafe).}:
      endedAt = getMonoTime())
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
