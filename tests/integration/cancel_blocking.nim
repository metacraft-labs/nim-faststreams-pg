# SPDX-License-Identifier: Apache-2.0

## The deadline and cancellation scenarios (cancel_scenarios.nim) on the
## blocking facade (src/faststreams_pg/blocking.nim). The facade's calls
## block the calling thread, and a batch whose deadline passes is drained
## before its call returns; so an observer on a thread of its own, with a
## connection of its own, reads `pg_stat_activity` while a batch runs, and
## stops the relay a scenario is given when the scenario needs it. The
## scenarios are described in the headers of the test programs that run
## them.
##
## Stand-ins: none here; the relay a scenario is given is one
## (tests/helpers/relay.nim), and the test program that uses it says why.

import std/[atomics, monotimes, os, strutils, times]
import faststreams_pg/blocking
import faststreams_pg/core/connection
import faststreams_pg/private/test_switches
import ./cancel_scenarios, ./running_statement, ../helpers/relay

type ObserverArgs = object
  ## What the observer thread does: it opens its connection and sets
  ## `ready`; then it looks, every 5 ms for at most a second, for the server
  ## process running a statement tagged `tag`, and stores its pid in `found`
  ## (0 for none); then, when `stall` is set, it stops the relay.
  target, tag: string
  ready: ptr Atomic[bool]
  found: ptr Atomic[int]
  stall: ptr Atomic[bool]

proc ms(n: int): Duration = initDuration(milliseconds = n)

proc runningPid(observer: PgConnection; tag: string): int =
  ## The server process running a statement tagged `tag` now; 0 for none.
  ## (A batch's own results cannot say it: PostgreSQL keeps what it sends
  ## for a pipeline until the pipeline's Sync.)
  let r = observer.query(statement("SELECT coalesce(max(pid), 0) " &
      "FROM pg_stat_activity WHERE state = 'active' AND " &
      "pid <> pg_backend_pid() AND position($1 in query) > 0", [TextOid]),
      [param(tag)])
  parseInt(r.rows[0].values[0].get)

proc stateOf(observer: PgConnection; pid: int): string =
  ## The state of server process `pid`; "gone" when it has no row in
  ## `pg_stat_activity`.
  let r = observer.query(statement("SELECT coalesce((SELECT state " &
      "FROM pg_stat_activity WHERE pid = $1), 'gone')", [Int4Oid]),
      [param(pid)])
  r.rows[0].values[0].get

proc observe(a: ObserverArgs) {.thread.} =
  ## The observer thread (`ObserverArgs`). Its connection is its own, as
  ## the facade's connections belong to the thread that opens them.
  {.cast(gcsafe).}:
    var c: PgConnection = nil
    try:
      c = connectPg(a.target, session)
    except CatchableError as e:
      stderr.writeLine "    the observer could not connect: ", e.msg
    a.ready[].store(true)
    if c != nil:
      try:
        let until = getMonoTime() + initDuration(seconds = 1)
        while getMonoTime() < until:
          let pid = c.runningPid(a.tag)
          if pid > 0:
            a.found[].store(pid)
            break
          os.sleep(5)
      except CatchableError as e:
        stderr.writeLine "    the observer failed: ", e.msg
      finally:
        c.close()
    if a.stall != nil: a.stall[].store(true)

proc observed(target, tag: string; stall: ptr Atomic[bool];
              body: proc ()): int =
  ## Runs `body` on this thread once the observer thread has its
  ## connection, while it looks for the statement tagged `tag`; returns the
  ## pid it found.
  let ready = createShared(Atomic[bool])
  let found = createShared(Atomic[int])
  ready[].store(false)
  found[].store(0)
  var thread: Thread[ObserverArgs]
  createThread(thread, observe, ObserverArgs(target: target, tag: tag,
      ready: ready, found: found, stall: stall))
  try:
    while not ready[].load: os.sleep(1)
    body()
  finally:
    joinThread(thread)
    result = found[].load
    deallocShared(found)
    deallocShared(ready)

proc deadlineAndRelease*(target: string; profile: PoolProfile;
                         observerTarget, tag: string): (DeadlineSeen,
                             ReleaseSeen) =
  ## Scenarios D and R (t_deadlines.nim) on one target. The facade drains
  ## within the call, so R's release comes after the drain.
  var d: DeadlineSeen
  var r: ReleaseSeen
  let observer = connectPg(observerTarget, session)
  let p = newPgPool("deadline-" & tag, target, profile, maxSize = 1)
  p.start()
  let c = p.acquire()
  var callbacks = 0
  let items = @[
    item(statement("SELECT 1 AS first_of_" & tag),
         onRow = proc (row: PgRowBorrowed) = inc callbacks),
    item(statement(sleepTag(tag)))]
  let started = getMonoTime()
  d.pid = observed(observerTarget, tag, nil, proc () =
    try:
      discard c.runBatch(items, deadlineIn(ms(200)))
    except CatchableError as e:
      d.raised = raisedBy(e)
    d.elapsedMs = msSince(started))
  d.activeBefore = d.pid > 0
  d.drainingAfter = c.draining
  d.statsAfter = p.stats
  try:
    d.next = c.query("SELECT 'next'").rows[0].values[0].get("NULL")
  except CatchableError as e:
    d.next = "raised " & $raisedBy(e)
  d.drain = c.lastDrain
  d.callbacks = callbacks
  if d.pid > 0: d.stateAfter = observer.stateOf(d.pid)
  p.release(c)
  d.statsReleased = p.stats

  # R: a release after the deadline, when the call has drained the batch.
  let c2 = p.acquire()
  try:
    discard c2.runBatch(@[item(statement(sleepTag(tag & "_r")))],
                        deadlineIn(ms(200)))
  except CatchableError as e:
    r.raised = raisedBy(e)
  p.release(c2)
  r.idleAtRelease = p.stats.idle
  r.drainingAtRelease = p.stats.draining
  r.idleLater = p.stats.idle == 1
  try:
    let c3 = p.acquire(deadlineIn(ms(1000)))
    r.sameConnection = c3 == c2
    r.serves = c3.query("SELECT 'served'").rows[0].values[0] == some("served")
    p.release(c3)
  except CatchableError as e:
    echo "    R: the next acquire failed: ", raisedBy(e)
  r.statsEnd = p.stats
  p.close()
  observer.close()
  (d, r)

proc acquireDeadline*(target, observerTarget, tag: string): AcquireSeen =
  ## Scenario A (t_deadlines.nim) as the facade can run it: both
  ## connections of a pool of two are lent, since nothing on the calling
  ## thread can run a statement while `acquire` waits.
  let p = newPgPool("acquire-" & tag, target, session, maxSize = 2)
  p.start()
  let c1 = p.acquire()
  let c2 = p.acquire()
  result.taken = p.stats.open - p.stats.idle
  result.running = -1
  let started = getMonoTime()
  try:
    let c = p.acquire(deadlineIn(ms(50)))
    p.release(c)
  except CatchableError as e:
    result.raised = raisedBy(e)
  result.elapsedMs = msSince(started)
  result.deadlinesExpired = p.stats.deadlinesExpired
  p.release(c1)
  p.release(c2)
  result.recovered = p.stats.idle == 2
  p.close()

proc grace*(relayTarget, observerTarget: string; r: Relay;
            tag: string): GraceSeen =
  ## The scenario of t_cancel_grace.nim, through `r`, a relay to the
  ## server, with a grace period of 500 ms: the observer thread stops the
  ## relay once it has seen the statement run.
  let p = newPgPool("grace-" & tag, relayTarget, session, maxSize = 1,
                    cancelGraceMs = 500)
  p.start()
  let c = p.acquire()
  let started = getMonoTime()
  var raised: Raised
  var closedAfterMs = 0.0
  # The observer thread stops the relay as soon as it has seen the
  # statement run, well before the deadline, which is 400 ms away here so
  # that a busy host still keeps that order.
  let pid = observed(observerTarget, tag, r.stallFlag, proc () =
    try:
      discard c.runBatch(@[item(statement(sleepTag(tag)))],
                         deadlineIn(ms(400)))
    except CatchableError as e:
      raised = raisedBy(e)
    # The call returns once the drain has ended.
    closedAfterMs = msSince(started) - 400.0)
  result.raised = raised
  result.closedAfterMs = closedAfterMs
  result.activeBefore = pid > 0
  result.closed = not c.isOpen
  result.drain = c.lastDrain
  p.release(c)
  result.statsAfter = p.stats
  r.resume()
  try:
    let fresh = p.acquire(deadlineIn(ms(5000)))
    result.replaced = fresh != c and
        fresh.query("SELECT 'fresh'").rows[0].values[0] == some("fresh")
    p.release(fresh)
  except CatchableError as e:
    echo "    the replacement failed: ", raisedBy(e)
  p.close()

proc offLoopCancel*(target: string; offLoop: bool; tag: string): OffLoopSeen =
  ## The scenario of t_cancel_offloop.nim, without the loop's timer: the
  ## facade has no loop to keep free, and its call drains before it returns.
  let p = newPgPool("offloop-" & tag, target, session, maxSize = 1,
                    offLoopConnect = offLoop)
  p.start()
  let c = p.acquire()
  result.openedOffLoop = c.openedOffLoop
  result.maxLateMs = -1.0
  putEnv(cancelDelaySwitch, "600")
  try:
    discard c.runBatch(@[item(statement(sleepTag(tag)))], deadlineIn(ms(200)))
  except CatchableError as e:
    result.raised = raisedBy(e)
  finally:
    delEnv(cancelDelaySwitch)
  result.drain = c.lastDrain
  try:
    result.next = c.query("SELECT 'next'").rows[0].values[0].get("NULL")
  except CatchableError as e:
    result.next = "raised " & $raisedBy(e)
  p.release(c)
  p.close()

proc notifyingBatch(c: PgConnection; target, tag: string;
                    handler: NotifyHandler): seq[Outcome] =
  ## The batch of a notification handler's scenario (t_callback_release.nim):
  ## `c` listens on a channel with `handler` twice; another connection sends
  ## two notifications on it, which reach `c`'s socket while `c` is idle;
  ## then `c` runs `pg_sleep(30)`, whose first read of the socket hands
  ## both notifications to the handlers inside the batch's step, while the
  ## statement runs.
  let channel = "notify_" & tag
  c.listen(channel, handler)
  c.listen(channel, handler)
  let notifier = connectPg(target, session)
  discard notifier.exec("SELECT pg_notify('" & channel & "', 'one'), " &
                        "pg_notify('" & channel & "', 'two')")
  notifier.close()
  sleep(100)
  c.runBatch(@[item(statement(sleepTag(tag)))])

proc endedFromCallback*(target, way, tag: string): CallbackSeen =
  ## The scenario of t_callback_release.nim: on a pool of one connection,
  ## the row callback of a batch in flight releases the batch's connection
  ## at the first row (`way` "release"), closes it ("close"), or raises
  ## ("raise"). The call drains a released batch, and one whose callback
  ## raised, before it returns, so the connection is back by then. With
  ## `way` "notify-release" a notification handler releases it instead, at
  ## its first run (`notifyingBatch`), once the server runs the batch's
  ## statement (running_statement.nim).
  let p = newPgPool("callback-" & tag, target, session, maxSize = 1)
  p.start()
  let c = p.acquire()
  var calls = 0
  var inFlight = false
  var askedAt: MonoTime
  let act = proc () =
    inc calls
    if calls == 1:
      inFlight = c.busy
      askedAt = getMonoTime()
      case way.replace("notify-", "")
      of "release": p.release(c)
      of "raise":
        raise newException(CallbackFailure, "the callback failed at its first row")
      else: c.close()
  try:
    if way.startsWith("notify-"):
      discard notifyingBatch(c, target, tag, proc (ch, payload: string;
                                                    pid: int) {.gcsafe.} =
        {.cast(gcsafe).}:
          if calls == 0: awaitRunning(target, tag)
          act())
    else:
      discard c.forEachRow(rowsThenSleep(tag), [],
                           proc (row: PgRowBorrowed) = act())
  except CatchableError as e:
    result.raised = raisedBy(e)
  result.endedAfterMs = msSince(askedAt)
  result.inFlight = inFlight
  result.callbacks = calls
  if way == "close":
    result.closed = not c.isOpen
    p.release(c)
  else:
    if way == "raise":
      # On the same connection, which the call drained before it raised.
      try:
        result.next = c.query("SELECT 'next'").rows[0].values[0].get("NULL")
      except CatchableError as e:
        result.next = "raised " & $raisedBy(e)
      p.release(c)
    result.back = p.stats.idle == 1
  result.drain = c.lastDrain
  result.statsAfter = p.stats
  try:
    let next = p.acquire(deadlineIn(ms(5000)))
    # After a release the same connection, after a close a new one.
    let expected = if way == "close": next != c else: next == c
    result.serves = expected and
        next.query("SELECT 'served'").rows[0].values[0] == some("served")
    let running = next.query(statement("SELECT count(*)::int4 FROM " &
        "pg_stat_activity WHERE state = 'active' AND " &
        "pid <> pg_backend_pid() AND position($1 in query) > 0", [TextOid]),
        [param(tag)])
    result.runningAfter = parseInt(running.rows[0].values[0].get)
    p.release(next)
  except CatchableError as e:
    echo "    the next acquire failed: ", raisedBy(e)
  p.close()

proc closedFromHandler*(target, tag: string): HandlerCloseSeen =
  ## The blocking part of t_close_in_flight.nim: two notifications reach a
  ## connection waiting for them, whose first handler closes it.
  let c = connectPg(target, session)
  let notifier = connectPg(target, session)
  let channel = "chan_" & tag
  var first, later = 0
  c.listen(channel, proc (ch, payload: string; pid: int) =
    inc first
    c.close())
  c.listen(channel, proc (ch, payload: string; pid: int) = inc later)
  discard notifier.exec("NOTIFY " & channel & ", 'a'")
  discard notifier.exec("NOTIFY " & channel & ", 'b'")
  try:
    result.returned = c.pumpNotifications(2000)
  except CatchableError as e:
    result.pumped = raisedBy(e)
  result.firstCalls = first
  result.laterCalls = later
  result.closed = not c.isOpen
  try:
    discard c.pumpNotifications(50)
  except CatchableError as e:
    result.nextWait = raisedBy(e)
  notifier.close()
