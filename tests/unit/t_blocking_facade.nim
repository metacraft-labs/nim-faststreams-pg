# SPDX-License-Identifier: Apache-2.0

## test_blocking_facade_deadlines_and_pools: what the blocking facade
## (src/faststreams_pg/blocking.nim) does that no event-loop adapter does. It
## waits in poll(2) on the calling thread, honouring the core's deadlines on
## the monotonic clock, and it runs a pool's work only inside the calls the
## program makes. What every adapter does alike, the facade included, is the
## conformance suite's (tests/conformance/).
##
## 1. DEADLINES. Against a stand-in server that never answers:
##    a. a connection opened on the calling thread fails at its 500 ms
##       deadline, with the library's own "timed out after 500 ms";
##    b. a connection opened on a helper thread (`offLoop`) fails the same
##       way at the same deadline, although the helper thread's handshake
##       runs on until libpq's own `connect_timeout` (2 s) ends it;
##    and on PostgreSQL 17:
##    c. `pumpNotifications(300)` on a session that receives nothing within
##       its wait returns false at the deadline, although a notification
##       sent 1.5 s later by another thread's connection is on its way.
##    Each is asserted, in every run, never to end before its deadline; and
##    to end less than 250 ms after it, a timing bound asserted only when the
##    host was quiet just before and just after (tests/helpers/quiet.nim),
##    and reported NOT MEASURED otherwise.
## 2. A HANDSHAKE THE FACADE GAVE UP ON. With the stand-in
##    `FASTSTREAMS_PG_TEST_HANDSHAKE_MS=1500` (the helper thread blocks 1.5 s
##    before its handshake), an off-loop connect to PostgreSQL 17 with a
##    300 ms timeout fails; the helper thread then opens its connection
##    anyway, which an observer connection sees in `pg_stat_activity` by its
##    `application_name`; and the facade's next connections close it, which
##    the observer sees.
## 3. A WARM POOL of two connections on PostgreSQL 17: `start` opens both;
##    with both lent, `acquire` (300 ms) fails with `PoolTimeout`, no sooner,
##    and opens nothing; a lent connection that its holder closed and then
##    released is closed by the pool and not replaced; while the pool is one
##    short and nothing is idle, `acquire` still waits and fails without a
##    handshake; `refill` opens the replacement, which the next `acquire`
##    gets.
## 4. THE REFILL'S WAIT DOES NOT BLOCK. Against a stand-in that refuses every
##    connection but its third, with the pool's `jitter` fixed at 0.5 (the
##    refill waits 500 ms after its first failure and 1 s after its second):
##    a `refill` makes one attempt and returns; a `refill` during the wait
##    makes none; one after the wait makes the second attempt; one after the
##    next wait makes the third, which fills the pool.
##
## Vacuity guards: in 1a and 1b the stand-in saw the attempt, so the failure
## is not a refused connection; in 1c the other thread's notification did
## arrive afterwards, so the wait would have seen it had it waited on; in 2
## the observer saw the late connection open before it saw it closed; in 3
## the pool held two connections, and `refill` did open one; in 4 every
## attempt reached the stand-in, and the last one filled the pool.
##
## Falsifying mutations (`FASTSTREAMS_PG_TEST_BLOCKING`,
## private/test_switches.nim), each run by this program in a child process
## of its own: `no_deadline` (the waits ignore the deadline) fails 1a, 1b
## and 1c, which then end only when the stand-in or the server ends them,
## with libpq's error or with the notification, while 3 and 4 pass (2
## needs a deadline too);
## `keep_late` (a handshake given up on is never cleaned up) fails 2, while
## 1 and 3 pass; `refill_in_acquire` (a warm pool's refill runs in
## `acquire`) fails 3's acquire on a pool one short, while 4 passes; and
## `refill_sleeps` (a refill sleeps through its waits) fails 4, while 3
## passes.
##
## Stand-ins: the stand-in server (tests/helpers/standin_server.nim) stands
## in for a server that never answers (1) and for one that refuses
## connections and then accepts one on cue (4), which no PostgreSQL or
## PgBouncer can be made to do; it runs on a thread of its own, since the
## facade blocks the test's thread. `FASTSTREAMS_PG_TEST_HANDSHAKE_MS` stands
## in for a slow handshake (2). Everything else runs on real servers.

import std/[asyncdispatch, exitprocs, monotimes, os, strutils, tables, times,
            unittest]
import faststreams_pg/blocking
import faststreams_pg/private/test_switches
import ../harness, ../helpers/[faults, quiet, standin_server]

const
  SoonAfterMs = 250.0 ## the timing bound past a deadline
  lateApp = "faststreams_pg_late_handshake"

type Ended = object
  ## How a call that waits ended.
  ms: float       ## how long it took
  message: string ## its error's message; "" when it returned
  answer: bool    ## what `pumpNotifications` returned

proc msSince(t: MonoTime): float =
  float((getMonoTime() - t).inMicroseconds) / 1000.0

proc timedConnect(target: string; timeoutMs: int; offLoop: bool): Ended =
  let t = getMonoTime()
  try:
    let c = connectPg(target, session, timeoutMs = timeoutMs, offLoop = offLoop)
    c.close()
  except CatchableError as e:
    result.message = e.msg
  result.ms = msSince(t)

proc quietWindow(): LagMeter =
  ## The loop's timer over 300 ms of nothing else.
  result = startLagMeter()
  waitFor sleepAsync(300)
  result.stop()
  waitFor sleepAsync(30) # the tick in flight fires here, not later

proc notifyLater(target: string) {.thread.} =
  ## On a thread of its own, with a connection of its own: sends a
  ## notification 1.5 s from now (scenario 1c).
  {.cast(gcsafe).}:
    let c = connectPg(target, session)
    try:
      os.sleep(1500)
      discard c.exec("NOTIFY facade_wait, 'late'")
    finally:
      c.close()

proc backends(observer: PgConnection; app: string): int =
  let r = observer.query(statement("SELECT count(*)::int4 FROM " &
      "pg_stat_activity WHERE application_name = $1", [TextOid]), [param(app)])
  parseInt(r.rows[0].values[0].get)

proc waitUntil(cond: proc (): bool; seconds: float): bool =
  let deadline = getMonoTime() + initDuration(milliseconds = int(seconds * 1000))
  while getMonoTime() < deadline:
    if cond(): return true
    os.sleep(50)
  cond()

const
  onLoopDeadline = "1a. a connection opened on the calling thread fails at its deadline"
  offLoopDeadline = "1b. a connection opened on a helper thread fails at its deadline"
  pumpDeadline = "1c. a wait for notifications returns false at its deadline"
  deadlinesNotEarly = "1. vacuity: no wait ended before its deadline, and each attempt reached its server"
  deadlinesSoon = "1. each wait ends soon after its deadline (a timing bound)"
  lateArrived = "2. vacuity: the late connection arrived and was open"
  lateClosed = "2. the facade's next connections close the late connection"
  warmFilled = "3. start fills a warm pool"
  warmFullWait = "3. with every connection lent, acquire fails at its timeout and opens nothing"
  warmShortWait = "3. one short and nothing idle, acquire still waits and opens nothing"
  warmRefill = "3. refill opens the replacement, which acquire gets"
  refillOnce = "4. a refill makes one attempt and returns"
  refillWaits = "4. a refill during the wait makes none"
  refillResumes = "4. refills after each wait make the next attempts and fill the pool"

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let pg = h.target(h.cluster(17), tcp)

  # 1. Deadlines.
  let silentServer = startStandIn(silent, holdMs = 3000)
  let before = quietWindow()
  let onLoop = timedConnect(silentServer.target, 500, offLoop = false)
  let offLoop = timedConnect(silentServer.target, 500, offLoop = true)
  var notified: seq[string]
  let listener = connectPg(pg, session)
  listener.listen("facade_wait", proc (ch, payload: string;
      pid: int) {.gcsafe.} =
    {.cast(gcsafe).}: notified.add payload)
  var sender: Thread[string]
  createThread(sender, notifyLater, pg)
  let t = getMonoTime()
  var pump = Ended()
  try:
    pump.answer = listener.pumpNotifications(300)
  except CatchableError as e:
    pump.message = e.msg
  pump.ms = msSince(t)
  let after = quietWindow()
  joinThread(sender)
  # The notification the wait gave up on arrives after all. (Checked before
  # each wait, since a faulty wait for nothing would never end.)
  discard waitUntil(proc (): bool =
    if notified.len == 0: discard listener.pumpNotifications(100)
    notified.len > 0, 5.0)
  listener.close()
  let attempts = silentServer.accepts
  silentServer.stop()
  echo "    on the loop: ", onLoop, "; off the loop: ", offLoop, "; pump: ",
       pump, "; notified afterwards: ", notified, "; attempts: ", attempts,
       "; quiet windows: ", before.describe, ", ", after.describe

  suite "test_blocking_facade_deadlines_and_pools: 1. deadlines":
    test onLoopDeadline:
      check "timed out after 500 ms" in onLoop.message
    test offLoopDeadline:
      check "timed out after 500 ms" in offLoop.message
    test pumpDeadline:
      check pump.message == ""
      check not pump.answer
    test deadlinesNotEarly:
      check onLoop.ms >= 500.0 and offLoop.ms >= 500.0 and pump.ms >= 300.0
      check attempts == 2
      check notified == @["late"]
    test deadlinesSoon:
      if not (before.quiet and after.quiet):
        echo "    NOT MEASURED: the host was not quiet (", before.describe,
             "; ", after.describe, ")"
        skip()
      else:
        check onLoop.ms < 500.0 + SoonAfterMs
        check offLoop.ms < 500.0 + SoonAfterMs
        check pump.ms < 300.0 + SoonAfterMs

  # 2. A handshake the facade gave up on.
  let observer = connectPg(pg, session)
  putEnv(handshakeDelaySwitch, "1500")
  let late = timedConnect(pg & " application_name=" & lateApp, 300,
                          offLoop = true)
  delEnv(handshakeDelaySwitch)
  let arrived = waitUntil(proc (): bool = observer.backends(lateApp) == 1, 10.0)
  # The facade cleans up at its next connection on this thread, once the
  # helper thread has delivered its result: open connections until then.
  let closed = waitUntil(proc (): bool =
    connectPg(pg, session).close()
    observer.backends(lateApp) == 0, 5.0)
  observer.close()
  echo "    the given-up handshake: ", late, "; arrived ", arrived, "; closed ",
       closed

  suite "test_blocking_facade_deadlines_and_pools: 2. a handshake given up on":
    test lateArrived:
      check "timed out after 300 ms" in late.message
      check arrived
    test lateClosed:
      check arrived and closed

  # 3. A warm pool.
  let p = newPgPool("facade-warm", pg, session, maxSize = 2,
                    acquireTimeoutMs = 300, warm = true)
  p.start()
  let filled = (open: p.open, idle: p.idleCount, opened: p.opened)
  let a = p.acquire()
  let b = p.acquire()
  var fullWait = Ended()
  block:
    let t = getMonoTime()
    try:
      let c = p.acquire()
      p.release(c)
    except PoolTimeout as e:
      fullWait.message = e.msg
    fullWait.ms = msSince(t)
  let openedAfterFullWait = p.opened
  a.close()
  p.release(a)
  let afterBroken = (open: p.open, opened: p.opened)
  var shortWait = Ended()
  block:
    let t = getMonoTime()
    try:
      let c = p.acquire()
      p.release(c)
    except PoolTimeout as e:
      shortWait.message = e.msg
    shortWait.ms = msSince(t)
  let openedAfterShortWait = p.opened
  p.refill()
  let refilled = (open: p.open, idle: p.idleCount, opened: p.opened)
  var refillServes = false
  block:
    let c = p.acquire()
    refillServes = c.query("SELECT 'served'").rows[0].values[0] == some("served")
    p.release(c)
  p.release(b)
  p.close()
  echo "    warm pool: filled ", filled, "; full wait ", fullWait,
       "; after a broken release ", afterBroken, "; short wait ", shortWait,
       "; refilled ", refilled

  suite "test_blocking_facade_deadlines_and_pools: 3. a warm pool":
    test warmFilled:
      check filled == (open: 2, idle: 2, opened: 2)
    test warmFullWait:
      check "no connection of pool facade-warm" in fullWait.message
      check fullWait.ms >= 300.0
      check openedAfterFullWait == 2
    test warmShortWait:
      check afterBroken == (open: 1, opened: 2)
      check "no connection of pool facade-warm" in shortWait.message
      check openedAfterShortWait == 2
    test warmRefill:
      check refilled == (open: 2, idle: 1, opened: 3)
      check refillServes

  # 4. The refill's wait does not block.
  let refuser = startStandIn(refusing, trustOn = 3)
  let q = newPgPool("facade-refill", refuser.target, txPrepared,
                    maxSize = 1, warm = true)
  q.started = true # skips the self-test, which needs a real server: the refill is under test
  q.jitter = proc (): float {.gcsafe.} = 0.5
  q.refill()
  let first = (attempts: refuser.accepts, failures: q.refillFailures)
  q.refill()
  let during = refuser.accepts
  os.sleep(650)
  q.refill()
  let second = (attempts: refuser.accepts, failures: q.refillFailures)
  os.sleep(1150)
  q.refill()
  let third = (attempts: refuser.accepts, failures: q.refillFailures,
               open: q.open, opened: q.opened)
  q.close()
  refuser.stop()
  echo "    refill: first ", first, "; during the wait ", during, "; second ",
       second, "; third ", third

  suite "test_blocking_facade_deadlines_and_pools: 4. the refill's wait":
    test refillOnce:
      check first == (attempts: 1, failures: 1)
    test refillWaits:
      check during == 1
    test refillResumes:
      check second == (attempts: 2, failures: 2)
      check third == (attempts: 3, failures: 0, open: 1, opened: 1)
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  type Fault = object
    name: string
    mustFail: seq[string] ## the tests the fault must break
    mustPass: seq[string] ## tests that show the faulty run did run its cases

  let faultRuns = [
    Fault(name: "no_deadline",
          mustFail: @[onLoopDeadline, offLoopDeadline, pumpDeadline],
          mustPass: @[warmFilled, warmFullWait, warmShortWait, refillOnce,
                      refillResumes]),
    Fault(name: "keep_late",
          mustFail: @[lateClosed],
          mustPass: @[lateArrived, onLoopDeadline, offLoopDeadline,
                      warmFilled, warmRefill]),
    Fault(name: "refill_in_acquire",
          mustFail: @[warmShortWait],
          mustPass: @[warmFilled, warmFullWait, refillOnce, refillResumes]),
    Fault(name: "refill_sleeps",
          mustFail: @[refillOnce],
          mustPass: @[warmFilled, warmShortWait, warmRefill, onLoopDeadline])]

  for fault in faultRuns:
    suite "test_blocking_facade_deadlines_and_pools: falsifying mutation " &
        fault.name:
      let run = runChild({blockingSwitch: fault.name})
      test "the run with FASTSTREAMS_PG_TEST_BLOCKING=" & fault.name & " reported its tests":
        checkpoint run.report
        check run.results.len > 0
      for name in fault.mustFail:
        test "killed by " & fault.name & ": " & name:
          check run.results.hasKey(name)
          check not run.results.getOrDefault(name, true)
      for name in fault.mustPass:
        test "still passes under " & fault.name & ": " & name:
          check run.results.getOrDefault(name, false)
