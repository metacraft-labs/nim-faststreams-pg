# SPDX-License-Identifier: Apache-2.0

## test_ownership_guard: a connection and a pool belong to the thread and
## the process that created them (src/faststreams_pg/core/ownership.nim).
## Used from another thread, or in a child process forked from theirs, each
## of their operations raises `PgUsageError` before anything reaches libpq;
## and an off-loop handshake needs a thread-safe libpq, which the library
## checks before it starts the helper thread
## (https://www.postgresql.org/docs/17/libpq-threading.html).
##
## Set-up: PostgreSQL 17 and a table `guard_log`, into which each statement
## the scenarios attempt would insert a row naming its scenario. Scenarios 1
## and 3 each have a session connection and an on-demand pool of their own,
## started, holding one idle connection and one lent to the scenario.
##
## 1. AFTER FORK. A child forked from this process calls every operation of
##    the connection (`query`, `exec`, `forEachRow`, `runBatch`, `listen`,
##    `pumpNotifications`, `transactionStatus`, `backendPid`, `close`) and of
##    the pool (`acquire`, `release`, `start`, `refill`, `withhold`, `close`)
##    and reports, over a pipe, what each did; it then leaves with `_exit`,
##    so that nothing of this program (the harness's teardown included) runs
##    in it. Each raised PgUsageError: an operation that returns a future had
##    failed it with PgUsageError by the time it returned. No helper thread
##    exists when the child is forked.
## 2. A LIBPQ THAT IS NOT THREAD-SAFE. Under the stand-in
##    `FASTSTREAMS_PG_TEST_LIBPQ_THREADSAFE=0`, an off-loop connect raises
##    PgUsageError, and a listener of this test sees no attempt to connect:
##    no helper thread was started.
## 3. ANOTHER THREAD. A thread calls the same operations, while the thread
##    that created the objects waits for it to end. Each raises
##    PgUsageError. The scenario runs in a process of its own: this program,
##    run again with `FASTSTREAMS_PG_TEST_GUARD_TARGET` naming this run's
##    server, and reporting its tests as a child run does
##    (tests/helpers/faults.nim). Without the check, the other thread
##    changes reference counts that belong to the first one (Nim counts
##    references per thread, without atomics), which can crash the process:
##    a crash then fails the scenario's tests, and takes no server with it.
## In 1 and 3: nothing reached the server (`guard_log` holds no row of the
## scenario, read by this program on a new connection), and afterwards the
## connection and the pool serve the thread that created them (two queries
## on the connection, and one on a connection acquired from the pool, which
## still holds its idle connection, each returning its own value). Those
## checks are bounded in time, since a connection a faulty run let another
## thread or process use may never answer, or may hand back replies to
## statements that thread or process sent.
##
## Vacuity guards: before scenarios 1 and 3 the connection and the pool
## serve their thread; the child, and the other thread, report an outcome
## for every operation, so a run that skipped them cannot pass. In scenario
## 2, an on-loop connect under the same stand-in reaches the listener, and
## so does an off-loop connect without it, so the listener does count
## attempts and the stand-in touches only what needs a helper thread.
##
## Falsifying mutations (`FASTSTREAMS_PG_TEST_GUARD`), each run by this
## program in a child process of its own: `no_process_check` fails scenario
## 1 (the operations run: the statement reaches the server, and the
## connection and the pool no longer serve the parent) while scenarios 2
## and 3 pass; `no_threadsafe_check` fails scenario 2 (the helper thread
## starts, and the listener sees its attempt) while 1 and 3 pass; and
## `no_thread_check` fails scenario 3 in the ways scenario 1 fails, whether
## or not its process crashes, while 1 and 2 pass.
##
## Stand-ins: the listener of scenario 2 accepts each TCP connection and
## closes it, only to count attempts; and
## `FASTSTREAMS_PG_TEST_LIBPQ_THREADSAFE=0` stands in for a libpq built
## without thread safety, which no libpq the library supports is, so that a
## real libpq shows what the library does with one. The server is real.

import std/[asyncdispatch, asyncnet, exitprocs, nativesockets, net, os, posix,
            strutils, tables, unittest]
import faststreams_pg/asyncdispatch
import faststreams_pg/private/test_switches
import ../harness, ../helpers/faults

type
  Code = enum
    ## What one attempted operation did.
    notRun = "not run"
    refused = "raised PgUsageError"
    otherError = "raised another error"
    pending = "returned a future still pending"
    returned = "returned"

  Scenario = ref object
    source: string     ## names the scenario in `guard_log`
    conn: PgConnection
    pool: PgPool
    lent: PgConnection ## acquired from the pool on the creating thread
    codes: seq[Code]

  Operation = tuple
    name: string
    run: proc (s: Scenario): Code {.nimcall.}

proc marker(s: Scenario): string =
  ## The statement every attempt sends: a row naming the scenario.
  "INSERT INTO guard_log (source) VALUES ('" & s.source & "')"

proc ofFuture(f: FutureBase): Code =
  if not f.finished: pending
  elif f.failed: (if f.error of PgUsageError: refused else: otherError)
  else: returned

template codeOf(body: untyped): Code =
  # A faulty run lets the operation reach libpq and the dispatcher from the
  # wrong thread or process, where it can fail in any way, a Defect
  # included; the test records that it did not raise PgUsageError.
  try:
    body
    returned
  except PgUsageError:
    refused
  except Exception:
    otherError

proc onNotify(channel, payload: string; pid: int) {.gcsafe.} = discard

proc ignore[T](value: T) = discard value

let operations: seq[Operation] = @[
  (name: "query", run: proc (s: Scenario): Code {.nimcall.} =
    ofFuture(s.conn.query(s.marker))),
  (name: "exec", run: proc (s: Scenario): Code {.nimcall.} =
    ofFuture(s.conn.exec(s.marker))),
  (name: "forEachRow", run: proc (s: Scenario): Code {.nimcall.} =
    ofFuture(s.conn.forEachRow(s.marker & " RETURNING source", [],
                               proc (row: PgRowBorrowed) = discard))),
  (name: "runBatch", run: proc (s: Scenario): Code {.nimcall.} =
    ofFuture(s.conn.runBatch(@[item(s.marker)]))),
  (name: "listen", run: proc (s: Scenario): Code {.nimcall.} =
    ofFuture(s.conn.listen("guard", onNotify))),
  (name: "pumpNotifications", run: proc (s: Scenario): Code {.nimcall.} =
    ofFuture(s.conn.pumpNotifications(10))),
  (name: "transactionStatus", run: proc (s: Scenario): Code {.nimcall.} =
    codeOf(ignore(s.conn.transactionStatus))),
  (name: "backendPid", run: proc (s: Scenario): Code {.nimcall.} =
    codeOf(ignore(s.conn.backendPid))),
  (name: "acquire", run: proc (s: Scenario): Code {.nimcall.} =
    ofFuture(s.pool.acquire())),
  (name: "release", run: proc (s: Scenario): Code {.nimcall.} =
    codeOf(s.pool.release(s.lent))),
  (name: "start", run: proc (s: Scenario): Code {.nimcall.} =
    ofFuture(s.pool.start())),
  (name: "refill", run: proc (s: Scenario): Code {.nimcall.} =
    codeOf(s.pool.refill())),
  (name: "withhold", run: proc (s: Scenario): Code {.nimcall.} =
    codeOf(s.pool.withhold("withheld by a test"))),
  # Last, the operations that close: a faulty run's closing of the pool's
  # idle connection or of the connection would end their sessions.
  (name: "close the pool", run: proc (s: Scenario): Code {.nimcall.} =
    codeOf(s.pool.close())),
  (name: "close the connection", run: proc (s: Scenario): Code {.nimcall.} =
    codeOf(s.conn.close()))]

proc attemptAll(s: Scenario) =
  s.codes = @[]
  for op in operations:
    s.codes.add op.run(s)

proc foreignThread(s: ptr Scenario) {.thread.} =
  ## Runs on a thread of its own while the creating thread waits for it in
  ## `joinThread`, so the two never touch the objects at once.
  {.cast(gcsafe).}:
    attemptAll(s[])

proc newScenario(source, target: string): Scenario =
  ## A connection and a started on-demand pool holding one idle connection
  ## and one lent out, all made on the calling thread.
  result = Scenario(source: source, conn: waitFor connectPg(target, session),
                    pool: newPgPool(source, target, session, maxSize = 4))
  waitFor result.pool.start()
  let idle = waitFor result.pool.acquire()
  result.lent = waitFor result.pool.acquire()
  result.pool.release(idle)

proc bounded[T](f: Future[T]; ms = 5000): bool =
  ## Whether `f` completed without an error within `ms`.
  waitFor(withTimeout(f, ms)) and not f.failed

proc answers(c: PgConnection; value: string): bool =
  ## `c` returns `value` for a query of it, within a bound.
  let f = c.query(statement("SELECT $1::text", [TextOid]), [param(value)])
  bounded(f) and f.read.rows.len == 1 and f.read.rows[0].values[0] == some(value)

proc serves(s: Scenario): bool =
  ## The connection answers two queries, and the pool, holding its idle
  ## connection, lends one that answers a query.
  if not s.conn.isOpen or not s.conn.answers("first") or
      not s.conn.answers("second"):
    return false
  if s.pool.idleCount != 1: return false
  let acquiring = s.pool.acquire()
  if not bounded(acquiring): return false
  let c = acquiring.read
  result = c.answers("from the pool")
  s.pool.release(c)

proc logged(target, source: string): string =
  ## The rows of `guard_log` that name `source`, read on a new connection.
  let c = waitFor connectPg(target, session)
  try:
    let r = waitFor c.query(statement(
        "SELECT count(*)::text FROM guard_log WHERE source = $1", [TextOid]),
        [param(source)])
    r.rows[0].values[0].get
  finally:
    c.close()

proc forked(s: Scenario): seq[Code] =
  ## The outcomes of the operations in a child forked from this process,
  ## which reports them over a pipe and leaves with `_exit`.
  var fds: array[0..1, cint]
  doAssert posix.pipe(fds) == 0
  flushFile(stdout)
  flushFile(stderr)
  let pid = posix.fork()
  doAssert pid >= 0
  if pid == 0:
    discard posix.close(fds[0])
    attemptAll(s)
    var bytes = newSeq[uint8](s.codes.len)
    for i, code in s.codes: bytes[i] = uint8(ord(code))
    discard posix.write(fds[1], addr bytes[0], bytes.len)
    exitnow(0)
  discard posix.close(fds[1])
  var buffer: array[64, uint8]
  while true:
    let n = posix.read(fds[0], addr buffer[0], buffer.len)
    if n <= 0: break
    for i in 0 ..< n: result.add Code(buffer[i])
  discard posix.close(fds[0])
  var status: cint
  discard posix.waitpid(pid, status, 0)

proc describe(codes: seq[Code]): string =
  for i, op in operations:
    let code = if i < codes.len: codes[i] else: notRun
    result.add "\n      " & op.name & ": " & $code

var listenerAccepts = 0
var listening = true ## cleared when the listener closes, which ends `serve`

proc countingListener(): (AsyncSocket, int) =
  let s = newAsyncSocket()
  s.setSockOpt(OptReuseAddr, true)
  s.bindAddr(Port(0), "127.0.0.1")
  s.listen()
  (s, int(s.getLocalAddr()[1]))

proc serve(s: AsyncSocket) {.async.} =
  while listening:
    var c: AsyncSocket
    try:
      c = await s.accept()
    except OSError:
      if listening: raise
      return # the listener was closed under the pending accept
    inc listenerAccepts
    c.close()

type Attempt = object
  usageError: bool ## the connect raised PgUsageError
  message: string  ## what it raised otherwise
  accepts: int     ## attempts the listener saw

proc attemptConnect(target: string; offLoop: bool;
                    unsafeLibpq: bool): Attempt =
  ## A connect to the listener, under the stand-in for a libpq that is not
  ## thread-safe when `unsafeLibpq`.
  if unsafeLibpq: putEnv(libpqThreadsafeSwitch, "0")
  listenerAccepts = 0
  try:
    let c = waitFor connectPg(target, session, timeoutMs = 3000,
                              offLoop = offLoop)
    c.close()
  except PgUsageError:
    result.usageError = true
  except CatchableError as e:
    result.message = e.msg.splitLines()[0]
  finally:
    if unsafeLibpq: delEnv(libpqThreadsafeSwitch)
  # Let the listener take any connection that reached it.
  waitFor sleepAsync(100)
  result.accepts = listenerAccepts

const
  targetVar = "FASTSTREAMS_PG_TEST_GUARD_TARGET"
    ## set, this program runs only scenario 3, against the server it names
    ## (module header); an environment variable, since unittest reads the
    ## command line's arguments as the names of the tests to run
  threadRefused = "another thread: every operation raises PgUsageError"
  threadReported = "vacuity: the other thread reported every operation"
  threadSentNothing = "another thread: nothing reached the server"
  threadOwnerServed = "another thread: the connection and the pool still serve their own thread"
  forkRefused = "after fork: every operation raises PgUsageError in the child"
  forkReported = "vacuity: the child reported every operation"
  forkSentNothing = "after fork: nothing reached the server"
  forkOwnerServed = "after fork: the connection and the pool still serve the parent"
  unsafeRefused = "a libpq that is not thread-safe: an off-loop connect raises PgUsageError"
  unsafeNoThread = "a libpq that is not thread-safe: no helper thread connects"
  unsafeOnLoop = "vacuity: under the stand-in an on-loop connect reaches the listener"
  safeOffLoop = "vacuity: without the stand-in an off-loop connect reaches the listener"

proc threadScenario(target: string) =
  ## Scenario 3, in a process of its own (module header).
  var fromThread = newScenario("thread", target)
  let servedBefore = fromThread.serves()
  var t: Thread[ptr Scenario]
  createThread(t, foreignThread, addr fromThread)
  joinThread(t)
  let served = servedBefore and fromThread.serves()
  suite "test_ownership_guard: another thread, in a process of its own":
    test threadReported:
      checkpoint describe(fromThread.codes)
      check fromThread.codes.len == operations.len
      check notRun notin fromThread.codes
    test threadRefused:
      checkpoint describe(fromThread.codes)
      check fromThread.codes.len == operations.len
      for i, op in operations:
        checkpoint op.name
        check i < fromThread.codes.len and fromThread.codes[i] == refused
    test threadOwnerServed:
      check servedBefore
      check served
  try:
    fromThread.pool.close()
    fromThread.conn.close()
  except CatchableError:
    discard # a faulty run may have left them unusable

recordResultsIfChild()

if existsEnv(targetVar):
  threadScenario(getEnv(targetVar))
  quit(getProgramResult())

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let target = h.target(h.cluster(17), unixSocket)
  block:
    let su = waitFor connectPg(target, session)
    discard waitFor su.exec("CREATE TABLE guard_log (source text NOT NULL)")
    su.close()

  # 1. After fork. No helper thread exists yet: none was started.
  let fromChild = newScenario("child", target)
  let childServedBefore = fromChild.serves()
  let childCodes = forked(fromChild)
  let childLog = logged(target, "child")
  let childServed = childServedBefore and fromChild.serves()

  suite "test_ownership_guard: after fork":
    test forkReported:
      checkpoint describe(childCodes)
      check childCodes.len == operations.len
      check notRun notin childCodes
    test forkRefused:
      checkpoint describe(childCodes)
      check childCodes.len == operations.len
      for i, op in operations:
        checkpoint op.name
        check i < childCodes.len and childCodes[i] == refused
    test forkSentNothing:
      check childLog == "0"
    test forkOwnerServed:
      check childServedBefore
      check childServed

  # 2. A libpq that is not thread-safe.
  let (listener, listenerPort) = countingListener()
  asyncCheck serve(listener)
  # TLS and GSS negotiation turned off, so each attempt is one TCP
  # connection.
  let toListener = "host=127.0.0.1 port=" & $listenerPort &
                   " dbname=postgres user=postgres sslmode=disable " &
                   "gssencmode=disable"
  let unsafeOff = attemptConnect(toListener, offLoop = true, unsafeLibpq = true)
  let unsafeOn = attemptConnect(toListener, offLoop = false, unsafeLibpq = true)
  let safeOff = attemptConnect(toListener, offLoop = true, unsafeLibpq = false)

  suite "test_ownership_guard: a libpq that is not thread-safe":
    test unsafeRefused:
      checkpoint unsafeOff.message
      check unsafeOff.usageError
    test unsafeNoThread:
      check unsafeOff.accepts == 0
    test unsafeOnLoop:
      checkpoint unsafeOn.message
      check not unsafeOn.usageError and unsafeOn.accepts == 1
    test safeOffLoop:
      checkpoint safeOff.message
      check not safeOff.usageError and safeOff.accepts == 1
  listening = false
  listener.close()

  # 3. Another thread, in a process of its own (module header).
  let threadRun = runChild({targetVar: target})
  let threadLog = logged(target, "thread")

  suite "test_ownership_guard: another thread":
    for name in [threadReported, threadRefused, threadOwnerServed]:
      test name:
        let passed = threadRun.results.getOrDefault(name, false)
        if not passed: checkpoint threadRun.report
        check passed
    test threadSentNothing:
      check threadLog == "0"

  try:
    fromChild.pool.close()
    fromChild.conn.close()
  except CatchableError:
    discard # a faulty run may have left them unusable
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  type Fault = object
    name: string
    mustFail: seq[string] ## the tests the fault must break
    mustPass: seq[string] ## tests that show the faulty run did run its cases

  let faultRuns = [
    Fault(name: "no_process_check",
          mustFail: @[forkRefused, forkSentNothing, forkOwnerServed],
          mustPass: @[forkReported, unsafeRefused, unsafeNoThread,
                      threadRefused, threadSentNothing, threadOwnerServed]),
    Fault(name: "no_threadsafe_check",
          mustFail: @[unsafeRefused, unsafeNoThread],
          mustPass: @[unsafeOnLoop, safeOffLoop, forkRefused,
                      threadRefused]),
    Fault(name: "no_thread_check",
          mustFail: @[threadRefused, threadSentNothing, threadOwnerServed],
          mustPass: @[forkRefused, forkSentNothing, forkOwnerServed,
                      unsafeRefused, unsafeNoThread])]

  for fault in faultRuns:
    suite "test_ownership_guard: falsifying mutation " & fault.name:
      let run = runChild({guardSwitch: fault.name})
      test "the run with FASTSTREAMS_PG_TEST_GUARD=" & fault.name & " reported its tests":
        checkpoint run.report
        check run.results.len > 0
      for name in fault.mustFail:
        test "killed by " & fault.name & ": " & name:
          check run.results.hasKey(name)
          check not run.results.getOrDefault(name, true)
      for name in fault.mustPass:
        test "still passes under " & fault.name & ": " & name:
          check run.results.getOrDefault(name, false)
