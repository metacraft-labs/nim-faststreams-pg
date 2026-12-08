# SPDX-License-Identifier: Apache-2.0

## test_dropped_connection_gives_up_its_socket: when the server drops a
## connection, libpq closes its socket, and the adapter lets go of its
## registration of that socket with its event loop at once
## (src/faststreams_pg/core/connection.nim, THE ADAPTER'S HOLD ON THE
## SOCKET). The operating system gives the closed socket's number to the
## next descriptor the process opens, and an event loop asked to register a
## number it still holds fails an assertion, which ends the process.
##
## On PostgreSQL 17, for std/asyncdispatch, chronos (dropped_chronos.nim)
## and the blocking facade (dropped_blocking.nim):
## 1.-3. A DROPPED CONNECTION'S NUMBER, REUSED. A connection opened on the
##    loop has its backend ended from another session
##    (`pg_terminate_backend`); its next query fails with SQLSTATE 08006,
##    libpq having closed its socket. Every free descriptor number below
##    that socket's is then taken (descriptors.nim), so that
##    the next connection's socket gets its number. That connection opens,
##    is registered with the same loop, and serves, before and after the
##    dropped connection is asked to wait for notifications, which it
##    refuses (08003) rather than wait on a number that is now another
##    socket's. The blocking facade registers nothing, and passes the same
##    steps: it waits in poll(2) only on the socket the core names.
## 4. A SOCKET DROPPED WHILE A FLUSH WAITED TO WRITE, on std/asyncdispatch:
##    a stand-in server answers the handshake and then reads nothing, so a
##    batch of 16 MiB cannot be sent and waits for the socket to become
##    writable or readable. The stand-in then shuts its side for writing:
##    the socket becomes readable, not writable, which leaves the write
##    callback armed, and libpq reads the end of the stream and closes the
##    socket. The batch fails with 08006, and a connection to PostgreSQL that
##    gets the socket's number serves.
##
## Vacuity guards: in 1-4 the dropped connection's query failed with 08006,
## libpq closed its socket (no socket, and the number free), and the next
## connection's socket did get that number; in 4 the batch was still
## waiting when the stand-in hung up, with more of it unsent than the
## client's send buffer and the stand-in's receive buffer together hold, so
## libpq had not sent all of it: it waited to write.
##
## Falsifying mutations (`FASTSTREAMS_PG_TEST_SOCKET`,
## private/test_switches.nim), each run by this program in a child process
## of its own: `keep_dropped` (the adapter keeps its registration of a
## socket libpq closed until the connection is closed) fails the next
## connection in 1, 2 and 4, which hits the loop's assertion, while the
## blocking facade (3), which registers nothing, and every vacuity guard
## pass; `keep_armed` (the std/asyncdispatch adapter calls the core with a
## callback still armed on the socket, which the dispatcher then cannot
## take off once libpq has closed it) fails 4 only. The assertion is a
## `Defect`, which this program catches (built without `--panics:on`, as
## the tests are) to report it as the next connection's outcome.
##
## Stand-ins: the stand-in server (tests/helpers/standin_server.nim,
## `stalling`) stands in for a server that stops reading and then ends the
## connection with its side shut for writing, which leaves a socket
## readable but not writable: no PostgreSQL can be made to stop reading on
## cue, and when a backend exits with data it has not read, the kernel
## resets the connection, which makes the socket writable too. Its receive
## buffer is set small, so that 16 MiB exceed what the buffers hold. The
## placeholders on the lower descriptor numbers are /dev/null's.
## Everything else runs on a real PostgreSQL.

import std/[asyncdispatch, exitprocs, strutils, tables, unittest]
import faststreams_pg/asyncdispatch
import faststreams_pg/private/test_switches
import ../harness, ../helpers/[faults, standin_server]
import ./[descriptors, dropped_blocking, dropped_chronos]

const StalledBytes = 16 * 1024 * 1024 ## the batch in 4, which the buffers cannot hold

type StallRun = object
  ## What scenario 4 found, beside what every scenario finds.
  drop: DropRun
  waited: bool ## the batch was still waiting when the stand-in hung up
  unsent: int ## its bytes beyond what the client's send buffer and the stand-in's receive buffer hold

proc serves(c: PgConnection): bool =
  (waitFor c.query("SELECT 'served'")).rows[0].values[0] == some("served")

proc reuseNumber(n: cint; target: string; run: var DropRun): PgConnection =
  ## Opens the next connection on `target` with the dropped socket's number
  ## `n`, and records how it opened and served. Registering a number the
  ## dispatcher still holds fails an assertion (a `Defect`), which is caught
  ## here and reported as the connection's outcome, so that the program
  ## reports it rather than ending.
  let placeholders = occupyBelow(n)
  try:
    result = waitFor connectPg(target, session)
    run.outcome = if result.serves: "served" else: "did not serve"
  except CatchableError as e:
    run.outcome = $e.name & ": " & e.msg.splitLines()[0]
  except Defect as e:
    run.outcome = $e.name & ": " & e.msg.splitLines()[0]
  finally:
    release(placeholders)
  run.reused = isOpen(n) and (result == nil or socketOf(result) == n)

proc refuseAndServe(a, b: PgConnection; run: var DropRun) =
  ## The dropped connection `a` is asked to wait for notifications, which it
  ## must refuse; then `b`, which has its socket's number, must still serve.
  try:
    discard waitFor a.pumpNotifications(50)
    run.oldRefused = "none"
  except PgConnectionError as e:
    run.oldRefused = e.sqlState
  except CatchableError as e:
    run.oldRefused = $e.name & ": " & e.msg.splitLines()[0]
  run.servedAfter = b != nil and b.serves
  if b != nil: b.close()
  a.close()

proc droppedOnAsyncdispatch(target: string; observer: PgConnection): DropRun =
  ## Scenario 1 (module header).
  let a = waitFor connectPg(target, session)
  let n = socketOf(a)
  observer.terminate(a.backendPid)
  try:
    discard waitFor a.query("SELECT 1")
    result.dropError = "none"
  except PgConnectionError as e:
    result.dropError = e.sqlState
  result.socketGone = socketOf(a) < 0 and not isOpen(n)
  let b = reuseNumber(n, target, result)
  refuseAndServe(a, b, result)

proc stalledOnAsyncdispatch(target: string; standin: StandInServer): StallRun =
  ## Scenario 4 (module header).
  let a = waitFor connectPg(standin.target, txUnnamed)
  let n = socketOf(a)
  var big = newString(StalledBytes)
  for i in 0 ..< big.len: big[i] = 'x'
  let running = a.runBatch(@[item("SELECT $1::text", [param(big)])])
  waitFor sleepAsync(200) # the loop runs; the stand-in reads nothing
  result.waited = not running.finished
  result.unsent = StalledBytes - sendBufferOf(n) - standin.receiveBuffer
  standin.hangUp()
  try:
    discard waitFor running
    result.drop.dropError = "none"
  except PgConnectionError as e:
    result.drop.dropError = e.sqlState
  result.drop.socketGone = socketOf(a) < 0 and not isOpen(n)
  let b = reuseNumber(n, target, result.drop)
  refuseAndServe(a, b, result.drop)

const
  reuseAsyncdispatch = "1. std/asyncdispatch: the next connection gets a dropped socket's number, and serves"
  guardAsyncdispatch = "1. vacuity: std/asyncdispatch: the drop closed the socket, and its number was reused"
  refusedAsyncdispatch = "1. std/asyncdispatch: the dropped connection refuses to wait on its old number"
  reuseChronos = "2. chronos: the next connection gets a dropped socket's number, and serves"
  guardChronos = "2. vacuity: chronos: the drop closed the socket, and its number was reused"
  refusedChronos = "2. chronos: the dropped connection refuses to wait on its old number"
  reuseBlocking = "3. blocking: the next connection gets a dropped socket's number, and serves"
  guardBlocking = "3. vacuity: blocking: the drop closed the socket, and its number was reused"
  refusedBlocking = "3. blocking: the dropped connection refuses to wait on its old number"
  reuseStalled = "4. std/asyncdispatch: a socket dropped while a flush waited to write gives up its number"
  guardStalled = "4. vacuity: the flush waited to write, and the drop closed the socket, whose number was reused"

# Templates, not procedures: std/unittest's `check` fails the test it is
# expanded in, and only sets the exit code from inside a procedure.
template checkReuse(run: DropRun) =
  check run.outcome == "served"
  check run.servedAfter

template checkGuard(run: DropRun) =
  check run.dropError == "08006"
  check run.socketGone
  check run.reused

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let pg = h.target(h.cluster(17), tcp)
  let observer = observe(pg)
  let onAsyncdispatch = droppedOnAsyncdispatch(pg, observer)
  let onChronos = droppedOnChronos(pg, observer)
  let onBlocking = droppedOnBlocking(pg, observer)
  let stallingServer = startStandIn(stalling)
  let stalled = stalledOnAsyncdispatch(pg, stallingServer)
  stallingServer.stop()
  observer.close()
  echo "    1. std/asyncdispatch: ", onAsyncdispatch
  echo "    2. chronos: ", onChronos
  echo "    3. blocking: ", onBlocking
  echo "    4. stalled flush: ", stalled

  suite "test_dropped_connection_gives_up_its_socket":
    test reuseAsyncdispatch:
      checkReuse(onAsyncdispatch)
    test guardAsyncdispatch:
      checkGuard(onAsyncdispatch)
    test refusedAsyncdispatch:
      check onAsyncdispatch.oldRefused == "08003"
    test reuseChronos:
      checkReuse(onChronos)
    test guardChronos:
      checkGuard(onChronos)
    test refusedChronos:
      check onChronos.oldRefused == "08003"
    test reuseBlocking:
      checkReuse(onBlocking)
    test guardBlocking:
      checkGuard(onBlocking)
    test refusedBlocking:
      check onBlocking.oldRefused == "08003"
    test reuseStalled:
      checkReuse(stalled.drop)
    test guardStalled:
      check stalled.waited
      check stalled.unsent > 0
      checkGuard(stalled.drop)
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  type Fault = object
    name: string
    mustFail: seq[string] ## the tests the fault must break
    mustPass: seq[string] ## tests that show the faulty run did run its cases

  let all = @[reuseAsyncdispatch, guardAsyncdispatch, refusedAsyncdispatch,
              reuseChronos, guardChronos, refusedChronos, reuseBlocking,
              guardBlocking, refusedBlocking, reuseStalled, guardStalled]
  proc without(names: seq[string]; dropped: varargs[string]): seq[string] =
    for n in names:
      if n notin dropped: result.add n

  let faultRuns = [
    Fault(name: "keep_dropped",
          mustFail: @[reuseAsyncdispatch, reuseChronos, reuseStalled],
          mustPass: all.without(reuseAsyncdispatch, reuseChronos,
                                reuseStalled)),
    Fault(name: "keep_armed", mustFail: @[reuseStalled],
          mustPass: all.without(reuseStalled))]

  for fault in faultRuns:
    suite "test_dropped_connection_gives_up_its_socket: falsifying mutation " &
        fault.name:
      let run = runChild({socketSwitch: fault.name})
      test "the run with FASTSTREAMS_PG_TEST_SOCKET=" & fault.name & " reported its tests":
        checkpoint run.report
        check run.results.len > 0
      for name in fault.mustFail:
        test "killed by " & fault.name & ": " & name:
          check run.results.hasKey(name)
          check not run.results.getOrDefault(name, true)
      for name in fault.mustPass:
        test "still passes under " & fault.name & ": " & name:
          check run.results.getOrDefault(name, false)
