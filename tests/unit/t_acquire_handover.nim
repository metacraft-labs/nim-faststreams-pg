# SPDX-License-Identifier: Apache-2.0

## test_acquire_timeout_and_handover_decide_one_outcome: when a release hands
## a pool's connection to a caller waiting in `acquire` in the same turn of
## the loop in which that caller's acquire timeout fires, the two decide one
## outcome, in the core (src/faststreams_pg/core/pool.nim, `endWait`): the
## caller holds the connection, which was handed to it before its wait
## ended. Neither the timeout nor the hand-over may leave the connection
## held by nobody, neither lent nor idle, which shrinks the pool for good.
##
## On PostgreSQL 17, with a pool of one connection whose acquire timeout is
## 200 ms, on std/asyncdispatch and on chronos (handover_chronos.nim):
## 1. THE RACE. The pool's connection is lent; a second `acquire` waits; a
##    timer due 20 ms after that acquire's deadline releases the lent
##    connection; and the loop's thread is held up for 400 ms, so that the
##    deadline and the release come due before the loop runs again. The
##    timeout fires first, then the release hands the connection over, and
##    then the acquire resumes: it returns the same connection, and the
##    pool counts it lent (one open, none idle).
## 2. CONTROL: the same without the release. The acquire fails with
##    `PgDeadlineExceeded`, and the connection, released afterwards, goes
##    back to the pool (one open, one idle), not to the caller that left.
##
## Vacuity guards: in 1 the release ran after the acquire's deadline had
## passed and before the acquire resumed (its future still pending), so the
## two did land in one turn; 2 shows that the acquire does time out when
## nothing is released.
##
## Falsifying mutation: `FASTSTREAMS_PG_TEST_POOL=lose_handover`
## (private/test_switches.nim) lets the timeout win and drops what was
## handed over, as the adapters' acquire did before the core decided it:
## case 1 fails on both loops (`PgDeadlineExceeded`, and the connection held
## by nobody: one open, none idle) while case 2 passes. This program runs
## itself again with it, in a child process.
##
## Stand-ins: none. A real pool on a real server; the loop is held up by a
## plain sleep of its thread.

import std/[asyncdispatch, exitprocs, monotimes, os, tables, times, unittest]
import faststreams_pg/asyncdispatch
import faststreams_pg/private/test_switches
import ../harness, ../helpers/faults
import ./handover_chronos

proc raceOnAsyncdispatch(target: string;
                         release: bool): tuple[outcome: string; open,
                             idle: int; inTheRace: bool] =
  ## As `raceOnChronos` (handover_chronos.nim), on std/asyncdispatch.
  let p = newPgPool("handover-asyncdispatch", target, session, maxSize = 1,
                    acquireTimeoutMs = 200)
  waitFor p.start()
  let held = waitFor p.acquire()
  let heldPid = held.backendPid
  let t0 = getMonoTime()
  let second = p.acquire()
  var inTheRace = false
  if release:
    sleepAsync(220).addCallback(proc () {.gcsafe.} =
      {.cast(gcsafe).}:
        inTheRace = getMonoTime() - t0 >= initDuration(milliseconds = 200) and
                    not second.finished
        p.release(held))
  sleep(400) # the loop is held up: the deadline and the release come due
  try:
    let got = waitFor second
    result.outcome = if got.backendPid == heldPid: "the same connection"
                     else: "another connection"
    (result.open, result.idle) = (p.open, p.idleCount)
    p.release(got)
  except PgDeadlineExceeded:
    result.outcome = "PgDeadlineExceeded"
    if not release: p.release(held) # released only now, after the timeout
    (result.open, result.idle) = (p.open, p.idleCount)
  except Exception as e:
    # Before the core decided it, the adapter could fail the caller's future
    # after the release had completed it, which std/asyncdispatch refuses
    # with a defect.
    result.outcome = $e.name & ": " & e.msg
  result.inTheRace = inTheRace
  p.close()

const
  raceAsyncdispatch = "1. std/asyncdispatch: a connection handed over in the turn the timeout fires is the caller's"
  raceChronos = "1. chronos: a connection handed over in the turn the timeout fires is the caller's"
  controlAsyncdispatch = "2. control: std/asyncdispatch: a timeout without a release, then a release to the pool"
  controlChronos = "2. control: chronos: a timeout without a release, then a release to the pool"

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let target = h.target(h.cluster(17), tcp)
  let onAsyncdispatch = raceOnAsyncdispatch(target, release = true)
  let onChronos = raceOnChronos(target, release = true)
  let timedOutAsyncdispatch = raceOnAsyncdispatch(target, release = false)
  let timedOutChronos = raceOnChronos(target, release = false)
  echo "    std/asyncdispatch: ", onAsyncdispatch, "; without a release: ",
       timedOutAsyncdispatch
  echo "    chronos: ", onChronos, "; without a release: ", timedOutChronos

  suite "test_acquire_timeout_and_handover_decide_one_outcome":
    test raceAsyncdispatch:
      check onAsyncdispatch.inTheRace
      check onAsyncdispatch.outcome == "the same connection"
      check (onAsyncdispatch.open, onAsyncdispatch.idle) == (1, 0)
    test raceChronos:
      check onChronos.inTheRace
      check onChronos.outcome == "the same connection"
      check (onChronos.open, onChronos.idle) == (1, 0)
    test controlAsyncdispatch:
      check timedOutAsyncdispatch.outcome == "PgDeadlineExceeded"
      check (timedOutAsyncdispatch.open, timedOutAsyncdispatch.idle) == (1, 1)
    test controlChronos:
      check timedOutChronos.outcome == "PgDeadlineExceeded"
      check (timedOutChronos.open, timedOutChronos.idle) == (1, 1)
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  suite "test_acquire_timeout_and_handover_decide_one_outcome: falsifying mutation lose_handover":
    let run = runChild({poolSwitch: "lose_handover"})
    test "the run with FASTSTREAMS_PG_TEST_POOL=lose_handover reported its tests":
      checkpoint run.report
      check run.results.len > 0
    for name in [raceAsyncdispatch, raceChronos]:
      test "killed by lose_handover: " & name:
        check run.results.hasKey(name)
        check not run.results.getOrDefault(name, true)
    for name in [controlAsyncdispatch, controlChronos]:
      test "still passes under lose_handover: " & name:
        check run.results.getOrDefault(name, false)
