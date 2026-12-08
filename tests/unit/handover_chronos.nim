# SPDX-License-Identifier: Apache-2.0

## The chronos half of test_acquire_timeout_and_handover_decide_one_outcome
## (t_acquire_handover.nim), in a module of its own, since chronos's names
## and std/asyncdispatch's cannot meet in one module. The scenario is
## described there.

import std/os
import pkg/chronos
import faststreams_pg/chronos

proc raceOnChronos*(target: string;
                    release: bool): tuple[outcome: string; open, idle: int;
                                          inTheRace: bool] =
  ## A pool of one connection, lent; a second `acquire` that waits at most
  ## 200 ms; when `release`, a release of the lent connection 20 ms after
  ## that deadline; and the loop held up past both, so that both come due
  ## before it runs again (t_acquire_handover.nim). `outcome` says how the
  ## second acquire ended: "the same connection", "another connection",
  ## "PgDeadlineExceeded" or another error. `inTheRace` says the release ran
  ## after the deadline and before the acquire resumed.
  let p = newPgPool("handover-chronos", target, session, maxSize = 1,
                    acquireTimeoutMs = 200)
  waitFor p.start()
  let held = waitFor p.acquire()
  let heldPid = held.backendPid
  let t0 = Moment.now()
  let second = p.acquire()
  var inTheRace = false
  if release:
    let releaser = sleepAsync(220.milliseconds)
    releaser.addCallback(proc (udata: pointer) {.gcsafe, raises: [].} =
      {.cast(gcsafe).}:
        inTheRace = Moment.now() - t0 >= 200.milliseconds and
                    not second.finished
        try:
          p.release(held)
        except CatchableError:
          discard)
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
  except CatchableError as e:
    result.outcome = $e.name & ": " & e.msg
  result.inTheRace = inTheRace
  p.close()
