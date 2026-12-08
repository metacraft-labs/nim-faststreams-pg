# SPDX-License-Identifier: Apache-2.0

## The chronos part of test_dropped_connection_gives_up_its_socket
## (t_dropped_connection.nim), which describes the scenario, in a module of
## its own, since chronos's names and std/asyncdispatch's cannot meet in one
## module.

import std/strutils
import pkg/chronos
import faststreams_pg/chronos
import ./descriptors
import ./dropped_blocking

proc serves(c: PgConnection): bool =
  (waitFor c.query("SELECT 'served'")).rows[0].values[0] == some("served")

proc droppedOnChronos*(target: string; observer: PgConnection): DropRun =
  ## The scenario on chronos (t_dropped_connection.nim). Registering a
  ## number chronos still holds fails an assertion (a `Defect`), which is
  ## caught here and reported as the next connection's outcome, so that the
  ## program reports it rather than ending.
  let a = waitFor connectPg(target, session)
  let n = socketOf(a)
  observer.terminate(a.backendPid)
  try:
    discard waitFor a.query("SELECT 1")
    result.dropError = "none"
  except PgConnectionError as e:
    result.dropError = e.sqlState
  except CatchableError as e:
    result.dropError = $e.name & ": " & e.msg.splitLines()[0]
  result.socketGone = socketOf(a) < 0 and not isOpen(n)
  let placeholders = occupyBelow(n)
  var b: PgConnection = nil
  try:
    b = waitFor connectPg(target, session)
    result.outcome = if b.serves: "served" else: "did not serve"
  except CatchableError as e:
    result.outcome = $e.name & ": " & e.msg.splitLines()[0]
  except Defect as e:
    result.outcome = $e.name & ": " & e.msg.splitLines()[0]
  finally:
    release(placeholders)
  result.reused = isOpen(n) and (b == nil or socketOf(b) == n)
  try:
    discard waitFor a.pumpNotifications(50)
    result.oldRefused = "none"
  except PgConnectionError as e:
    result.oldRefused = e.sqlState
  except CatchableError as e:
    result.oldRefused = $e.name & ": " & e.msg.splitLines()[0]
  result.servedAfter = b != nil and b.serves
  if b != nil: b.close()
  a.close()
