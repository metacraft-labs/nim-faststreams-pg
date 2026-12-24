# SPDX-License-Identifier: Apache-2.0

## test_release_or_close_from_a_row_callback: a row callback may release or
## close the connection of its own batch, on every adapter, or trigger the
## batch's `Canceller`, on the event-loop adapters, and the batch then ends
## at once, its pool left consistent, without anything touching the libpq
## connection after it was freed, and without the callback running again.
## The callback runs inside the batch's step, which goes on with the
## connection once the callback returns, so a release, a `Canceller` or a
## close there only asks, and is carried out once the step has stopped
## (src/faststreams_pg/core/connection.nim,
## CLOSING A CONNECTION; src/faststreams_pg/core/cancel.nim, ABANDONING A
## BATCH; src/faststreams_pg/blocking.nim, Releasing from a callback).
##
## On PostgreSQL 17 directly, and on each adapter (std/asyncdispatch,
## chronos and the blocking facade, each through its scenario module,
## cancel_asyncdispatch.nim, cancel_chronos.nim and cancel_blocking.nim), a
## pool of one connection runs, with `forEachRow`, a statement that returns
## 100 rows of 1000 bytes and then sleeps 30 s on its 101st row; the first
## rows reach the row callback while the statement still runs
## (cancel_scenarios.nim, `rowsThenSleep`). At the first row, the callback:
## - RELEASES the connection to its pool. The batch fails with
##   `PgCancelled`, its SQLSTATE empty; the batch is cancelled on the server
##   and drained: the drain read the statement's cancellation (57014), its
##   cancel completed, and it kept the connection, which comes back to its
##   pool, idle (on the blocking facade, before the call returns). The
##   pool's counters are then exactly one connection opened, open and idle,
##   one handshake at most at once, one cancel sent, nothing draining, no
##   deadline expired and nothing closed after a cancel; and the next
##   `acquire` lends that same connection, which serves, and no server
##   process still runs the statement. The callback ran
##   only that once: the step called it for none of the rows it had read
##   already.
## - TRIGGERS THE BATCH'S `Canceller` (std/asyncdispatch and chronos; the
##   blocking facade has none), the batch run with `runBatch` given it. As
##   for a release, with the connection released once the batch has
##   failed, while it drains.
## - RAISES an error of its own (std/asyncdispatch, chronos and the blocking
##   facade). The batch fails with that error, unchanged; it is abandoned,
##   cancelled on the server and drained as after a release, so the next
##   batch on the same connection (while the drain runs, on an event loop)
##   gets its own result, and the connection, released then, comes back to
##   its pool, idle, with the same counters as after a release.
## - CLOSES the connection. The batch fails with `PgConnectionError`, 08003,
##   saying that the connection was closed while its batch ran; the
##   callback ran only that once, since the batch read nothing more; the
##   connection is closed, and nothing drained it. Released, it leaves the
##   pool, whose counters are then exactly one connection opened, none
##   open, idle or draining, one handshake at most at once, no cancel sent,
##   no deadline expired and nothing closed after a cancel; and the next
##   `acquire` opens a new connection, which serves.
## And a NOTIFICATION HANDLER of the batch's connection does the same
## (the same scenario module's `notifyingBatch`): the connection listens on
## a channel with two handlers, another connection sends two notifications
## on it while the connection is idle, so that they wait on its socket, and
## the connection then runs `SELECT pg_sleep(30)`, whose step reads them
## and runs the handlers. At its first run, the handler waits until the
## server runs the statement (running_statement.nim), since PostgreSQL
## discards a cancel that reaches it before, and then:
## - RELEASES the connection (every adapter), or TRIGGERS THE BATCH'S
##   `Canceller` (std/asyncdispatch and chronos). As for a row callback:
##   the batch fails with `PgCancelled`, is cancelled on the server and
##   drained, and the connection comes back to its pool and serves; and no
##   handler runs after that one, neither the channel's second handler for
##   the same notification nor either handler for the second notification,
##   though libpq has read both.
## On a quiet host (tests/helpers/quiet.nim; NOT MEASURED otherwise), each
## batch ends within 100 ms of the release or the close, and on the
## blocking facade a release within the cancel grace period (2 s), since
## that call drains the batch before it returns. (A `Canceller`'s case,
## and a raising callback's, are bounded like a release's.)
##
## THE WATCHDOG. Each scenario runs in a process of its own: this program,
## run again (tests/helpers/faults.nim, `runChild`) with
## `FASTSTREAMS_PG_TEST_CALLBACK_SCENARIO` naming the scenario and
## `FASTSTREAMS_PG_TEST_CALLBACK_TARGET` this run's server, which prints
## what the scenario saw and ends, and which dies with this program. A step
## that went on with a libpq connection a release or a close had freed
## would read freed memory: it spins, hangs or crashes. So a scenario whose
## process has not ended within 10 s is killed, and one that crashes is
## reported: either way its tests fail, and the program goes on, instead of
## hanging the suite.
##
## Vacuity guards: the batch was in flight when the callback or the handler
## released or closed its connection: the connection was busy with it, and
## the statement could not have ended, since it sleeps 30 s; and for
## a release, the drain read the statement's cancellation, so the server
## still ran it until the cancel.
##
## Falsifying mutations (`FASTSTREAMS_PG_TEST_CANCEL`,
## private/test_switches.nim), each run by this program in a child process
## of its own, with a timeout, and its scenarios under the watchdog:
## `release_ignores_flight` (a release of a connection whose batch is in
## flight gives it back to the pool at once, which closes it inside the
## step) fails the release scenarios on every adapter, and `close_at_once`
## (a close from a row callback closes the connection inside the step)
## fails the close scenarios on every adapter: under either the step goes
## on with the libpq connection that frees, and whatever that does (a hang
## the watchdog ends, a crash, or another error) fails the scenario. Each
## leaves the other way's scenarios passing. `callbacks_after_abandon` (a
## step goes on calling the row callback after a release or a `Canceller`
## asked for its batch to be abandoned) fails the callback-once tests of
## the release and `Canceller` scenarios on every adapter, since the first
## rows arrive together, PostgreSQL sending its output in 8 kB pieces
## (cancel_scenarios.nim, `rowsThenSleep`), and the handler-once tests of
## the notification handlers' scenarios, whose two notifications arrive
## together; and it leaves every other test passing. `raising_callback_frees` (the connection of a batch whose row
## callback raised is freed with the rest of the batch unread) fails the
## pool and next-batch tests of the raising scenarios on every adapter: the
## next batch reads the old statement's rows, and the server still runs
## it. The callback's error still reaches the caller, unchanged.
##
## Stand-ins: none. A real PostgreSQL; `pg_sleep` stands for a slow
## statement.

import std/[asyncdispatch, exitprocs, json, os, strutils, tables, unittest]
import faststreams_pg/core/surface
import faststreams_pg/private/test_switches
import ../harness, ../helpers/[faults, quiet]
import ./cancel_scenarios, ./cancel_asyncdispatch, ./cancel_chronos,
  ./cancel_blocking

const
  scenarioVar = "FASTSTREAMS_PG_TEST_CALLBACK_SCENARIO"
    ## In a scenario's process: the scenario it runs (`key`).
  targetVar = "FASTSTREAMS_PG_TEST_CALLBACK_TARGET"
    ## In a scenario's process: the server it runs the scenario against.
  seenMarker = "callback scenario saw: "
    ## Begins the line on which a scenario's process prints what it saw.
  watchdogMs = 10_000
    ## How long a scenario's process may run before it is killed.
  faultRunMs = 240_000
    ## How long a fault run of this program may take, watchdogs included.

type
  Scenario = object
    adapter, way: string ## "release", "cancel", "raise" or "close"
    run: proc (target, way, tag: string): CallbackSeen {.nimcall.}

  ScenarioRun = object
    ## A scenario, as its process ran it.
    finished: bool  ## the process ran it to its end and said what it saw
    trouble: string ## otherwise, why not
    output: string  ## everything the process printed
    seen: CallbackSeen

proc scenarios(): seq[Scenario] =
  for way in ["release", "cancel", "raise", "close"]:
    result.add Scenario(adapter: "asyncdispatch", way: way,
                        run: cancel_asyncdispatch.endedFromCallback)
    result.add Scenario(adapter: "chronos", way: way,
                        run: cancel_chronos.endedFromCallback)
    if way != "cancel": # the blocking facade has no `Canceller`
      result.add Scenario(adapter: "blocking", way: way,
                          run: cancel_blocking.endedFromCallback)
  for way in ["notify-release", "notify-cancel"]:
    result.add Scenario(adapter: "asyncdispatch", way: way,
                        run: cancel_asyncdispatch.endedFromCallback)
    result.add Scenario(adapter: "chronos", way: way,
                        run: cancel_chronos.endedFromCallback)
    if way != "notify-cancel":
      result.add Scenario(adapter: "blocking", way: way,
                          run: cancel_blocking.endedFromCallback)

proc action(s: Scenario): string =
  ## What the caller's code does: "release", "cancel", "raise" or "close".
  s.way.replace("notify-", "")

proc fromHandler(s: Scenario): bool =
  ## A notification handler does it, rather than a row callback.
  s.way.startsWith("notify-")

proc key(s: Scenario): string = s.adapter & "-" & s.way
proc label(s: Scenario): string =
  let what =
    if s.action == "cancel": "a Canceller triggered"
    elif s.action == "raise": "an error raised"
    else: "a " & s.action
  s.adapter & ", " & what & " from a " &
    (if s.fromHandler: "notification handler" else: "row callback")
proc endsName(s: Scenario): string =
  let ending =
    if s.action == "close": "PgConnectionError 08003"
    elif s.action == "raise": "the callback's own error, unchanged"
    else: "PgCancelled"
  label(s) & ": the batch ends at once, with " & ending
proc poolName(s: Scenario): string =
  label(s) & ": the pool is left consistent, " &
    (if s.action == "close": "the connection closed" else: "the connection drained and back")
proc nextName(s: Scenario): string =
  label(s) & ": the next batch on the connection gets its own result"
proc onceName(s: Scenario): string =
  if s.fromHandler:
    label(s) & ": no handler runs any more once the batch is abandoned"
  else:
    label(s) & ": the callback runs no more once the batch is abandoned"
proc vacuityName(s: Scenario): string =
  label(s) & ": vacuity: the batch was in flight when its callback ran"
const timingName = "each batch ends within its bound of the release or the close (a timing bound)"

# A scenario's process (module header, THE WATCHDOG): it runs that scenario
# alone, against the server its parent named, prints what it saw, and ends.
let ownScenario = getEnv(scenarioVar)
if ownScenario.len > 0:
  dieWithParent()
  for s in scenarios():
    if s.key == ownScenario:
      let seen = s.run(getEnv(targetVar), s.way, "t_callback_release_" &
                       s.adapter & "_" & s.way.replace("-", "_"))
      stdout.writeLine seenMarker & $(%seen)
      stdout.flushFile()
      quit(QuitSuccess)
  quit("no scenario named " & ownScenario)

proc isolated(s: Scenario; target: string): ScenarioRun =
  ## Runs `s` in a process of its own, under the watchdog (module header).
  let run = runChild({scenarioVar: s.key, targetVar: target},
                     timeoutMs = watchdogMs)
  result.output = run.output
  for line in run.output.splitLines:
    if line.startsWith(seenMarker):
      try:
        result.seen = parseJson(line[seenMarker.len .. ^1]).to(CallbackSeen)
        result.finished = run.exitCode == 0
      except CatchableError as e:
        result.trouble = "what it printed cannot be read: " & e.msg
  if not result.finished and result.trouble.len == 0:
    result.trouble =
      if run.timedOut: "it had not ended after " & $watchdogMs &
          " ms, and was killed"
      else: "its process ended (exit status " & $run.exitCode &
          ") without saying what it saw"

proc quietWindow(): LagMeter =
  ## The loop's timer over 300 ms of nothing else.
  result = startLagMeter()
  waitFor sleepAsync(300)
  result.stop()

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let pg = h.target(h.cluster(17), tcp)
  var runs: seq[(Scenario, ScenarioRun)]
  let before = quietWindow()
  for s in scenarios():
    let r = isolated(s, pg)
    echo "    ", label(s), ": ",
         (if r.finished: $r.seen else: "did not finish: " & r.trouble)
    runs.add (s, r)
  let after = quietWindow()
  echo "    quiet windows: ", before.describe, ", ", after.describe

  suite "test_release_or_close_from_a_row_callback":
    for (s, r) in runs:
      test endsName(s):
        if not r.finished:
          checkpoint r.trouble & "; it printed:\n" & indent(r.output, 6)
        check r.finished
        case s.action
        of "release", "cancel":
          check r.seen.raised.kind == "PgCancelled"
          check r.seen.raised.sqlState == ""
        of "raise":
          check r.seen.raised.kind == "CallbackFailure"
          # std/asyncdispatch appends an async traceback to the message of
          # an exception that leaves an `{.async.}` procedure.
          check r.seen.raised.msg.startsWith("the callback failed at its first row")
          check r.seen.callbacks == 1
        else:
          check r.seen.raised.kind == "PgConnectionError"
          check r.seen.raised.sqlState == "08003"
          check "closed while its batch ran" in r.seen.raised.msg
          check r.seen.callbacks == 1 # nothing more was read
      test poolName(s):
        check r.finished
        let st = r.seen.statsAfter
        checkpoint $st
        if s.action != "close":
          check r.seen.back
          check r.seen.drain.ended and r.seen.drain.kept
          check r.seen.drain.cancelCompleted
          check r.seen.drain.sqlState == "57014"
          check st == PoolStats(opened: 1, open: 1, idle: 1,
                                maxHandshaking: 1, cancelsSent: 1)
          check r.seen.runningAfter == 0 # the server process is idle
        else:
          check r.seen.closed
          check not r.seen.drain.ended
          check st == PoolStats(opened: 1, maxHandshaking: 1)
        check r.seen.serves
      if s.action == "raise":
        test nextName(s):
          check r.finished
          check r.seen.next == "next"
      if s.action in ["release", "cancel"]:
        test onceName(s):
          check r.finished
          check r.seen.callbacks == 1
      test vacuityName(s):
        check r.finished
        check r.seen.inFlight and r.seen.callbacks >= 1
        if s.action in ["release", "cancel"]:
          check r.seen.drain.sqlState == "57014"
    test timingName:
      if not (before.quiet and after.quiet):
        echo "    NOT MEASURED: the host was not quiet (", before.describe,
             "; ", after.describe, ")"
        skip()
      else:
        for (s, r) in runs:
          checkpoint label(s)
          check r.finished
          let bound =
            if s.adapter == "blocking" and s.action in ["release", "raise"]:
              float(DefaultCancelGraceMs)
            else: 100.0
          check r.seen.endedAfterMs < bound
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  type Fault = object
    name: string
    mustFail, mustPass: seq[string]
  var releases, cancels, raises, closes: seq[Scenario]
  for s in scenarios():
    case s.action
    of "release": releases.add s
    of "cancel": cancels.add s
    of "raise": raises.add s
    else: closes.add s
  proc names(ss: seq[Scenario]; f: proc (s: Scenario): string): seq[string] =
    for s in ss: result.add f(s)
  proc allNames(ss: seq[Scenario]): seq[string] =
    result = names(ss, endsName) & names(ss, poolName) & names(ss, vacuityName)
    for s in ss:
      if s.action in ["release", "cancel"]: result.add onceName(s)
      if s.action == "raise": result.add nextName(s)
  let abandoned = releases & cancels
  let faultRuns = [
    Fault(name: "release_ignores_flight", mustFail: names(releases, endsName),
          mustPass: allNames(closes) & allNames(cancels) & allNames(raises)),
    Fault(name: "close_at_once", mustFail: names(closes, endsName),
          mustPass: allNames(abandoned) & allNames(raises)),
    Fault(name: "callbacks_after_abandon",
          mustFail: names(abandoned, onceName),
          mustPass: allNames(closes) & allNames(raises) &
                    names(abandoned, endsName) & names(abandoned, poolName) &
                    names(abandoned, vacuityName)),
    Fault(name: "raising_callback_frees",
          mustFail: names(raises, poolName) & names(raises, nextName),
          mustPass: allNames(releases) & allNames(cancels) & allNames(closes) &
                    names(raises, endsName) & names(raises, vacuityName))]
  for fault in faultRuns:
    suite "test_release_or_close_from_a_row_callback: falsifying mutation " &
        fault.name:
      let run = runChild({cancelSwitch: fault.name}, timeoutMs = faultRunMs)
      test "the run with FASTSTREAMS_PG_TEST_CANCEL=" & fault.name & " reported its tests":
        checkpoint run.report
        check run.results.len > 0
        check not run.timedOut
      for name in fault.mustFail:
        test "killed by " & fault.name & ": " & name:
          check run.results.hasKey(name)
          check not run.results.getOrDefault(name, true)
      for name in fault.mustPass:
        test "still passes under " & fault.name & ": " & name:
          check run.results.getOrDefault(name, false)
