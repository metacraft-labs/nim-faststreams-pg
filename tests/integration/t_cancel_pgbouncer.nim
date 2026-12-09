# SPDX-License-Identifier: Apache-2.0

## test_cancel_reaches_the_right_server_through_pgbouncer: through
## PgBouncer in transaction pooling, the cancel request of a batch whose
## deadline passes reaches exactly the server process that runs the batch,
## and no other (src/faststreams_pg/core/cancel.nim, THE CANCEL).
##
## How it can: the client sends its cancel request to PgBouncer with the
## cancel key PgBouncer gave it when it connected (its BackendKeyData), not
## a server's. PgBouncer looks the key up among its clients and, when that
## client is linked to a server connection at that moment, which it is
## while its transaction runs, sends a cancel request of its own to
## PostgreSQL with that server connection's key
## (https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-CANCELING-REQUESTS
## for the request; scenario C below measures PgBouncer's forwarding). So
## the library only has to send its own connection's key, as it does on a
## direct connection.
##
## On PostgreSQL 17, through PgBouncer with `max_prepared_statements` 256
## (`txPrepared`) and 0 (`txUnnamed`), on the std/asyncdispatch adapter
## (cancel_asyncdispatch.nim; the cancel connection is the core's and
## libpq's, the same on every adapter):
## C. Two other clients of the same PgBouncer each run a statement that
##    sleeps 1.5 s, on server connections of their own. Meanwhile a pooled
##    connection runs `SELECT pg_sleep(30)` with a deadline 400 ms away. The
##    batch fails with `PgDeadlineExceeded`; its drain reads the statement's
##    cancellation (57014), its cancel completes, and the drain keeps the
##    connection; the server process that ran the batch is idle afterwards;
##    each other client's statement returns its own result, so neither was
##    cancelled; and the next batch on the connection returns its own result.
##
## Vacuity guards: an observer connection, directly to the server, sees the
## batch's statement run on one server process and the other clients' on
## two others, all three distinct, before the deadline, and both other
## clients' statements still running right after it, when the cancel is
## sent; so there were other statements for a misdirected cancel to hit.
##
## Negative controls, on each target:
## - `pg_cancel_backend` of the process id a client sees through PgBouncer
##   (`PQbackendPID`), sent while the client's statement runs, does not
##   cancel it: no server process has that id, the call returns false, and
##   the statement returns its result. That is why the library never cancels
##   by process id.
## - `pg_cancel_backend` of the server process that runs another client's
##   statement cancels that statement, which then fails with 57014: a cancel
##   that reaches the wrong server process shows as such in what that
##   client's statement returns, so scenario C would see one.
##
## Falsifying mutation (`FASTSTREAMS_PG_TEST_CANCEL=cancel_other_connection`,
## private/test_switches.nim, run by this program in a child process of its
## own): the cancel carries the cancel key of another connection of the
## same thread, the one created most recently, which in scenario C is the
## second other client's. PgBouncer then forwards it to that client's server
## connection: that client's statement is cancelled, the batch's is not, and
## its drain closes the connection at the end of the grace period. It fails
## C's cancel, other-clients and next-batch tests on every target, and
## leaves the vacuity guards, the deadline and the negative controls
## passing.
##
## Stand-ins: none. Real PostgreSQL and PgBouncer; `pg_sleep` stands for a
## slow statement.

import std/[exitprocs, tables, unittest]
import faststreams_pg/core/surface
import faststreams_pg/private/test_switches
import ../harness, ../helpers/faults
import ./cancel_scenarios, ./cancel_asyncdispatch

type Planned = object
  label: string
  instance: string ## the PgBouncer instance
  profile: PoolProfile

proc planned(): seq[Planned] =
  @[Planned(label: "txPrepared through PgBouncer tx256", instance: "tx256",
            profile: txPrepared),
    Planned(label: "txUnnamed through PgBouncer tx0", instance: "tx0",
            profile: txUnnamed)]

# The tests' names, the same in every run.
proc vacuityName(t: string): string =
  "C " & t & ": vacuity: the batch and two other clients ran on three server processes when the cancel was sent"
proc deadlineName(t: string): string =
  "C " & t & ": the batch fails with PgDeadlineExceeded"
proc cancelledName(t: string): string =
  "C " & t & ": the batch's statement is cancelled on its server process, which is idle afterwards"
proc othersName(t: string): string =
  "C " & t & ": the other clients' statements are not cancelled"
proc nextName(t: string): string =
  "C " & t & ": the next batch on the connection returns its own result"
proc clientPidName(t: string): string =
  "negative control, " & t & ": pg_cancel_backend of the process id a client sees through PgBouncer cancels nothing"
proc wrongName(t: string): string =
  "negative control, " & t & ": pg_cancel_backend of another client's server process shows as that client's 57014"

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[standardBouncers[0], standardBouncers[2]] # tx256 and tx0
var h = startHarness(cfg)
try:
  let observer = h.target(h.cluster(17), tcp)
  var seen: seq[(Planned, BouncerCancelSeen, BouncerControlSeen)]
  for i, t in planned():
    let target = h.target(h.bouncer(t.instance), poolDatabase(17), tcp)
    let tag = "t_cancel_pgbouncer_" & $i
    let c = cancelThroughBouncer(target, t.profile, observer, tag)
    let n = bouncerControls(target, t.profile, observer, tag & "_control")
    echo "    ", t.label, ": C ", c, "; controls ", n
    seen.add (t, c, n)

  suite "test_cancel_reaches_the_right_server_through_pgbouncer":
    for (t, c, n) in seen:
      test vacuityName(t.label):
        check c.pid > 0
        check c.otherPids.len == 2
        check c.otherPids[0] > 0 and c.otherPids[1] > 0
        check c.otherPids[0] != c.otherPids[1]
        check c.pid notin c.otherPids
        check c.otherRunningAtDeadline == 2
      test deadlineName(t.label):
        check c.raised.kind == "PgDeadlineExceeded"
      test cancelledName(t.label):
        check c.drain.ended and c.drain.kept
        check c.drain.cancelSent and c.drain.cancelCompleted
        check c.drain.sqlState == "57014"
        check c.stateAfter == "idle"
      test othersName(t.label):
        check c.others == @["other 1", "other 2"]
      test nextName(t.label):
        check c.next == "next"
      test clientPidName(t.label):
        check n.serverPid > 0
        check n.clientPid != n.serverPid
        check not n.clientPidIsAServer
        check n.byClientPid == "false"
        check n.afterClientPid == "done"
      test wrongName(t.label):
        check n.otherPid > 0
        check n.byOtherPid == "true"
        check n.otherRaised.kind == "PgServerError"
        check n.otherRaised.sqlState == "57014"
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  var mustFail, mustPass: seq[string]
  for t in planned():
    mustFail.add [cancelledName(t.label), othersName(t.label),
                  nextName(t.label)]
    mustPass.add [vacuityName(t.label), deadlineName(t.label),
                  clientPidName(t.label), wrongName(t.label)]
  const fault = "cancel_other_connection"
  suite "test_cancel_reaches_the_right_server_through_pgbouncer: falsifying mutation " &
      fault:
    let run = runChild({cancelSwitch: fault})
    test "the run with FASTSTREAMS_PG_TEST_CANCEL=" & fault & " reported its tests":
      checkpoint run.report
      check run.results.len > 0
    for name in mustFail:
      test "killed by " & fault & ": " & name:
        check run.results.hasKey(name)
        check not run.results.getOrDefault(name, true)
    for name in mustPass:
      test "still passes under " & fault & ": " & name:
        check run.results.getOrDefault(name, false)
