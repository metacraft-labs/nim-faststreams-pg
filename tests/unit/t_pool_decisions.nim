# SPDX-License-Identifier: Apache-2.0

## test_pool_decisions: the decisions of a pool's `acquire` and `release`,
## its counters and its life cycle (src/faststreams_pg/core/pool.nim), each
## observed through the pool's public interface on std/asyncdispatch:
## what `acquire` returns or raises, which server connection (backend pid)
## a caller gets, and the pool's counters (`stats`).
##
## On PostgreSQL 17, over TCP, each case with pools of its own (5, 6, 13
## and part of 4 need no server):
## 1. WITHHELD: a withheld pool's `start` does nothing, and its `acquire` is
##    refused with the reason it was withheld (`PgPoolRefused`).
## 2. A START THAT PASSES AFTER ONE THAT FAILED: a pool whose database does
##    not exist fails its self-test and refuses `acquire`; once the database
##    exists, a second `start` passes and the pool serves.
## 3. `close` closes the idle connections and stops counting them open; a
##    warm pool closed and started again fills up again and serves.
## 4. A DEADLINE THAT HAS PASSED: `acquire` given it fails with
##    `PgDeadlineExceeded` at once and opens nothing. The pool's acquire
##    timeout, when no deadline is given, fails with a message naming the
##    timeout. Both are counted in `deadlinesExpired`. Against the `silent`
##    stand-in, the server sees no attempt to connect for a deadline that
##    has passed, and sees one for a deadline still ahead.
## 5. A CONNECTION THAT CANNOT BE OPENED (nothing listens on its port) is
##    not counted open: the next `acquire` tries again and fails the same
##    way, rather than waiting for a connection the pool thinks it has.
## 6. A HANDSHAKE ENDED BY THE CALLER'S DEADLINE (a stand-in that never
##    answers): `acquire` fails with `PgDeadlineExceeded`, not with the
##    connection error, and the handshake was ended by the client (the
##    stand-in sees the client close the connection), not by the stand-in,
##    which closes it itself only after 5 s: the deadline bounds the
##    handshake.
## 7. RELEASE CLOSES WHAT IT MUST NOT REUSE: a connection released inside a
##    transaction, or retired, is closed and no longer counted; the next
##    caller gets another server connection, outside any transaction.
## 8. ON DEMAND, A WAITING CALLER: when the connection released was closed,
##    the pool opens a new one for the caller waiting, which gets it, and
##    the pool counts exactly one connection open.
## 9. WARM, A WAITING CALLER: a released connection goes to the caller
##    waiting and is not also kept idle; a connection released inside a
##    transaction is replaced by the refill, and the replacement goes to the
##    caller waiting; a caller whose wait timed out is passed over, and the
##    connection is kept idle.
## 10. WARM, CLOSED WHILE THE REFILL OPENS A REPLACEMENT: the replacement is
##    closed when it arrives; nothing is idle or counted open.
## 11. `maxHandshaking` is the most handshakes ever in progress together:
##    three at once, and it stays three after a later single one.
## 12. A POOL'S CONNECTIONS SHARE ITS COUNTERS AND ITS GRACE PERIOD: a
##    batch on a pool's connection that passes its deadline is counted in
##    the pool's `deadlinesExpired` and `cancelsSent`; and with the pool's
##    `cancelGraceMs` set to 0, the connection of such a batch is closed
##    (`closedAfterCancel`), where the default grace period of 2 s lets the
##    same batch drain and its connection go back to the pool (the control).
## 13. EACH POOL SEEDS ITS OWN RANDOM SOURCE: two pools that have drawn
##    nothing yet draw different refill waits (module header, ON DEMAND OR
##    WARM: never a fixed seed). Their waits are within the step.
## 14. AN IDLE CONNECTION CLOSED SINCE IT WAS RELEASED (its last holder
##    closed it) is never handed out: on demand, `acquire` opens another in
##    its place, which the pool counts as its only one; in a warm pool, the
##    refill replaces it and the caller gets the replacement.
## 15. A CONNECTION BROKEN WHILE LIBPQ STILL HOLDS IT IDLE (the event loop
##    refused to watch its socket during a wait for notifications, which
##    fails with `PgConnectionError`) is closed on release, not kept: the
##    pool counts nothing open or idle, and the next caller gets another
##    server connection. Vacuity guard: libpq still reports the connection
##    idle, so only the library's own record that it failed keeps it out of
##    the pool.
##
## Vacuity guards: 1 checks that the withheld pool opened nothing, 2 that
## the first `start` was refused; 3 and 7 assert each count before the
## change as well as after it; 4 checks that a deadline still ahead does open
## a connection; 5 that both attempts failed with the connection error,
## nothing listening; 6 that the stand-in accepted the handshake; 7 that the
## connection was inside a transaction when released, and, as a control,
## that one released clean is kept; 8 and 9 that the waiting caller was
## still waiting when the connection was released; 10 that a handshake was
## in progress when the pool was closed; 11 that the later handshake did
## open a connection; 12 has the default grace period as its control; and
## every case that expects another server connection compares backend pids.
## Cases 4, 5 and 6 set `started` to skip the self-test, which a server that
## never answers cannot pass: `acquire` is under test there.
##
## Stand-ins: in 5 a port nothing listens on, and in 4 and 6 the `silent`
## stand-in server (tests/helpers/standin_server.nim), which accepts the
## connection and never answers, since a real server cannot be made to hold
## a handshake for as long as a test needs, and counts the connections it
## accepts. In 15 the stand-in for the event loop's dispatcher
## (`FASTSTREAMS_PG_TEST_DISPATCHER=addRead`, src/faststreams_pg/private/
## test_switches.nim), set for one wait only, as
## tests/unit/t_dispatcher_failures.nim sets it: the descriptor exhaustion
## that makes a loop refuse to watch a socket cannot be brought about on
## cue. Everything else is a real server.

import std/[asyncdispatch, exitprocs, monotimes, os, sequtils, strutils,
            times, unittest]
import faststreams_pg/asyncdispatch
import faststreams_pg/private/[libpq, test_switches]
import ../harness, ../harness/ports, ../helpers/standin_server

proc pump(cond: proc (): bool; seconds = 10.0): bool =
  ## Runs the loop until `cond` holds, for at most `seconds`; whether it
  ## held.
  let deadline = getMonoTime() + initDuration(milliseconds = int(seconds * 1000))
  while not cond():
    if getMonoTime() > deadline: return false
    poll(10)
  true

proc inMs(ms: int): Deadline = deadlineIn(initDuration(milliseconds = ms))
  ## The deadline `ms` milliseconds from now.

proc raisedName(f: Future[PgConnection]): string =
  ## The name of the error `f` failed with, or "connected".
  try:
    let c = waitFor f
    discard c
    "connected"
  except CatchableError as e:
    $e.name

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let target = h.target(h.cluster(17), tcp)

  suite "test_pool_decisions":
    test "1. a withheld pool refuses acquire with its reason":
      let p = newPgPool("withheld", target, session, maxSize = 1)
      p.withhold("no share of the connection budget")
      waitFor p.start()
      var message = "(not refused)"
      try:
        discard waitFor p.acquire()
      except PgPoolRefused as e:
        message = e.msg
      checkpoint message
      check "no share of the connection budget" in message
      check p.stats.opened == 0
      p.close()

    test "2. a start that passes after one that failed makes the pool serve":
      let dbTarget = h.target(h.cluster(17), tcp, dbname = "pool_decisions_db")
      let p = newPgPool("restarted", dbTarget, session, maxSize = 1)
      var refusedAtFirst = false
      try:
        waitFor p.start()
      except PgPoolRefused:
        refusedAtFirst = true
      check refusedAtFirst
      expect PgPoolRefused:
        discard waitFor p.acquire()
      let admin = waitFor connectPg(target, session)
      discard waitFor admin.exec("CREATE DATABASE pool_decisions_db")
      admin.close()
      waitFor p.start()
      let c = waitFor p.acquire()
      check c.isOpen
      p.release(c)
      p.close()

    test "3. close stops counting the idle connections; a warm pool restarts":
      let p = newPgPool("closing", target, session, maxSize = 2)
      waitFor p.start()
      let a = waitFor p.acquire()
      let b = waitFor p.acquire()
      p.release(a)
      p.release(b)
      check (p.stats.open, p.stats.idle) == (2, 2)
      p.close()
      check (p.stats.open, p.stats.idle) == (0, 0)
      let w = newPgPool("warm-restart", target, session, maxSize = 1,
                        acquireTimeoutMs = 3000, warm = true)
      waitFor w.start()
      check pump(proc (): bool = w.stats.idle == 1)
      w.close()
      check (w.stats.open, w.stats.idle) == (0, 0)
      waitFor w.start()
      let c = waitFor w.acquire()
      check c.isOpen
      w.release(c)
      w.close()

    test "4. a passed deadline opens nothing; the acquire timeout is named":
      let p = newPgPool("deadlines", target, session, maxSize = 1,
                        acquireTimeoutMs = 200)
      waitFor p.start()
      let opened = p.stats.opened
      var message = "(not raised)"
      try:
        discard waitFor p.acquire(deadlineAt(getMonoTime() -
                                              initDuration(milliseconds = 1)))
      except PgDeadlineExceeded as e:
        message = e.msg
      checkpoint message
      check "before its deadline" in message
      check (p.stats.opened, p.stats.open) == (opened, 0)
      check p.stats.deadlinesExpired == 1
      # vacuity: a deadline still ahead does open a connection
      let held = waitFor p.acquire(deadlineIn(initDuration(seconds = 5)))
      check p.stats.opened == opened + 1
      message = "(not raised)"
      try:
        discard waitFor p.acquire()
      except PgDeadlineExceeded as e:
        message = e.msg
      checkpoint message
      check "within 200 ms" in message
      check p.stats.deadlinesExpired == 2
      p.release(held)
      p.close()

    test "4. a passed deadline makes no attempt to connect":
      let s = startStandIn(silent, holdMs = 5000)
      try:
        let p = newPgPool("passed-deadline", s.target, session, maxSize = 1)
        p.started = true # no self-test: acquire is under test here
        check p.acquire(deadlineAt(getMonoTime() - initDuration(
            milliseconds = 1))).raisedName == "PgDeadlineExceeded"
        # vacuity: a deadline still ahead does reach the server
        check p.acquire(inMs(300)).raisedName == "PgDeadlineExceeded"
        check pump(proc (): bool = s.accepts >= 1, 3.0)
        check s.accepts == 1 # the second acquire's attempt alone
      finally:
        s.stop()

    test "5. a connection that cannot be opened is not counted open":
      let port = pickPort()
      let p = newPgPool("unreachable", "host=127.0.0.1 port=" & $port &
                        " dbname=app user=app sslmode=disable gssencmode=disable",
                        session, maxSize = 1, acquireTimeoutMs = 200)
      p.started = true # no self-test: acquire is under test here
      check p.acquire().raisedName == "PgConnectionError"
      check p.stats.open == 0
      check p.acquire().raisedName == "PgConnectionError"
      check p.stats.open == 0

    test "6. a handshake ended by the caller's deadline is PgDeadlineExceeded":
      let s = startStandIn(silent, holdMs = 5000)
      try:
        let p = newPgPool("silent", s.target, session, maxSize = 1)
        p.started = true # no self-test: acquire is under test here
        check p.acquire(inMs(300)).raisedName == "PgDeadlineExceeded"
        check s.accepts >= 1 # vacuity: the handshake did begin
        # The caller's deadline ended the handshake, not the stand-in, which
        # would have closed the connection itself only after 5 s.
        check pump(proc (): bool = s.peerClosed >= 1, 3.0)
        check p.stats.open == 0
      finally:
        s.stop()

    test "7. a connection released inside a transaction or retired is closed":
      let p = newPgPool("release", target, session, maxSize = 1)
      waitFor p.start()
      let a = waitFor p.acquire()
      let pidA = a.backendPid
      discard waitFor a.exec("BEGIN")
      check a.transactionStatus == PQTRANS_INTRANS
      check p.stats.open == 1
      p.release(a)
      check (p.stats.open, p.stats.idle) == (0, 0)
      let b = waitFor p.acquire()
      check b.backendPid != pidA
      check b.transactionStatus == PQTRANS_IDLE
      let pidB = b.backendPid
      b.retire = true
      p.release(b)
      check (p.stats.open, p.stats.idle) == (0, 0)
      let c = waitFor p.acquire()
      check c.backendPid notin [pidA, pidB]
      p.release(c)
      check (p.stats.open, p.stats.idle) == (1, 1) # control: reused
      p.close()

    test "8. on demand: a caller waiting gets a new connection for a closed one":
      let p = newPgPool("reopen", target, session, maxSize = 1,
                        acquireTimeoutMs = 5000)
      waitFor p.start()
      let a = waitFor p.acquire()
      let pidA = a.backendPid
      discard waitFor a.exec("BEGIN")
      let waiting = p.acquire()
      check not waiting.finished
      p.release(a)
      check pump(proc (): bool = waiting.finished)
      let b = waitFor waiting
      check b.backendPid != pidA
      check (p.stats.open, p.stats.idle) == (1, 0)
      p.release(b)
      check (p.stats.open, p.stats.idle) == (1, 1)
      p.close()

    test "9. warm: a released connection goes to the caller waiting, only to it":
      let p = newPgPool("warm-handout", target, session, maxSize = 1,
                        acquireTimeoutMs = 5000, warm = true)
      waitFor p.start()
      check pump(proc (): bool = p.stats.idle == 1)
      let a = waitFor p.acquire()
      let pidA = a.backendPid
      let waiting = p.acquire()
      check not waiting.finished
      p.release(a)
      check pump(proc (): bool = waiting.finished)
      let b = waitFor waiting
      check b.backendPid == pidA
      check (p.stats.open, p.stats.idle) == (1, 0)
      p.release(b)
      p.close()

    test "9. warm: the refill's replacement goes to the caller waiting":
      let p = newPgPool("warm-replace", target, session, maxSize = 1,
                        acquireTimeoutMs = 5000, warm = true)
      waitFor p.start()
      check pump(proc (): bool = p.stats.idle == 1)
      let a = waitFor p.acquire()
      let pidA = a.backendPid
      discard waitFor a.exec("BEGIN")
      let waiting = p.acquire()
      check not waiting.finished
      p.release(a)
      check pump(proc (): bool = waiting.finished)
      let b = waitFor waiting
      check b.backendPid != pidA
      check b.transactionStatus == PQTRANS_IDLE
      check (p.stats.open, p.stats.idle) == (1, 0)
      p.release(b)
      p.close()

    test "9. warm: a caller whose wait timed out is passed over":
      let p = newPgPool("warm-timedout", target, session, maxSize = 1,
                        acquireTimeoutMs = 200, warm = true)
      waitFor p.start()
      check pump(proc (): bool = p.stats.idle == 1)
      let a = waitFor p.acquire()
      check p.acquire().raisedName == "PgDeadlineExceeded"
      p.release(a)
      check (p.stats.open, p.stats.idle) == (1, 1)
      let b = waitFor p.acquire()
      check b.backendPid == a.backendPid
      p.release(b)
      p.close()

    test "10. warm: a replacement that arrives after close is closed":
      let p = newPgPool("warm-close", target, session, maxSize = 1,
                        acquireTimeoutMs = 5000, warm = true)
      waitFor p.start()
      check pump(proc (): bool = p.stats.idle == 1)
      let a = waitFor p.acquire()
      discard waitFor a.exec("BEGIN")
      p.release(a)
      check pump(proc (): bool = p.stats.handshaking == 1) # vacuity
      p.close()
      check pump(proc (): bool = p.stats.handshaking == 0)
      discard pump(proc (): bool = false, 0.2) # let the refill finish
      check (p.stats.open, p.stats.idle) == (0, 0)

    test "11. maxHandshaking is the most handshakes ever in progress together":
      let p = newPgPool("handshakes", target, session, maxSize = 3)
      waitFor p.start()
      let fs = [p.acquire(), p.acquire(), p.acquire()]
      let cs = [waitFor fs[0], waitFor fs[1], waitFor fs[2]]
      check p.stats.maxHandshaking == 3
      discard waitFor cs[0].exec("BEGIN")
      p.release(cs[0]) # closed: the next acquire opens one connection alone
      let d = waitFor p.acquire()
      check p.stats.opened == 4
      check p.stats.maxHandshaking == 3
      for c in [d, cs[1], cs[2]]: p.release(c)
      p.close()

    test "12. a pool's connections count into the pool's counters":
      let p = newPgPool("counters", target, session, maxSize = 1)
      waitFor p.start()
      let c = waitFor p.acquire()
      expect PgDeadlineExceeded:
        discard waitFor c.query("SELECT pg_sleep(10)", deadline = inMs(200))
      p.release(c) # goes back once its drain has ended
      check pump(proc (): bool = p.stats.idle == 1)
      check p.stats.deadlinesExpired == 1
      check p.stats.cancelsSent == 1
      check p.stats.closedAfterCancel == 0
      p.close()

    test "12. a pool's cancel grace period applies to its connections":
      let p = newPgPool("grace", target, session, maxSize = 1,
                        cancelGraceMs = 0)
      waitFor p.start()
      let c = waitFor p.acquire()
      expect PgDeadlineExceeded:
        discard waitFor c.query("SELECT pg_sleep(10)", deadline = inMs(200))
      p.release(c)
      check pump(proc (): bool = p.stats.closedAfterCancel == 1)
      check pump(proc (): bool = p.stats.draining == 0)
      check (p.stats.open, p.stats.idle) == (0, 0)
      p.close()

    test "13. two new pools draw different waits from their first draw":
      let a = newPgPool("seeded-a", target, session, maxSize = 1, warm = true)
      let b = newPgPool("seeded-b", target, session, maxSize = 1, warm = true)
      var fromA, fromB: seq[int]
      for _ in 1 .. 16:
        fromA.add a.refillWaitMs(6)
        fromB.add b.refillWaitMs(6)
      checkpoint $fromA & " and " & $fromB
      check fromA.allIt(it in 0 .. refillDelayMs(6))
      check fromA != fromB

    test "14. on demand: an idle connection closed since is not handed out":
      let p = newPgPool("stale-idle", target, session, maxSize = 1,
                        acquireTimeoutMs = 2000)
      waitFor p.start()
      let a = waitFor p.acquire()
      let pidA = a.backendPid
      p.release(a)
      check (p.stats.open, p.stats.idle) == (1, 1)
      a.close() # its last holder closes it after releasing it
      let b = waitFor p.acquire()
      check b.isOpen
      check b.backendPid != pidA
      check (p.stats.open, p.stats.idle) == (1, 0)
      p.release(b)
      p.close()

    test "14. warm: an idle connection closed since is replaced by the refill":
      let p = newPgPool("stale-idle-warm", target, session, maxSize = 1,
                        acquireTimeoutMs = 5000, warm = true)
      waitFor p.start()
      check pump(proc (): bool = p.stats.idle == 1)
      let a = waitFor p.acquire()
      let pidA = a.backendPid
      p.release(a)
      a.close() # its last holder closes it after releasing it
      let b = waitFor p.acquire()
      check b.isOpen
      check b.backendPid != pidA
      check (p.stats.open, p.stats.idle) == (1, 0)
      p.release(b)
      p.close()

    test "15. a connection the loop could not watch is closed on release":
      let p = newPgPool("unwatched", target, session, maxSize = 1)
      waitFor p.start()
      let a = waitFor p.acquire()
      let pidA = a.backendPid
      putEnv(dispatcherSwitch, "addRead") # the loop refuses to watch it
      try:
        expect PgConnectionError:
          discard waitFor a.pumpNotifications(100)
      finally:
        delEnv(dispatcherSwitch)
      check not a.isOpen
      check a.transactionStatus == PQTRANS_IDLE # vacuity: idle to libpq
      check (p.stats.open, p.stats.idle) == (1, 0)
      p.release(a)
      check (p.stats.open, p.stats.idle) == (0, 0)
      let b = waitFor p.acquire()
      check b.isOpen
      check b.backendPid != pidA
      p.release(b)
      p.close()
finally:
  h.stop(printLogs = getProgramResult() != 0)
