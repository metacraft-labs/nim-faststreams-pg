# SPDX-License-Identifier: Apache-2.0

## test_socket_change_during_connect: while a connection opens, libpq may
## close its socket and open another, as it does when it moves on to the
## next host of a target that lists several, and the new socket may get the
## old one's number (libpq says so of `PQsocket`,
## https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-PQCONNECTSTARTPARAMS).
## The chronos adapter follows libpq to the new socket, and takes the old
## one off its dispatcher (src/faststreams_pg/chronos.nim, THE ADAPTER,
## Sockets), so that the old number is free for the next socket that gets
## it.
##
## On PostgreSQL 17, over TCP, on chronos, each connection opened on the
## loop (its target names addresses, not host names):
## 0. CONTROL: a target naming PostgreSQL alone opens and serves.
## 1. THE SAME NUMBER: a target listing two hosts, a stand-in server that
##    refuses the startup message as a server still starting (SQLSTATE
##    57P03) and then PostgreSQL. libpq waits for the stand-in's answer,
##    closes that socket and opens one to PostgreSQL, which gets the same
##    number, since nothing else opens a descriptor in between: the
##    connection opens on PostgreSQL and serves.
## 2. A NEW NUMBER: the same target, while a placeholder holds the lowest
##    free descriptor number below the first socket's. Once the stand-in has
##    accepted the first socket, and before it answers, the placeholder is
##    closed, so that the socket libpq opens next gets the placeholder's
##    number instead. The connection opens and serves; then the first
##    socket's number, which no descriptor holds any more, is given to the
##    next connection's socket (every free number below it taken first), and
##    that connection opens on the same loop and serves. Had the adapter
##    kept the old socket registered, chronos would fail an assertion when
##    the new one is registered under that number ("is already registered
##    in the selector"), which ends the process.
##
## Vacuity guards: a test hook of the core records, for each wait the
## handshake names to the adapter, the port of the host libpq was trying
## and the socket's number (`recordedHandshakeWaits`, test builds only). In
## 1 and 2 the handshake waited on a socket to the stand-in's port and then
## on one to PostgreSQL's, so the socket did change, and the stand-in
## accepted one connection; in 1 the two sockets had the same number, and in
## 2 different numbers, the second the placeholder's; in 2 the next
## connection's socket did get the first socket's number (or, under the
## fault below, chronos's assertion named that number).
##
## Falsifying mutation (`FASTSTREAMS_PG_TEST_CHRONOS=keep_replaced`,
## private/test_switches.nim), run by this program in a child process of
## its own: while a connection opens, the adapter keeps each socket
## registered across libpq's next call, and forgets a socket libpq
## replaced without taking it off the dispatcher. It fails 2, whose next
## connection hits chronos's assertion, and passes 0 and 1 and every
## vacuity guard: chronos arms a socket by adding it to the kernel's set
## only while a callback waits on it, so a registration kept for a socket
## whose number the new one gets stands for the new socket, as in 1.
##
## Portability: nothing here reads the kernel's set itself. The program
## relies on POSIX's lowest-free-number rule (descriptors.nim) and on
## chronos's own records, which behave alike on Linux (epoll) and macOS
## (kqueue): on both, chronos adds a socket to the kernel's set only when a
## callback is armed (`addReader2`, `addWriter2`), the kernel drops a
## closed descriptor from it, and registering a number chronos still holds
## fails the same assertion
## (https://github.com/status-im/nim-chronos/tree/v4.4.1/chronos/ioselects). The
## assertion is a `Defect`, which this program catches (built without
## `--panics:on`, as the tests are) to report it as the next connection's
## outcome.
##
## Stand-ins: the stand-in server (tests/helpers/standin_server.nim,
## `startingUp`) stands in for a server that is still starting, which libpq
## leaves for the next host: no PostgreSQL can be held in that state on
## cue. It answers 300 ms after it accepts, so that scenario 2 can free the
## placeholder's number while libpq waits. The placeholder is a descriptor
## of /dev/null. Everything else runs on a real PostgreSQL.

import std/[exitprocs, posix, strutils, tables, unittest]
import pkg/chronos
import faststreams_pg/chronos
import faststreams_pg/core/connection
import faststreams_pg/private/test_switches
from faststreams_pg/private/libpq import PQsocket
import ../harness, ../helpers/[faults, standin_server]
import ./descriptors

const AnswerMs = 300 ## how long the stand-in waits before it answers

type
  Opening = object
    ## What one connection's opening found.
    outcome: string            ## "served", or what opening it raised
    waits: seq[(string, cint)] ## its handshake's waits (module header)
    socket: cint               ## the socket it opened on, -1 when none

  Reuse = object
    ## Scenario 2: the next connection, given the first socket's number.
    outcome: string ## "served", or what opening it raised
    reused: bool    ## its socket got that number

proc serves(c: PgConnection): bool =
  (waitFor c.query("SELECT 'served'")).rows[0].values[0] == some("served")

proc describe(e: ref Exception): string = $e.name & ": " & e.msg.splitLines()[0]

proc finish(o: var Opening; c: PgConnection) =
  ## Records how `c`, just opened, serves, and closes it.
  o.socket = PQsocket(c.libpqConn)
  o.outcome = if c.serves: "served" else: "did not serve"
  c.close()

proc opened(target: string): Opening =
  ## Opens `target` and records its handshake's waits (scenarios 0 and 1).
  forgetHandshakeWaits()
  result.socket = -1
  try:
    result.finish(waitFor connectPg(target, session))
  except CatchableError as e:
    result.outcome = describe(e)
  except Defect as e:
    result.outcome = describe(e)
  result.waits = recordedHandshakeWaits()

proc openedFreeing(target: string; standIn: StandInServer;
                   placeholder: cint): Opening =
  ## Opens `target`, closing `placeholder` once the stand-in has accepted
  ## the first socket and before it answers (scenario 2).
  forgetHandshakeWaits()
  result.socket = -1
  let accepted = standIn.accepts
  var freed = false
  try:
    let opening = connectPg(target, session)
    # The stand-in answers AnswerMs after it accepts: until then libpq
    # waits on the first socket, and nothing else of this process opens a
    # descriptor.
    for _ in 1 .. 200:
      if standIn.accepts > accepted: break
      waitFor sleepAsync(1.milliseconds)
    discard posix.close(placeholder)
    freed = true
    result.finish(waitFor opening)
  except CatchableError as e:
    result.outcome = describe(e)
  except Defect as e:
    result.outcome = describe(e)
  finally:
    if not freed: discard posix.close(placeholder)
  result.waits = recordedHandshakeWaits()

proc reuse(n: cint; target: string): Reuse =
  ## Opens `target` with a socket that gets the number `n`, and records how
  ## it opened and served (scenario 2). Registering a number chronos still
  ## holds fails an assertion (a `Defect`), reported here as the outcome.
  let placeholders = occupyBelow(n)
  var c: PgConnection = nil
  try:
    c = waitFor connectPg(target, session)
    result.reused = PQsocket(c.libpqConn) == n
    result.outcome = if c.serves: "served" else: "did not serve"
  except CatchableError as e:
    result.outcome = describe(e)
  except Defect as e:
    result.outcome = describe(e)
  finally:
    release(placeholders)
  if c != nil: c.close()

proc ports(o: Opening): seq[string] =
  ## The ports its handshake waited on, each once, in order.
  for (port, _) in o.waits:
    if result.len == 0 or result[^1] != port: result.add port

proc socketFor(o: Opening; port: string): cint =
  ## The number of the socket its handshake last waited on for `port`; -1
  ## when it waited on none.
  result = -1
  for (p, fd) in o.waits:
    if p == port: result = fd

const
  controlTest = "0. a target naming one host opens and serves"
  sameVacuity = "1. vacuity: libpq replaced the socket, and the new one got the same number"
  sameTest = "1. a replaced socket with the same number: the connection opens on the next host and serves"
  newVacuity = "2. vacuity: libpq replaced the socket, and the new one got another number"
  newTest = "2. a replaced socket with another number: the connection opens on the next host and serves"
  reuseVacuity = "2. vacuity: the next connection's socket got the replaced socket's number"
  reuseTest = "2. the replaced socket's number is free for the next socket that gets it"

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let cluster = h.cluster(17)
  let pg = h.target(cluster, tcp)
  let standIn = startStandIn(startingUp, holdMs = AnswerMs)
  let pgPort = $cluster.port
  let standInPort = $standIn.port
  let twoHosts = "host=127.0.0.1,127.0.0.1 port=" & standInPort & "," &
                 pgPort & " dbname=postgres user=postgres sslmode=disable " &
                 "gssencmode=disable"

  # 0. Control.
  let control = opened(pg)
  echo "    0. ", control.outcome, "; waits ", control.waits

  # 1. The same number.
  let acceptedBefore1 = standIn.accepts
  let same = opened(twoHosts)
  let accepted1 = standIn.accepts - acceptedBefore1
  echo "    1. ", same.outcome, "; waits ", same.waits, "; accepted ",
       accepted1

  # 2. A new number. The placeholder takes the lowest free number, so the
  # first socket gets a higher one, and the socket libpq opens once the
  # placeholder is closed gets the placeholder's.
  let placeholder = posix.open("/dev/null", O_RDONLY or O_CLOEXEC)
  let acceptedBefore2 = standIn.accepts
  let fresh = openedFreeing(twoHosts, standIn, placeholder)
  let accepted2 = standIn.accepts - acceptedBefore2
  let first = fresh.socketFor(standInPort)
  let firstFree = first >= 0 and not isOpen(first)
  let next = if first >= 0: reuse(first, pg)
             else: Reuse(outcome: "no first socket recorded")
  echo "    2. ", fresh.outcome, "; waits ", fresh.waits, "; accepted ",
       accepted2, "; placeholder ", placeholder, "; first socket free ",
       firstFree, "; next connection ", next.outcome, ", reused ",
       next.reused
  standIn.stop()

  suite "test_socket_change_during_connect":
    test controlTest:
      check control.outcome == "served"
      check control.ports == @[pgPort]
    test sameVacuity:
      check accepted1 == 1
      check same.ports == @[standInPort, pgPort]
      check same.socketFor(standInPort) >= 0
      check same.socketFor(standInPort) == same.socketFor(pgPort)
    test sameTest:
      check same.outcome == "served"
      check same.socket == same.socketFor(pgPort)
    test newVacuity:
      check accepted2 == 1
      check fresh.ports == @[standInPort, pgPort]
      check first >= 0 and first != fresh.socketFor(pgPort)
      check fresh.socketFor(pgPort) == placeholder
    test newTest:
      check fresh.outcome == "served"
      check fresh.socket == placeholder
    test reuseVacuity:
      check firstFree
      # Under the fault, registering it fails chronos's assertion, whose
      # message names the number.
      check next.reused or ("[" & $first & "]") in next.outcome
    test reuseTest:
      check next.outcome == "served"
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  let all = @[controlTest, sameVacuity, sameTest, newVacuity, newTest,
              reuseVacuity, reuseTest]
  let killed = @[reuseTest]
  suite "test_socket_change_during_connect: falsifying mutation keep_replaced":
    let run = runChild({chronosSwitch: "keep_replaced"})
    test "the run with " & chronosSwitch & "=keep_replaced reported its tests":
      checkpoint run.report
      check run.results.len == all.len
    for name in all:
      if name in killed:
        test "killed by keep_replaced: " & name:
          check run.results.hasKey(name)
          check not run.results.getOrDefault(name, true)
      else:
        test "still passes under keep_replaced: " & name:
          check run.results.getOrDefault(name, false)
