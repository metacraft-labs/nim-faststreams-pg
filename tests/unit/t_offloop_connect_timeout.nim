# SPDX-License-Identifier: Apache-2.0

## test_off_loop_handshake_ends_after_its_loop_gave_up: an off-loop
## connection handshake that the event loop stopped waiting for still ends
## (src/faststreams_pg/core/connection.nim, OPENING A CONNECTION), because its
## connection string carries libpq's `connect_timeout`
## (`withConnectTimeout`): the loop's own timeout in whole seconds, at least
## 2 (https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-CONNECT-CONNECT-TIMEOUT).
##
## 1. THE CONNECTION STRING: `withConnectTimeout` appends `connect_timeout`,
##    rounded down from the caller's milliseconds and never under libpq's
##    minimum of 2 seconds, to a keyword/value string (last, so it wins over
##    an earlier one) and to a URI (as a query parameter).
## 2. THE HANDSHAKE ENDS: a server inside this process accepts the TCP
##    connection and then stays silent, exactly the case `connect_timeout` is
##    for (a host that cannot be reached would make the test depend on the
##    network). `connectPg` off the loop with a 1000 ms timeout gives up after
##    1 s, while libpq on the helper thread has been given libpq's smallest
##    bound, `connect_timeout=2`. libpq must then end the connection by
##    itself, about a second after the loop gave up, and the server sees the
##    end of the stream. Without the bound libpq would wait for a reply
##    forever, and the server would never see the stream end. The loop's
##    timeout is shorter than libpq's on purpose: with the two equal, either
##    could fire first, and the test could not tell that the loop gave up.
##    NEGATIVE CONTROL: the on-loop connect closes its connection itself when
##    its timeout passes, and the same server sees that end of stream at
##    once, so the server's detection is not what makes the test pass.
## 3. A CONNECTION DELIVERED IN THE TURN ITS DEADLINE FIRES. An off-loop
##    `connectPg` with a 300 ms timeout is started against the stand-in
##    server (tests/helpers/standin_server.nim), which answers its
##    handshake, and the loop's thread is then held up until the stand-in
##    has accepted the connection and for 500 ms more: the helper thread
##    delivers the connection meanwhile, and the deadline passes, so that
##    both reach the loop in the one turn in which it runs again. The
##    deadline wins (`connectPg` raises the timeout), and the connection the
##    helper thread delivered is closed: the stand-in sees its client close
##    it. CONTROL: a handshake that the helper thread starts only after
##    600 ms (`FASTSTREAMS_PG_TEST_HANDSHAKE_MS`), with the loop running,
##    delivers its connection after the deadline, and the loop closes it when
##    it arrives; so the stand-in's report of a closed connection tells a
##    closed connection from a leaked one.
##
## In every run the end of stream must arrive within the observation window
## (6 s after the loop gave up). The timing bounds inside it, within 1 s for
## the on-loop connect and within 4 s for the off-loop one, are asserted only
## when the loop stayed quiet meanwhile (tests/helpers/quiet.nim), and are
## reported NOT MEASURED otherwise. In 3, and in its control, the stand-in
## must see the close within 3 s of the timeout.
## VACUITY: in 3 the stand-in had accepted the connection while the loop was
## held up, and `connectPg` raised the timeout, so the connection was
## delivered before the loop saw the deadline; the falsifying mutation below
## shows that it was the timeout that closed it.
##
## FALSIFYING MUTATIONS, each run by this program in a child process of its
## own: with `FASTSTREAMS_PG_TEST_OFFLOOP=no_connect_timeout` the off-loop
## handshake gets the connection string without the appended
## `connect_timeout`, and the program asserts that the off-loop end of
## stream never arrives there, while the off-loop connect still times out on
## the loop. With `FASTSTREAMS_PG_TEST_OFFLOOP=keep_at_deadline` the timeout
## leaves open a connection that reached the loop in its turn, and the
## program asserts that 3 fails there, while its control passes.
##
## STAND-INS: the silent server stands in for an unresponsive PostgreSQL. It
## is the only way to hold a handshake open on demand, and it sends nothing,
## so nothing of the PostgreSQL protocol is simulated. In 3, the stand-in
## server answers the handshake as a server that trusts every client does,
## and reports when its client closes the connection, which is what the
## test observes; it runs on a thread of its own, so it answers while the
## test holds its loop's thread up. Nothing after the handshake is
## simulated.

import std/[asyncdispatch, asyncnet, nativesockets, net, os, strutils, tables,
            times, unittest]
import faststreams_pg/asyncdispatch
import faststreams_pg/private/test_switches
import ../helpers/[faults, quiet, standin_server]

const
  TimeoutMs = 1000 ## the loop's timeout, under libpq's 2 s minimum (module header)
  EndWithinS = 4.0 ## after the loop gave up: libpq's remaining second, and slack for the host
  WindowS = EndWithinS + 2.0

type Attempt = object
  message: string ## the error connectPg raised
  gaveUp: float   ## when connectPg gave up
  ended: float    ## when the server saw the client's end of stream; -1: not in the window
  meter: LagMeter

proc silentServer(): (AsyncSocket, int) =
  let s = newAsyncSocket()
  s.setSockOpt(OptReuseAddr, true)
  s.bindAddr(Port(0), "127.0.0.1")
  s.listen()
  (s, int(s.getLocalAddr()[1]))

proc endOfStream(client: AsyncSocket; deadline: float): Future[
    float] {.async.} =
  ## When the client closed its side (a read that returns nothing), or -1
  ## if that has not happened by `deadline`. Anything the client sends is
  ## read and discarded.
  while true:
    let remaining = int((deadline - epochTime()) * 1000)
    if remaining <= 0: return -1.0
    let f = client.recv(4096)
    if not await withTimeout(f, remaining): return -1.0
    if f.read.len == 0: return epochTime()

proc timedOut(server: AsyncSocket; port: int; offLoop: bool): Future[
    Attempt] {.async.} =
  ## Opens a connection to the silent server that times out.
  var a = Attempt(ended: -1.0, meter: startLagMeter())
  let accepting = server.accept()
  try:
    let c = await connectPg("host=127.0.0.1 port=" & $port &
                            " dbname=app user=app sslmode=disable",
                            txUnnamed, TimeoutMs, offLoop)
    c.close()
  except PgConnectionError as e:
    a.message = e.msg.splitLines()[0] # debug builds add the async traceback after it
  a.gaveUp = epochTime()
  if await withTimeout(accepting, 2000):
    let client = accepting.read
    a.ended = await endOfStream(client, a.gaveUp + WindowS)
    client.close()
  a.meter.stop()
  return a

proc describe(a: Attempt): string =
  if a.ended < 0: "no end of stream within " & $WindowS & " s"
  else: "end of stream " & formatFloat(a.ended - a.gaveUp, ffDecimal, 2) &
        " s after the loop gave up"

recordResultsIfChild()

suite "test_off_loop_handshake_ends_after_its_loop_gave_up: the connection string":
  test "10 000 ms: connect_timeout=10, appended last":
    check withConnectTimeout("host=h port=6432 dbname=d", 10_000) ==
      "host=h port=6432 dbname=d connect_timeout=10"
  test "2 999 ms: rounded down to 2, so libpq gives up no later than the caller":
    check withConnectTimeout("host=h", 2_999) == "host=h connect_timeout=2"
  test "under 2 s: libpq's minimum of 2":
    check withConnectTimeout("host=h", 1_500) == "host=h connect_timeout=2"
    check withConnectTimeout("host=h", 0) == "host=h connect_timeout=2"
  test "an earlier connect_timeout is overridden (libpq takes a keyword's last value)":
    check withConnectTimeout("host=h connect_timeout=600", 5_000) ==
      "host=h connect_timeout=600 connect_timeout=5"
  test "a URI gets it as a query parameter":
    check withConnectTimeout("postgresql://u@h/d", 10_000) ==
      "postgresql://u@h/d?connect_timeout=10"
    check withConnectTimeout("postgres://u@h/d?sslmode=require", 10_000) ==
      "postgres://u@h/d?sslmode=require&connect_timeout=10"

let (server, port) = silentServer()

suite "test_off_loop_handshake_ends_after_its_loop_gave_up: negative control":
  let a = waitFor timedOut(server, port, offLoop = false)
  echo "    on the loop: ", a.message, "; ", a.describe, "; ", a.meter.describe
  test "on the loop: the connect times out":
    check ("timed out after " & $TimeoutMs & " ms") in a.message
  test "on the loop: the server sees its end of stream":
    check a.ended >= 0
  test "on the loop: within 1 s of the time-out (a timing bound)":
    if not a.meter.quiet:
      echo "    NOT MEASURED: the host was not quiet (", a.meter.describe, ")"
      skip()
    else:
      check a.ended >= 0 and a.ended - a.gaveUp < 1.0

suite "test_off_loop_handshake_ends_after_its_loop_gave_up":
  let a = waitFor timedOut(server, port, offLoop = true)
  echo "    off the loop: ", a.message, "; ", a.describe, "; ", a.meter.describe
  test "off the loop: the connect times out":
    check ("timed out after " & $TimeoutMs & " ms") in a.message
  test "off the loop: the abandoned handshake ends by itself":
    check a.ended >= 0
  test "off the loop: within 4 s of the loop giving up (a timing bound)":
    if not a.meter.quiet:
      echo "    NOT MEASURED: the host was not quiet (", a.meter.describe, ")"
      skip()
    else:
      check a.ended >= 0 and a.ended - a.gaveUp <= EndWithinS

server.close()

const
  DeadlineMs = 300 ## the timeout in 3
  raceClosed = "3. a connection delivered in the turn its deadline fires is closed"
  lateClosed = "3. control: a connection delivered after its deadline is closed when it arrives"

proc closedWithin(standin: StandInServer; seconds: float): bool =
  ## Runs the loop until the stand-in sees its client close the connection,
  ## for at most `seconds`.
  let deadline = epochTime() + seconds
  while standin.peerClosed == 0 and epochTime() < deadline:
    waitFor sleepAsync(20)
  standin.peerClosed > 0

proc attempt(holdMs: int; delayMs: int): tuple[message: string;
    accepted, closed: bool] =
  ## An off-loop connect with a `DeadlineMs` timeout to a stand-in that
  ## answers its handshake (module header, 3), whose helper thread blocks
  ## `delayMs` before its handshake. With `holdMs`, the loop's thread is
  ## held up from the start of the connect until the stand-in has accepted
  ## the connection, which `accepted` reports, and for `holdMs` more.
  ## `closed` says the stand-in saw its client close the connection.
  let standin = startStandIn(refusing, trustOn = 1)
  if delayMs > 0: putEnv(handshakeDelaySwitch, $delayMs)
  let opening = connectPg(standin.target, txUnnamed, DeadlineMs,
                          offLoop = true)
  delEnv(handshakeDelaySwitch)
  if holdMs > 0:
    let giveUp = epochTime() + 5.0
    while standin.accepts == 0 and epochTime() < giveUp: sleep(10)
    result.accepted = standin.accepts == 1
    sleep(holdMs)
  try:
    let c = waitFor opening
    result.message = "connected"
    c.close()
  except PgConnectionError as e:
    result.message = e.msg.splitLines()[0]
  result.closed = standin.closedWithin(3.0)
  standin.stop()

suite "test_off_loop_connection_delivered_at_its_deadline_is_closed":
  let race = attempt(holdMs = 500, delayMs = 0)
  let late = attempt(holdMs = 0, delayMs = 600)
  echo "    in the deadline's turn: ", race, "; after the deadline: ", late
  test raceClosed:
    check race.accepted
    check ("timed out after " & $DeadlineMs & " ms") in race.message
    check race.closed
  test lateClosed:
    check ("timed out after " & $DeadlineMs & " ms") in late.message
    check late.closed

if not isChild():
  suite "test_off_loop_connection_delivered_at_its_deadline_is_closed: falsifying mutation":
    let run = runChild({offLoopSwitch: "keep_at_deadline"})
    test "the run with FASTSTREAMS_PG_TEST_OFFLOOP=keep_at_deadline reported its tests":
      checkpoint run.report
      check run.results.len > 0
    test "killed by keep_at_deadline: " & raceClosed:
      check run.results.hasKey(raceClosed)
      check not run.results.getOrDefault(raceClosed, true)
    test "still passes under keep_at_deadline: " & lateClosed:
      check run.results.getOrDefault(lateClosed, false)
    test "still passes under keep_at_deadline: off the loop: the abandoned handshake ends by itself":
      check run.results.getOrDefault(
        "off the loop: the abandoned handshake ends by itself", false)

  suite "test_off_loop_handshake_ends_after_its_loop_gave_up: falsifying mutation":
    let run = runChild({offLoopSwitch: "no_connect_timeout"})
    test "the run with FASTSTREAMS_PG_TEST_OFFLOOP=no_connect_timeout reported its tests":
      checkpoint run.report
      check run.results.len > 0
    test "killed: off the loop: the abandoned handshake ends by itself":
      check run.results.hasKey("off the loop: the abandoned handshake ends by itself")
      check not run.results.getOrDefault(
        "off the loop: the abandoned handshake ends by itself", true)
    test "still passes under the fault: off the loop: the connect times out":
      check run.results.getOrDefault("off the loop: the connect times out", false)
