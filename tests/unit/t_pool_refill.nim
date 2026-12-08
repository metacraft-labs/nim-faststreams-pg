# SPDX-License-Identifier: Apache-2.0

## test_warm_pool_refill_schedule: a warm pool's request path never opens a
## connection, and its background refill retries on a jittered, doubling
## schedule (src/faststreams_pg/core/pool.nim, ON DEMAND OR WARM).
##
## 1. THE STEP: `refillDelayMs` gives 1 s after one failed replacement,
##    doubles with each further failure until it reaches 30 s at the sixth,
##    and never overflows.
##    `jitteredMs` turns a fraction of it into a wait in [0, step], also for a
##    fraction outside [0, 1] or NaN.
## 2. `acquire` ON A WARM POOL NEVER OPENS A CONNECTION: when no connection
##    is idle it waits until it times out (`PgDeadlineExceeded`), and the
##    server sees no attempt to connect. NEGATIVE CONTROL: an on-demand pool
##    in the same state does try, and the server sees it, so the server's
##    count is what distinguishes the two.
## 3. THE REFILL'S WAITS, ON THE POOL'S CLOCK AND RANDOM SOURCE: against a
##    target that refuses every connection, with the pool's `jitter`
##    injected, each wait is the drawn fraction of the step, the steps being
##    1, 2, 4, 8, 16, 30, 30 and 30 s; one draw per failure, one attempt at a
##    time (`maxHandshaking` = 1), each one an attempt the server saw, and
##    nothing counted open afterwards. After `close` no further attempt is
##    made. The pool's `sleeper` is driven so the run takes no minutes.
## 4. ONE SUCCESS RESETS THE STEP TO 1 S: three refused attempts (steps 1, 2
##    and 4 s), a fourth that succeeds, and a fifth refused one, whose step is
##    1 s again, not 8 s. VACUITY: the success happened (`opened` = 1).
## 5. THE REAL RANDOM SOURCE (no `jitter`): over many draws for each step,
##    every wait is within [0, step], and the waits are spread over it (one
##    near 0, one near the step, the mean near half of it). FALSIFYING CHECK:
##    the waits are not all equal to the step, which is exactly what a refill
##    without the jitter would wait. Two pools draw different sequences
##    (seeded per pool, never a fixed seed). The same bound and the same
##    check hold for the waits the refill itself takes after refused
##    attempts.
## 6. ONE OBSERVATION ON THE REAL CLOCK (no sleeper), with the fraction fixed
##    at 0.5: the server sees the second attempt about 0.5 s after the first
##    and the third about 1 s after the second. Each bound excludes the whole
##    step (1 s, then 2 s), which a refill without the jitter would wait. That
##    three attempts were made is asserted in every run; the bounds only when
##    the loop stayed quiet meanwhile (its own timers never more than 100 ms
##    late, tests/helpers/quiet.nim), and are reported NOT MEASURED (that
##    test skipped) otherwise.
##
## STAND-INS: the refusing server (it accepts each TCP connection and closes
## it at once) stands in for an unreachable PgBouncer; libpq's real handshake
## fails against it, so the pool's real failure path runs, and its accepts
## are how the attempts are observed from outside the pool. For case 4 it
## replies to one chosen attempt as a PostgreSQL server configured for
## trust authentication replies to a startup message (the messages
## AuthenticationOk, ParameterStatus, BackendKeyData and ReadyForQuery;
## https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-START-UP),
## so that libpq's real handshake succeeds, since only a success resets the
## step, and no PgBouncer can be made to refuse and then accept on cue.
## Nothing after the handshake is simulated; the connection is never used.
## The sleeper of cases 3, 4 and 5 replaces only the clock the refill waits
## on, and the `jitter` of cases 3, 4 and 6 only the random source the wait
## is drawn from, both of which the pool takes as parameters for exactly
## this; case 5 runs the real source and case 6 the real clock.

import std/[asyncdispatch, asyncnet, math, nativesockets, net, strutils, times,
            unittest]
import faststreams_pg/asyncdispatch
import ../helpers/quiet

var accepts: seq[float] ## the time of each connection the refusing server accepted
var handshakeOn = 0 ## which attempt (from 1, as counted in `accepts`) gets a server's reply; 0: none
var kept: seq[AsyncSocket] ## connections that got a server's reply, closed at the end

proc refusingServer(): (AsyncSocket, int) =
  let s = newAsyncSocket()
  s.setSockOpt(OptReuseAddr, true)
  s.bindAddr(Port(0), "127.0.0.1")
  s.listen()
  (s, int(s.getLocalAddr()[1]))

proc be32(x: int): string =
  ## `x` as a four-byte big-endian integer, the protocol's Int32.
  result = newString(4)
  for i in 0 .. 3: result[i] = char((x shr (8 * (3 - i))) and 0xff)

proc message(kind: char; body: string): string =
  ## A backend message: its type byte, then its length (which counts itself)
  ## and its body.
  kind & be32(4 + body.len) & body

proc trustHandshake(c: AsyncSocket) {.async.} =
  ## Reads the client's startup message and replies like a server that
  ## trusts every client (module header, STAND-INS), leaving the connection
  ## open.
  kept.add c
  let lenBytes = await c.recv(4)
  if lenBytes.len < 4: return
  var n = 0
  for ch in lenBytes: n = (n shl 8) or ord(ch)
  discard await c.recv(n - 4)
  await c.send(message('R', be32(0)) &
               message('S', "server_version\x0016.0\x00") &
               message('K', be32(4242) & be32(1)) &
               message('Z', "I"))

proc serve(s: AsyncSocket) {.async.} =
  while true:
    let c = await s.accept()
    accepts.add epochTime()
    if accepts.len == handshakeOn: asyncCheck trustHandshake(c)
    else: c.close()

proc target(port: int): string =
  # TLS and GSS negotiation turned off, so each attempt is one TCP connection.
  "host=127.0.0.1 port=" & $port &
    " dbname=app user=app sslmode=disable gssencmode=disable"

proc pump(cond: proc (): bool; seconds: float) =
  let deadline = epochTime() + seconds
  while not cond() and epochTime() < deadline:
    poll(10)

proc recordingSleeper(delays: ptr seq[int]): Sleeper =
  ## Records each wait and completes at once (module header, STAND-INS).
  result = proc (ms: int): Future[void] {.gcsafe.} =
    {.cast(gcsafe).}: delays[].add ms
    result = newFuture[void]("unit.sleeper")
    result.complete()

let (server, port) = refusingServer()
asyncCheck serve(server)
let steps = @[1000, 2000, 4000, 8000, 16000, 30000, 30000, 30000]

suite "test_warm_pool_refill_schedule":
  test "1. the step is 1 s, doubling, at most 30 s; the wait is within it":
    var seen: seq[int]
    for f in [0, 1, 2, 3, 4, 5, 6, 7, 64, high(int)]: seen.add refillDelayMs(f)
    echo "    steps for 0..7, 64 and high(int) failures: ", seen
    check seen == @[0, 1000, 2000, 4000, 8000, 16000, 30000, 30000, 30000, 30000]
    let edges = @[jitteredMs(2000, 0.0), jitteredMs(2000, 0.5),
                  jitteredMs(2000, 1.0), jitteredMs(2000, -0.5),
                  jitteredMs(2000, 1.5), jitteredMs(2000, NaN)]
    echo "    jitteredMs(2000, 0, 0.5, 1, -0.5, 1.5, NaN): ", edges
    check edges == @[0, 1000, 2000, 0, 2000, 0]

  test "2. a warm pool's acquire waits and never opens a connection":
    let warm = newPgPool("unit/warm", target(port), txPrepared, maxSize = 2,
                         acquireTimeoutMs = 300, warm = true)
    warm.started = true # skips the self-test, which needs a real server; acquire is under test
    accepts.setLen(0)
    var outcome = ""
    try:
      discard waitFor warm.acquire()
      outcome = "a connection"
    except PgDeadlineExceeded:
      outcome = "PgDeadlineExceeded"
    except CatchableError as e:
      outcome = $e.name & ": " & e.msg
    pump(proc (): bool = false, 0.2)
    echo "    warm: ", outcome, "; attempts the server saw: ", accepts.len
    check outcome == "PgDeadlineExceeded"
    check accepts.len == 0
    check warm.handshaking == 0 and warm.maxHandshaking == 0

  test "2. negative control: an on-demand pool in that state does open one":
    let onDemand = newPgPool("unit/on-demand", target(port), txPrepared,
                             maxSize = 2, acquireTimeoutMs = 300)
    onDemand.started = true # as above
    accepts.setLen(0)
    var outcome = ""
    try:
      discard waitFor onDemand.acquire()
      outcome = "a connection"
    except CatchableError as e:
      outcome = $e.name
    pump(proc (): bool = accepts.len > 0, 2.0)
    echo "    on demand: ", outcome, "; attempts the server saw: ", accepts.len
    check accepts.len == 1
    check onDemand.maxHandshaking == 1

  test "3. the refill's waits are the drawn fraction of each step":
    var delays: seq[int]
    # Fractions with power-of-two denominators, so every expected wait is
    # exact in floating point.
    let fractions = @[0.0, 0.25, 0.75, 0.125, 0.875, 0.375, 0.625, 1.0]
    var draws = 0
    let p = newPgPool("unit/refill", target(port), txPrepared, maxSize = 3,
                      warm = true)
    p.sleeper = recordingSleeper(delays.addr)
    p.jitter = proc (): float {.gcsafe.} =
      {.cast(gcsafe).}:
        result = fractions[draws mod fractions.len]
        inc draws
    accepts.setLen(0)
    p.refill()
    pump(proc (): bool = delays.len >= 8, 20.0)
    p.close()
    let attemptsAtClose = accepts.len
    let delaysAtClose = delays.len
    let drawsAtClose = draws
    pump(proc (): bool = false, 0.5)
    var expected: seq[int]
    for i in 0 ..< 8: expected.add int(fractions[i] * float(steps[i]))
    echo "    waits ", delays, " (expected ", expected, "); draws ", draws,
         "; attempts ", accepts.len, " (", attemptsAtClose,
         " at close); most in flight ", p.maxHandshaking, "; open ", p.open,
         "; consecutive failures ", p.refillFailures
    check delays.len >= 8
    check delays[0 ..< min(8, delays.len)] == expected
    check expected == @[0, 500, 3000, 1000, 14000, 11250, 18750, 30000]
    check drawsAtClose == delaysAtClose # one draw per failed replacement
    check attemptsAtClose >= 8 and attemptsAtClose <= delaysAtClose + 1
    check p.maxHandshaking == 1 # one attempt at a time
    check p.open == 0 # a failed replacement is not counted open
    # After close the refill stops (at most the attempt in progress).
    check accepts.len <= attemptsAtClose + 1 and delays.len <= delaysAtClose + 1

  test "4. one success resets the step to 1 s":
    var delays: seq[int]
    let p = newPgPool("unit/refill-reset", target(port), txPrepared,
                      maxSize = 2, warm = true)
    p.sleeper = recordingSleeper(delays.addr)
    p.jitter = proc (): float {.gcsafe.} = 0.5
    accepts.setLen(0)
    handshakeOn = 4 # attempts 1 to 3 refused, the 4th accepted, later ones refused
    p.refill()
    pump(proc (): bool = delays.len >= 4, 20.0)
    p.close()
    handshakeOn = 0
    pump(proc (): bool = false, 0.3)
    echo "    waits ", delays, "; attempts ", accepts.len, "; opened ",
         p.opened, "; consecutive failures ", p.refillFailures
    check p.opened == 1 # vacuity: the fourth attempt succeeded
    check delays.len >= 4
    # After the success the step is 1 s again (half of it waited), not 8 s.
    check delays[0 ..< min(4, delays.len)] == @[500, 1000, 2000, 500]

  test "5. the real random source: every wait within [0, step], spread over it":
    let p = newPgPool("unit/real-source", target(port), txPrepared,
                      maxSize = 1, warm = true)
    const samples = 4000
    for failures in 1 .. 7:
      let step = refillDelayMs(failures)
      var lo = high(int)
      var hi = 0
      var sum = 0
      var atStep = 0
      var inBound = true
      for _ in 1 .. samples:
        let w = p.refillWaitMs(failures)
        if w < 0 or w > step: inBound = false
        if w == step: inc atStep
        lo = min(lo, w)
        hi = max(hi, w)
        sum += w
      let mean = sum / samples
      echo "    step ", step, " ms: min ", lo, ", max ", hi, ", mean ",
           mean.round(1), ", equal to the step ", atStep, " of ", samples
      check inBound
      check atStep < samples # falsifying: not every wait is the whole step
      check lo < step div 20
      check hi > step - step div 20
      check abs(mean - step / 2) < step / 20
    let q = newPgPool("unit/real-source-2", target(port), txPrepared,
                      maxSize = 1, warm = true)
    var a, b: seq[int]
    for _ in 1 .. 16:
      a.add p.refillWaitMs(6)
      b.add q.refillWaitMs(6)
    check a != b # seeded per pool, never a fixed seed

  test "5. the refill's own waits are within each step and not the step":
    var delays: seq[int]
    let r = newPgPool("unit/real-source-refill", target(port), txPrepared,
                      maxSize = 1, warm = true)
    r.sleeper = recordingSleeper(delays.addr)
    accepts.setLen(0)
    r.refill()
    pump(proc (): bool = delays.len >= 24, 20.0)
    r.close()
    pump(proc (): bool = false, 0.3)
    var inBound = delays.len >= 24
    var allStep = true
    for i, w in delays:
      let step = refillDelayMs(i + 1)
      if w < 0 or w > step: inBound = false
      if w != step: allStep = false
    echo "    the refill's own waits: ", delays
    check inBound
    check delays.len >= 24 and not allStep # falsifying

  # 6. One observation on the real clock, checked by two tests: whether the
  # attempts happened is asserted in every run, and only their timing waits
  # for a quiet window. A skip replaces whatever a test found before it, so
  # the two never share a test.
  var gaps: seq[float]
  let meter = startLagMeter()
  block:
    let p = newPgPool("unit/refill-real", target(port), txPrepared,
                      maxSize = 1, warm = true)
    p.jitter = proc (): float {.gcsafe.} = 0.5
    accepts.setLen(0)
    p.refill()
    pump(proc (): bool = accepts.len >= 3, 8.0)
    p.close()
    meter.stop()
    for i in 1 ..< accepts.len: gaps.add accepts[i] - accepts[i - 1]
    echo "    gaps between attempts (s): ", gaps, "; ", meter.describe

  test "6. on the real clock: the refill made three attempts":
    check gaps.len >= 2

  test "6. on the real clock: the second attempt after 0.5 s, the third 1 s later":
    # About 0.5 s and then 1 s apart: less than the 1 s and 2 s steps. A
    # timing bound, asserted only over a quiet window (tests/helpers/quiet.nim).
    if not meter.quiet:
      echo "    NOT MEASURED: the host was not quiet (", meter.describe, ")"
      skip()
    elif gaps.len < 2:
      skip() # nothing to time: the test above fails
    else:
      check gaps[0] >= 0.45 and gaps[0] < 0.95
      check gaps[1] >= 0.95 and gaps[1] < 1.8

for c in kept: c.close()
server.close()
