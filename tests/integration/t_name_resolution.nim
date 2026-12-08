# SPDX-License-Identifier: Apache-2.0

## test_host_name_opens_off_the_loop: a target that names a host, without
## `hostaddr`, opens off the loop whatever the caller asked
## (src/faststreams_pg/core/connection.nim, OPENING A CONNECTION), because
## libpq looks the name up synchronously, inside `PQconnectStart` and
## `PQconnectPoll`
## (https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-PQCONNECTSTARTPARAMS).
##
## 1. THE RULE (`resolvesHostName`), on connection strings: a host name
##    (`localhost`, `db.example.com`, in keyword/value form and in a URI) is
##    looked up; an IPv4 or IPv6 address, a socket directory, an abstract
##    socket, no host at all (libpq's default socket directory) and a name
##    given with its `hostaddr` are not; in a list of hosts, one name
##    without an address of its own is enough; a service may name a host,
##    so it counts as one unless every host has an address; PGHOST and
##    PGHOSTADDR count for a string that leaves them out; and a string
##    libpq cannot parse counts as none, since it is refused before any
##    connection.
## 2. ON THE SERVER, PostgreSQL 17 over TCP: `connectPg` without `offLoop`
##    opens `host=localhost` on a helper thread (`openedOffLoop`), and the
##    connection runs a query; `host=localhost hostaddr=127.0.0.1`,
##    `host=127.0.0.1` and the Unix socket open on the loop. A pool that
##    does not open off the loop (`offLoopConnect = false`) lends a
##    connection to `host=localhost` opened off the loop, and one to the
##    same name with `hostaddr` opened on it.
## 3. THE LOOP STAYS RESPONSIVE. With the stand-in
##    `FASTSTREAMS_PG_TEST_HANDSHAKE_MS=600` (the thread that runs a
##    handshake blocks for 600 ms first), the loop's own timer keeps firing
##    while `host=localhost` opens, never 300 ms late; the same handshake to
##    `hostaddr=127.0.0.1`, which runs on the loop, holds the timer back for
##    the whole delay. The bound is a timing bound, asserted only when the
##    loop was quiet just before and just after (tests/helpers/quiet.nim),
##    and reported NOT MEASURED otherwise.
##
## Vacuity guards: case 2's controls, on the loop, show that the flag tells
## the two ways apart; case 3's on-loop control shows that the timer does
## see a loop the handshake blocks, so the off-loop bound measures the loop
## and not the timer's own patience.
##
## Falsifying mutation: with `FASTSTREAMS_PG_TEST_OFFLOOP=names_on_loop`
## (private/test_switches.nim) a host name opens on the loop, as the caller
## asked. The program runs itself again under that fault and asserts that
## case 2's host-name tests fail there, while case 1 and case 2's controls
## still pass.
##
## Stand-ins: `FASTSTREAMS_PG_TEST_HANDSHAKE_MS` stands in for a slow
## handshake (a slow lookup, SCRAM, TLS) at a size no host's noise can hide.
## The server is real, and `localhost` is resolved by the host's own
## resolver, without any DNS server: no lookup is faked.

import std/[asyncdispatch, exitprocs, os, tables, unittest]
import faststreams_pg/asyncdispatch
import faststreams_pg/core/connection
import faststreams_pg/private/test_switches
import ../harness, ../helpers/[faults, quiet]

const
  HandshakeDelayMs = 600
  ResponsiveWithinMs = 300.0 ## half the delay: a blocked loop is late by all of it

template withEnv(vars: openArray[(string, string)]; body: untyped) =
  ## Runs `body` with `vars` set in the environment, then restores it.
  var saved: seq[(string, string, bool)]
  for (k, v) in vars:
    saved.add (k, getEnv(k), existsEnv(k))
    putEnv(k, v)
  try:
    body
  finally:
    for (k, old, existed) in saved:
      if existed: putEnv(k, old) else: delEnv(k)

type
  RuleCase = tuple
    conninfo: string
    env: seq[(string, string)]
    resolves: bool

  Opened = object
    offLoop: bool   ## the handshake ran on a helper thread
    answered: bool  ## the connection ran a query
    message: string ## what failed, if anything

proc ruleCases(): seq[RuleCase] =
  let none = newSeq[(string, string)]()
  @[(conninfo: "host=localhost dbname=app", env: none, resolves: true),
    (conninfo: "host=db.example.com port=6432", env: none, resolves: true),
    (conninfo: "postgresql://localhost/app", env: none, resolves: true),
    (conninfo: "host=127.0.0.1", env: none, resolves: false),
    (conninfo: "host=::1", env: none, resolves: false),
    (conninfo: "postgresql://[::1]:5432/app", env: none, resolves: false),
    (conninfo: "host=/run/postgresql", env: none, resolves: false),
    (conninfo: "host=@abstract", env: none, resolves: false),
    (conninfo: "dbname=app", env: none, resolves: false),
    (conninfo: "", env: none, resolves: false),
    (conninfo: "host=localhost hostaddr=127.0.0.1", env: none,
     resolves: false),
    (conninfo: "hostaddr=127.0.0.1", env: none, resolves: false),
    (conninfo: "host=127.0.0.1,localhost", env: none, resolves: true),
    (conninfo: "host=a.example,b.example hostaddr=10.0.0.1,10.0.0.2",
     env: none, resolves: false),
    (conninfo: "host=a.example,b.example hostaddr=10.0.0.1,", env: none,
     resolves: true),
    (conninfo: "service=app", env: none, resolves: true),
    (conninfo: "dbname=app", env: @[("PGSERVICE", "app")], resolves: true),
    (conninfo: "service=app hostaddr=127.0.0.1", env: none, resolves: false),
    (conninfo: "dbname=app", env: @[("PGHOST", "localhost")], resolves: true),
    (conninfo: "dbname=app", env: @[("PGHOST", "127.0.0.1")],
     resolves: false),
    (conninfo: "host=localhost", env: @[("PGHOSTADDR", "127.0.0.1")],
     resolves: false),
    (conninfo: "host=127.0.0.1", env: @[("PGHOST", "localhost")],
     resolves: false),
    (conninfo: "host='unterminated", env: none, resolves: false)]

proc describe(c: RuleCase): string =
  result = if c.conninfo.len > 0: c.conninfo else: "(empty)"
  for (k, v) in c.env: result.add " with " & k & "=" & v

proc connectAndAsk(conninfo: string): Opened =
  ## A connection to `conninfo`, opened without asking for a helper thread.
  try:
    let c = waitFor connectPg(conninfo, session, timeoutMs = 5000)
    try:
      result.offLoop = c.openedOffLoop
      let r = waitFor c.query("SELECT 'answered'")
      result.answered = r.rows.len == 1 and r.rows[0].values[0] == some("answered")
    finally:
      c.close()
  except CatchableError as e:
    result.message = e.msg

proc openedByPool(conninfo: string): Opened =
  ## A connection lent by a pool of `conninfo` that does not ask for helper
  ## threads.
  let p = newPgPool("names", conninfo, session, maxSize = 2)
  try:
    waitFor p.start()
    let c = waitFor p.acquire()
    try:
      result.offLoop = c.openedOffLoop
      let r = waitFor c.query("SELECT 'answered'")
      result.answered = r.rows.len == 1 and r.rows[0].values[0] == some("answered")
    finally:
      p.release(c)
  except CatchableError as e:
    result.message = e.msg
  finally:
    p.close()

proc settle(m: LagMeter) =
  ## Stops `m` and lets the tick it has in flight fire now, so that it is
  ## not measured during whatever the test does next.
  m.stop()
  waitFor sleepAsync(30)

proc lateness(conninfo: string): LagMeter =
  ## How late the loop's own timer ran while `conninfo` opened under the
  ## stand-in delay.
  result = startLagMeter()
  withEnv({handshakeDelaySwitch: $HandshakeDelayMs}):
    discard connectAndAsk(conninfo)
  result.settle()

proc quietWindow(): LagMeter =
  ## The loop's timer over 300 ms of nothing else.
  result = startLagMeter()
  waitFor sleepAsync(300)
  result.settle()

const
  nameOffLoop = "host=localhost opens on a helper thread, and answers"
  nameAddressOnLoop = "control: host=localhost hostaddr=127.0.0.1 opens on the loop"
  addressOnLoop = "control: host=127.0.0.1 opens on the loop"
  socketOnLoop = "control: a Unix socket opens on the loop"
  poolNameOffLoop = "a pool's connection to host=localhost was opened on a helper thread"
  poolAddressOnLoop = "control: a pool's connection with hostaddr was opened on the loop"
  responsive = "the loop's timer keeps firing while host=localhost opens (a timing bound)"
  blockedControl = "control: a handshake on the loop holds the loop's timer back"

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
# The harness removes every PG* variable from the environment first, so the
# rule's cases below see only the variables each one sets.
var h = startHarness(cfg)
try:
  suite "test_host_name_opens_off_the_loop: the rule":
    for c in ruleCases():
      test "the rule: " & c.describe:
        withEnv(c.env):
          check resolvesHostName(c.conninfo) == c.resolves

  let cluster = h.cluster(17)
  let byName = "host=localhost port=" & $cluster.port &
               " dbname=postgres user=postgres sslmode=disable"
  let byNameAndAddress = byName & " hostaddr=127.0.0.1"
  let byAddress = h.target(cluster, tcp)

  suite "test_host_name_opens_off_the_loop: on the server":
    test nameOffLoop:
      let o = connectAndAsk(byName)
      checkpoint o.message
      check o.offLoop and o.answered
    test nameAddressOnLoop:
      let o = connectAndAsk(byNameAndAddress)
      checkpoint o.message
      check not o.offLoop and o.answered
    test addressOnLoop:
      let o = connectAndAsk(byAddress)
      checkpoint o.message
      check not o.offLoop and o.answered
    test socketOnLoop:
      let o = connectAndAsk(h.target(cluster, unixSocket))
      checkpoint o.message
      check not o.offLoop and o.answered
    test poolNameOffLoop:
      let o = openedByPool(byName)
      checkpoint o.message
      check o.offLoop and o.answered
    test poolAddressOnLoop:
      let o = openedByPool(byNameAndAddress)
      checkpoint o.message
      check not o.offLoop and o.answered

  # 3. The loop's responsiveness, measured once and checked by two tests:
  # the control is not a timing bound and is asserted in every run; the
  # bound only over a quiet window. A skip replaces whatever a test found
  # before it, so the two never share a test.
  let before = quietWindow()
  let offLoopMeter = lateness(byName)
  let onLoopMeter = lateness(byNameAndAddress)
  let after = quietWindow()
  echo "    while host=localhost opened: ", offLoopMeter.describe,
       "; on the loop: ", onLoopMeter.describe, "; quiet windows: ",
       before.describe, ", ", after.describe

  suite "test_host_name_opens_off_the_loop: the loop stays responsive":
    test blockedControl:
      check onLoopMeter.maxLateMs >= float(HandshakeDelayMs) - 100.0
    test responsive:
      if not (before.quiet and after.quiet):
        echo "    NOT MEASURED: the host was not quiet (", before.describe,
             "; ", after.describe, ")"
        skip()
      else:
        check offLoopMeter.ticks > 0
        check offLoopMeter.maxLateMs < ResponsiveWithinMs
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  suite "test_host_name_opens_off_the_loop: falsifying mutation names_on_loop":
    let run = runChild({offLoopSwitch: "names_on_loop"})
    test "the run with FASTSTREAMS_PG_TEST_OFFLOOP=names_on_loop reported its tests":
      checkpoint run.report
      check run.results.len > 0
    for name in [nameOffLoop, poolNameOffLoop]:
      test "killed by names_on_loop: " & name:
        check run.results.hasKey(name)
        check not run.results.getOrDefault(name, true)
    var survivors = @[nameAddressOnLoop, addressOnLoop, socketOnLoop,
                      poolAddressOnLoop, blockedControl]
    for c in ruleCases(): survivors.add "the rule: " & c.describe
    for name in survivors:
      test "still passes under names_on_loop: " & name:
        check run.results.getOrDefault(name, false)
