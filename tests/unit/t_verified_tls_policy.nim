# SPDX-License-Identifier: Apache-2.0

## test_verified_tls_policy_refusals: a target that requires verified TLS
## (src/faststreams_pg/verified_tls.nim) is refused before anything is sent
## unless its connection never leaves the host or verifies the server's
## certificate and name against a CA its string names; and the policy judges
## what libpq would really use, the environment and service files included
## (https://www.postgresql.org/docs/17/libpq-envars.html,
## https://www.postgresql.org/docs/17/libpq-pgservice.html).
##
## Every case opens a session connection through a `RotatingTarget` with
## `requireVerifiedTls`, which is how a pool applies the policy. The cases
## that involve a server run against PostgreSQL 16 and 17.
##
## Refusals, each "refused before connecting" (`VerifiedTlsError`), with a
## reason that names what is wrong:
## - over TCP: `sslmode=disable`, `sslmode=require` (encrypted, not
##   verified), `verify-full` without `sslrootcert`, `verify-ca` (the name is
##   not checked), `sslrootcert=system`, and `sslmode` and `sslrootcert`
##   given only by PGSSLMODE and PGSSLROOTCERT. These point at a listener of
##   this test, which must see no connection at all: nothing was sent;
## - a service: named in the string (`service=`), named by PGSERVICE for a
##   string without a host, PGSERVICEFILE set for a string that names a
##   socket directory, and libpq 18's `servicefile=` keyword (which libpq 17
##   cannot parse, which the policy refuses too);
## - a string that names only a socket directory, sent over TCP by
##   PGHOSTADDR, and a string without a host, sent over TCP by PGHOST, with
##   PGSSLMODE=disable;
## - PGSSLNEGOTIATION=direct beside an otherwise verifying string.
##
## Acceptances, each connecting to the server:
## - a Unix socket;
## - `sslmode=verify-full` with an `sslrootcert` file in the string, over TLS
##   (`pg_stat_ssl`), also with PGSSLMODE=disable and PGSSLROOTCERT naming a
##   file that does not exist: the string's keywords win.
## And that acceptance is real verification: the same string with a host
## name the certificate does not carry, or with another CA, is refused by
## libpq.
##
## Vacuity guard: the listener does see a connection when a target is not
## under the policy, and every environment-dependent case is accepted by the
## policy without its environment variables, so each refusal comes from what
## libpq would have taken from the environment.
##
## Falsifying mutations, each run by this program in a child process of its
## own (src/faststreams_pg/private/test_switches.nim):
## - `FASTSTREAMS_PG_TEST_VERIFIED_TLS=ignore_env` judges the string without
##   the environment: it accepts the string without a host that PGHOST, under
##   PGSSLMODE=disable, would have sent in plain text over TCP, and the other
##   environment cases with it; the refusals that need no environment still
##   pass;
## - `FASTSTREAMS_PG_TEST_VERIFIED_TLS=skip` skips the policy: every refusal
##   fails, while every acceptance still passes.
##
## Stand-ins: the listener, which accepts TCP connections and closes them, is
## there only to count connection attempts. The servers are real.

import std/[asyncdispatch, asyncnet, exitprocs, nativesockets, net, os,
            strutils, tables, unittest]
import faststreams_pg/asyncdispatch
import faststreams_pg/private/test_switches
import ../harness, ../harness/tls, ../helpers/faults

type Verdict = object
  connected: bool
  ssl: string         ## pg_stat_ssl of the backend, when connected
  refusedBefore: bool ## refused by the policy, before connecting
  message: string

var listenerAccepts = 0

proc countingListener(): (AsyncSocket, int) =
  let s = newAsyncSocket()
  s.setSockOpt(OptReuseAddr, true)
  s.bindAddr(Port(0), "127.0.0.1")
  s.listen()
  (s, int(s.getLocalAddr()[1]))

proc serve(s: AsyncSocket) {.async.} =
  while true:
    let c = await s.accept()
    inc listenerAccepts
    c.close()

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

proc attempt(conninfo: string; env: openArray[(string, string)] = [];
             underPolicy = true): Verdict =
  ## A session connection through a target that requires verified TLS
  ## (unless `underPolicy` is false), with `env` set while it opens.
  withEnv(env):
    let rt = newRotatingTarget(conninfo)
    rt.requireVerifiedTls = underPolicy
    try:
      let c = waitFor rt.connect(session, timeoutMs = 5000)
      try:
        result.connected = true
        let r = waitFor c.query(statement(
            "SELECT ssl::text FROM pg_stat_ssl WHERE pid = pg_backend_pid()"))
        result.ssl = if r.rows.len > 0: r.rows[0].values[0].get("") else: ""
      finally:
        c.close()
    except VerifiedTlsError as e:
      result.refusedBefore = "refused before connecting" in e.msg
      result.message = e.msg
    except CatchableError as e:
      result.message = "not connected: " & e.msg.splitLines()[0]
  # Let the listener take any connection that reached it.
  waitFor sleepAsync(50)

proc describe(v: Verdict): string =
  if v.connected: "connected, ssl=" & v.ssl
  elif v.refusedBefore: v.message
  else: v.message & " (" & $listenerAccepts & " connections at the listener)"

type Refusal = tuple
  name: string ## the test's name, after "refuses "
  conninfo: string
  env: seq[(string, string)]
  reason: string ## what the refusal's reason must name

proc listenerRefusals(toListener, caCert: string): seq[Refusal] =
  ## The refusals over TCP, which point at the test's listener.
  @[(name: "sslmode=disable", conninfo: toListener & " sslmode=disable",
     env: newSeq[(string, string)](), reason: "this one has sslmode=disable"),
    (name: "sslmode=require, which does not verify",
     conninfo: toListener & " sslmode=require", env: @[],
     reason: "this one has sslmode=require"),
    (name: "verify-full without sslrootcert",
     conninfo: toListener & " sslmode=verify-full", env: @[],
     reason: "(sslrootcert); this one names none"),
    (name: "verify-ca, which does not check the name",
     conninfo: toListener & " sslmode=verify-ca sslrootcert=" &
       quoteConnValue(caCert), env: @[],
           reason: "this one has sslmode=verify-ca"),
    (name: "sslrootcert=system",
     conninfo: toListener & " sslmode=verify-full sslrootcert=system", env: @[],
     reason: "(sslrootcert=system)"),
    (name: "sslmode and sslrootcert only from the environment",
     conninfo: toListener,
     env: @[("PGSSLMODE", "verify-full"), ("PGSSLROOTCERT", caCert)],
     reason: "this one has sslmode=(unset)")]

proc serverRefusals(c: PgCluster; verifying, serviceFile: string): seq[Refusal] =
  ## The refusals that the environment or a service file decides, each of
  ## which would reach cluster `c` if it were let through.
  let hostless = "dbname=postgres user=postgres"
  let socketDir = "host=" & c.socketDir & " port=" & $c.port &
                  " dbname=postgres user=postgres"
  @[(name: "a service named in the string",
     conninfo: "service=app dbname=postgres",
     env: @[("PGSERVICEFILE", serviceFile)],
         reason: "names a service (service=)"),
    (name: "a string without a host under PGSERVICE", conninfo: hostless,
     env: @[("PGSERVICE", "app"), ("PGSERVICEFILE", serviceFile)],
     reason: "PGSERVICE is set"),
    (name: "a socket-directory string under PGSERVICEFILE", conninfo: socketDir,
     env: @[("PGSERVICEFILE", serviceFile)], reason: "PGSERVICEFILE is set"),
    # libpq 17 cannot parse the keyword; libpq 18 parses it as a service.
    (name: "the servicefile= keyword",
     conninfo: "servicefile=" & quoteConnValue(serviceFile) & " service=app",
     env: newSeq[(string, string)](), reason: "servicefile"),
    (name: "a socket-directory string that PGHOSTADDR sends over TCP",
     conninfo: socketDir, env: @[("PGHOSTADDR", "127.0.0.1"), ("PGPORT", $c.port),
                                 ("PGSSLMODE", "disable")],
     reason: "this one has sslmode=(unset)"),
    (name: "a string without a host that PGHOST sends over TCP",
     conninfo: hostless,
     env: @[("PGHOST", "127.0.0.1"), ("PGPORT", $c.port), ("PGSSLMODE",
         "disable")],
     reason: "this one has sslmode=(unset)"),
    (name: "PGSSLNEGOTIATION=direct", conninfo: verifying,
     env: @[("PGSSLNEGOTIATION", "direct")],
     reason: "PGSSLNEGOTIATION=direct is set")]

const
  environmentCases = [
    "a string without a host under PGSERVICE",
    "a socket-directory string under PGSERVICEFILE",
    "a socket-directory string that PGHOSTADDR sends over TCP",
    "a string without a host that PGHOST sends over TCP",
    "PGSSLNEGOTIATION=direct"]
  nonEnvironmentServerCases = ["a service named in the string",
                               "the servicefile= keyword"]
  acceptances = [
    "accepts a Unix socket, and connects",
    "accepts verify-full with sslrootcert in the string, over TLS",
    "accepts it whatever PGSSLMODE and PGSSLROOTCERT say"]
  majors = [16, 17]

proc pm(major: int): string = "PostgreSQL " & $major & ": "

proc refusalTest(name: string): string =
  "refuses " & name & " before anything is sent"

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @majors
cfg.bouncers = @[]
var h = startHarness(cfg)
var listenerNames: seq[string]
try:
  let (listener, listenerPort) = countingListener()
  asyncCheck serve(listener)
  let toListener = "host=127.0.0.1 port=" & $listenerPort &
                   " dbname=postgres user=postgres connect_timeout=5"
  let files = h.runDir / "policy"
  createDir(files)
  let otherCa = createTestCa(files / "other-ca")

  suite "test_verified_tls_policy_refusals: over TCP, nothing is sent":
    test "the listener counts a connection that is not under the policy (vacuity)":
      listenerAccepts = 0
      discard attempt(toListener & " sslmode=disable", underPolicy = false)
      check listenerAccepts == 1
    for r in listenerRefusals(toListener, h.tls.caCert):
      listenerNames.add refusalTest(r.name)
      test refusalTest(r.name):
        listenerAccepts = 0
        let v = attempt(r.conninfo, r.env)
        checkpoint v.describe
        check v.refusedBefore
        check r.reason in v.message
        check listenerAccepts == 0

  for c in h.clusters:
    let verifying = h.target(c, tcpVerifyFull)
    let serviceFile = files / ("pg_service-" & $c.major & ".conf")
    writeFile(serviceFile, "[app]\nhost=127.0.0.1\nport=" & $c.port &
              "\ndbname=postgres\nuser=postgres\nsslmode=require\n")

    suite "test_verified_tls_policy_refusals: services and the environment, " &
        "PostgreSQL " & $c.major:
      let cases = serverRefusals(c, verifying, serviceFile)
      for r in cases:
        test pm(c.major) & "refuses " & r.name:
          let v = attempt(r.conninfo, r.env)
          checkpoint v.describe
          check v.refusedBefore
          check r.reason in v.message
          check not v.connected
      for r in cases:
        if r.name in environmentCases:
          test pm(c.major) & "without its environment the policy accepts " &
              r.name & " (vacuity)":
            check verifiedTlsProblem(r.conninfo) == ""

    suite "test_verified_tls_policy_refusals: acceptances, PostgreSQL " & $c.major:
      test pm(c.major) & acceptances[0]:
        let v = attempt(h.target(c, unixSocket))
        checkpoint v.message
        check v.connected
      test pm(c.major) & acceptances[1]:
        let v = attempt(verifying)
        checkpoint v.message
        check v.connected
        check v.ssl == "true"
      test pm(c.major) & acceptances[2]:
        let v = attempt(verifying, [("PGSSLMODE", "disable"),
                                    ("PGSSLROOTCERT", files / "missing.pem")])
        checkpoint v.message
        check v.connected
        check v.ssl == "true"
      test pm(c.major) & "libpq refuses an accepted string whose host name the " &
          "certificate does not carry":
        let wrong = verifying.replace("host=localhost",
                                      "host=not-in-the-certificate.invalid")
        check wrong != verifying
        check verifiedTlsProblem(wrong) == ""
        let v = attempt(wrong)
        checkpoint v.message
        check not v.connected and not v.refusedBefore
        check "does not match host name" in v.message
      test pm(c.major) & "libpq refuses an accepted string that names another CA":
        let other = verifying.replace(h.tls.caCert, otherCa.caCert)
        check other != verifying
        check verifiedTlsProblem(other) == ""
        let v = attempt(other)
        checkpoint v.message
        check not v.connected and not v.refusedBefore
        check "certificate verify failed" in v.message
  listener.close()
finally:
  h.stop(printLogs = getProgramResult() != 0)

proc serverTests(names: openArray[string]): seq[string] =
  ## The names of the per-server tests "refuses <name>", for every server.
  for major in majors:
    for name in names:
      result.add pm(major) & "refuses " & name

if not isChild():
  suite "test_verified_tls_policy_refusals: falsifying mutation ignore_env":
    let run = runChild({verifiedTlsSwitch: "ignore_env"})
    test "the run with FASTSTREAMS_PG_TEST_VERIFIED_TLS=ignore_env reported its tests":
      checkpoint run.report
      check run.results.len > 0
    for name in serverTests(environmentCases):
      test "killed by ignore_env: " & name:
        check run.results.hasKey(name)
        check not run.results.getOrDefault(name, true)
    for name in listenerNames & serverTests(nonEnvironmentServerCases):
      test "still passes under ignore_env: " & name:
        check run.results.getOrDefault(name, false)

  suite "test_verified_tls_policy_refusals: falsifying mutation skip":
    let run = runChild({verifiedTlsSwitch: "skip"})
    test "the run with FASTSTREAMS_PG_TEST_VERIFIED_TLS=skip reported its tests":
      checkpoint run.report
      check run.results.len > 0
    for name in listenerNames & serverTests(environmentCases) &
        serverTests(nonEnvironmentServerCases):
      test "killed by skip: " & name:
        check run.results.hasKey(name)
        check not run.results.getOrDefault(name, true)
    for major in majors:
      for name in acceptances:
        test "still passes under skip: " & pm(major) & name:
          check run.results.getOrDefault(pm(major) & name, false)
