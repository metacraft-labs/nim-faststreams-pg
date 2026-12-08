# SPDX-License-Identifier: Apache-2.0

## test_verified_tls_policy_refusals: a target that requires verified TLS
## (src/faststreams_pg/core/verified_tls.nim) is refused before anything is sent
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
## Refusals, each "refused before connecting" (a `PgConnectionError`), with
## a reason that names what is wrong:
## - over TCP: `sslmode=disable`, `sslmode=require` (encrypted, not
##   verified), `verify-full` without `sslrootcert`, `verify-ca` (the name is
##   not checked), `sslrootcert=system`, and `sslmode` and `sslrootcert`
##   given only by PGSSLMODE and PGSSLROOTCERT. These point at a listener of
##   this test, which must see no connection at all: nothing was sent;
## - a service: named in the string (`service=`), named by PGSERVICE for a
##   string without a host, PGSERVICEFILE set for a string that names a
##   socket directory, and libpq 18's `servicefile=` keyword: libpq 17 cannot
##   parse it, and the policy refuses the string as one that "could not be
##   parsed"; libpq 18 parses it, and the policy names the service;
## - a string that names only a socket directory, sent over TCP by
##   PGHOSTADDR, and a string without a host, sent over TCP by PGHOST, with
##   PGSSLMODE=disable;
## - PGSSLNEGOTIATION=direct beside an otherwise verifying string;
## - STRINGS LIBPQ CANNOT PARSE, each carrying random secret words, the way a
##   mistyped or badly re-resolved credential does: a password with an
##   unquoted space in it, one whose second word reads as a keyword, an
##   unterminated quoted password, and URIs with an unclosed IPv6 bracket,
##   with a bad percent-encoding in the password and with an `&` in a
##   password parameter. Each is refused as one that "could not be parsed",
##   and neither the refusal nor `verifiedTlsProblem` holds any of its
##   secret words.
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
## THE LEAK CHECK: a child process of this test runs every string libpq
## cannot parse through each path by which the policy's refusal leaves the
## library: a rotating target's `connect`, a pool's `start` and an on-demand
## pool's `acquire`, whose errors it writes out in full, and a warm pool's
## refill, which writes its own line about the failed replacement to
## standard error. The child's whole output (standard output and error) must
## hold none of the secret words.
##
## Vacuity guard: the listener does see a connection when a target is not
## under the policy, and every environment-dependent case is accepted by the
## policy without its environment variables, so each refusal comes from what
## libpq would have taken from the environment. libpq cannot parse any of the
## strings above, and its own message about each of them but the
## unterminated quote quotes a secret word, so a refusal that repeated it
## would leak. The leak check's output holds every refusal and every pool's
## line.
##
## Falsifying mutations, each run by this program in a child process of its
## own (src/faststreams_pg/private/test_switches.nim):
## - `FASTSTREAMS_PG_TEST_VERIFIED_TLS=ignore_env` judges the string without
##   the environment: it accepts the string without a host that PGHOST, under
##   PGSSLMODE=disable, would have sent in plain text over TCP, and the other
##   environment cases with it; the refusals that need no environment still
##   pass;
## - `FASTSTREAMS_PG_TEST_VERIFIED_TLS=skip` skips the policy: every refusal
##   fails, while every acceptance still passes;
## - `FASTSTREAMS_PG_TEST_VERIFIED_TLS=libpq_message` adds libpq's own
##   message to the refusal of a string libpq cannot parse: the refusals of
##   the strings whose message quotes a secret word fail, the unterminated
##   quote and every other refusal still pass, and the leak check, run again
##   under the same fault, finds secret words in the child's output.
##
## Stand-ins: the listener, which accepts TCP connections and closes them, is
## there only to count connection attempts. The servers are real.

import std/[asyncdispatch, asyncnet, exitprocs, nativesockets, net, os,
            sequtils, strutils, sysrand, tables, unittest]
import faststreams_pg/asyncdispatch
import faststreams_pg/private/[libpq, test_switches]
import ../harness, ../harness/ports, ../harness/tls, ../helpers/faults

const
  unparsableReason = "the connection string could not be parsed"
    ## what the refusal of a string libpq cannot parse says
  # What the leak scenario's child process is given: the run's secret words,
  # a port nothing listens on, and the argument that makes it run.
  wordsVar = "FASTSTREAMS_PG_TEST_SECRET_WORDS"
  portVar = "FASTSTREAMS_PG_TEST_DEAD_PORT"
  leakScenarioArg = "leak-scenario"
  wordCount = 12

type Unparsable = object
  ## A connection string libpq cannot parse, carrying secret words.
  name: string         ## the case, as its tests name it
  conninfo: string
  secrets: seq[string] ## the secret's words: none of them may appear
  quoted: string       ## the word libpq's own message quotes, or ""

proc newWords(): seq[string] =
  ## Random words to build the secrets from, so that no text of the library
  ## or of libpq can hold one by chance.
  for _ in 1 .. wordCount:
    var bytes: array[8, byte]
    doAssert urandom(bytes)
    result.add "w" & bytes.mapIt(toHex(it).toLowerAscii).join

proc unparsableForms(w: seq[string]; port: int): seq[Unparsable] =
  ## The strings libpq cannot parse, each naming 127.0.0.1:`port` where it
  ## names a server at all.
  let kv = "host=127.0.0.1 port=" & $port & " dbname=postgres user=postgres"
  let netloc = "127.0.0.1:" & $port
  @[Unparsable(name: "a password with an unquoted space in it",
               conninfo: kv & " password=" & w[0] & " " & w[1] &
                 " sslmode=verify-full", secrets: @[w[0], w[1]], quoted: w[1]),
    Unparsable(name: "a password whose second word reads as a keyword",
               conninfo: kv & " password=" & w[2] & " " & w[3] & "=" & w[4],
               secrets: @[w[2], w[3], w[4]], quoted: w[3]),
    Unparsable(name: "an unterminated quoted password",
               conninfo: kv & " sslmode=verify-full password='" & w[5] & " " &
                 w[6], secrets: @[w[5], w[6]], quoted: ""),
    Unparsable(name: "a URI with an unclosed IPv6 bracket",
               conninfo: "postgresql://postgres:" & w[7] & "@[::1/postgres",
               secrets: @[w[7]], quoted: w[7]),
    Unparsable(name: "a URI with a bad percent-encoding in its password",
               conninfo: "postgresql://postgres:" & w[8] & "%zz" & w[9] & "@" &
                 netloc & "/postgres", secrets: @[w[8], w[9]], quoted: w[8]),
    Unparsable(name: "a URI with an & in its password parameter",
               conninfo: "postgresql://" & netloc &
                 "/postgres?user=postgres&password=" & w[10] & "&" & w[11],
               secrets: @[w[10], w[11]], quoted: w[11])]

proc libpqMessage(conninfo: string): string =
  ## libpq's own message about a string it cannot parse; "" when it parses
  ## it.
  var err: cstring = nil
  let opts = PQconninfoParse(conninfo.cstring, addr err)
  if opts != nil:
    PQconninfoFree(opts)
    return ""
  if err == nil: return "(no message)"
  result = $err
  PQfreemem(err)

proc leaks(output: string; forms: openArray[Unparsable]): seq[string] =
  ## The secret words of `forms` that appear in `output`.
  for f in forms:
    for word in f.secrets:
      if word in output: result.add word

proc unparsableTest(f: Unparsable): string =
  "refuses " & f.name & " before anything is sent, quoting none of it"

proc leakScenario(forms: seq[Unparsable]) =
  ## The leak check's child (module header): every string through each path
  ## by which the policy's refusal leaves the library, every error written
  ## out in full.
  for i, f in forms:
    let rt = newRotatingTarget(f.conninfo)
    rt.requireVerifiedTls = true
    try:
      let c = waitFor rt.connect(session, timeoutMs = 5000)
      c.close()
      echo "form ", i, " connect: connected"
    except CatchableError as e:
      echo "form ", i, " connect: ", e.msg
    let started = newPgPool("policy-start-" & $i, f.conninfo, session)
    started.rotation.requireVerifiedTls = true
    try:
      waitFor started.start()
      echo "form ", i, " start: passed"
    except CatchableError as e:
      echo "form ", i, " start (", e.name, "): ", e.msg
    let onDemand = newPgPool("policy-acquire-" & $i, f.conninfo, session)
    onDemand.rotation.requireVerifiedTls = true
    onDemand.started = true # skips the self-test: acquire is under test here
    try:
      let c = waitFor onDemand.acquire()
      onDemand.release(c)
      echo "form ", i, " acquire: connected"
    except CatchableError as e:
      echo "form ", i, " acquire: ", e.msg
    # One failed replacement: the pool's sleeper never completes, so the
    # refill makes a single attempt and writes a single line. The guard's
    # timer bounds the wait and keeps the dispatcher from running dry.
    var failures = 0
    let warm = newPgPool("policy-refill-" & $i, f.conninfo, session,
                         maxSize = 1, warm = true)
    warm.rotation.requireVerifiedTls = true
    warm.sleeper = proc (ms: int): Future[void] {.gcsafe.} =
      inc failures
      newFuture[void]("policy-leak.never")
    warm.refill()
    let guard = sleepAsync(5000)
    while failures == 0 and not guard.finished:
      poll(10)
    warm.close()
    if failures == 0: echo "form ", i, ": the warm pool made no attempt"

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
    except PgConnectionError as e:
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
  # libpq 17 cannot parse the servicefile= keyword, and the policy refuses
  # the string as unparsable, without libpq's message (which names the
  # keyword); libpq 18 parses it, and the policy names the service, the
  # string's `service=` first.
  let viaKeyword = "servicefile=" & quoteConnValue(serviceFile) & " service=app"
  let viaKeywordReason = if libpqMessage(viaKeyword).len > 0: unparsableReason
                         else: "names a service ("
  @[(name: "a service named in the string",
     conninfo: "service=app dbname=postgres",
     env: @[("PGSERVICEFILE", serviceFile)],
         reason: "names a service (service=)"),
    (name: "a string without a host under PGSERVICE", conninfo: hostless,
     env: @[("PGSERVICE", "app"), ("PGSERVICEFILE", serviceFile)],
     reason: "PGSERVICE is set"),
    (name: "a socket-directory string under PGSERVICEFILE", conninfo: socketDir,
     env: @[("PGSERVICEFILE", serviceFile)], reason: "PGSERVICEFILE is set"),
    (name: "the servicefile= keyword", conninfo: viaKeyword,
     env: newSeq[(string, string)](), reason: viaKeywordReason),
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

let words = if existsEnv(wordsVar): getEnv(wordsVar).split(',') else: newWords()

if paramCount() >= 1 and paramStr(1) == leakScenarioArg:
  # The leak check's child: no servers, no tests, only the output.
  leakScenario(unparsableForms(words, parseInt(getEnv(portVar))))
  quit(QuitSuccess)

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

  suite "test_verified_tls_policy_refusals: strings libpq cannot parse, quoted nowhere":
    for f in unparsableForms(words, listenerPort):
      test "vacuity: libpq cannot parse " & f.name:
        let message = libpqMessage(f.conninfo)
        checkpoint message
        check message.len > 0
        if f.quoted.len > 0: check f.quoted in message
      test unparsableTest(f):
        listenerAccepts = 0
        let v = attempt(f.conninfo)
        checkpoint v.describe
        check v.refusedBefore
        check unparsableReason in v.message
        check leaks(v.message, [f]).len == 0
        let problem = verifiedTlsProblem(f.conninfo)
        checkpoint problem
        check problem.startsWith(unparsableReason)
        check leaks(problem, [f]).len == 0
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
  # The names of the refusals of strings libpq cannot parse, which do not
  # depend on the port they name.
  let unparsableNames = unparsableForms(words, 0).mapIt(unparsableTest(it))

  suite "test_verified_tls_policy_refusals: falsifying mutation ignore_env":
    let run = runChild({verifiedTlsSwitch: "ignore_env"})
    test "the run with FASTSTREAMS_PG_TEST_VERIFIED_TLS=ignore_env reported its tests":
      checkpoint run.report
      check run.results.len > 0
    for name in serverTests(environmentCases):
      test "killed by ignore_env: " & name:
        check run.results.hasKey(name)
        check not run.results.getOrDefault(name, true)
    for name in listenerNames & unparsableNames &
        serverTests(nonEnvironmentServerCases):
      test "still passes under ignore_env: " & name:
        check run.results.getOrDefault(name, false)

  suite "test_verified_tls_policy_refusals: falsifying mutation skip":
    let run = runChild({verifiedTlsSwitch: "skip"})
    test "the run with FASTSTREAMS_PG_TEST_VERIFIED_TLS=skip reported its tests":
      checkpoint run.report
      check run.results.len > 0
    for name in listenerNames & unparsableNames &
        serverTests(environmentCases) & serverTests(nonEnvironmentServerCases):
      test "killed by skip: " & name:
        check run.results.hasKey(name)
        check not run.results.getOrDefault(name, true)
    for major in majors:
      for name in acceptances:
        test "still passes under skip: " & pm(major) & name:
          check run.results.getOrDefault(pm(major) & name, false)

  # The leak check (module header), and the fault that quotes libpq's
  # message.
  let deadPort = pickPort()
  let leakForms = unparsableForms(words, deadPort)
  let childEnv = {wordsVar: words.join(","), portVar: $deadPort}

  proc lineOf(run: ChildRun; prefix: string): string =
    ## The child's output line that begins with `prefix`; "" when none
    ## does.
    for line in run.output.splitLines:
      if line.startsWith(prefix): return line

  suite "test_verified_tls_policy_refusals: THE LEAK CHECK (in a child process)":
    let run = runChild(childEnv, [leakScenarioArg])
    test "the child wrote out every refusal and every pool's line":
      checkpoint run.report
      check run.exitCode == 0
      for i in 0 ..< leakForms.len:
        for path in ["connect: ", "start (", "acquire: "]:
          let line = run.lineOf("form " & $i & " " & path)
          checkpoint "form " & $i & " " & path & line
          check ("refused before connecting: " & unparsableReason) in line
        let logged = run.lineOf("faststreams_pg: pool policy-refill-" & $i &
                                ": a replacement connection failed (")
        check ("refused before connecting: " & unparsableReason) in logged
    test "THE LEAK CHECK: no part of any secret in the child's output":
      let found = leaks(run.output, leakForms)
      checkpoint $found.len & " secret words found"
      check found.len == 0

  suite "test_verified_tls_policy_refusals: falsifying mutation libpq_message":
    let run = runChild({verifiedTlsSwitch: "libpq_message"})
    test "the run with FASTSTREAMS_PG_TEST_VERIFIED_TLS=libpq_message reported its tests":
      checkpoint run.report
      check run.results.len > 0
    for f in unparsableForms(words, 0):
      if f.quoted.len > 0:
        test "killed by libpq_message: " & unparsableTest(f):
          check run.results.hasKey(unparsableTest(f))
          check not run.results.getOrDefault(unparsableTest(f), true)
      else:
        # libpq's message about an unterminated quote quotes nothing.
        test "still passes under libpq_message: " & unparsableTest(f):
          check run.results.getOrDefault(unparsableTest(f), false)
    for name in listenerNames & serverTests(environmentCases) &
        serverTests(nonEnvironmentServerCases):
      test "still passes under libpq_message: " & name:
        check run.results.getOrDefault(name, false)
    let leakRun = runChild(@childEnv & @[(verifiedTlsSwitch, "libpq_message")],
                           [leakScenarioArg])
    test "killed by libpq_message: THE LEAK CHECK":
      checkpoint $leaks(leakRun.output, leakForms).len & " secret words found"
      check leakRun.exitCode == 0
      check leaks(leakRun.output, leakForms).len > 0
