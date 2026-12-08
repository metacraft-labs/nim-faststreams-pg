# SPDX-License-Identifier: Apache-2.0

## test_targets_redacted_in_errors_and_logs: no part of a connection
## string's secrets appears in what the library writes about the string: the
## target a connection error names, and a warm pool's log line about a
## replacement that failed (src/faststreams_pg/private/conninfo.nim).
##
## 1. THE FORMS, each masked by `redactedConnInfo` in this process: a
##    password in a keyword/value string written plainly, quoted with a space
##    in it, quoted with an escaped quote and backslash in it, and with spaces
##    around its `=`; an `sslpassword` (the passphrase of the client's key);
##    in a URI, the password of its user information, written plainly and
##    percent-encoded, and `password` and `sslpassword` as query parameters.
##    For each: no part of the secret appears, as written or as libpq decodes
##    it; the host, the port, the database and the user do; and the result
##    is a connection string that libpq reads as the original, with each
##    secret value replaced by `…`.
## 2. A STRING LIBPQ CANNOT PARSE is not shown at all: a password with an
##    unquoted space in it, an unterminated quoted password, and URIs with an
##    unclosed IPv6 bracket, with a bad percent-encoding in the password and
##    with an `&` in a password parameter.
## 3. THE LEAK CHECK: a child process of this test runs every string of 1 and
##    2 through the library, each naming a port of 127.0.0.1 that nothing
##    listens on instead, and its whole output (standard output and error)
##    must hold no part of any secret. For each string, a connection fails,
##    opened on the event loop and off it, and its error is written out in
##    full; and a warm pool with that target writes its log line about the
##    failed replacement to standard error.
##
## Vacuity guards: libpq cannot parse any string of 2, and its own message
## about each of them but the unterminated quote quotes a part of the secret,
## which is why neither the string nor that message may be shown. The leak
## check's output holds every connection error and every pool's log line,
## and for the strings of 1 they name the host, the port, the database and
## the user. The secrets are random words, drawn for each run.
##
## Falsifying mutation: with `FASTSTREAMS_PG_TEST_REDACT=password_token`
## (src/faststreams_pg/private/test_switches.nim), which masks only a
## whitespace-separated token that begins with `password=`, the program runs
## itself again, in a child process: every case of 1 and 2 fails there but
## the plainly written keyword/value password, which still passes, as do the
## vacuity guards of 2; and the leak check, run again under the same fault,
## finds secrets in the child's output.
##
## Stand-ins: none. libpq parses every string, and every connection is a real
## libpq connection that fails because nothing listens on its port.

import std/[asyncdispatch, os, sequtils, strutils, sysrand, tables, times,
            unittest]
import faststreams_pg/asyncdispatch
import faststreams_pg/private/[conninfo, libpq, test_switches]
import ../harness/ports, ../helpers/faults

const
  # What the leak scenario's child process is given: the run's secret words,
  # the port nothing listens on, and the argument that makes it run.
  wordsVar = "FASTSTREAMS_PG_TEST_SECRET_WORDS"
  portVar = "FASTSTREAMS_PG_TEST_DEAD_PORT"
  leakScenarioArg = "leak-scenario"
  wordCount = 23
  secretKeywords = ["password", "sslpassword"]

type Form = object
  name: string         ## the case, as its test names it
  conninfo: string
  secrets: seq[string] ## the secret's words: none of them may appear
  quoted: string       ## unparsable: the word libpq's message quotes, or ""

proc newWords(): seq[string] =
  ## Random words to build the secrets from, so that no text of the library
  ## or of libpq can hold one by chance.
  for _ in 1 .. wordCount:
    var bytes: array[8, byte]
    doAssert urandom(bytes)
    result.add "w" & bytes.mapIt(toHex(it).toLowerAscii).join

proc parsedForms(w: seq[string]; host: string; port: int): seq[Form] =
  ## The strings of case 1, each naming database `appdb` and user `app_user`
  ## on `host`:`port`.
  let kv = "host=" & host & " port=" & $port & " dbname=appdb user=app_user"
  let kvTail = " sslmode=disable gssencmode=disable connect_timeout=5"
  let netloc = host & ":" & $port
  let query = "sslmode=disable&gssencmode=disable&connect_timeout=5"
  @[Form(name: "a keyword/value password written plainly",
         conninfo: kv & " password=" & w[0] & kvTail, secrets: @[w[0]]),
    Form(name: "a quoted password with a space in it",
         conninfo: kv & " password='" & w[1] & " " & w[2] & "'" & kvTail,
         secrets: @[w[1], w[2]]),
    Form(name: "a quoted password with an escaped quote and backslash in it",
         conninfo: kv & " password='" & w[3] & "\\'s " & w[4] & "\\\\" & w[5] &
           "'" & kvTail, secrets: @[w[3], w[4], w[5]]),
    Form(name: "a password with spaces around its =",
         conninfo: kv & " password = " & w[6] & kvTail, secrets: @[w[6]]),
    Form(name: "an sslpassword",
         conninfo: kv & " sslpassword=" & w[7] & kvTail, secrets: @[w[7]]),
    Form(name: "the password of a URI's user information",
         conninfo: "postgresql://app_user:" & w[8] & "@" & netloc & "/appdb?" &
           query, secrets: @[w[8]]),
    Form(name: "a percent-encoded password of a URI's user information",
         conninfo: "postgres://app_user:" & w[9] & "%40" & w[10] & "%20" &
           w[11] & "@" & netloc & "/appdb?" & query,
         secrets: @[w[9], w[10], w[11]]),
    Form(name: "a URI's password parameter",
         conninfo: "postgresql://" & netloc & "/appdb?user=app_user&password=" &
           w[12] & "&" & query, secrets: @[w[12]]),
    Form(name: "a URI's sslpassword parameter",
         conninfo: "postgresql://app_user@" & netloc & "/appdb?sslpassword=" &
           w[13] & "&" & query, secrets: @[w[13]])]

proc unparsableForms(w: seq[string]; host: string; port: int): seq[Form] =
  ## The strings of case 2.
  let kv = "host=" & host & " port=" & $port & " dbname=appdb user=app_user"
  let netloc = host & ":" & $port
  @[Form(name: "a password with an unquoted space in it",
         conninfo: kv & " password=" & w[14] & " " & w[15] & " sslmode=disable",
         secrets: @[w[14], w[15]], quoted: w[15]),
    Form(name: "an unterminated quoted password",
         conninfo: kv & " sslmode=disable password='" & w[16] & " " & w[17],
         secrets: @[w[16], w[17]], quoted: ""),
    Form(name: "a URI with an unclosed IPv6 bracket",
         conninfo: "postgresql://app_user:" & w[18] & "@[::1/appdb",
         secrets: @[w[18]], quoted: w[18]),
    Form(name: "a URI with a bad percent-encoding in its password",
         conninfo: "postgresql://app_user:" & w[19] & "%zz" & w[20] & "@" &
           netloc & "/appdb", secrets: @[w[19], w[20]], quoted: w[19]),
    Form(name: "a URI with an & in its password parameter",
         conninfo: "postgresql://" & netloc & "/appdb?user=app_user&password=" &
           w[21] & "&" & w[22], secrets: @[w[21], w[22]], quoted: w[22])]

proc useful(host: string; port: int): seq[string] =
  ## What a parsed string's redaction must show.
  @["host=" & host, "port=" & $port, "dbname=appdb", "user=app_user"]

proc libpqError(conninfo: string): string =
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

proc withSecretsMasked(opts: seq[(string, string)]): seq[(string, string)] =
  ## `opts` with each secret value replaced by the mask.
  opts.mapIt((if it[0] in secretKeywords: (it[0], Masked) else: it))

proc leaks(output: string; forms: seq[Form]): seq[string] =
  ## The secret words of `forms` that appear in `output`.
  for f in forms:
    for word in f.secrets:
      if word in output: result.add word

# The leak scenario, run by a child process (case 3).

proc pump(cond: proc (): bool; seconds: float) =
  let deadline = epochTime() + seconds
  while not cond() and epochTime() < deadline:
    poll(10)

proc leakScenario(forms: seq[Form]) =
  ## Every string through a failed connection on the loop and off it, and
  ## through a warm pool's refill; every error written out (module header).
  for i, f in forms:
    for offLoop in [false, true]:
      let mode = if offLoop: "off the loop" else: "on the loop"
      try:
        let c = waitFor connectPg(f.conninfo, session, timeoutMs = 5000,
                                  offLoop = offLoop)
        c.close()
        echo "form ", i, " ", mode, ": connected"
      except PgConnectionError as e:
        echo "form ", i, " ", mode, ": ", e.msg
    # One failed replacement: the pool's sleeper never completes, so the
    # refill makes a single attempt and writes a single line.
    var failures = 0
    let p = newPgPool("leak-check-" & $i, f.conninfo, session, maxSize = 1,
                      warm = true)
    p.sleeper = proc (ms: int): Future[void] {.gcsafe.} =
      inc failures
      newFuture[void]("leak-check.never")
    p.refill()
    pump(proc (): bool = failures > 0, 5.0)
    p.close()
    if failures == 0: echo "form ", i, ": the pool made no attempt"

recordResultsIfChild()

let words = if existsEnv(wordsVar): getEnv(wordsVar).split(',') else: newWords()

if paramCount() >= 1 and paramStr(1) == leakScenarioArg:
  let port = parseInt(getEnv(portVar))
  leakScenario(parsedForms(words, "127.0.0.1", port) &
               unparsableForms(words, "127.0.0.1", port))
else:
  # The strings of cases 1 and 2 name a server that is never contacted.
  let host = "db.example.com"
  let port = 6432
  let parsed = parsedForms(words, host, port)
  let unparsable = unparsableForms(words, host, port)

  suite "test_targets_redacted_in_errors_and_logs: the forms":
    for f in parsed:
      test "the forms: " & f.name:
        let shown = redactedConnInfo(f.conninfo)
        check shown.isSome
        let text = shown.get("")
        checkpoint text
        check leaks(text, @[f]).len == 0
        for part in useful(host, port):
          check part in text
        check parseConnInfo(text) == withSecretsMasked(parseConnInfo(f.conninfo))

  suite "test_targets_redacted_in_errors_and_logs: strings libpq cannot parse":
    for f in unparsable:
      test "vacuity: libpq cannot parse " & f.name:
        let message = libpqError(f.conninfo)
        checkpoint message
        check message.len > 0
        if f.quoted.len > 0: check f.quoted in message
      test "not shown at all: " & f.name:
        let shown = redactedConnInfo(f.conninfo)
        checkpoint shown.get("")
        check shown.isNone

  if not isChild():
    let deadPort = pickPort()
    let leakForms = parsedForms(words, "127.0.0.1", deadPort) &
                    unparsableForms(words, "127.0.0.1", deadPort)
    let childEnv = {wordsVar: words.join(","), portVar: $deadPort}

    proc lineOf(run: ChildRun; prefix: string): string =
      ## The child's output line that begins with `prefix`; "" when none
      ## does.
      for line in run.output.splitLines:
        if line.startsWith(prefix): return line

    suite "test_targets_redacted_in_errors_and_logs: THE LEAK CHECK (in a child process)":
      let run = runChild(childEnv, [leakScenarioArg])
      let parsedCount = parsedForms(words, "", 0).len
      test "the child wrote out every failed connection and every pool's line":
        checkpoint run.report
        check run.exitCode == 0
        for i, f in leakForms:
          for mode in ["on the loop", "off the loop"]:
            let line = run.lineOf("form " & $i & " " & mode & ": ")
            check line.len > 0
            if i < parsedCount:
              check "cannot connect to PostgreSQL (" in line
            else:
              check "cannot parse the connection string" in line
          check run.lineOf("faststreams_pg: pool leak-check-" & $i &
                           ": a replacement connection failed").len > 0
      test "vacuity: for a parsed string they name the host, port, database and user":
        for i in 0 ..< parsedCount:
          for line in [run.lineOf("form " & $i & " on the loop: "),
                       run.lineOf("form " & $i & " off the loop: "),
                       run.lineOf("faststreams_pg: pool leak-check-" & $i & ": ")]:
            checkpoint line
            for part in useful("127.0.0.1", deadPort):
              check part in line
      test "THE LEAK CHECK: no part of any secret in the child's output":
        let found = leaks(run.output, leakForms)
        checkpoint $found.len & " secret words found"
        check found.len == 0

    suite "test_targets_redacted_in_errors_and_logs: falsifying mutation password_token":
      let unitRun = runChild({redactSwitch: "password_token"})
      test "the run with FASTSTREAMS_PG_TEST_REDACT=password_token reported its tests":
        checkpoint unitRun.report
        check unitRun.results.len == parsed.len + 2 * unparsable.len
      for f in parsed:
        let name = "the forms: " & f.name
        if f.name == parsed[0].name:
          test "still passes under password_token: " & name:
            check unitRun.results.getOrDefault(name, false)
        else:
          test "killed by password_token: " & name:
            check unitRun.results.hasKey(name)
            check not unitRun.results.getOrDefault(name, true)
      for f in unparsable:
        test "still passes under password_token: vacuity: libpq cannot parse " & f.name:
          check unitRun.results.getOrDefault("vacuity: libpq cannot parse " &
                                             f.name, false)
        test "killed by password_token: not shown at all: " & f.name:
          let name = "not shown at all: " & f.name
          check unitRun.results.hasKey(name)
          check not unitRun.results.getOrDefault(name, true)
      let leakRun = runChild(@childEnv & @[(redactSwitch, "password_token")],
                             [leakScenarioArg])
      test "killed by password_token: THE LEAK CHECK":
        checkpoint leakRun.report
        check leaks(leakRun.output, leakForms).len > 0
