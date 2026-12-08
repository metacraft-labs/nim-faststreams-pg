# SPDX-License-Identifier: Apache-2.0

## test_credential_reresolution_retries_once: a pool whose credential is
## rotated outside the process follows the rotation by asking its
## `reresolve` callback once when a new connection's password is refused,
## and connecting once more (src/faststreams_pg/core/rotating_target.nim).
##
## A password can be refused by two servers, and they word the refusal
## differently, so the cases run against both, on PostgreSQL 16 and 17:
## - PostgreSQL itself, which requires a SCRAM password of the role
##   `app_user` (rules this test puts at the top of `pg_hba.conf`) and
##   refuses a wrong one with "password authentication failed";
## - PgBouncer, in transaction pooling with prepared-statement tracking,
##   the deployment the `txPrepared` profile is made for, which checks the
##   password of `pool_user` with SCRAM-SHA-256 against its auth file
##   (a harness instance with `auth = scramAuth`) and refuses a wrong one
##   itself, with "SASL authentication failed". PostgreSQL trusts PgBouncer's
##   own connections over its Unix socket, so PgBouncer's check is the only
##   one on that path.
##
## A rotation is made the way an operator makes one: the password is changed
## where it is checked (the role in PostgreSQL, the auth file of PgBouncer,
## which is then reloaded), and the application's own record of it, which
## the pool's `reresolve` callback reads, names the new one. The pool is not
## told. Then, against PostgreSQL:
## 1. after a rotation, a new pool connection succeeds by one retry with the
##    re-resolved credential, which becomes the pool's target: the next new
##    connection needs no retry;
## 2. a second rotation is followed the same way;
## 3. THE BOUND: when the server refuses the re-resolved credential too, the
##    connection fails after exactly one retry: it never loops;
## 4. THE TRIGGER: a connection that fails for another reason (a server that
##    cannot be reached) is not retried, though `reresolve` would answer;
## 5. a pool STARTED inside a rotation (its configured credential already
##    refused) passes its self-test through re-resolution and then reads by
##    one retry;
## 6. a target that requires verified TLS judges the re-resolved connection
##    string by that policy too, and refuses it before connecting;
## 7. pools that require verified TLS, whose configured credential the
##    server refuses, and whose `reresolve` answers a string libpq cannot
##    parse: the application's record holds a password with a space in it
##    and writes it into the string unquoted, and libpq's own message about
##    such a string quotes the word after the space. The policy refuses the
##    string, as one that "could not be parsed", when the pool starts, when
##    an on-demand pool opens a connection for `acquire`, and when a warm
##    pool's refill opens a replacement and writes its line about the
##    failure to standard error;
## 8. pools that require verified TLS and whose configured string the policy
##    refuses: one over TCP without TLS, holding the role's password, and one
##    libpq cannot parse (a password with an unquoted space in it). Each
##    fails its self-test when it starts: `start` raises `PgPoolRefused`
##    with the policy's reason, the pool records that reason, and every
##    `acquire` after it is refused (`PgPoolRefused`) with it, before anything
##    is sent: the pool opens no connection;
## 9. the same for a pool that requires verified TLS, whose configured string
##    the policy accepts but whose credential the server refuses, and whose
##    `reresolve` answers case 8's string without TLS: the policy refuses the
##    re-resolved string, so the pool retries nothing and adopts nothing,
##    and it refuses every `acquire` with the policy's reason.
## And through PgBouncer, with a `txPrepared` pool: case 1 and the bound of
## case 3, PgBouncer's own refusal being what the pool recognizes.
##
## THE LEAK CHECK: the cases run in a child process of this test, whose whole
## output (standard output and error: the library's errors, and every
## refusal written out in full, case 7's from `start`, `acquire` and the
## refill, and cases 8's and 9's from `start` and from every `acquire`,
## included) must hold none of the passwords the run used. Cases 8 and 9
## also check, each for itself, that no password of the run is in `start`'s
## error, in the reason the pool records or in any refusal of `acquire`.
##
## Vacuity guard: before each read, the server refuses the credential the
## pool holds, so the read needed the rotated one; and the pool's idle
## connections are closed first, so each read opens a new connection.
## Through PgBouncer, the refusal is checked by its message, not by the
## library's classifier: it says "SASL authentication failed" and not
## "password authentication failed", so only the classifier's SCRAM branch
## can recognize it. The leak check holds the run's passwords and the full
## messages of its refusals: case 7's refusal from each of its three paths,
## and every refusal of cases 8 and 9, are in the child's output. In case 7
## the configured string passes the policy and the server refuses its
## credential, so each refusal is that of the re-resolved string, which
## libpq cannot parse. In case 8 a pool of the string without TLS starts and
## reads when it is not under the policy, so it is the policy that refuses
## it. In case 9 the policy accepts the configured string and the server
## refuses its credential, so the self-test asks `reresolve`, and the
## re-resolved string connects when it is not under the policy.
##
## Falsifying mutations, each run in a child process
## (src/faststreams_pg/private/test_switches.nim,
## `FASTSTREAMS_PG_TEST_RERESOLVE`), each asserted together with the
## vacuity guard of the case it must break: `no_retry` and `stale` (retrying
## with the refused credential) fail case 1, directly and through PgBouncer;
## `unbounded` retries case 3 more than once, which the bound catches;
## `widen` (any failed connection, 08001, taken for a refused password)
## retries the unreachable server of case 4; `selftest_bypass` (the
## self-test's first connection made without re-resolution) leaves the pool
## of case 5 refusing to start; `no_sasl` (PgBouncer's SCRAM refusal not
## recognized) fails case 1 through PgBouncer while every case against
## PostgreSQL still passes, which shows that only the PgBouncer cases guard
## that branch; `echo_candidate` (the retried connection string written to
## stderr) fails the leak check. And two faults of
## `FASTSTREAMS_PG_TEST_VERIFIED_TLS`: `libpq_message` (the policy's refusal
## of a string libpq cannot parse quotes libpq's message) fails the leak
## check, and case 8, whose string libpq cannot parse then has a word of its
## password in the pool's reason, while case 7 and case 9 still pass: the
## strings are still refused. `selftest_uncaught` (the policy's refusal
## escapes the self-test: `start` raises the refusal, a `PgConnectionError`,
## the pool records no refusal, and `acquire` says only that the pool was
## not started) fails cases 8 and 9, while their vacuity guards and case 7's
## `start`, which checks only the refusal's message, still pass.
##
## Stand-ins: none. The servers are a real PostgreSQL and a real PgBouncer;
## the "unreachable server" is a port nothing listens on.

import std/[asyncdispatch, exitprocs, options, os, sequtils, strutils, sysrand,
            tables, unittest]
import faststreams_pg/asyncdispatch
import faststreams_pg/private/test_switches
import ../harness, ../harness/ports, ../helpers/faults

const
  passwordsVar = "FASTSTREAMS_PG_TEST_PASSWORDS"
  role = "app_user"      ## authenticated by PostgreSQL
  poolRole = "pool_user" ## authenticated by PgBouncer
  majors = [16, 17]
  passwordsPerMajor = 17
  testsPerMajor = 34     ## the tests `cases` runs for one server
  bouncerRefusal = "SASL authentication failed"
  serverRefusal = "password authentication failed"

  # The tests' names, after the server's prefix ("PostgreSQL 16: ").
  requiresPassword = "set-up: the server requires the role's password"
  setUp = "set-up: the pool starts and reads before any rotation"
  rotated = "vacuity: after the rotation the server refuses the pool's credential"
  case1 = "after a rotation, a new connection succeeds by one retry"
  retained = "the retried credential becomes the target: the next connection needs no retry"
  rotated2 = "vacuity: after the second rotation the server refuses the pool's credential"
  case2 = "a second rotation is followed the same way"
  rotated3 = "vacuity: after the third rotation the server refuses the pool's credential"
  refusedToo = "a credential the server refuses too is not accepted"
  bound = "THE BOUND: a refused credential is retried exactly once"
  unreachableFails = "vacuity: the unreachable server fails the connection"
  trigger = "THE TRIGGER: a failure that is not a refused password is not retried"
  refusedAtStart = "vacuity: the server refuses the configured credential when the pool starts"
  lateStart = "a pool started inside a rotation passes its self-test"
  lateRead = "and it reads, its target moved by one retry"
  policyAgain = "a re-resolved connection string is judged by the verified-TLS policy too"
  heldRefusedTls = "vacuity: the server refuses the credential of the pools under the verified-TLS policy"
  unparsableAtStart = "a re-resolved string libpq cannot parse is refused by the policy when the pool starts"
  unparsableAtAcquire = "and when an on-demand pool opens a connection for acquire"
  unparsableInRefill = "and when a warm pool's refill opens a replacement"
  refusedUnparsable = "refused before connecting: the connection string could not be parsed"
    ## how the policy's refusal of a string libpq cannot parse begins
  policyRefusesTargets = "vacuity: the verified-TLS policy refuses case 8's strings, and a pool of the one without TLS starts and reads when it is not under the policy"
  refusedTargetsAtStart = "pools whose configured string the verified-TLS policy refuses fail their self-test at start, with the policy's reason and no password"
  refusedTargetsAtAcquire = "and refuse every acquire with that reason, opening no connection"
  policyRefusesCandidate = "vacuity: the server refuses case 9's configured credential, and the policy refuses the re-resolved string, which connects when it is not under the policy"
  refusedCandidateAtStart = "a pool whose re-resolved string the verified-TLS policy refuses fails its self-test at start, with the policy's reason and no password"
  refusedCandidateAtAcquire = "and refuses every acquire with that reason, opening no connection and adopting nothing"
  viaBouncer = "through PgBouncer: "
  bouncerRefuses = "set-up: PgBouncer refuses a wrong password with its own SCRAM refusal"
  bouncerSetUp = "the txPrepared pool starts and reads before any rotation"
  bouncerRotated = "vacuity: after the rotation PgBouncer refuses the pool's credential with its SCRAM refusal"
  bouncerRotated2 = "vacuity: after the second rotation PgBouncer refuses the pool's and the recorded credential"
  bouncerRefusedToo = "a credential PgBouncer refuses too is not accepted"

type Delivery = ref object
  ## The application's record of the current password, which the pool's
  ## `reresolve` callback reads, and how to make a connection string of it.
  password: string
  prefix: string ## a connection string without the password

proc conninfo(d: Delivery; password: string): string =
  d.prefix & " password=" & quoteConnValue(password)

proc resolver(d: Delivery): Reresolver =
  ## The connection string of the recorded password, or "" when that is the
  ## one already tried.
  result = proc (tried: string): string {.gcsafe.} =
    let candidate = d.conninfo(d.password)
    if candidate == tried: "" else: candidate

proc unquotedResolver(d: Delivery): Reresolver =
  ## Like `resolver`, but writes the recorded password into the connection
  ## string without quoting it (case 7): a password with a space in it then
  ## makes a string libpq cannot parse.
  result = proc (tried: string): string {.gcsafe.} =
    let candidate = d.prefix & " password=" & d.password
    if candidate == tried: "" else: candidate

proc newPassword(): string =
  var bytes: array[16, byte]
  doAssert urandom(bytes)
  for b in bytes: result.add toHex(b).toLowerAscii

proc refused(target: string): Future[bool] {.async.} =
  ## True when the server refuses the authentication of a connection to
  ## `target`, as the library's classifier sees it.
  try:
    let c = await connectPg(target, session)
    c.close()
    return false
  except PgConnectionError as e:
    return isAuthFailure(e)

proc waitRefused(target: string): Future[bool] {.async.} =
  ## A server applies a configuration change asynchronously: until it
  ## refuses `target`, for at most 10 s.
  for _ in 0 ..< 200:
    if await refused(target): return true
    await sleepAsync(50)
  return false

proc refusal(target: string): Future[string] {.async.} =
  ## The message of the failed connection to `target`, or "" when it
  ## connected. The library's classifier plays no part in it.
  try:
    let c = await connectPg(target, txPrepared)
    c.close()
    return ""
  except PgConnectionError as e:
    return e.msg

proc waitRefusal(target, needle: string): Future[string] {.async.} =
  ## Until a connection to `target` fails with a message holding `needle`,
  ## for at most 10 s: that message, or the last one seen.
  for _ in 0 ..< 200:
    result = await refusal(target)
    if needle in result: return
    await sleepAsync(50)

proc setPassword(su: PgConnection; password: string) {.async.} =
  ## Changes the role's password without putting it into a statement's text,
  ## which the server could log.
  discard await su.query(statement("SELECT set_config('app.rotated', $1, false)",
                                   [TextOid]), [param(password)])
  discard await su.exec("DO $$BEGIN EXECUTE format('ALTER ROLE " & role &
                        " PASSWORD %L', current_setting('app.rotated')); END$$")
  discard await su.exec("RESET app.rotated")

proc readOnce(p: PgPool; user: string): Future[bool] {.async.} =
  ## One read through the pool on a new connection (the idle ones closed
  ## first), as `user`. A failure is written out in full, so the leak check
  ## reads what an operator would.
  p.close()
  try:
    let c = await p.acquire()
    try:
      let r = await c.query("SELECT current_user")
      return r.rows[0].values[0].get("") == user
    finally:
      p.release(c)
  except CatchableError as e:
    echo "read failed: ", e.msg
    return false

proc acquireFailure(p: PgPool; label: string): Future[string] {.async.} =
  ## The message of a failed `acquire`, written out in full after `label`, as
  ## `readOnce` writes its failure; "" when a connection was acquired.
  try:
    let c = await p.acquire()
    p.release(c)
    return ""
  except CatchableError as e:
    echo label, "acquire failed: ", e.msg
    return e.msg

proc secretsIn(text: string; secrets: openArray[string]): int =
  ## How many of `secrets` appear in `text`. A check of the count, rather
  ## than of each secret, cannot write a secret out when it fails.
  for s in secrets:
    if s in text: inc result

proc policyReason(conninfo: string): string =
  ## What the verified-TLS policy's refusal of `conninfo` says
  ## (`requireVerifiedTls`).
  "refused before connecting: " & verifiedTlsProblem(conninfo)

proc policyPool(name, target: string; reresolve: Reresolver = nil): PgPool =
  ## An on-demand pool of `target` that requires verified TLS (cases 8 and
  ## 9).
  result = newPgPool(name, target, session, maxSize = 2, reresolve = reresolve)
  result.rotation.requireVerifiedTls = true

proc raisedByStart(p: PgPool; label: string): ref CatchableError =
  ## What `start` raises, written out in full after `label`, as the leak
  ## check reads it; nil when the pool started.
  try:
    waitFor p.start()
  except CatchableError as e:
    echo label, "start failed (", e.name, "): ", e.msg
    return e

proc raisedByAcquire(p: PgPool; label: string): Future[
    ref CatchableError] {.async.} =
  ## What `acquire` raises, written out in full after `label`; nil when it
  ## returned a connection, which goes back to the pool at once.
  try:
    let c = await p.acquire()
    p.release(c)
  except CatchableError as e:
    echo label, "acquire refused (", e.name, "): ", e.msg
    return e

proc cases(h: Harness; c: PgCluster; pw: seq[string]) =
  ## Every case of the module header against cluster `c`, directly and
  ## through PgBouncer, with the passwords `pw`.
  let pm = "PostgreSQL " & $c.major & ": "
  let su = waitFor connectPg(h.target(c, unixSocket), session)
  discard waitFor su.exec("CREATE ROLE " & role & " LOGIN")
  discard waitFor su.exec("CREATE ROLE " & poolRole & " LOGIN")
  waitFor su.setPassword(pw[0])
  c.prependHbaRules([
    "local all " & role & " scram-sha-256",
    "host all " & role & " 127.0.0.1/32 scram-sha-256",
    "host all " & role & " ::1/128 scram-sha-256"])
  let delivery = Delivery(password: pw[0], prefix: h.target(c, tcp, user = role))
  let p = newPgPool("app", delivery.conninfo(pw[0]), session, maxSize = 4,
                    reresolve = delivery.resolver)

  suite "test_credential_reresolution_retries_once: PostgreSQL " & $c.major:
    test pm & requiresPassword:
      check waitFor waitRefused(delivery.conninfo("not-the-password"))
    test pm & setUp:
      waitFor p.start()
      check waitFor p.readOnce(role)
      check p.rotation.retries == 0

    # 1. A rotation.
    let held1 = p.rotation.target
    waitFor su.setPassword(pw[1])
    delivery.password = pw[1]
    test pm & rotated:
      check waitFor waitRefused(held1)
    test pm & case1:
      check waitFor p.readOnce(role)
      check p.rotation.retries == 1
      check p.rotation.adopted == 1
    test pm & retained:
      check waitFor p.readOnce(role)
      check p.rotation.retries == 1

    # 2. A second rotation.
    let held2 = p.rotation.target
    waitFor su.setPassword(pw[2])
    delivery.password = pw[2]
    test pm & rotated2:
      check waitFor waitRefused(held2)
    test pm & case2:
      check waitFor p.readOnce(role)
      check p.rotation.retries == 2

    # 3. THE BOUND: the re-resolved credential is refused as well.
    let before3 = p.rotation.retries
    let held3 = p.rotation.target
    waitFor su.setPassword(pw[4])
    delivery.password = pw[3]
    test pm & rotated3:
      check waitFor waitRefused(held3)
      check waitFor waitRefused(delivery.conninfo(pw[3]))
    test pm & refusedToo:
      check not waitFor p.readOnce(role)
    test pm & bound:
      check p.rotation.retries - before3 == 1

    # 4. THE TRIGGER: a failure that is not a refused password.
    let unreachable = Delivery(password: pw[2],
                               prefix: "host=127.0.0.1 port=" & $pickPort() &
                                 " dbname=postgres user=" & role &
                                 " sslmode=disable connect_timeout=5")
    let q = newPgPool("unreachable", unreachable.conninfo(pw[1]), session,
                      reresolve = unreachable.resolver)
    q.started = true # skips the self-test, which needs a reachable server; acquire is under test
    test pm & unreachableFails:
      check not waitFor q.readOnce(role)
    test pm & trigger:
      check q.rotation.retries == 0

    # 5. A pool started inside a rotation.
    waitFor su.setPassword(pw[6])
    let late = Delivery(password: pw[6], prefix: delivery.prefix)
    let configured = late.conninfo(pw[5])
    let r = newPgPool("started-late", configured, session, maxSize = 4,
                      reresolve = late.resolver)
    test pm & refusedAtStart:
      check waitFor waitRefused(configured)
    var started = false
    try:
      waitFor r.start()
      started = true
    except CatchableError as e:
      echo "start failed: ", e.msg
    test pm & lateStart:
      check started
    test pm & lateRead:
      check started and waitFor r.readOnce(role)
      check r.rotation.retries == 1

    # 6. The re-resolved string under the verified-TLS policy.
    test pm & policyAgain:
      let tls = Delivery(password: pw[6],
                         prefix: h.target(c, tcpVerifyFull, user = role))
      let plain = Delivery(password: pw[6], prefix: delivery.prefix)
      let rt = newRotatingTarget(tls.conninfo(pw[7]), plain.resolver)
      rt.requireVerifiedTls = true
      var message = ""
      try:
        let conn = waitFor rt.connect(session)
        conn.close()
      except PgConnectionError as e:
        message = e.msg
      except CatchableError as e:
        echo "not refused by the policy: ", e.msg
      check "refused before connecting" in message
      check rt.retries == 0

    # 7. A re-resolved string libpq cannot parse, under the verified-TLS
    # policy: the record's password has a space in it, written unquoted.
    let tlsPrefix = h.target(c, tcpVerifyFull, user = role)
    let heldTls = Delivery(password: pw[12], prefix: tlsPrefix).conninfo(pw[12])
    let spaced = Delivery(password: pw[13] & " " & pw[14], prefix: tlsPrefix)
    proc underPolicy(name: string; warm = false): PgPool =
      ## A pool of the held credential that requires verified TLS.
      result = newPgPool(name & "-" & $c.major, heldTls, session, maxSize = 1,
                         reresolve = spaced.unquotedResolver, warm = warm)
      result.rotation.requireVerifiedTls = true
    test pm & heldRefusedTls:
      check verifiedTlsProblem(heldTls) == ""
      check waitFor waitRefused(heldTls)
      let reresolved = unquotedResolver(spaced)(heldTls)
      check "could not be parsed" in verifiedTlsProblem(reresolved)
    let atStart = underPolicy("unparsable-at-start")
    var startError = ""
    try:
      waitFor atStart.start()
    except CatchableError as e:
      startError = e.msg
      echo pm, "start failed (", e.name, "): ", e.msg
    test pm & unparsableAtStart:
      check refusedUnparsable in startError
      check atStart.rotation.retries == 0
    let onDemand = underPolicy("unparsable-at-acquire")
    onDemand.started = true # skips the self-test, which the test above runs; acquire is under test
    test pm & unparsableAtAcquire:
      check refusedUnparsable in waitFor onDemand.acquireFailure(pm)
      check onDemand.rotation.retries == 0
    let refilling = underPolicy("unparsable-in-refill", warm = true)
    let attempted = newFuture[void]("unparsable-in-refill.attempted")
    refilling.sleeper = proc (ms: int): Future[void] {.gcsafe.} =
      # One failed replacement: this wait never ends, so the refill makes a
      # single attempt and writes a single line.
      if not attempted.finished: attempted.complete()
      newFuture[void]("unparsable-in-refill.never")
    test pm & unparsableInRefill:
      refilling.refill()
      check waitFor withTimeout(attempted, 10_000)
      check refilling.refillFailures == 1
      check refilling.rotation.retries == 0
    refilling.close()

    # 8. Pools whose configured string the verified-TLS policy refuses: one
    # over TCP without TLS, holding the role's password, and one libpq cannot
    # parse, whose password has an unquoted space in it.
    let plainText = delivery.conninfo(pw[6])
    let refusedTargets = [
      policyPool("refused-plain-text-" & $c.major, plainText),
      policyPool("refused-unparsable-" & $c.major,
                 tlsPrefix & " password=" & pw[15] & " " & pw[16])]
    test pm & policyRefusesTargets:
      check "this one has sslmode=disable" in verifiedTlsProblem(plainText)
      check "could not be parsed" in verifiedTlsProblem(
          refusedTargets[1].rotation.target)
      let notUnderPolicy = newPgPool("plain-text-" & $c.major, plainText,
                                     session, maxSize = 1)
      waitFor notUnderPolicy.start()
      check waitFor notUnderPolicy.readOnce(role)
      notUnderPolicy.close()
    let targetsAtStart = refusedTargets.mapIt(it.raisedByStart(pm & "case 8: "))
    test pm & refusedTargetsAtStart:
      for i, p in refusedTargets:
        let reason = policyReason(p.rotation.target)
        let e = targetsAtStart[i]
        check e != nil and e of PgPoolRefused
        check e != nil and reason in e.msg
        check e != nil and secretsIn(e.msg, pw) == 0
        check reason in p.refused
        check secretsIn(p.refused, pw) == 0
    test pm & refusedTargetsAtAcquire:
      for p in refusedTargets:
        let reason = policyReason(p.rotation.target)
        for attempt in 1 .. 3:
          let e = waitFor p.raisedByAcquire(pm & "case 8: ")
          check e != nil and e of PgPoolRefused
          check e != nil and reason in e.msg
          check e != nil and secretsIn(e.msg, pw) == 0
        check p.opened == 0 and p.open == 0 and p.maxHandshaking == 0
    for p in refusedTargets: p.close()

    # 9. A pool whose configured string the policy accepts, whose credential
    # the server refuses, and whose `reresolve` answers case 8's string
    # without TLS, which the policy refuses.
    let configured9 = Delivery(password: pw[7], prefix: tlsPrefix).conninfo(pw[7])
    let plain = Delivery(password: pw[6], prefix: delivery.prefix)
    let afterReresolution = policyPool("refused-after-reresolution-" &
        $c.major, configured9, plain.resolver)
    test pm & policyRefusesCandidate:
      check verifiedTlsProblem(configured9) == ""
      check waitFor waitRefused(configured9)
      let candidate = resolver(plain)(configured9)
      # Compared outside `check`, which would write both strings out.
      let sameAsCase8 = candidate == plainText
      check sameAsCase8
      check "this one has sslmode=disable" in verifiedTlsProblem(candidate)
      let conn = waitFor connectPg(candidate, session)
      check conn.isOpen
      conn.close()
    let candidateAtStart = afterReresolution.raisedByStart(pm & "case 9: ")
    test pm & refusedCandidateAtStart:
      let reason = policyReason(plainText)
      let e = candidateAtStart
      check e != nil and e of PgPoolRefused
      check e != nil and reason in e.msg
      check e != nil and secretsIn(e.msg, pw) == 0
      check reason in afterReresolution.refused
      check secretsIn(afterReresolution.refused, pw) == 0
      check afterReresolution.rotation.retries == 0
    test pm & refusedCandidateAtAcquire:
      let reason = policyReason(plainText)
      for attempt in 1 .. 3:
        let e = waitFor afterReresolution.raisedByAcquire(pm & "case 9: ")
        check e != nil and e of PgPoolRefused
        check e != nil and reason in e.msg
        check e != nil and secretsIn(e.msg, pw) == 0
      check afterReresolution.opened == 0 and afterReresolution.open == 0 and
        afterReresolution.maxHandshaking == 0
      check afterReresolution.rotation.retries == 0 and
        afterReresolution.rotation.adopted == 0
      let unchanged = afterReresolution.rotation.target == configured9
      check unchanged
    afterReresolution.close()

    # Through PgBouncer, which checks the password itself (module header).
    let bouncer = h.bouncer("scram")
    bouncer.setAuthUsers([(poolRole, pw[8])])
    let viaPool = Delivery(password: pw[8],
                           prefix: h.target(bouncer, poolDatabase(c.major), tcp,
                                            user = poolRole))
    let b = newPgPool("app-through-pgbouncer", viaPool.conninfo(pw[8]),
                      txPrepared, maxSize = 4, reresolve = viaPool.resolver)
    test pm & viaBouncer & bouncerRefuses:
      let message = waitFor waitRefusal(viaPool.conninfo("not-the-password"),
                                        bouncerRefusal)
      checkpoint message
      check bouncerRefusal in message
      check serverRefusal notin message
    test pm & viaBouncer & bouncerSetUp:
      waitFor b.start()
      check waitFor b.readOnce(poolRole)
      check b.rotation.retries == 0

    # Case 1 through PgBouncer.
    let heldB1 = b.rotation.target
    bouncer.setAuthUsers([(poolRole, pw[9])])
    viaPool.password = pw[9]
    test pm & viaBouncer & bouncerRotated:
      let message = waitFor waitRefusal(heldB1, bouncerRefusal)
      checkpoint message
      check bouncerRefusal in message
      check serverRefusal notin message
    test pm & viaBouncer & case1:
      check waitFor b.readOnce(poolRole)
      check b.rotation.retries == 1
      check b.rotation.adopted == 1
    test pm & viaBouncer & retained:
      check waitFor b.readOnce(poolRole)
      check b.rotation.retries == 1

    # The bound through PgBouncer.
    let beforeB = b.rotation.retries
    let heldB2 = b.rotation.target
    bouncer.setAuthUsers([(poolRole, pw[11])])
    viaPool.password = pw[10]
    test pm & viaBouncer & bouncerRotated2:
      check bouncerRefusal in waitFor waitRefusal(heldB2, bouncerRefusal)
      check bouncerRefusal in waitFor waitRefusal(viaPool.conninfo(pw[10]),
                                                  bouncerRefusal)
    test pm & viaBouncer & bouncerRefusedToo:
      check not waitFor b.readOnce(poolRole)
    test pm & viaBouncer & bound:
      check b.rotation.retries - beforeB == 1
    b.close()
  p.close()
  su.close()

proc scenario(passwords: seq[string]) =
  var cfg = defaultConfig()
  cfg.majors = @majors
  cfg.bouncers = @[BouncerSpec(name: "scram", maxPreparedStatements: 256,
                               auth: scramAuth)]
  var h = startHarness(cfg)
  try:
    for i, c in h.clusters:
      cases(h, c, passwords[i * passwordsPerMajor ..< (i + 1) *
          passwordsPerMajor])
  finally:
    h.stop(printLogs = getProgramResult() != 0)

recordResultsIfChild()

if isChild():
  scenario(getEnv(passwordsVar).split(','))
else:
  var passwords: seq[string]
  for _ in 1 .. majors.len * passwordsPerMajor: passwords.add newPassword()

  proc leaks(run: ChildRun): int =
    ## How many of the run's passwords appear in its output or its results.
    let all = run.output & $toSeq(run.results.keys)
    for pw in passwords:
      if pw in all: inc result

  proc killed(run: ChildRun; name: string): bool =
    ## The faulty run ran the test `name`, and it failed.
    run.results.hasKey(name) and not run.results[name]

  type Fault = object
    name: string
    mustFail: seq[string] ## the tests the fault must break
    mustPass: seq[string] ## tests that show the faulty run did run its cases
    vacuity: string       ## the vacuity guard of the case it must break

  proc faults(pm: string): seq[Fault] =
    ## The faults, and what each must do to the tests of one server.
    let direct = @[pm & case1, pm & retained, pm & case2, pm & bound,
                   pm & trigger, pm & lateStart, pm & policyAgain,
                   pm & unparsableAtStart, pm & unparsableAtAcquire,
                   pm & unparsableInRefill, pm & policyRefusesTargets,
                   pm & refusedTargetsAtStart, pm & refusedTargetsAtAcquire,
                   pm & policyRefusesCandidate, pm & refusedCandidateAtStart,
                   pm & refusedCandidateAtAcquire]
    @[Fault(name: "no_retry", mustFail: @[pm & case1, pm & viaBouncer & case1],
            mustPass: @[pm & setUp], vacuity: pm & rotated),
      Fault(name: "stale", mustFail: @[pm & case1, pm & viaBouncer & case1],
            mustPass: @[pm & setUp], vacuity: pm & rotated),
      Fault(name: "unbounded", mustFail: @[pm & bound, pm & viaBouncer & bound],
            mustPass: @[pm & case1], vacuity: pm & rotated3),
      Fault(name: "widen", mustFail: @[pm & trigger], mustPass: @[pm & case1],
            vacuity: pm & unreachableFails),
      Fault(name: "selftest_bypass", mustFail: @[pm & lateStart],
            mustPass: @[pm & setUp], vacuity: pm & refusedAtStart),
      Fault(name: "no_sasl", mustFail: @[pm & viaBouncer & case1],
            mustPass: direct, vacuity: pm & viaBouncer & bouncerRotated)]

  suite "test_credential_reresolution_retries_once (in a child process)":
    let run = runChild({passwordsVar: passwords.join(",")})
    test "the run reported its tests":
      checkpoint run.report
      check run.results.len == majors.len * testsPerMajor
    for name, passed in run.results:
      test name:
        check passed
    test "vacuity: the leak check has the run's passwords and its refusals' messages":
      check passwords.len == majors.len * passwordsPerMajor
      check "read failed: " in run.output
    test "vacuity: the leak check has case 7's refusals from start, acquire and the refill":
      for major in majors:
        let pm = "PostgreSQL " & $major & ": "
        for prefix in [pm & "start failed (", pm & "acquire failed: ",
                       "faststreams_pg: pool unparsable-in-refill-" & $major &
                         ": a replacement connection failed ("]:
          var found = false
          for line in run.output.splitLines:
            if line.startsWith(prefix) and refusedUnparsable in line:
              found = true
          checkpoint prefix
          check found
    test "vacuity: the leak check has the refusals of cases 8 and 9 from start and from every acquire":
      for major in majors:
        let pm = "PostgreSQL " & $major & ": "
        # Case 8 has two pools and case 9 one; each tries `acquire` three
        # times.
        for (label, starts, acquires) in [(pm & "case 8: ", 2, 6),
                                          (pm & "case 9: ", 1, 3)]:
          var startLines, acquireLines = 0
          for line in run.output.splitLines:
            if "refused before connecting: " notin line: continue
            if line.startsWith(label & "start failed (PgPoolRefused): "):
              inc startLines
            if line.startsWith(label & "acquire refused (PgPoolRefused): "):
              inc acquireLines
          checkpoint label
          check startLines == starts
          check acquireLines == acquires
    test "THE LEAK CHECK: no password in the run's output or its results":
      check leaks(run) == 0

  for fault in faults(""):
    suite "test_credential_reresolution_retries_once: falsifying mutation " & fault.name:
      let run = runChild({passwordsVar: passwords.join(","),
                          reresolveSwitch: fault.name})
      test "the run with FASTSTREAMS_PG_TEST_RERESOLVE=" & fault.name & " reported its tests":
        checkpoint run.report
        check run.results.len == majors.len * testsPerMajor
      for major in majors:
        let f = faults("PostgreSQL " & $major & ": ").filterIt(it.name ==
            fault.name)[0]
        test "vacuity of the faulty run: " & f.vacuity:
          check run.results.getOrDefault(f.vacuity, false)
        for name in f.mustPass:
          test "still passes under " & fault.name & ": " & name:
            check run.results.getOrDefault(name, false)
        for name in f.mustFail:
          test "killed by " & fault.name & ": " & name:
            check run.killed(name)

  suite "test_credential_reresolution_retries_once: falsifying mutation echo_candidate":
    let run = runChild({passwordsVar: passwords.join(","),
                        reresolveSwitch: "echo_candidate"})
    test "the run with FASTSTREAMS_PG_TEST_RERESOLVE=echo_candidate reported its tests":
      checkpoint run.report
      check run.results.len == majors.len * testsPerMajor
    for major in majors:
      let pm = "PostgreSQL " & $major & ": "
      test "still passes under echo_candidate: " & pm & case1:
        check run.results.getOrDefault(pm & case1, false)
      test "still passes under echo_candidate: " & pm & viaBouncer & case1:
        check run.results.getOrDefault(pm & viaBouncer & case1, false)
    test "killed by the leak check under echo_candidate":
      check leaks(run) > 0

  suite "test_credential_reresolution_retries_once: falsifying mutation libpq_message":
    let run = runChild({passwordsVar: passwords.join(","),
                        verifiedTlsSwitch: "libpq_message"})
    test "the run with FASTSTREAMS_PG_TEST_VERIFIED_TLS=libpq_message reported its tests":
      checkpoint run.report
      check run.results.len == majors.len * testsPerMajor
    for major in majors:
      let pm = "PostgreSQL " & $major & ": "
      for name in [heldRefusedTls, unparsableAtStart, unparsableAtAcquire,
                   unparsableInRefill, policyRefusesTargets,
                   policyRefusesCandidate, refusedCandidateAtStart,
                   refusedCandidateAtAcquire]:
        test "still passes under libpq_message: " & pm & name:
          check run.results.getOrDefault(pm & name, false)
      # Case 8's string libpq cannot parse: the pool's reason then quotes a
      # word of its password.
      for name in [refusedTargetsAtStart, refusedTargetsAtAcquire]:
        test "killed by libpq_message: " & pm & name:
          check run.killed(pm & name)
    test "killed by the leak check under libpq_message":
      check leaks(run) > 0

  suite "test_credential_reresolution_retries_once: falsifying mutation selftest_uncaught":
    let run = runChild({passwordsVar: passwords.join(","),
                        verifiedTlsSwitch: "selftest_uncaught"})
    test "the run with FASTSTREAMS_PG_TEST_VERIFIED_TLS=selftest_uncaught reported its tests":
      checkpoint run.report
      check run.results.len == majors.len * testsPerMajor
    for major in majors:
      let pm = "PostgreSQL " & $major & ": "
      # Case 7's start checks only the refusal's message, which the escaped
      # refusal carries too.
      for name in [policyRefusesTargets, policyRefusesCandidate,
                   unparsableAtStart]:
        test "still passes under selftest_uncaught: " & pm & name:
          check run.results.getOrDefault(pm & name, false)
      for name in [refusedTargetsAtStart, refusedTargetsAtAcquire,
                   refusedCandidateAtStart, refusedCandidateAtAcquire]:
        test "killed by selftest_uncaught: " & pm & name:
          check run.killed(pm & name)
