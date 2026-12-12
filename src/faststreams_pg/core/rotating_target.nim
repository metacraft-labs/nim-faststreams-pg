# SPDX-License-Identifier: Apache-2.0

## A connection target whose credential is rotated outside the process, and
## the credential re-resolution that follows a rotation.
##
## A password can be changed under a running process: a secret store issues
## a new one, the server's role or a PgBouncer auth file is updated, and the
## old password is refused from then on. A process that read its connection
## string before the rotation still holds the old password, and must move to
## the new one itself, at the first connection the server refuses.
##
## `RotatingTarget` holds the connection string a pool or a session connects
## with, and a `reresolve` callback that answers the connection string to try
## after one was refused: the application's own lookup of the credential (a
## file it rereads, a secret store), which returns "" when it knows no other.
## Connecting through it (`connectProcedure`, which an adapter runs as
## `connect`) opens a connection with the target; when the server refuses
## the authentication (`isAuthFailure`), it asks `reresolve` ONCE and, if
## that names another connection string, connects ONCE more with it, which
## becomes the target on success. It never loops: a credential that fails
## twice raises, and the caller's next connection starts again from the
## target it holds. The connection strings carry passwords, so nothing here
## writes them anywhere: the connection errors name the target redacted
## (core/connection.nim), and `retries` counts without content.
##
## A target may also require verified TLS (`requireVerifiedTls`,
## core/verified_tls.nim): then every connection string it connects with,
## the re-resolved one included, is judged before anything is sent, and a
## refusal, a connection that could not be made (`PgConnectionError`,
## 08001), quotes none of the string's secrets, not even of a string libpq
## cannot parse. The policy refuses a string before any connection is
## tried, so its refusal is never taken for a refused credential: nothing
## is re-resolved after it.
##
## TEST BUILDS (private/test_switches.nim) read `FASTSTREAMS_PG_TEST_RERESOLVE`,
## the faults tests/integration/t_credential_reresolution.nim must catch:
## `no_retry` raises the refusal; `stale` retries with the credential that was
## refused; `unbounded` asks again and retries until a credential is accepted
## (at most `UnboundedMutantCap` times, so the faulty run ends); `widen` takes
## any failed connection (08001) for a refused credential; `no_sasl` no
## longer recognizes PgBouncer's SCRAM refusal ("SASL authentication
## failed") as a refused credential; `echo_candidate` writes the connection
## string it retries with, password included, to stderr; core/selftest.nim
## reads `selftest_bypass` (the self-test's first connection made without
## re-resolution).

import std/strutils
import ./[types, connection, procedures, verified_tls]
when defined(faststreamsPgTestSwitches):
  import ../private/test_switches

type
  Reresolver* = proc (tried: string): string {.closure, gcsafe.}
    ## The connection string of the credential to try after `tried` was
    ## refused, or "" when there is no other.

  RotatingTarget* = ref object
    target*: string ## the connection string connections are opened with (holds the password)
    reresolve*: Reresolver ## nil: a target that is never re-resolved
    retries*: int          ## connections retried with a re-resolved credential
    adopted*: int          ## of those, how many succeeded, making their credential the target
    requireVerifiedTls*: bool ## every connection, the retried one included, must pass
                           ## the verified-TLS policy (core/verified_tls.nim)
    offLoop*: bool         ## open each connection with its handshake on a helper thread
                           ## (core/connection.nim, OPENING A CONNECTION)
    hook*: RootRef         ## the pool's on-connect hook, which an adapter runs on
                           ## every connection made (core/pool.nim, THE ON-CONNECT
                           ## HOOK); nil for none

const UnboundedMutantCap = 16

proc newRotatingTarget*(target: string; reresolve: Reresolver = nil;
                        offLoop = false): RotatingTarget =
  RotatingTarget(target: target, reresolve: reresolve, offLoop: offLoop)

proc isAuthFailure*(e: ref PgConnectionError): bool =
  ## True when a connection failed because PostgreSQL or PgBouncer refused
  ## its credential: SQLSTATE 28P01 or 28000, which libpq
  ## reports only in the message of a failed connection
  ## (https://www.postgresql.org/docs/17/errcodes-appendix.html). PostgreSQL
  ## and PgBouncer word it "password authentication failed" or "SASL
  ## authentication failed"; PgBouncer uses the second when it checks the
  ## password with SCRAM-SHA-256.
  when defined(faststreamsPgTestSwitches):
    # The fault `no_sasl`: PgBouncer's SCRAM refusal is not recognized.
    if switchValue(reresolveSwitch) == "no_sasl":
      return e.sqlState == "08001" and
        e.msg.contains("password authentication failed")
  e.sqlState == "08001" and
    (e.msg.contains("password authentication failed") or
     e.msg.contains("SASL authentication failed"))

when defined(faststreamsPgTestSwitches):
  proc mutantProcedure(rt: RotatingTarget; profile: PoolProfile;
                       timeoutMs: int; m: string;
                       ctx: StepContext): Procedure =
    ## TEST BUILDS: the faults (module header), after a refusal.
    result = iterator (): Step {.closure.} =
      if m == "no_retry": raise connectionError(
          "refused (fault no_retry)", "08001")
      var candidate = if m == "stale": rt.target else: rt.reresolve(rt.target)
      if candidate.len == 0: raise connectionError(
          "refused (fault: no other credential)", "08001")
      inc rt.retries
      var attempts = 1
      while true:
        yield connectStep(candidate, profile, timeoutMs, rt.offLoop)
        var again: ref PgConnectionError = nil
        try:
          discard ctx.connected()
        except PgConnectionError as e:
          again = e
        if again == nil:
          rt.target = candidate
          inc rt.adopted
          return
        if m != "unbounded" or not isAuthFailure(again) or attempts >=
            UnboundedMutantCap: raise again
        inc attempts
        inc rt.retries
        let other = rt.reresolve(rt.target)
        if other.len > 0: candidate = other

proc connectUnhooked(rt: RotatingTarget; profile: PoolProfile;
                     timeoutMs: int; ctx: StepContext): Procedure =
  ## A connection with the target; on a refused credential, one
  ## re-resolution and at most one more attempt (module header). The
  ## connection is left in `ctx` (`connected`). A target that requires
  ## verified TLS and does not pass the policy is refused before anything
  ## is sent (`PgConnectionError`, 08001); before that, a libpq older than
  ## 17 is refused (`PgUsageError`; core/connection.nim, THE LIBPQ FLOOR).
  result = iterator (): Step {.closure.} =
    requireLibpqFloor()
    if rt.requireVerifiedTls: requireVerifiedTls(rt.target)
    yield connectStep(rt.target, profile, timeoutMs, rt.offLoop)
    var refused: ref PgConnectionError = nil
    try:
      discard ctx.connected()
    except PgConnectionError as e:
      refused = e
    if refused == nil: return
    var authRefused = isAuthFailure(refused)
    when defined(faststreamsPgTestSwitches):
      let m = switchValue(reresolveSwitch)
      if m == "widen": authRefused = refused.sqlState ==
          "08001" # any failed connection taken for a refusal
    if rt.reresolve == nil or not authRefused: raise refused
    when defined(faststreamsPgTestSwitches):
      if m in ["no_retry", "stale", "unbounded"]:
        let mutant = rt.mutantProcedure(profile, timeoutMs, m, ctx)
        for s in mutant(): yield s
        return
    let candidate = rt.reresolve(rt.target)
    if candidate.len == 0 or candidate == rt.target: raise refused
    when defined(faststreamsPgTestSwitches):
      if m == "echo_candidate": stderr.writeLine "retrying with " &
          candidate # the secret written out
    if rt.requireVerifiedTls: requireVerifiedTls(candidate)
    inc rt.retries
    yield connectStep(candidate, profile, timeoutMs, rt.offLoop)
    discard ctx.connected()
    rt.target = candidate
    inc rt.adopted

proc connectProcedure*(rt: RotatingTarget; profile: PoolProfile;
                       timeoutMs: int; ctx: StepContext): Procedure =
  ## A connection with the target, as `connectUnhooked` makes it, on which
  ## the pool's on-connect hook then runs, when it has one (core/pool.nim,
  ## THE ON-CONNECT HOOK). A hook that raises closes the connection, and
  ## the procedure raises what it raised, unchanged; the context keeps it
  ## (`hookFailure`).
  result = iterator (): Step {.closure.} =
    let connecting = rt.connectUnhooked(profile, timeoutMs, ctx)
    for s in connecting(): yield s
    let c = ctx.connected()
    var run = rt.hook != nil
    when defined(faststreamsPgTestSwitches):
      # The fault `hook_skipped` (private/test_switches.nim): no hook runs.
      if switchValue(hookSwitch) == "hook_skipped": run = false
    if run:
      yield hookStep(c, rt.hook)
      try:
        ctx.hooked()
      except CatchableError as e:
        var close = true
        when defined(faststreamsPgTestSwitches):
          # The fault `hook_refusal_ignored`: the connection is handed out
          # although its hook raised.
          if switchValue(hookSwitch) == "hook_refusal_ignored":
            ctx.answer(c)
            return
        if close: c.closeConnection()
        raise e
    ctx.answer(c)
