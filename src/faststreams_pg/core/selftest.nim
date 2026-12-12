# SPDX-License-Identifier: Apache-2.0

## The self-test that proves a capability profile against a target before a
## pool serves it (core/pool.nim), written once as a procedure
## (core/procedures.nim) for every event loop.
##
## THE SELF-TEST, AND NO SILENT FALLBACK. The self-test checks that whatever
## answers at the target supports what the profile relies on. If the check
## fails, the pool refuses every `acquire` and says why, rather than letting
## the first query fail or quietly switching to a different profile:
## * `txPrepared`: a named statement runs in two transactions that must land
##   on different server connections. Between them a second client opens a
##   transaction and keeps it open on the server connection the first one
##   used, which forces PgBouncer to run the second transaction elsewhere and
##   to prepare the statement there again. The check fails when the
##   statement is unknown on that other server connection (PgBouncer with
##   prepared-statement support turned off, `max_prepared_statements = 0`)
##   and when the second transaction cannot be moved at all (session
##   pooling, or a pool with a single server connection). PgBouncer's
##   prepared-statement support:
##   https://www.pgbouncer.org/config.html#max_prepared_statements
## * `txUnnamed`: one transaction runs an unnamed statement.
## * `session`: a named statement runs in two transactions while a second
##   client keeps a transaction open, and both must use the same server
##   connection, which a transaction pool would not keep.
## The check opens its connections the way the pool does, through the pool's
## rotating target (core/rotating_target.nim), so a connection it cannot make
## fails it: a server that cannot be reached or refuses the credential, and
## also a connection string the verified-TLS policy refuses before anything
## is sent (core/verified_tls.nim), whether it is the pool's target or the
## one a credential re-resolution answered. The pool then refuses every
## `acquire` with the policy's reason, which quotes none of the string's
## secrets.
##
## Its verdict is a reason, not an error: what fails the self-test (a
## connection it cannot make or loses, a `PgConnectionError`; a statement the
## server rejects, a `PgServerError`) becomes the reason, which `start` then
## raises as `PgPoolRefused` (core/pool.nim, `finishStart`). A programming
## error (`PgUsageError`), and what the caller's own code raises, say
## nothing about the profile: they leave the self-test as they are, and
## reach the caller of `start`. The reason is the error's own message: in a
## build without `-d:release`, std/asyncdispatch appends an async traceback
## to the message of an error read from a future, which the reason leaves
## out (`reasonOf`), so that a refusal of `acquire` does not repeat it.

import std/[strutils, tables]
import ./[types, connection, procedures, rotating_target]
when defined(faststreamsPgTestSwitches):
  import ./verified_tls
  import ../private/test_switches

type
  SelfTestContext* = ref object of StepContext
    ## The context of a self-test, which ends with its verdict.
    reason*: string         ## "" when the self-test passed, otherwise why it failed
    typeNames*: seq[string] ## parameter type names to resolve (`resolveTypes`)
    typeOids*: TypeOids     ## what they resolved to, once the self-test passed

const AsyncTracebackHeader = "\nAsync traceback:\n"
  ## What std/asyncdispatch writes between an error's message and the async
  ## traceback it appends in builds without `-d:release` (`injectStacktrace`,
  ## https://github.com/nim-lang/Nim/blob/v2.2.4/lib/pure/asyncfutures.nim).

proc reasonOf(e: ref CatchableError): string =
  ## `e`'s message, without the async traceback std/asyncdispatch may have
  ## appended to it (module header): a pool repeats the reason in every
  ## refusal of `acquire`, and std/asyncdispatch, appending its traceback to
  ## that refusal in turn, takes the first such header in the message for
  ## its own and cuts the message there.
  result = e.msg
  var strip = true
  when defined(faststreamsPgTestSwitches):
    # The fault `keep_traceback` of `FASTSTREAMS_PG_TEST_ERRORS`
    # (private/test_switches.nim): the traceback is kept in the reason.
    strip = switchValue(errorsSwitch) != "keep_traceback"
  let at = result.find(AsyncTracebackHeader)
  if strip and at >= 0: result.setLen(at)

const SelfTestConnectTimeoutMs = 10_000
  ## How long each of the self-test's connections may take to open.

proc letPolicyRefusalEscape(e: ref PgConnectionError) =
  ## Test builds only: the fault `selftest_uncaught`
  ## (private/test_switches.nim) lets the verified-TLS policy's refusal of
  ## one of the self-test's connection strings escape the self-test, and
  ## `start` with it, so that the pool records no refusal. The refusal is a
  ## connection that could not be made, like the others the self-test
  ## cannot make, and is told apart by how its message begins
  ## (core/verified_tls.nim, A REFUSAL). Does nothing in other builds.
  when defined(faststreamsPgTestSwitches):
    if switchValue(verifiedTlsSwitch) == "selftest_uncaught" and
        e.msg.startsWith(RefusedBeforeConnecting):
      raise e

template serverPid(ctx: StepContext; conn: PgConnection; stmt: Statement;
                   pid: untyped) =
  ## Runs `stmt`, which must return `pg_backend_pid()`, in a transaction of
  ## its own on `conn`, and declares `pid`, the pid it returned. Raises
  ## `PgServerError` when the server rejects a statement, with a message
  ## that begins with the SQLSTATE.
  yield batchStep(conn, @[item(Statement(sql: "BEGIN")), item(stmt),
                          item(Statement(sql: "COMMIT"))])
  let outs = ctx.ran()
  for o in outs:
    if not o.ok:
      raise serverError(o.sqlState & " " & o.message, o.sqlState)
  let pid = outs[1].result.rows[0].values[0].get

template resolveTypes(ctx: SelfTestContext; conn: PgConnection) =
  ## Resolves each of `ctx.typeNames` to its OID in the target's database,
  ## in one batch of unnamed statements, which every profile runs
  ## (`regtype` accepts every spelling of a type name the server does,
  ## https://www.postgresql.org/docs/17/datatype-oid.html); a name that does
  ## not resolve raises `PgServerError` naming it.
  var items: seq[BatchItem] = @[]
  for n in ctx.typeNames:
    items.add item(Statement(sql: "SELECT $1::regtype::oid::text",
                             paramTypes: @[TextOid]), [param(n)])
  yield batchStep(conn, items)
  let outs = ctx.ran()
  let resolved = TypeOids()
  for i, o in outs:
    if not o.ok:
      raise serverError("the parameter type name " & ctx.typeNames[i] &
                        " does not resolve: " & o.message, o.sqlState)
    resolved.oids[ctx.typeNames[i]] = Oid(parseUInt(
        o.result.rows[0].values[0].get))
  ctx.typeOids = resolved

template holdServer(ctx: StepContext; rt: RotatingTarget; profile: PoolProfile;
                    holder: untyped) =
  ## Opens another client and leaves a transaction open on it, so that it
  ## keeps one server connection to itself; declares `holder`, that client.
  let connecting = rt.connectProcedure(profile, SelfTestConnectTimeoutMs, ctx)
  for s in connecting(): yield s
  let holder = ctx.connected()
  yield batchStep(holder, @[item(Statement(sql: "BEGIN")),
                            item(Statement(
                                sql: "SELECT pg_backend_pid()::text"))])
  let outs = ctx.ran()
  for o in outs:
    if not o.ok:
      holder.closeConnection()
      raise serverError("holding a server connection failed: " & o.message,
                        o.sqlState)

proc selfTestProcedure*(rt: RotatingTarget; profile: PoolProfile;
                        maxHolders: int; ctx: SelfTestContext): Procedure =
  ## The profile's self-test (module header), whose verdict it leaves in
  ## `ctx.reason`: "" when it passes, or the reason it failed. It opens its
  ## connections through `rt` like the pool does, so a process that starts
  ## in the middle of a credential rotation, while its configuration still
  ## names the old password, already follows the new one here
  ## (core/rotating_target.nim); and a connection string the verified-TLS
  ## policy refuses fails it, with the policy's reason, rather than escaping
  ## it.
  result = iterator (): Step {.closure.} =
    let probe = statement("SELECT pg_backend_pid()::text AS pool_self_test")
    var a: PgConnection
    try:
      var bypass = false
      when defined(faststreamsPgTestSwitches):
        # The fault of test_credential_reresolution_retries_once's
        # start-in-a-rotation case: the self-test's first connection is made
        # without re-resolution.
        bypass = switchValue(reresolveSwitch) == "selftest_bypass"
      if bypass:
        yield connectStep(rt.target, profile, SelfTestConnectTimeoutMs,
                          rt.offLoop)
      else:
        let connecting = rt.connectProcedure(profile,
                                             SelfTestConnectTimeoutMs, ctx)
        for s in connecting(): yield s
      a = ctx.connected()
    except PgConnectionError as e:
      if (ref CatchableError)(e) == ctx.hookFailure: # a hook that raised PgConnectionError
        ctx.reason = "the on-connect hook refused a connection: " & reasonOf(e)
        return
      # A server that cannot be reached or refuses the credential, and a
      # connection string the verified-TLS policy refuses before anything is
      # sent: the target, or the one a re-resolution answered. None of their
      # messages quotes a secret (core/connection.nim, core/verified_tls.nim),
      # which matters here because a pool repeats the reason in every
      # refusal of `acquire`.
      letPolicyRefusalEscape(e)
      ctx.reason = "cannot connect: " & reasonOf(e)
      return
    except CatchableError as e:
      # The pool's on-connect hook refused the connection (core/pool.nim,
      # THE ON-CONNECT HOOK); anything else is not the self-test's to judge.
      if e != ctx.hookFailure: raise e
      ctx.reason = "the on-connect hook refused a connection: " & reasonOf(e)
      return
    var holders: seq[PgConnection] = @[]
    var reason = ""
    try:
      case profile
      of txUnnamed:
        serverPid(ctx, a, Statement(sql: probe.sql), unnamedPid)
        discard unnamedPid
      of txPrepared:
        serverPid(ctx, a, probe, first)
        reason = "the second transaction could not be moved to another server connection " &
                 "(a session pool, or a pool of one server connection): txPrepared needs a " &
                 "transaction pool"
        for attempt in 1 .. maxHolders:
          holdServer(ctx, rt, profile, h)
          holders.add h
          var second = ""
          var notMoved: ref PgServerError = nil
          try:
            serverPid(ctx, a, probe, moved)
            second = moved
          except PgServerError as e:
            notMoved = e
          if notMoved != nil:
            reason = "a named statement does not survive a move to another server connection " &
                     "(is prepared-statement support off, max_prepared_statements = 0?): " &
                     reasonOf(notMoved)
            break
          if second != first:
            reason = ""
            break
      of session:
        serverPid(ctx, a, probe, first)
        holdServer(ctx, rt, profile, h)
        holders.add h
        serverPid(ctx, a, probe, second)
        if second != first:
          reason = "transactions of one client ran on different server connections (" &
                   first & ", " & second & "): this is a transaction pool, not a session"
      if reason.len == 0 and ctx.typeNames.len > 0:
        resolveTypes(ctx, a)
    except PgServerError as e:
      # A statement of the self-test failed (`serverPid`, `holdServer`).
      reason = reasonOf(e)
    except PgConnectionError as e:
      # A holder that cannot connect, which a re-resolution in the middle of
      # the self-test can point at a string the verified-TLS policy refuses,
      # or a connection lost meanwhile.
      if (ref CatchableError)(e) == ctx.hookFailure:
        reason = "the on-connect hook refused a connection: " & reasonOf(e)
      else:
        letPolicyRefusalEscape(e)
        reason = e.sqlState & " " & reasonOf(e)
    except CatchableError as e:
      if e != ctx.hookFailure: raise e
      reason = "the on-connect hook refused a connection: " & reasonOf(e)
    finally:
      a.closeConnection()
      for h in holders: h.closeConnection()
    ctx.reason = reason
