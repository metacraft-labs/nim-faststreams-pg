# SPDX-License-Identifier: Apache-2.0

## A pool of connections (driver.nim) to a single target, a PostgreSQL
## server or a PgBouncer database, together with the check, when the pool
## starts, that its capability profile works there.
##
## THE SELF-TEST, AND NO SILENT FALLBACK. `start` checks that whatever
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
## rotating target (rotating_target.nim), so a connection it cannot make
## fails it: a server that cannot be reached or refuses the credential, and
## also a connection string the verified-TLS policy refuses before anything
## is sent (verified_tls.nim), whether it is the pool's target or the one a
## credential re-resolution answered. The pool then refuses every `acquire`
## with the policy's reason, which quotes none of the string's secrets.
##
## A connection that failed, or that comes back still inside a transaction,
## is closed instead of being reused: with transaction pooling, one caller's
## transaction must never reach the server connection the next caller gets.
##
## ON DEMAND OR WARM:
## * ON DEMAND (the default; a good fit when handshakes run off the loop):
##   `acquire` opens a new connection when none is idle and the pool has not
##   reached its size, and `release` opens one for a waiting caller when it
##   has to close the connection it got back.
## * WARM (`warm = true`; a good fit when handshakes run on the loop and a
##   request must never wait for one): requests never run a handshake.
##   `start` opens the pool to its full size once the self-test has passed,
##   and `acquire` never opens a connection itself: it takes an idle one, or
##   waits until one is released or opened, for at most `acquireTimeoutMs`,
##   even while the pool is not full. Whenever the pool closes a connection
##   (it failed, came back inside a transaction, or was retired), the REFILL
##   opens its replacement in the background, ONE CONNECTION AFTER ANOTHER,
##   so a pool never has more than one handshake in progress. The refill is
##   started from the dispatcher (`callSoon`), never inside the call that
##   closed the connection, so a request that returns a broken connection
##   does not pay for the new handshake either. After a failed attempt the
##   refill waits a RANDOM time, drawn uniformly between 0 and the current
##   STEP (full jitter, `refillWaitMs`; see
##   https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/),
##   so that processes which lost their connections at the same moment, for
##   instance when a PgBouncer restarted, spread their retries out. The step
##   (`refillDelayMs`) is 1 s after the first failure, doubles with each
##   further one up to 30 s, and drops back to 1 s after a success. Each pool
##   draws from a random generator of its own, a std/random state seeded from
##   the operating system's random source (std/sysrand) rather than from a
##   fixed value, so pools in processes forked from the same parent do not
##   draw the same waits. Tests replace that source (`jitter`) and the clock
##   (`sleeper`). Every replacement is opened through the pool's rotating
##   target (rotating_target.nim), so the refill also picks up a rotated
##   credential. `close` stops the refill, and a replacement that finishes
##   afterwards is closed.
##
## A WITHHELD POOL (`withhold`) is one its owner must not open, for example
## because its credential has no share of the server's connection budget.
## `start` does nothing for it (no self-test, no connection), and every
## `acquire` is refused with the reason given (`PoolRefused`), just as for a
## pool whose self-test failed.
##
## COUNTERS, for tests and status reports: `opened` (connections the pool
## has opened in all, not counting the self-test's), `handshaking`
## (handshakes in progress now) and `maxHandshaking` (the highest that number
## has been), and `refillFailures` (replacements that failed in a row).

import std/[asyncdispatch, deques, random, sysrand]
import ./driver, ./rotating_target, ./verified_tls
import ./private/libpq
when defined(faststreamsPgTestSwitches):
  import ./private/test_switches

export rotating_target

type
  PoolSelfTestError* = object of CatchableError
  PoolRefused* = object of CatchableError
  PoolTimeout* = object of CatchableError

  PgPool* = ref object
    rt: RotatingTarget ## the target and how its credential is re-resolved
                       ## (rotating_target.nim); every new connection goes
                       ## through it
    name*: string      ## for messages; never a secret
    profile*: PoolProfile
    maxSize*: int
    acquireTimeoutMs*: int
    idle: seq[PgConnection]
    open*: int         ## connections open right now, idle or lent out
    waiters: Deque[Future[PgConnection]]
    started*: bool
    refused*: string ## why the pool refuses to serve (a failed self-test, or why it is withheld); "" when it serves
    withheld*: bool    ## set by `withhold`: the pool must never be opened (module header)
    opened*: int       ## how many connections the pool has opened in all
    warm*: bool        ## kept at its full size by a background refill (module header)
    handshaking*: int  ## handshakes in progress
    maxHandshaking*: int ## the most handshakes that were ever in progress together
    refillFailures*: int ## replacements that failed in a row; a success resets it to 0
    refilling: bool    ## a refill is running (never more than one per pool)
    refillQueued: bool ## a refill is scheduled with `callSoon` but has not started
    closed: bool       ## set by `close`, cleared by the next `start`
    sleeper*: Sleeper  ## how the refill waits after a failed attempt; nil means `sleepAsync`
    jitter*: Jitter    ## where the random fraction of the step comes from; nil means `rng`
    rng: Rand          ## this pool's own random generator (module header)

  Sleeper* = proc (ms: int): Future[void] {.closure, gcsafe.}
    ## Replaces the clock a warm pool's refill waits on. Left nil outside
    ## tests, which means std `sleepAsync`.

  Jitter* = proc (): float {.closure, gcsafe.}
    ## Replaces the random source of a warm pool's refill: each call returns
    ## the fraction, in [0, 1], of the current step to wait (full jitter,
    ## module header). Left nil outside tests, which means the pool's own
    ## `rng`; tests set it to know the waits in advance.

const
  RefillFirstDelayMs* = 1_000 ## the step after the first failed replacement
  RefillMaxDelayMs* = 30_000  ## the step doubles up to this

proc refillDelayMs*(failures: int): int =
  ## The STEP that follows `failures` failed replacements in a row: 1 s,
  ## doubled for each further failure, capped at 30 s, and 0 when nothing
  ## failed. The refill waits a random part of it (`refillWaitMs`), never
  ## longer.
  if failures <= 0: return 0
  # A shift of 5 already passes the cap (32 s), so it cannot overflow.
  min(RefillMaxDelayMs, RefillFirstDelayMs shl min(failures - 1, 5))

proc jitteredMs*(stepMs: int; fraction: float): int =
  ## `fraction` times `stepMs`, truncated to milliseconds: a wait between 0
  ## and `stepMs` (full jitter,
  ## https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/).
  ## An injected source that returns a fraction outside [0, 1], or NaN, is
  ## clamped into range, so a wait is never negative and never longer than
  ## the step.
  let f = if fraction >= 0.0: min(fraction, 1.0) else: 0.0 # a NaN fails every comparison: 0
  int(f * float(stepMs))

proc poolRand(): Rand =
  ## A random generator for one pool, seeded with 8 bytes from the operating
  ## system (std/sysrand). Seeding it here, instead of using std/random's
  ## process-wide state, keeps processes forked from one parent from sharing
  ## a sequence when that state was first used before the fork. Should the
  ## operating system's source fail, which it does not on the supported
  ## hosts, std/random seeds the generator itself (`initRand()`, which also
  ## reads the operating system): never a fixed seed.
  var bytes: array[8, byte]
  var seed: int64 = 0
  if urandom(bytes):
    copyMem(seed.addr, bytes[0].addr, sizeof(seed))
  if seed == 0: initRand() else: initRand(seed)

proc newPgPool*(name, target: string; profile: PoolProfile; maxSize = 8;
                acquireTimeoutMs = 5_000; reresolve: Reresolver = nil;
                offLoopConnect = false; warm = false): PgPool =
  ## `reresolve` lets the pool follow a rotated credential when the server
  ## refuses a new connection's authentication (rotating_target.nim); leave
  ## it nil when the credential never changes. With `offLoopConnect`, every
  ## new connection's handshake runs on a helper thread instead of the event
  ## loop (driver.nim, OPENING A CONNECTION). With `warm`, the pool is kept at
  ## `maxSize` and `acquire` never opens a connection (module header, ON
  ## DEMAND OR WARM).
  PgPool(name: name, rt: newRotatingTarget(target, reresolve, offLoopConnect),
         profile: profile, maxSize: maxSize, acquireTimeoutMs: acquireTimeoutMs,
         waiters: initDeque[Future[PgConnection]](), warm: warm, rng: poolRand())

proc refillWaitMs*(p: PgPool; failures: int): int =
  ## How long the refill waits after `failures` failed replacements in a
  ## row: a uniform draw between 0 and the step `refillDelayMs(failures)`,
  ## from the pool's random generator, or from `jitter` when it is set
  ## (module header). 0 when nothing failed.
  let step = refillDelayMs(failures)
  if step == 0: return 0
  jitteredMs(step, if p.jitter != nil: p.jitter() else: p.rng.rand(1.0))

proc rotation*(p: PgPool): RotatingTarget = p.rt
  ## The pool's rotating target, whose counters tests read.

proc serverPid(c: PgConnection; stmt: Statement): Future[string] {.async.} =
  ## Runs `stmt`, which must return `pg_backend_pid()`, in a transaction of
  ## its own, and returns the pid.
  let outs = await c.runBatch(@[item(Statement(sql: "BEGIN")), item(stmt),
                                item(Statement(sql: "COMMIT"))])
  for o in outs:
    if not o.ok:
      raise newException(PoolSelfTestError, o.sqlState & " " & o.message)
  return outs[1].result.rows[0].values[0].get

proc holdServer(rt: RotatingTarget; profile: PoolProfile): Future[(
    PgConnection, string)] {.async.} =
  ## Opens another client and leaves a transaction open on it, so that it
  ## keeps one server connection to itself.
  let h = await rt.connect(profile)
  let outs = await h.runBatch(@[item(Statement(sql: "BEGIN")),
                                item(Statement(
                                    sql: "SELECT pg_backend_pid()::text"))])
  for o in outs:
    if not o.ok:
      h.close()
      raise newException(PoolSelfTestError,
          "holding a server connection failed: " & o.message)
  return (h, outs[1].result.rows[0].values[0].get)

proc refusedByPolicy(e: ref VerifiedTlsError): string =
  ## The self-test's reason when the verified-TLS policy refused one of its
  ## connection strings before anything was sent: the target, or the one a
  ## credential re-resolution answered (rotating_target.nim). The policy's
  ## message quotes none of the string's secrets (verified_tls.nim), which
  ## matters here because a pool repeats the reason in every refusal of
  ## `acquire`.
  when defined(faststreamsPgTestSwitches):
    # The fault `selftest_uncaught`: the refusal escapes the self-test, and
    # `start` with it, so the pool records no refusal.
    if switchValue(verifiedTlsSwitch) == "selftest_uncaught": raise e
  "cannot connect: " & e.msg

proc selfTest*(rt: RotatingTarget; profile: PoolProfile;
               maxHolders = 4): Future[string] {.async.} =
  ## Runs the profile's self-test (module header) and returns "" when it
  ## passes, or the reason it failed. It opens its connections through `rt`
  ## like the pool does, so a process that starts in the middle of a
  ## credential rotation, while its configuration still names the old
  ## password, already follows the new one here (rotating_target.nim); and a
  ## connection string the verified-TLS policy refuses fails it, with the
  ## policy's reason, rather than escaping it as `VerifiedTlsError`.
  let probe = statement("SELECT pg_backend_pid()::text AS pool_self_test")
  var a: PgConnection
  try:
    var bypass = false
    when defined(faststreamsPgTestSwitches):
      # The fault of test_credential_reresolution_retries_once's
      # start-in-a-rotation case: the self-test's first connection is made
      # without re-resolution.
      bypass = switchValue(reresolveSwitch) == "selftest_bypass"
    a = if bypass: await connectPg(rt.target, profile, offLoop = rt.offLoop)
        else: await rt.connect(profile)
  except PgDriverError as e:
    return "cannot connect: " & e.msg
  except VerifiedTlsError as e:
    return refusedByPolicy(e)
  var holders: seq[PgConnection] = @[]
  var reason = ""
  try:
    case profile
    of txUnnamed:
      discard await a.serverPid(Statement(sql: probe.sql))
    of txPrepared:
      let first = await a.serverPid(probe)
      reason = "the second transaction could not be moved to another server connection " &
               "(a session pool, or a pool of one server connection): txPrepared needs a " &
               "transaction pool"
      for attempt in 1 .. maxHolders:
        let (h, _) = await holdServer(rt, profile)
        holders.add h
        var second = ""
        try:
          second = await a.serverPid(probe)
        except PoolSelfTestError as e:
          reason = "a named statement does not survive a move to another server connection " &
                   "(is prepared-statement support off, max_prepared_statements = 0?): " & e.msg
          break
        if second != first:
          reason = ""
          break
    of session:
      let first = await a.serverPid(probe)
      let (h, _) = await holdServer(rt, profile)
      holders.add h
      let second = await a.serverPid(probe)
      if second != first:
        reason = "transactions of one client ran on different server connections (" & first &
                 ", " & second & "): this is a transaction pool, not a session"
  except PoolSelfTestError as e:
    reason = e.msg
  except PgDriverError as e:
    reason = e.sqlState & " " & e.msg
  except VerifiedTlsError as e:
    # A holder's connection, which a re-resolution in the middle of the
    # self-test can point at a string the policy refuses.
    reason = refusedByPolicy(e)
  finally:
    a.close()
    for h in holders: h.close()
  return reason

proc selfTest*(target: string; profile: PoolProfile;
               maxHolders = 4): Future[string] =
  ## The self-test for a target without credential re-resolution.
  selfTest(newRotatingTarget(target), profile, maxHolders)

proc handshake(p: PgPool): Future[PgConnection] {.async.} =
  ## Opens one new connection for the pool through its rotating target, and
  ## counts it.
  inc p.handshaking
  p.maxHandshaking = max(p.maxHandshaking, p.handshaking)
  try:
    let c = await p.rt.connect(p.profile)
    inc p.opened
    return c
  finally:
    dec p.handshaking

proc handOut(p: PgPool; c: PgConnection): bool =
  ## Hands `c` to the earliest caller still waiting in `acquire`; false if
  ## there is none.
  while p.waiters.len > 0:
    let w = p.waiters.popFirst()
    if w.finished: continue # that caller's acquire timed out
    w.complete(c)
    return true
  false

proc runRefill(p: PgPool) {.async.} =
  ## Opens replacements, one at a time, until the pool is back at its size,
  ## waiting `refillWaitMs` (a random part of the step `refillDelayMs`) after
  ## every failure (module header). Returns once the pool is full or closed.
  p.refilling = true
  try:
    while not p.closed and p.open < p.maxSize:
      inc p.open # a connection counts as open while it is being opened
      var c: PgConnection
      try:
        c = await p.handshake()
      except CatchableError as e:
        dec p.open
        inc p.refillFailures
        let ms = p.refillWaitMs(p.refillFailures)
        try:
          stderr.writeLine "faststreams_pg: pool ", p.name,
                           ": a replacement connection failed (", e.msg,
                           "); retrying in ", ms,
                           " ms (a random wait within the step of ",
                           refillDelayMs(p.refillFailures), " ms)"
        except IOError: discard # failing to log must not stop the refill
        await (if p.sleeper != nil: p.sleeper(ms) else: sleepAsync(ms))
        continue
      p.refillFailures = 0
      if p.closed:
        c.close()
        dec p.open
        break
      if not p.handOut(c): p.idle.add c
  finally:
    p.refilling = false

proc refill*(p: PgPool) =
  ## Schedules a warm pool's refill (module header) on the dispatcher,
  ## unless one is running or scheduled already; does nothing for an
  ## on-demand or closed pool. No handshake ever runs inside this call.
  if not p.warm or p.closed or p.refilling or p.refillQueued: return
  p.refillQueued = true
  let pool = p
  callSoon(proc () {.gcsafe.} =
    pool.refillQueued = false
    if not pool.refilling and not pool.closed and pool.open < pool.maxSize:
      # runRefill deals with its own failures, so nothing reaches the
      # dispatcher. The cast asserts what holds by construction: the pool
      # belongs to this thread, whose loop runs the refill.
      {.cast(gcsafe).}:
        asyncCheck pool.runRefill())

proc withhold*(p: PgPool; reason: string) =
  ## Marks the pool as withheld (module header): it will not start, and every
  ## `acquire` is refused with `reason`.
  p.withheld = true
  p.refused = reason

proc start*(p: PgPool) {.async.} =
  ## Runs the self-test. If it fails, for any reason the self-test reports,
  ## the verified-TLS policy's refusal of a connection string included, the
  ## pool refuses every `acquire` with the reason (`PoolRefused`), and
  ## `start` raises `PoolSelfTestError` carrying it; a later `start` that
  ## passes makes it serve again. A warm pool then fills up to its size in
  ## the background (module header). A withheld pool is left alone: no
  ## self-test, no connection, and it keeps refusing.
  if p.withheld: return
  let reason = await selfTest(p.rt, p.profile)
  p.started = true
  p.refused = reason
  if reason.len > 0:
    raise newException(PoolSelfTestError, "pool " & p.name & " (" &
                       $p.profile & ") failed its self-test: " & reason)
  p.closed = false
  p.refill()

proc acquire*(p: PgPool): Future[PgConnection] {.async.} =
  ## Returns an idle connection, or else the first one released (or, in a
  ## warm pool, opened by the refill) within `acquireTimeoutMs`. An
  ## on-demand pool that is not full opens a connection instead of waiting;
  ## a warm pool never does.
  # Check the refusal first, so that a withheld pool, which is never
  # started, reports its reason.
  if p.refused.len > 0:
    raise newException(PoolRefused, "pool " & p.name &
                       " refuses to serve: " & p.refused)
  if not p.started:
    raise newException(PoolRefused, "pool " & p.name &
                       " was not started (no self-test)")
  while p.idle.len > 0:
    let c = p.idle.pop()
    if c.isOpen: return c
    dec p.open
    p.refill()
  if not p.warm and p.open < p.maxSize:
    inc p.open
    try:
      return await p.handshake()
    except CatchableError:
      dec p.open
      raise
  let w = newFuture[PgConnection]("pool.acquire")
  p.waiters.addLast w
  if not await withTimeout(w, p.acquireTimeoutMs):
    # The failed future stays queued; handOut and release pass over it.
    w.fail(newException(PoolTimeout, "no connection of pool " & p.name &
                        " within " & $p.acquireTimeoutMs & " ms"))
    raise newException(PoolTimeout, "no connection of pool " & p.name &
                       " within " & $p.acquireTimeoutMs & " ms")
  return w.read

proc release*(p: PgPool; c: PgConnection) =
  ## Gives a connection back. A connection that failed, is retired or is
  ## still inside a transaction is closed instead of reused; a warm pool then
  ## refills in the background, and an on-demand pool opens a replacement for
  ## the first caller waiting.
  var reuse = c.isOpen and not c.retire and c.transactionStatus == PQTRANS_IDLE
  if not reuse:
    c.close()
    dec p.open
  if p.warm:
    if reuse:
      if not p.handOut(c): p.idle.add c
    else:
      p.refill()
    return
  while p.waiters.len > 0:
    let w = p.waiters.popFirst()
    if w.finished: continue
    if reuse:
      w.complete(c)
      return
    # Open a new connection for that caller in place of the closed one.
    inc p.open
    let pool = p
    proc reopen() {.async.} =
      try:
        let fresh = await pool.handshake()
        if not w.finished: w.complete(fresh)
        else: pool.release(fresh)
      except CatchableError as e:
        dec pool.open
        if not w.finished: w.fail(e)
    asyncCheck reopen()
    return
  if reuse: p.idle.add c

proc close*(p: PgPool) =
  ## Closes the idle connections. A warm pool also stops refilling until the
  ## next `start`; a replacement still being opened is closed when it
  ## arrives.
  p.closed = true
  for c in p.idle: c.close()
  p.open -= p.idle.len
  p.idle.setLen(0)

proc idleCount*(p: PgPool): int = p.idle.len
