# SPDX-License-Identifier: Apache-2.0

## A pool of connections (core/connection.nim) to a single target, a
## PostgreSQL server or a PgBouncer database, as the core holds it: its
## bookkeeping, the decisions of `acquire` and `release`, and its handshake
## and refill as procedures (core/procedures.nim). The adapter
## (asyncdispatch.nim) owns everything that waits: the futures of callers
## waiting in `acquire`, the timers, and running the procedures.
##
## A pool proves its capability profile when it starts (the self-test,
## core/selftest.nim): a pool whose self-test failed refuses every `acquire`
## with the reason (`PgPoolRefused`).
##
## A pool belongs to the thread and the process that created it, as its
## connections do (core/ownership.nim): its operations raise `PgUsageError`
## on any other thread, and in a process forked from its own.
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
##   so a pool never has more than one handshake in progress. The adapter
##   starts the refill from its loop, never inside the call that closed the
##   connection, so a request that returns a broken connection does not pay
##   for the new handshake either. After a failed attempt the refill waits a
##   RANDOM time, drawn uniformly between 0 and the current STEP (full
##   jitter, `refillWaitMs`; see
##   https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/),
##   so that processes which lost their connections at the same moment, for
##   instance when a PgBouncer restarted, spread their retries out. The step
##   (`refillDelayMs`) is 1 s after the first failure, doubles with each
##   further one up to 30 s, and drops back to 1 s after a success. Each pool
##   draws from a random generator of its own, a std/random state seeded from
##   the operating system's random source (std/sysrand) rather than from a
##   fixed value, so pools in processes forked from the same parent do not
##   draw the same waits. Tests replace that source (`jitter`) and the clock
##   the adapter waits on. Every replacement is opened through the pool's
##   rotating target (core/rotating_target.nim), so the refill also picks up
##   a rotated credential. `close` stops the refill, and a replacement that
##   finishes afterwards is closed. A refill that its adapter unwinds,
##   because the adapter's caller was cancelled (core/procedures.nim,
##   CANCELLATION), ends at once without retrying, and leaves the pool's
##   counts as they were before the replacement it was opening.
##
## THE ON-CONNECT HOOK. A pool may be given an `onConnect` hook, which its
## adapter runs on every new connection after the handshake and before the
## connection is used for anything else, the self-test's connections
## included (core/rotating_target.nim, `connectProcedure`). It runs its
## statements as batches, as any caller does. If it raises, the connection
## is closed and never handed out: at `start` the self-test fails, with the
## hook's message in its reason, and the pool refuses (`PgPoolRefused`);
## during a refill it counts as a failed replacement, which the refill
## retries after its wait; and an on-demand `acquire` fails with what the
## hook raised. On `session` the hook may set session state (settings, an
## SQL `PREPARE` script, `LISTEN`); under the transaction profiles PgBouncer
## moves a client between server connections at every transaction, so
## there a hook may only observe and refuse, such as a check that the
## connection's login is the one the pool's statements are meant for.
##
## CATALOGS AND TYPE NAMES. A pool may be given a catalog: the statements
## its connections may run, every other refused before anything is sent
## (core/batch.nim, WHAT A BATCH REFUSES BEFORE ANYTHING IS SENT). Every
## connection the pool opens gets it once it is ready to be handed out;
## the self-test's connections, which run only the library's statements,
## do not. The parameter type names of the catalog's statements
## (core/types.nim, `Statement`) are resolved to the target database's
## OIDs by the self-test, whose failure to resolve one fails it, and every
## connection the pool opens gets them.
##
## A WITHHELD POOL (`withhold`) is one its owner must not open, for example
## because its credential has no share of the server's connection budget.
## `start` does nothing for it (no self-test, no connection), and every
## `acquire` is refused with the reason given (`PgPoolRefused`), just as for
## a pool whose self-test failed.
##
## DEADLINES. `acquire` waits until its deadline (core/types.nim,
## DEADLINES), or, when it is given none, for the pool's acquire timeout,
## and then fails with `PgDeadlineExceeded`. An explicit deadline also
## bounds the handshake of a connection an on-demand pool opens for the
## caller, which then fails with `PgDeadlineExceeded` when the deadline is
## what ended it. A connection whose batch was abandoned drains before it is
## used again (core/cancel.nim): the adapter gives it back to the pool
## (`beginRelease`) only once its drain has ended, so it stays out of the
## pool meanwhile, still counted open. Each connection the pool opens gets
## the pool's cancel grace period (`cancelGraceMs`, 2 s unless configured)
## and counts into the pool's counters.
##
## COUNTERS, for tests and status reports (`stats`): `opened` (connections
## the pool has opened in all, not counting the self-test's), `open` and
## `idle`, `handshaking` (handshakes in progress now) and `maxHandshaking`
## (the highest that number has been), `refillFailures` (replacements that
## failed in a row); and, shared with its connections
## (core/connection.nim, `CancelCounters`), `draining` (connections whose
## abandoned batch is read to its end now), `cancelsSent` (cancel requests
## sent), `deadlinesExpired` (deadlines that passed, of `acquire` and of
## batches on its connections) and `closedAfterCancel` (connections closed
## because their drain did not end with the connection kept), and
## `noticesDropped` (server notices that reached a connection of the pool
## while the pool had no notice handler, core/connection.nim, NOTICES).

import std/[deques, monotimes, options, random, sets, sysrand, times]
import ../private/libpq
import ./[types, connection, ownership, procedures, rotating_target, selftest]
when defined(faststreamsPgTestSwitches):
  import ../private/test_switches

type
  PoolBinding* = ref object of RootObj
    ## An adapter's own state for a pool.
    adapter*: string ## the adapter module that created the pool, through which
                     ## alone it is used (core/ownership.nim)

  PoolWaiter* = ref object of RootObj
    ## A caller waiting in `acquire`, as the adapter represents it. How its
    ## wait ends is decided here, once (`endWait`): a connection handed to
    ## it (`handTo`) before its adapter ends the wait is the caller's, even
    ## when its timeout fired in the same turn of the loop, and a caller
    ## whose wait has ended is handed nothing more.
    abandoned*: bool ## the caller stopped waiting; no connection goes to it
    handed: PgConnection ## handed over and not yet taken (`endWait`)

  Jitter* = proc (): float {.closure, gcsafe.}
    ## Replaces the random source of a warm pool's refill: each call returns
    ## the fraction, in [0, 1], of the current step to wait (full jitter,
    ## module header). Left nil outside tests, which means the pool's own
    ## `rng`; tests set it to know the waits in advance.

  PgPool* = ref object
    rt: RotatingTarget       ## the target and how its credential is re-resolved
                             ## (core/rotating_target.nim); every new connection
                             ## goes through it
    binding: PoolBinding
    name*: string            ## for messages; never a secret
    profile*: PoolProfile
    maxSize*: int
    acquireTimeoutMs*: int
    idle: seq[PgConnection]
    open*: int               ## connections open right now, idle or lent out
    waiters: Deque[PoolWaiter]
    started*: bool
    refused*: string ## why the pool refuses to serve (a failed self-test, or why it is withheld); "" when it serves
    withheld*: bool ## set by `withhold`: the pool must never be opened (module header)
    opened*: int             ## how many connections the pool has opened in all
    warm*: bool              ## kept at its full size by a background refill (module header)
    handshaking*: int        ## handshakes in progress
    maxHandshaking*: int     ## the most handshakes that were ever in progress together
    refillFailures*: int     ## replacements that failed in a row; a success resets it to 0
    refilling: bool          ## a refill is running (never more than one per pool)
    refillQueued: bool       ## a refill is scheduled on the loop but has not started
    closed: bool             ## set by `close`, cleared by the next `start`
    jitter*: Jitter ## where the random fraction of the step comes from; nil means `rng`
    rng: Rand                ## this pool's own random generator (module header)
    owner: Owner             ## the thread and process that created it (core/ownership.nim)
    # The cancel grace period of its connections (module header, DEADLINES)
    # and the counters it shares with them (module header, COUNTERS).
    cancelGraceMs*: int
    counters: CancelCounters
    onNotice*: NoticeHandler ## given to every connection it opens
                               ## (core/connection.nim, NOTICES); nil: counted
    catalog: Catalog ## nil: none (module header, CATALOGS AND TYPE NAMES)
    typeNames: seq[string] ## the catalog's parameter type names, each once
    typeOids: TypeOids ## what the last passing self-test resolved them to

  PoolStats* = object
    ## A pool's counters at one moment (module header, COUNTERS).
    opened*, open*, idle*, handshaking*, maxHandshaking*, refillFailures*: int
    draining*, cancelsSent*, deadlinesExpired*, closedAfterCancel*: int
    noticesDropped*: int

  AcquireKind* = enum
    acquireIdle ## `conn` is an idle connection for the caller
    acquireOpen ## open a connection for the caller (already counted open)
    acquireWait ## wait until one is handed out

  AcquireDecision* = object
    kind*: AcquireKind
    conn*: PgConnection ## for `acquireIdle`
    refill*: bool       ## the pool closed a connection: schedule the refill
    deadline*: MonoTime ## when the caller stops waiting (`acquireTimedOut`)
    explicit*: bool     ## the caller gave the deadline; otherwise it is the
                        ## pool's acquire timeout
    openTimeoutMs*: int ## for `acquireOpen`: how long the handshake may take

  ReleaseDecision* = object
    refill*: bool ## schedule the refill
    reopenFor*: PoolWaiter ## open a connection for this caller (already counted open)

method deliver*(w: PoolWaiter; c: PgConnection) {.base, gcsafe,
    raises: [].} =
  ## Hands `c` to the waiting caller. It raises nothing, so that a release
  ## that hands a connection over always completes.
  discard

const
  RefillFirstDelayMs* = 1_000 ## the step after the first failed replacement
  RefillMaxDelayMs* = 30_000  ## the step doubles up to this
  PoolConnectTimeoutMs = 10_000 ## how long each of the pool's connections may take to open

when defined(faststreamsPgTestSwitches):
  const RetriedCancellationsCap = 16
    ## How often the fault `retry_cancelled` retries a cancelled refill, so
    ## that the faulty run ends (`refillProcedure`).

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

proc createPool*(name, target: string; profile: PoolProfile; maxSize: int;
                 acquireTimeoutMs: int; reresolve: Reresolver;
                 offLoopConnect, warm: bool; binding: PoolBinding;
                 cancelGraceMs = DefaultCancelGraceMs;
                 onNotice: NoticeHandler = nil;
                 catalog: openArray[Statement] = [];
                 hook: RootRef = nil): PgPool =
  ## A pool for an adapter, which keeps its own state in `binding`. The
  ## adapter's `newPgPool` documents the parameters.
  result = PgPool(name: name, rt: newRotatingTarget(target, reresolve, offLoopConnect),
         binding: binding, profile: profile, maxSize: maxSize,
         acquireTimeoutMs: acquireTimeoutMs, waiters: initDeque[PoolWaiter](),
         warm: warm, rng: poolRand(), owner: currentOwner(),
         cancelGraceMs: cancelGraceMs, counters: CancelCounters(),
         onNotice: onNotice)
  result.rt.hook = hook
  if catalog.len > 0:
    result.catalog = Catalog()
    for st in catalog:
      result.catalog.keys.incl catalogKey(st)
      if st.paramTypes.len == 0:
        for n in st.paramTypeNames:
          if n notin result.typeNames: result.typeNames.add n

proc binding*(p: PgPool): PoolBinding = p.binding
  ## The adapter's state for the pool.

proc checkOwner*(p: PgPool) =
  ## Raises `PgUsageError` unless the caller is the thread, in the process,
  ## that created `p` (module header). Every operation of the pool checks
  ## it first.
  checkOwner(p.owner, "pool " & p.name)

proc checkUse*(p: PgPool; adapter: string) =
  ## Raises `PgUsageError` unless the caller is the thread, in the process,
  ## that created `p` (`checkOwner`), and calls through `adapter`, the
  ## adapter module that created it (core/ownership.nim). Each operation of
  ## an adapter checks it first.
  p.checkOwner()
  checkAdapter(p.binding.adapter, adapter, "pool " & p.name)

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

proc idleCount*(p: PgPool): int = p.idle.len

proc stats*(p: PgPool): PoolStats =
  ## The pool's counters now (module header, COUNTERS).
  PoolStats(opened: p.opened, open: p.open, idle: p.idle.len,
            handshaking: p.handshaking, maxHandshaking: p.maxHandshaking,
            refillFailures: p.refillFailures,
            draining: p.counters.draining, cancelsSent: p.counters.cancelsSent,
            deadlinesExpired: p.counters.deadlinesExpired,
            closedAfterCancel: p.counters.closedAfterCancel,
            noticesDropped: p.counters.noticesDropped)

proc withhold*(p: PgPool; reason: string) =
  ## Marks the pool as withheld (module header): it will not start, and every
  ## `acquire` is refused with `reason`.
  p.checkOwner()
  p.withheld = true
  p.refused = reason

proc close*(p: PgPool) =
  ## Closes the idle connections. A warm pool also stops refilling until the
  ## next `start`; a replacement still being opened is closed when it
  ## arrives.
  p.checkOwner()
  p.closed = true
  for c in p.idle: c.closeConnection()
  p.open -= p.idle.len
  p.idle.setLen(0)

proc handTo*(p: PgPool; w: PoolWaiter; c: PgConnection): bool =
  ## Hands `c` to the waiting caller `w`, and wakes it (`deliver`); false,
  ## handing nothing, once its wait has ended (`endWait`).
  if w.abandoned: return false
  w.handed = c
  w.deliver(c)
  true

proc endWait*(p: PgPool; w: PoolWaiter): PgConnection =
  ## The adapter ends the wait of `w`, whatever woke it: a hand-over, its
  ## timeout or its caller's cancellation. Returns the connection handed to
  ## it, which the caller now holds, or nil; either way nothing is handed to
  ## it afterwards. So a hand-over and a timeout that land in the same turn
  ## of the loop decide one outcome: the connection is the caller's, never
  ## nobody's.
  w.abandoned = true
  result = w.handed
  w.handed = nil
  when defined(faststreamsPgTestSwitches):
    # The fault `lose_handover` (private/test_switches.nim): the timeout
    # wins, and what was handed over is dropped.
    if switchValue(poolSwitch) == "lose_handover": result = nil

proc handOut(p: PgPool; c: PgConnection): bool =
  ## Hands `c` to the earliest caller still waiting in `acquire`; false if
  ## there is none.
  while p.waiters.len > 0:
    let w = p.waiters.popFirst()
    if p.handTo(w, c): return true # else that caller's wait has ended
  false

# Starting

proc finishStart*(p: PgPool; reason: string) =
  ## Records the self-test's verdict. If it failed, for any reason the
  ## self-test reports, the verified-TLS policy's refusal of a connection
  ## string included, the pool refuses every `acquire` with the reason, and
  ## this raises `PgPoolRefused` carrying it, as each refusal of `acquire`
  ## does; a later `start` that passes makes it serve again. The adapter
  ## then starts a warm pool's refill.
  p.started = true
  p.refused = reason
  if reason.len > 0:
    raise poolRefused("pool " & p.name & " (" & $p.profile &
                      ") failed its self-test: " & reason)
  p.closed = false

proc startProcedure*(p: PgPool; ctx: SelfTestContext): Procedure =
  ## The self-test `start` runs (core/selftest.nim), which also resolves the
  ## catalog's parameter type names (module header, CATALOGS AND TYPE
  ## NAMES); `finishStart(p, ctx)` records its verdict.
  ctx.typeNames = p.typeNames
  selfTestProcedure(p.rt, p.profile, 4, ctx)

proc finishStart*(p: PgPool; ctx: SelfTestContext) =
  ## Records the verdict of `startProcedure`, and the OIDs it resolved
  ## (`finishStart` above).
  if ctx.reason.len == 0: p.typeOids = ctx.typeOids
  p.finishStart(ctx.reason)

# Acquiring and releasing

proc beginAcquire*(p: PgPool; deadline = none(MonoTime)): AcquireDecision =
  ## How `acquire` serves its caller: an idle connection, or else, for an
  ## on-demand pool that is not full, a new one, or else the first one
  ## released (or, in a warm pool, opened by the refill). A warm pool never
  ## opens one here. The caller waits until `deadline`, or for the pool's
  ## acquire timeout when it is none (module header, DEADLINES). Raises
  ## `PgPoolRefused` when the pool refuses to serve.
  # Check the refusal first, so that a withheld pool, which is never
  # started, reports its reason.
  if p.refused.len > 0:
    raise poolRefused("pool " & p.name & " refuses to serve: " & p.refused)
  if not p.started:
    raise poolRefused("pool " & p.name & " was not started (no self-test)")
  result.explicit = deadline.isSome
  result.deadline =
    if deadline.isSome: deadline.get
    else: getMonoTime() + initDuration(milliseconds = p.acquireTimeoutMs)
  while p.idle.len > 0:
    let c = p.idle.pop()
    if c.isOpen:
      result.kind = acquireIdle
      result.conn = c
      return
    dec p.open
    result.refill = true
  if result.explicit and millisUntil(result.deadline) <= 0:
    # The deadline has passed already: no connection is opened for a caller
    # who cannot wait for it, and the wait ends at once.
    result.kind = acquireWait
    return
  if not p.warm and p.open < p.maxSize:
    inc p.open
    result.kind = acquireOpen
    # An explicit deadline bounds the handshake too, which then never
    # waits longer than the caller would.
    result.openTimeoutMs =
      if result.explicit:
        min(PoolConnectTimeoutMs, max(0, millisUntil(result.deadline)))
      else: PoolConnectTimeoutMs
    return
  result.kind = acquireWait

proc wait*(p: PgPool; w: PoolWaiter) =
  ## Queues a caller of `acquire` that waits for a connection.
  p.waiters.addLast w

proc openFailed*(p: PgPool) =
  ## A connection the pool counted open could not be opened.
  dec p.open

proc acquireTimedOut*(p: PgPool; d: AcquireDecision): ref PgDeadlineExceeded =
  ## The error of an `acquire` that waited in vain, until the deadline of its
  ## decision `d`, which the adapter raises; counted in `deadlinesExpired`.
  inc p.counters.deadlinesExpired
  deadlineExceeded(
    if d.explicit: "no connection of pool " & p.name & " before its deadline"
    else: "no connection of pool " & p.name & " within " &
      $p.acquireTimeoutMs & " ms")

proc acquireOpenFailed*(p: PgPool; d: AcquireDecision;
                        e: ref CatchableError): ref CatchableError =
  ## A connection the pool counted open for the caller of `acquire` (an
  ## `acquireOpen` decision `d`) could not be opened, with `e`: gives back
  ## its count (`openFailed`), and returns the error the caller gets: `e`,
  ## or `PgDeadlineExceeded` when the caller's deadline ended the handshake
  ## (module header, DEADLINES).
  p.openFailed()
  if d.explicit and e of PgConnectionError and
      millisUntil(d.deadline) <= 0:
    return p.acquireTimedOut(d)
  e

proc beginRelease*(p: PgPool; c: PgConnection): ReleaseDecision =
  ## Takes a connection back. A connection that failed, is retired or is
  ## still inside a transaction is closed instead of reused; a warm pool
  ## then refills in the background, and an on-demand pool opens a
  ## replacement for the first caller waiting.
  let reuse = c.isOpen and not c.retire and c.transactionStatus == PQTRANS_IDLE
  if not reuse:
    c.closeConnection()
    dec p.open
  if p.warm:
    if reuse:
      if not p.handOut(c): p.idle.add c
    else:
      result.refill = true
    return
  while p.waiters.len > 0:
    let w = p.waiters.popFirst()
    if w.abandoned: continue
    if reuse:
      discard p.handTo(w, c)
      return
    # Open a new connection for that caller in place of the closed one.
    inc p.open
    result.reopenFor = w
    return
  if reuse: p.idle.add c

# The handshake and the refill

proc handshakeProcedure*(p: PgPool; ctx: StepContext;
                         timeoutMs = PoolConnectTimeoutMs): Procedure =
  ## Opens one new connection for the pool through its rotating target,
  ## waiting at most `timeoutMs` for it, and counts it; the connection gets
  ## the pool's cancel grace period and counters (module header, DEADLINES)
  ## and is left in `ctx` (`connected`).
  result = iterator (): Step {.closure.} =
    inc p.handshaking
    p.maxHandshaking = max(p.maxHandshaking, p.handshaking)
    try:
      let connecting = p.rt.connectProcedure(p.profile, timeoutMs, ctx)
      for s in connecting(): yield s
      let c = ctx.connected()
      c.cancelGraceMs = p.cancelGraceMs
      c.counters = p.counters
      c.onNotice = p.onNotice
      c.typeOids = p.typeOids
      c.catalog = p.catalog
      inc p.opened
    finally:
      dec p.handshaking

proc requestRefill*(p: PgPool): bool =
  ## Whether the adapter must schedule a warm pool's refill on its loop: not
  ## for an on-demand or closed pool, nor when one is running or scheduled
  ## already. A true answer counts the refill as scheduled.
  if not p.warm or p.closed or p.refilling or p.refillQueued: return false
  p.refillQueued = true
  true

proc refillDue*(p: PgPool): bool =
  ## Called from the loop where the adapter scheduled the refill: whether to
  ## run it now (`refillProcedure`), since the pool may have been filled or
  ## closed meanwhile.
  p.refillQueued = false
  not p.refilling and not p.closed and p.open < p.maxSize

proc logRefillFailure(p: PgPool; msg: string; waitMs: int) =
  try:
    stderr.writeLine "faststreams_pg: pool ", p.name,
                     ": a replacement connection failed (", msg,
                     "); retrying in ", waitMs,
                     " ms (a random wait within the step of ",
                     refillDelayMs(p.refillFailures), " ms)"
  except IOError: discard # failing to log must not stop the refill

proc refillProcedure*(p: PgPool; ctx: StepContext): Procedure =
  ## Opens replacements, one at a time, until the pool is back at its size,
  ## waiting `refillWaitMs` (a random part of the step `refillDelayMs`) after
  ## every failure (module header). Ends once the pool is full or closed, or
  ## when its adapter unwinds it (core/procedures.nim, CANCELLATION): then
  ## it raises the cancellation without retrying, and the replacement it was
  ## opening is no longer counted.
  result = iterator (): Step {.closure.} =
    p.refilling = true
    when defined(faststreamsPgTestSwitches):
      # The fault `retry_cancelled` (private/test_switches.nim): a
      # cancellation is retried like any failure, as the refill did before
      # it asked (`cancelled`), at most `RetriedCancellationsCap` times.
      let retryCancelled = switchValue(poolSwitch) == "retry_cancelled"
      var retriedCancellations = 0
    try:
      while not p.closed and p.open < p.maxSize:
        inc p.open # a connection counts as open while it is being opened
        var c: PgConnection = nil
        var failure: ref CatchableError = nil
        try:
          let opening = p.handshakeProcedure(ctx)
          for s in opening(): yield s
          c = ctx.connected()
        except CatchableError as e:
          failure = e
        if failure != nil:
          dec p.open
          var retry = not ctx.cancelled
          when defined(faststreamsPgTestSwitches):
            if not retry and retryCancelled and
                retriedCancellations < RetriedCancellationsCap:
              inc retriedCancellations
              retry = true
          # Once its adapter unwinds it, every attempt fails at once with
          # the same cancellation, which the adapter answers without
          # waiting for anything: a retry would spin forever.
          if not retry: raise failure
          inc p.refillFailures
          let ms = p.refillWaitMs(p.refillFailures)
          p.logRefillFailure(failure.msg, ms)
          yield sleepStep(ms)
          var readWait = true
          when defined(faststreamsPgTestSwitches):
            readWait = not retryCancelled
          if readWait: ctx.slept() # a cancelled wait ends the refill here
          continue
        p.refillFailures = 0
        if p.closed:
          c.closeConnection()
          dec p.open
          break
        if not p.handOut(c): p.idle.add c
    finally:
      p.refilling = false
