# SPDX-License-Identifier: Apache-2.0

## Procedures: what the library does in several connections and batches in
## a row, such as following a rotated credential (core/rotating_target.nim)
## or a pool's self-test, handshake and refill (core/selftest.nim,
## core/pool.nim), written once for every event loop.
##
## A procedure is a closure iterator that never waits. Whenever it would
## have to, it yields a `Step`: open a connection, run a batch, or sleep.
## The adapter that drives it (asyncdispatch.nim) performs the step with its
## own futures and timers, records the answer in the procedure's
## `StepContext`, and resumes the procedure. The procedure then reads the
## answer (`connected`, `ran`), and an error the step failed with is raised
## right there, inside the procedure, so the procedure's own `try`
## statements handle it as they would an error of a call. A procedure may
## run another one by yielding each of its steps in turn; both share the
## context.
##
## A procedure ends when the iterator finishes, or raises. One that opens a
## connection for its caller leaves it in the context as the answer of its
## last step, so that `connected` returns it to the caller, as after a
## `stepConnect` the caller yielded itself.

import ./[types, connection]

type
  StepKind* = enum
    stepConnect ## open a connection (`conninfo`, `profile`, `timeoutMs`, `offLoop`)
    stepBatch ## run `items` as one batch on `conn`
    stepSleep ## wait `ms` milliseconds

  Step* = object
    case kind*: StepKind
    of stepConnect:
      conninfo*: string
      profile*: PoolProfile
      timeoutMs*: int
      offLoop*: bool
    of stepBatch:
      conn*: PgConnection
      items*: seq[BatchItem]
    of stepSleep:
      ms*: int

  Procedure* = iterator (): Step {.closure.}

  StepContext* = ref object of RootObj
    ## Where the adapter leaves the answer to the last step a procedure
    ## yielded. A procedure that returns a value extends it.
    connection: PgConnection
    outcomes: seq[Outcome]
    failure: ref CatchableError

proc connectStep*(conninfo: string; profile: PoolProfile; timeoutMs: int;
                  offLoop: bool): Step =
  Step(kind: stepConnect, conninfo: conninfo, profile: profile,
       timeoutMs: timeoutMs, offLoop: offLoop)

proc batchStep*(conn: PgConnection; items: seq[BatchItem]): Step =
  Step(kind: stepBatch, conn: conn, items: items)

proc sleepStep*(ms: int): Step = Step(kind: stepSleep, ms: ms)

proc answer*(ctx: StepContext; c: PgConnection) =
  ## The connection a `stepConnect` opened.
  ctx.connection = c
  ctx.outcomes = @[]
  ctx.failure = nil

proc answer*(ctx: StepContext; outcomes: sink seq[Outcome]) =
  ## The outcomes of the batch a `stepBatch` ran.
  ctx.connection = nil
  ctx.outcomes = outcomes
  ctx.failure = nil

proc answerFailure*(ctx: StepContext; e: ref CatchableError) =
  ## The error the step failed with.
  ctx.connection = nil
  ctx.outcomes = @[]
  ctx.failure = e

proc answerDone*(ctx: StepContext) =
  ## A step with nothing to answer: a `stepSleep` that has ended.
  ctx.connection = nil
  ctx.outcomes = @[]
  ctx.failure = nil

proc raiseFailure(ctx: StepContext) =
  if ctx.failure != nil:
    let e = ctx.failure
    ctx.failure = nil
    raise e

proc connected*(ctx: StepContext): PgConnection =
  ## The connection the last step opened; raises the error it failed with.
  ctx.raiseFailure()
  ctx.connection

proc ran*(ctx: StepContext): seq[Outcome] =
  ## The outcomes of the batch the last step ran; raises the error it
  ## failed with.
  ctx.raiseFailure()
  ctx.outcomes
