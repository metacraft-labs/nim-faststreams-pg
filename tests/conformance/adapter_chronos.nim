# SPDX-License-Identifier: Apache-2.0

## The conformance suite's view of the chronos adapter
## (src/faststreams_pg/chronos.nim): each operation of a `ConformanceAdapter`
## (conformance_suite.nim) runs the adapter's own procedure and waits for its
## future with chronos's `waitFor`, which runs the chronos dispatcher until
## the future completes, and returns its value or raises its error.
##
## Stand-ins: none. The operations are the adapter's own, on real servers.

import pkg/chronos
import faststreams_pg/chronos
import ./conformance_suite

proc connect(target: string; profile: PoolProfile): PgConnection =
  waitFor connectPg(target, profile)

proc batch(c: PgConnection; items: seq[BatchItem]): seq[Outcome] =
  waitFor c.runBatch(items)

proc owned(c: PgConnection; stmt: Statement; params: seq[PgParam]): PgResult =
  waitFor c.query(stmt, params)

proc borrowed(c: PgConnection; stmt: Statement; params: seq[PgParam];
              onRow: proc (row: PgRowBorrowed) {.closure.}): int64 =
  waitFor c.forEachRow(stmt, params, onRow)

proc execute(c: PgConnection; sql: string): int64 =
  waitFor c.exec(sql)

proc script(c: PgConnection; sql: string) =
  waitFor c.runScript(sql)

proc subscribe(c: PgConnection; channel: string; onNotify: NotifyHandler) =
  waitFor c.listen(channel, onNotify)

proc waitNotifications(c: PgConnection; timeoutMs: int): bool =
  waitFor c.pumpNotifications(timeoutMs)

proc profileSelfTest(target: string; profile: PoolProfile): string =
  waitFor selfTest(target, profile)

proc newPool(name, target: string; profile: PoolProfile;
             maxSize: int): PgPool =
  newPgPool(name, target, profile, maxSize = maxSize)

proc hookOf(o: PoolOptions): OnConnect =
  if o.hookScript.len == 0 and o.hookCheck.len == 0: return nil
  let runs = o.hookRuns
  let (script, check) = (o.hookScript, o.hookCheck)
  result = proc (c: PgConnection): Future[void] {.async: (
      raises: [CatchableError]), gcsafe.} =
    # The hook runs on the pool's own thread, which owns what it reaches.
    {.cast(gcsafe).}:
      if runs != nil: inc runs[]
      if script.len > 0: await c.runScript(script)
      if check.len > 0:
        let r = await c.query(check)
        let v = r.rows[0].values[0].get("NULL")
        if v != "ok": raise newException(ValueError, v)

proc newPoolWith(name, target: string; profile: PoolProfile; maxSize: int;
                 options: PoolOptions): PgPool =
  newPgPool(name, target, profile, maxSize = maxSize,
            onNotice = options.onNotice, catalog = options.catalog,
            warm = options.warm, onConnect = hookOf(options))

proc startPool(p: PgPool) =
  waitFor p.start()

proc acquireFrom(p: PgPool): PgConnection =
  waitFor p.acquire()

proc releaseTo(p: PgPool; c: PgConnection) =
  p.release(c)

proc batchWithin(c: PgConnection; items: seq[BatchItem];
                 deadline: Deadline): seq[Outcome] =
  waitFor c.runBatch(items, deadline)

proc batchCancelled(c: PgConnection; items: seq[BatchItem];
                    afterMs: int): seq[Outcome] =
  let canceller = newCanceller()
  let fut = c.runBatch(items, canceller = canceller)
  waitFor sleepAsync(milliseconds(afterMs))
  canceller.cancel()
  waitFor fut

proc batchFutureCancelled(c: PgConnection; items: seq[BatchItem];
                          afterMs: int): seq[Outcome] =
  ## Cancels the batch's future, and waits for it, which then raises
  ## chronos's `CancelledError`.
  let fut = c.runBatch(items)
  waitFor sleepAsync(milliseconds(afterMs))
  waitFor fut.cancelAndWait()
  waitFor fut

proc refillPool(p: PgPool) = p.refill()

proc pumpLoop(p: PgPool; ms: int) = waitFor sleepAsync(milliseconds(ms))

proc rollback(c: PgConnection) = waitFor c.rollbackIfOpen()

proc chronosAdapter*(): ConformanceAdapter =
  ConformanceAdapter(name: "chronos", connect: connect, runBatch: batch,
                     query: owned, forEachRow: borrowed, exec: execute,
                     runScript: script, rollbackIfOpen: rollback,
                     refill: refillPool, pump: pumpLoop,
                     listen: subscribe, waitNotifications: waitNotifications,
                     selfTest: profileSelfTest, newPool: newPool,
                     newPoolWith: newPoolWith,
                     start: startPool, acquire: acquireFrom,
                     release: releaseTo,
                     runBatchWithin: batchWithin,
                     runBatchCancelled: batchCancelled,
                     runBatchFutureCancelled: batchFutureCancelled)
