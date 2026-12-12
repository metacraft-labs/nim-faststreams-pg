# SPDX-License-Identifier: Apache-2.0

## The conformance suite's view of the blocking facade
## (src/faststreams_pg/blocking.nim): each operation of a
## `ConformanceAdapter` (conformance_suite.nim) is the facade's own
## procedure, which returns its value or raises its error once its wait in
## poll(2) is over.
## The facade abandons a batch only by its deadline: its batches take no
## `Canceller`, and a call has no future to cancel.
##
## Stand-ins: none. The operations are the facade's own, on real servers.

import std/[monotimes, os, times]
import faststreams_pg/blocking
import ./conformance_suite

proc connect(target: string; profile: PoolProfile): PgConnection =
  connectPg(target, profile)

proc batch(c: PgConnection; items: seq[BatchItem]): seq[Outcome] =
  c.runBatch(items)

proc owned(c: PgConnection; stmt: Statement; params: seq[PgParam]): PgResult =
  c.query(stmt, params)

proc borrowed(c: PgConnection; stmt: Statement; params: seq[PgParam];
              onRow: proc (row: PgRowBorrowed) {.closure.}): int64 =
  c.forEachRow(stmt, params, onRow)

proc execute(c: PgConnection; sql: string): int64 =
  c.exec(sql)

proc script(c: PgConnection; sql: string) =
  c.runScript(sql)

proc subscribe(c: PgConnection; channel: string; onNotify: NotifyHandler) =
  c.listen(channel, onNotify)

proc waitNotifications(c: PgConnection; timeoutMs: int): bool =
  c.pumpNotifications(timeoutMs)

proc profileSelfTest(target: string; profile: PoolProfile): string =
  selfTest(target, profile)

proc newPool(name, target: string; profile: PoolProfile;
             maxSize: int): PgPool =
  newPgPool(name, target, profile, maxSize = maxSize)

proc hookOf(o: PoolOptions): OnConnect =
  if o.hookScript.len == 0 and o.hookCheck.len == 0: return nil
  let runs = o.hookRuns
  let (script, check) = (o.hookScript, o.hookCheck)
  result = proc (c: PgConnection) {.gcsafe.} =
    # The hook runs on the pool's own thread, which owns what it reaches.
    {.cast(gcsafe).}:
      if runs != nil: inc runs[]
      if script.len > 0: c.runScript(script)
      if check.len > 0:
        let r = c.query(check)
        let v = r.rows[0].values[0].get("NULL")
        if v != "ok": raise newException(ValueError, v)

proc newPoolWith(name, target: string; profile: PoolProfile; maxSize: int;
                 options: PoolOptions): PgPool =
  newPgPool(name, target, profile, maxSize = maxSize,
            onNotice = options.onNotice, catalog = options.catalog,
            warm = options.warm, onConnect = hookOf(options))

proc startPool(p: PgPool) =
  p.start()

proc acquireFrom(p: PgPool): PgConnection =
  p.acquire()

proc releaseTo(p: PgPool; c: PgConnection) =
  p.release(c)

proc batchWithin(c: PgConnection; items: seq[BatchItem];
                 deadline: Deadline): seq[Outcome] =
  c.runBatch(items, deadline)

proc refillPool(p: PgPool) = p.refill()

proc pumpLoop(p: PgPool; ms: int) =
  ## No loop runs the refill here: the pool's `refill` runs it, and returns
  ## while it waits after a failure.
  let until = getMonoTime() + initDuration(milliseconds = ms)
  while getMonoTime() < until:
    p.refill()
    os.sleep(50)

proc rollback(c: PgConnection) = c.rollbackIfOpen()

proc blockingAdapter*(): ConformanceAdapter =
  ConformanceAdapter(name: "blocking", connect: connect, runBatch: batch,
                     query: owned, forEachRow: borrowed, exec: execute,
                     runScript: script, rollbackIfOpen: rollback,
                     refill: refillPool, pump: pumpLoop,
                     listen: subscribe, waitNotifications: waitNotifications,
                     selfTest: profileSelfTest, newPool: newPool,
                     newPoolWith: newPoolWith,
                     start: startPool, acquire: acquireFrom,
                     release: releaseTo,
                     runBatchWithin: batchWithin)
