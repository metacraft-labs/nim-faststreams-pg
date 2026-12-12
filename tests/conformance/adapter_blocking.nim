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

proc newPoolWith(name, target: string; profile: PoolProfile; maxSize: int;
                 options: PoolOptions): PgPool =
  newPgPool(name, target, profile, maxSize = maxSize,
            onNotice = options.onNotice, catalog = options.catalog)

proc startPool(p: PgPool) =
  p.start()

proc acquireFrom(p: PgPool): PgConnection =
  p.acquire()

proc releaseTo(p: PgPool; c: PgConnection) =
  p.release(c)

proc batchWithin(c: PgConnection; items: seq[BatchItem];
                 deadline: Deadline): seq[Outcome] =
  c.runBatch(items, deadline)

proc blockingAdapter*(): ConformanceAdapter =
  ConformanceAdapter(name: "blocking", connect: connect, runBatch: batch,
                     query: owned, forEachRow: borrowed, exec: execute,
                     runScript: script,
                     listen: subscribe, waitNotifications: waitNotifications,
                     selfTest: profileSelfTest, newPool: newPool,
                     newPoolWith: newPoolWith,
                     start: startPool, acquire: acquireFrom,
                     release: releaseTo,
                     runBatchWithin: batchWithin)
