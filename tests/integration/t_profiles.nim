# SPDX-License-Identifier: Apache-2.0

## test_profile_matrix_and_self_tests: each capability profile is proved by
## its pool's self-test against the pooler it is made for, and a generic
## statement catalog runs under it in the profile's statement mode.
##
## The matrix, on PostgreSQL 16 and 17:
## - `txPrepared` through PgBouncer in transaction pooling with
##   `max_prepared_statements = 256`, and again with 2, which forces PgBouncer
##   to evict statements from a server connection and prepare them again;
## - `txUnnamed` through PgBouncer with `max_prepared_statements = 0`;
## - `session` directly on PostgreSQL.
## For each: the self-test passes (`selfTest` and the pool's `start`), and
## the catalog (an `items` and an `item_events` table; nine statements that
## insert, read, update, join, aggregate and delete) runs through the pool on
## three connections at once, each statement in transactions of its own and
## inside an explicit transaction, with every result checked.
##
## Vacuity guard: each profile's statement mode is observed. `txPrepared`
## clients hold named statements; the server connections behind
## `max_prepared_statements = 2` never hold more than 2 of them, while those
## behind 256 hold more than 2 (so the bound is not met by accident); every
## sample is taken in the same transaction as the statements, so it reads
## the server connection that ran them. `txUnnamed` clients hold no named
## statement. The `session` server lists every named statement of its
## client in `pg_prepared_statements`.
##
## Negative controls: a profile mismatched with its pooler fails the
## self-test at start, and that pool refuses every `acquire` with the reason:
## `txPrepared` against `max_prepared_statements = 0` (named statements do
## not survive a move to another server connection), `session` against a
## transaction pool, and `txPrepared` against a PgBouncer in session pooling
## (the second transaction cannot move).
##
## Stand-ins: none. Real PostgreSQL 16 and 17 servers and real PgBouncer
## instances, among them one in session pooling that this test asks the
## harness for.

import std/[asyncdispatch, exitprocs, options, sequtils, strutils, unittest]
import faststreams_pg/asyncdispatch
import ../harness

const
  schema = [
    "CREATE TABLE items (id bigserial PRIMARY KEY, name text NOT NULL, " &
      "qty int4 NOT NULL DEFAULT 0)",
    "CREATE TABLE item_events (id bigserial PRIMARY KEY, item_id bigint NOT NULL " &
      "REFERENCES items (id) ON DELETE CASCADE, kind text NOT NULL)"]
  connectionsAtOnce = 3
  roundsPerConnection = 3

let
  insertItem = statement(
    "INSERT INTO items (name, qty) VALUES ($1, $2) RETURNING id", [TextOid, Int4Oid])
  itemById = statement("SELECT id, name, qty FROM items WHERE id = $1", [Int8Oid])
  renameItem = statement("UPDATE items SET name = $2 WHERE id = $1", [Int8Oid, TextOid])
  addQty = statement(
    "UPDATE items SET qty = qty + $2 WHERE id = $1 RETURNING qty", [Int8Oid, Int4Oid])
  logEvent = statement(
    "INSERT INTO item_events (item_id, kind) VALUES ($1, $2)", [Int8Oid, TextOid])
  eventsOf = statement(
    "SELECT kind FROM item_events WHERE item_id = $1 ORDER BY id", [Int8Oid])
  countNamed = statement("SELECT count(*) FROM items WHERE name LIKE $1", [TextOid])
  withEvents = statement(
    "SELECT i.name, count(e.id) FROM items i LEFT JOIN item_events e " &
    "ON e.item_id = i.id WHERE i.id = $1 GROUP BY i.name", [Int8Oid])
  deleteItem = statement("DELETE FROM items WHERE id = $1", [Int8Oid])
  catalog = [insertItem, itemById, renameItem, addQty, logEvent, eventsOf,
             countNamed, withEvents, deleteItem]
  preparedCount = statement(
    "SELECT count(*)::text FROM pg_prepared_statements")
  preparedNamesOnServer = statement("SELECT name FROM pg_prepared_statements")

proc value(r: PgResult; row = 0; col = 0): string =
  if row < r.rows.len and col < r.rows[row].values.len:
    r.rows[row].values[col].get("NULL")
  else:
    "(no row " & $row & ")"

proc checkThat(failures: var seq[string]; what: string; ok: bool; got: string) =
  if not ok: failures.add what & ": got " & got

proc oneRound(c: PgConnection; tag: string): Future[seq[string]] {.async.} =
  ## Every catalog statement once, checked; most in a transaction of its
  ## own, two of them in an explicit one. Returns the failures.
  var failures: seq[string]
  let name = "item-" & tag
  let inserted = await c.query(insertItem, [param(name), param(3)])
  let id = inserted.value
  failures.checkThat("insert", inserted.rows.len == 1 and id.len > 0, id)
  let renamed = await c.runBatch(@[item(renameItem, [param(id), param(
      "renamed-" & tag)])])
  failures.checkThat("rename", renamed[0].ok and
                     renamed[0].result.rowsAffected == 1, renamed[0].message)
  let qty = await c.query(addQty, [param(id), param(4)])
  failures.checkThat("add to qty", qty.value == "7", qty.value)
  # A batch of its own for each use: a batch that uses a named statement
  # twice before the connection has prepared it queues two Parse messages
  # for the name, and the second is refused (by PostgreSQL, 42P05, or by
  # PgBouncer, which then drops the client).
  for kind in ["created", "renamed"]:
    let logged = await c.runBatch(@[item(logEvent, [param(id), param(kind)])])
    failures.checkThat("log event " & kind, logged[0].ok and
                       logged[0].result.rowsAffected == 1, logged[0].message)
  let events = await c.query(eventsOf, [param(id)])
  failures.checkThat("events of the item", events.rows.mapIt(
      it.values[0].get) == @["created", "renamed"], $events.rows.len)
  let counted = await c.query(countNamed, [param("renamed-" & tag)])
  failures.checkThat("count by name", counted.value == "1", counted.value)
  let joined = await c.query(withEvents, [param(id)])
  failures.checkThat("join", joined.value(0, 0) == "renamed-" & tag and
                     joined.value(0, 1) == "2", joined.value(0, 0))
  let inTx = await c.runBatch(@[item(Statement(sql: "BEGIN")),
                                item(itemById, [param(id)]),
                                item(addQty, [param(id), param(1)]),
                                item(Statement(sql: "COMMIT"))])
  failures.checkThat("explicit transaction", inTx.allIt(it.ok) and
                     inTx[1].result.value(0, 2) == "7" and
                     inTx[2].result.value == "8", $inTx.mapIt(it.message))
  let deleted = await c.runBatch(@[item(deleteItem, [param(id)])])
  failures.checkThat("delete", deleted[0].ok and
                     deleted[0].result.rowsAffected == 1, deleted[0].message)
  let gone = await c.query(itemById, [param(id)])
  failures.checkThat("gone after delete", gone.rows.len == 0, $gone.rows.len)
  return failures

proc worker(p: PgPool; tag: string): Future[seq[string]] {.async.} =
  ## `roundsPerConnection` rounds on one connection of the pool.
  var failures: seq[string]
  let c = await p.acquire()
  try:
    for round in 1 .. roundsPerConnection:
      failures.add await c.oneRound(tag & "-" & $round)
  finally:
    p.release(c)
  return failures

proc runCatalog(p: PgPool; label: string): Future[seq[string]] {.async.} =
  ## The catalog through the pool, on `connectionsAtOnce` connections at
  ## once; the failures.
  var failures: seq[string]
  var workers: seq[Future[seq[string]]]
  for n in 1 .. connectionsAtOnce:
    workers.add p.worker(label.replace(" ", "-").replace(",", "") & "-" & $n)
  for w in workers:
    try:
      failures.add await w
    except CatchableError as e:
      failures.add "a worker failed: " & e.msg
  return failures

proc serverSample(c: PgConnection): Future[int] {.async.} =
  ## The named statements the server connection holds, counted in the same
  ## transaction as four read-only catalog statements, so the count is that
  ## of the server connection that ran them.
  let outs = await c.runBatch(@[item(Statement(sql: "BEGIN")),
                                item(itemById, [param(-1)]),
                                item(eventsOf, [param(-1)]),
                                item(countNamed, [param("nothing")]),
                                item(withEvents, [param(-1)]),
                                item(preparedCount),
                                item(Statement(sql: "COMMIT"))])
  for o in outs:
    if not o.ok: raise newException(CatchableError, o.message)
  return parseInt(outs[5].result.value)

proc refusedAcquire(p: PgPool): Future[string] {.async.} =
  ## The message of the refusal of `acquire`, or "" when it was not refused.
  try:
    let c = await p.acquire()
    p.release(c)
    return ""
  except PoolRefused as e:
    return e.msg

var cfg = defaultConfig()
cfg.bouncers.add BouncerSpec(name: "session", maxPreparedStatements: 0,
                             poolMode: sessionPooling)
var h = startHarness(cfg)
try:
  for c in h.clusters:
    let direct = waitFor connectPg(h.target(c, unixSocket), session)
    for sql in schema:
      discard waitFor direct.exec(sql)
    direct.close()

  for c in h.clusters:
    let pg = "PostgreSQL " & $c.major
    let database = poolDatabase(c.major)

    for (instance, profile) in [("tx256", txPrepared), ("tx2", txPrepared),
                                ("tx0", txUnnamed)]:
      let target = h.target(h.bouncer(instance), database, tcp)
      let label = pg & ", " & $profile & " through PgBouncer " & instance
      suite "test_profile_matrix_and_self_tests: " & label:
        let pool = newPgPool(label, target, profile, maxSize = 4)
        test "the self-test passes":
          let reason = waitFor selfTest(target, profile)
          checkpoint reason
          check reason == ""
          waitFor pool.start()
          check pool.refused == ""
        test "every catalog statement runs under " & $profile:
          let failures = waitFor pool.runCatalog(label)
          checkpoint $failures
          check failures.len == 0
        test "the statement mode is observed":
          let probe = waitFor pool.acquire()
          try:
            let names = probe.preparedNames.len
            echo "    named statements the client holds: ", names
            case profile
            of txPrepared:
              check names >= catalog.len
              var samples: seq[int]
              for _ in 1 .. 5:
                samples.add waitFor probe.serverSample()
              echo "    named statements on the server connection: ", samples
              if instance == "tx2":
                check samples.allIt(it <= 2)
              else:
                check samples.allIt(it > 2)
            of txUnnamed:
              check names == 0
            of session:
              discard
          finally:
            pool.release(probe)
        pool.close()

    block:
      let target = h.target(c, tcp)
      let label = pg & ", session directly"
      suite "test_profile_matrix_and_self_tests: " & label:
        let pool = newPgPool(label, target, session, maxSize = 4)
        test "the self-test passes":
          let reason = waitFor selfTest(target, session)
          checkpoint reason
          check reason == ""
          waitFor pool.start()
          check pool.refused == ""
        test "every catalog statement runs under session":
          let failures = waitFor pool.runCatalog(label)
          checkpoint $failures
          check failures.len == 0
        test "the statement mode is observed":
          let probe = waitFor pool.acquire()
          try:
            let mine = probe.preparedNames
            let server = waitFor probe.query(preparedNamesOnServer)
            let onServer = server.rows.countIt(it.values[0].get in mine)
            echo "    named statements of the client: ", mine.len,
              ", of them on the server: ", onServer
            check mine.len >= catalog.len
            check onServer == mine.len
          finally:
            pool.release(probe)
        pool.close()

    suite "test_profile_matrix_and_self_tests: " & pg & ", negative controls":
      test "txPrepared against max_prepared_statements = 0 fails at start":
        let target = h.target(h.bouncer("tx0"), database, tcp)
        let reason = waitFor selfTest(target, txPrepared)
        checkpoint reason
        check "max_prepared_statements" in reason
        let pool = newPgPool("txPrepared-on-tx0", target, txPrepared)
        expect PoolSelfTestError:
          waitFor pool.start()
        let refusal = waitFor pool.refusedAcquire()
        checkpoint refusal
        check "max_prepared_statements" in refusal
      test "session against a transaction pool fails at start":
        let target = h.target(h.bouncer("tx256"), database, tcp)
        let reason = waitFor selfTest(target, session)
        checkpoint reason
        check "transaction pool, not a session" in reason
        let pool = newPgPool("session-on-tx256", target, session)
        expect PoolSelfTestError:
          waitFor pool.start()
        let refusal = waitFor pool.refusedAcquire()
        checkpoint refusal
        check "transaction pool, not a session" in refusal
      test "txPrepared against a session pool fails at start":
        let target = h.target(h.bouncer("session"), database, tcp)
        let reason = waitFor selfTest(target, txPrepared)
        checkpoint reason
        check "could not be moved to another server connection" in reason
        let pool = newPgPool("txPrepared-on-session", target, txPrepared)
        expect PoolSelfTestError:
          waitFor pool.start()
        let refusal = waitFor pool.refusedAcquire()
        checkpoint refusal
        check "could not be moved to another server connection" in refusal
finally:
  h.stop(printLogs = getProgramResult() != 0)
