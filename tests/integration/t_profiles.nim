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
## inside an explicit transaction, with every result checked. One batch logs
## two events with the same statement, which in a connection's first round
## the connection has not prepared yet.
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
## test_batch_prepares_a_statement_once: a batch prepares a named statement
## that its connection has not prepared yet once, before the statement's
## first use, and the connection's record of what it has prepared stays
## exact whatever fails in a batch (src/faststreams_pg/core/batch.nim, BATCHES).
## On PostgreSQL 16 and 17, directly (`session`) and through PgBouncer with
## `max_prepared_statements = 256` (`txPrepared`), each case on connections
## of its own:
## 1. one batch uses a new statement twice, and both uses run with their own
##    results. A second Parse of the name would fail with 42P05 directly, and
##    through PgBouncer it would end the connection ("prepared statement name
##    is already in use");
## 2. a statement fails after a new statement's two uses: the new statement
##    stays prepared, although the batch's transaction was rolled back, so
##    the next batch that uses it only binds and executes it;
## 3. a statement fails before a new statement's two uses: the server skipped
##    their Parse, so the statement is not taken for prepared, and the next
##    batch that uses it twice prepares it once. Directly, that batch runs on
##    the same connection. Through PgBouncer, which recorded the name when it
##    saw the skipped Parse, the connection is retired; the pool closes it on
##    release, and the batch runs on its replacement;
## 4. `session` only, the cache of 256 statements: one batch fills it; two
##    new statements in one batch evict the two least recently used; a new
##    statement after a failing one is skipped, and so is the Close that
##    made room for it, so the statement that Close named stays prepared and
##    the next batch only binds it; the skipped statement then takes its
##    place;
## 5. a new statement whose own Parse fails, with a syntax error (42601), has
##    the server's error as its outcome, not "aborted": in a batch of its
##    own, and through `query`, which raises it as the statement's error
##    rather than `PgPipelineAborted`. The failed Parse leaves nothing in the
##    connection's record, and through PgBouncer it retires the connection,
##    since PgBouncer recorded the name;
## 6. the same in the middle of a batch: the statement before it runs, and
##    stays prepared; the statement with the syntax error has the server's
##    error; the statement after it is aborted, with that error's SQLSTATE,
##    and its skipped Parse leaves nothing behind either;
## 7. `session` only, one batch that evicts a statement and prepares it
##    again, on a full cache: a new statement evicts the least recently used
##    one, and a use of that one later in the batch evicts the next and
##    prepares it again. After a failing statement the server skips both
##    Closes and both Parses: both evicted statements stay prepared, so the
##    next batch only binds them, and the new one is not. Without the
##    failure, the same shape leaves the new statement and the one prepared
##    again prepared, and the next least recently used gone;
## 8. `session` only, one batch of 258 new statements on a connection whose
##    cache starts empty, so that its last two evict its first two: without
##    a failure, the first two are gone and the rest prepared; with a failure
##    after the 256th, both evictions and the last two Parses are skipped,
##    and the first 256 stay prepared; with a failure before them all,
##    nothing is prepared, although the batch both prepared and evicted its
##    first two, and the next batch that uses those prepares them;
## 9. `session` only, inside a transaction that has already failed, on a
##    full cache. There the server refuses every statement but one that ends
##    the transaction ("current transaction is aborted", 25P02), and still
##    runs the Close that makes room for a new statement, so a new statement
##    has the outcome it would have with room in the cache: a new named
##    `ROLLBACK` runs and ends the transaction; and a new `SELECT` fails in
##    its own Parse with 25P02, not aborted, with the SQLSTATE and the
##    message of the same text sent as an unnamed statement there. Each
##    Close ran: the statement it named is gone from the record and from the
##    server, and the refused `SELECT` was never prepared.
## Directly, after each batch the connection's record equals the server's
## own list of the session's prepared statements (`pg_prepared_statements`,
## read with an unnamed statement, which adds none), and cases 4, 7, 8 and 9
## check that the record never grows past 256. Inside case 9's failed
## transaction the server answers no query but the one that ends it, so
## there the record is compared with the server's list once an unnamed
## `ROLLBACK` has ended it, which changes neither: a prepared statement
## lasts as long as the session
## (https://www.postgresql.org/docs/17/sql-prepare.html), and the rollback
## does not undo a Close the server ran. In cases 5 and 6, the server's
## error is what the library reports for the same text sent as an unnamed
## statement (whose Parse, Bind and Execute libpq reports as one command, so
## its error has always been that statement's): the named statement's
## outcome must carry the same SQLSTATE and the same message, the position
## of the error included (libpq writes it as a `LINE 1:` line).
##
## Vacuity guards: each new statement is absent from the connection's record
## (and, directly, from the server's list) before its first batch; each
## failing statement fails with its own error (division by zero, 22012) and
## the statements after it are reported aborted; cases 4, 7 and 9 see the
## cache full, and the statements evicted from it gone from the server; case
## 8's connections start with an empty cache, and its batch without a
## failure leaves its own first two statements gone from the server, so the
## batches do evict statements they prepared themselves; case 9's
## transaction has failed (the connection reports it in error) before each
## new statement, and its unnamed `SELECT` is refused there with 25P02. The
## control, a test of its own, shows the unnamed statement's error: SQLSTATE
## 42601, the server's message about the syntax error, and its position.
##
## Falsifying mutations, each run in a child process
## (src/faststreams_pg/private/test_switches.nim,
## `FASTSTREAMS_PG_TEST_PREPARE`): `per_use` (a statement prepared again at
## each use in its batch) fails cases 1 to 3 on both profiles and the catalog
## on every profile that names statements, while the self-tests, the catalog
## of `txUnnamed` and case 4 still pass; `evict_early` (a statement the cache
## evicts forgotten as soon as its Close is queued) fails case 4 while case
## 1 still passes; `deallocate` (a statement evicted with SQL `DEALLOCATE`,
## a statement of the batch, instead of a Close) fails case 9, where the
## server refuses the `DEALLOCATE` and skips the rest of the batch, while
## cases 4, 7 and 8, whose evictions it runs or skips as it would a Close,
## still pass; `drop_parse_error` (the error of a Parse the server refused
## dropped, and the statement it prepares reported aborted) fails cases 5
## and 6 on both profiles, and case 9, while the control and cases 1 to 3
## still pass; `undo_oldest_first` (what the commands the server failed or
## skipped did to the connection's record undone oldest first, instead of
## newest first) fails cases 7 and 8, the only ones in which two skipped
## commands, a Parse and a Close, name the same statement, while cases 1 to
## 4 still pass.
##
## Stand-ins: none. Real PostgreSQL 16 and 17 servers and real PgBouncer
## instances, among them one in session pooling that this test asks the
## harness for.

import std/[algorithm, asyncdispatch, exitprocs, options, sequtils, strutils,
            tables, unittest]
import faststreams_pg/asyncdispatch
import faststreams_pg/private/test_switches
import ../harness, ../helpers/faults

const
  schema = [
    "CREATE TABLE items (id bigserial PRIMARY KEY, name text NOT NULL, " &
      "qty int4 NOT NULL DEFAULT 0)",
    "CREATE TABLE item_events (id bigserial PRIMARY KEY, item_id bigint NOT NULL " &
      "REFERENCES items (id) ON DELETE CASCADE, kind text NOT NULL)"]
  connectionsAtOnce = 3
  roundsPerConnection = 3
  majors = [16, 17]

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
  # test_batch_prepares_a_statement_once: two named statements, new to each
  # connection a case opens; a statement that fails when it runs, unnamed so
  # that it adds nothing to the connection's record; and the server's list
  # of the session's prepared statements, read with an unnamed statement too.
  doubled = statement("SELECT $1::int4 * 2 AS doubled", [Int4Oid])
  tripled = statement("SELECT $1::int4 * 3 AS tripled", [Int4Oid])
  failing = Statement(sql: "SELECT 1 / 0")
  sessionStatements = Statement(sql: "SELECT name FROM pg_prepared_statements")
  # Cases 5 and 6: named statements whose Parse fails with a syntax error,
  # each new to the connection a case opens.
  typo = statement("SELEC 1 AS typo")
  typoByQuery = statement("SELEC 2 AS typo")
  typoInBatch = statement("SELEC 3 AS typo")
  syntaxError = "syntax error at or near \"SELEC\""
  # Case 9: a named ROLLBACK, new to the connection it opens.
  rollback = statement("ROLLBACK")
  abortedTransaction = "current transaction is aborted"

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
  # Both events in one batch: in the connection's first round, a statement
  # the connection has not prepared yet, used twice.
  let kinds = ["created", "renamed"]
  let logged = await c.runBatch(@[item(logEvent, [param(id), param(kinds[0])]),
                                  item(logEvent, [param(id), param(kinds[1])])])
  for k, kind in kinds:
    failures.checkThat("log event " & kind, logged[k].ok and
                       logged[k].result.rowsAffected == 1, logged[k].message)
  let events = await c.query(eventsOf, [param(id)])
  failures.checkThat("events of the item", events.rows.mapIt(
      it.values[0].get) == @kinds, $events.rows.len)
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
  except PgPoolRefused as e:
    return e.msg

proc describe(outs: seq[Outcome]): string =
  ## Each outcome of a batch, for a failing check to print.
  $outs.mapIt((if it.ok: "ok " & it.result.value else: it.sqlState & " " &
      it.message))

proc serverList(c: PgConnection): Future[seq[string]] {.async.} =
  ## The names of the statements the session has prepared, as the server
  ## lists them, sorted.
  let r = await c.query(sessionStatements)
  return r.rows.mapIt(it.values[0].get).sorted

proc agrees(c: PgConnection): bool =
  ## Whether the connection's record of its prepared statements is the
  ## server's own list (a direct connection only); prints both otherwise.
  let server = waitFor c.serverList()
  let mine = c.preparedNames.sorted
  if server != mine:
    echo "    the server lists ", server.len, " statements, the connection ",
      mine.len, "; only on the server: ", server.filterIt(it notin mine),
      ", only in the record: ", mine.filterIt(it notin server)
  server == mine

proc serverError(c: PgConnection; sql: string): Future[Outcome] {.async.} =
  ## The outcome of `sql` sent alone as an unnamed statement: libpq reports
  ## its Parse, Bind and Execute as one command, so a failed Parse is that
  ## statement's error (cases 5 and 6, the control).
  let outs = await c.runBatch(@[item(Statement(sql: sql))])
  return outs[0]

proc queryError(c: PgConnection; stmt: Statement): Future[
    ref PgError] {.async.} =
  ## What `query` raises for `stmt`; nil when it returns.
  try:
    discard await c.query(stmt)
  except PgError as e:
    return e

proc cacheFiller(): seq[Statement] =
  ## `SessionStatementCache` distinct statements, enough to fill a session's
  ## cache.
  for k in 1 .. SessionStatementCache:
    result.add statement("SELECT " & $k & "::int4 AS k")

proc newStatement(k: int): Statement =
  ## A statement that none of `cacheFiller`'s is.
  statement("SELECT " & $(1000 + k) & "::int4 AS fresh")

# The tests' names, after the target's label ("PostgreSQL 16, session
# directly: "), as the falsifying mutations below name them.
const
  selfTestPasses = "the self-test passes"
  catalogRuns = "every catalog statement runs"
  modeObserved = "the statement mode is observed"
  case1 = "1. one batch uses a new statement twice, and both uses run"
  case2 = "2. a failure after a new statement's uses leaves it prepared, and the next batch only binds it"
  case3 = "3. a failure before a new statement's uses leaves it unprepared, and the next batch prepares it once"
  case4 = "4. the cache of 256 stays exact when the server skips an eviction"
  parseControl = "the control: an unnamed statement with a syntax error has the server's error"
  case5 = "5. a new statement whose own Parse fails has the server's error, not aborted"
  case6 = "6. a failed Parse in the middle of a batch: its statement has the server's error, the later ones are aborted with its SQLSTATE"
  case7 = "7. one batch that evicts a statement and prepares it again keeps the cache exact, also when the server skips both"
  case8 = "8. one batch of more new statements than the cache holds keeps it exact, with a failure before them, after the 256th or none"
  case9 = "9. inside a failed transaction, a full cache's Close runs, so a new ROLLBACK runs and a new statement has its own error, not aborted"

proc directLabel(major: int): string = "PostgreSQL " & $major & ", session directly"

proc bouncerLabel(major: int; instance: string; profile: PoolProfile): string =
  "PostgreSQL " & $major & ", " & $profile & " through PgBouncer " & instance

recordResultsIfChild()

var cfg = defaultConfig()
cfg.majors = @majors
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
      let label = bouncerLabel(c.major, instance, profile)
      suite "test_profile_matrix_and_self_tests: " & label:
        let pool = newPgPool(label, target, profile, maxSize = 4)
        test label & ": " & selfTestPasses:
          let reason = waitFor selfTest(target, profile)
          checkpoint reason
          check reason == ""
          waitFor pool.start()
          check pool.refused == ""
        test label & ": " & catalogRuns:
          let failures = waitFor pool.runCatalog(label)
          checkpoint $failures
          check failures.len == 0
        test label & ": " & modeObserved:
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
      let label = directLabel(c.major)
      suite "test_profile_matrix_and_self_tests: " & label:
        let pool = newPgPool(label, target, session, maxSize = 4)
        test label & ": " & selfTestPasses:
          let reason = waitFor selfTest(target, session)
          checkpoint reason
          check reason == ""
          waitFor pool.start()
          check pool.refused == ""
        test label & ": " & catalogRuns:
          let failures = waitFor pool.runCatalog(label)
          checkpoint $failures
          check failures.len == 0
        test label & ": " & modeObserved:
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
      test pg & ": txPrepared against max_prepared_statements = 0 fails at start":
        let target = h.target(h.bouncer("tx0"), database, tcp)
        let reason = waitFor selfTest(target, txPrepared)
        checkpoint reason
        check "max_prepared_statements" in reason
        let pool = newPgPool("txPrepared-on-tx0", target, txPrepared)
        expect PgPoolRefused:
          waitFor pool.start()
        let refusal = waitFor pool.refusedAcquire()
        checkpoint refusal
        check "max_prepared_statements" in refusal
      test pg & ": session against a transaction pool fails at start":
        let target = h.target(h.bouncer("tx256"), database, tcp)
        let reason = waitFor selfTest(target, session)
        checkpoint reason
        check "transaction pool, not a session" in reason
        let pool = newPgPool("session-on-tx256", target, session)
        expect PgPoolRefused:
          waitFor pool.start()
        let refusal = waitFor pool.refusedAcquire()
        checkpoint refusal
        check "transaction pool, not a session" in refusal
      test pg & ": txPrepared against a session pool fails at start":
        let target = h.target(h.bouncer("session"), database, tcp)
        let reason = waitFor selfTest(target, txPrepared)
        checkpoint reason
        check "could not be moved to another server connection" in reason
        let pool = newPgPool("txPrepared-on-session", target, txPrepared)
        expect PgPoolRefused:
          waitFor pool.start()
        let refusal = waitFor pool.refusedAcquire()
        checkpoint refusal
        check "could not be moved to another server connection" in refusal

    for (label, target, profile) in [
        (directLabel(c.major), h.target(c, tcp), session),
        (bouncerLabel(c.major, "tx256", txPrepared),
         h.target(h.bouncer("tx256"), database, tcp), txPrepared)]:
      let direct = profile == session
      suite "test_batch_prepares_a_statement_once: " & label:
        test label & ": " & case1:
          let conn = waitFor connectPg(target, profile)
          try:
            check doubled.name notin conn.preparedNames # vacuity: new to the connection
            if direct: check doubled.name notin waitFor(conn.serverList())
            let outs = waitFor conn.runBatch(@[item(doubled, [param(20)]),
                                               item(doubled, [param(21)])])
            checkpoint describe(outs)
            check outs.len == 2 and outs.allIt(it.ok)
            check outs[0].result.value == "40" and outs[1].result.value == "42"
            check doubled.name in conn.preparedNames
            check conn.isOpen and not conn.retire
            if direct: check conn.agrees
          finally:
            conn.close()

        test label & ": " & case2:
          let conn = waitFor connectPg(target, profile)
          try:
            check doubled.name notin conn.preparedNames # vacuity: new to the connection
            let outs = waitFor conn.runBatch(@[item(doubled, [param(1)]),
                                               item(doubled, [param(2)]),
                                               item(failing)])
            checkpoint describe(outs)
            check outs.len == 3 and outs[0].ok and outs[1].ok
            check outs[0].result.value == "2" and outs[1].result.value == "4"
            check not outs[2].ok and not outs[2].aborted and
              outs[2].sqlState == "22012"
            # Prepared before the failure, so prepared still.
            check doubled.name in conn.preparedNames
            if direct: check conn.agrees
            let again = waitFor conn.runBatch(@[item(doubled, [param(3)])])
            checkpoint describe(again)
            check again[0].ok and again[0].result.value == "6"
            check conn.isOpen and not conn.retire
            if direct: check conn.agrees
          finally:
            conn.close()

        test label & ": " & case3:
          # A pool, which closes a retired connection when it is released
          # and opens another for the next acquire.
          let pool = newPgPool(label & ", case 3", target, profile, maxSize = 1)
          waitFor pool.start()
          let first = waitFor pool.acquire()
          var firstReleased = false
          try:
            check tripled.name notin first.preparedNames # vacuity: new to the connection
            let outs = waitFor first.runBatch(@[item(failing),
                                                item(tripled, [param(1)]),
                                                item(tripled, [param(2)])])
            checkpoint describe(outs)
            check outs.len == 3 and not outs[0].ok and not outs[0].aborted and
              outs[0].sqlState == "22012"
            check outs[1].aborted and outs[2].aborted
            # Skipped, so not prepared.
            check tripled.name notin first.preparedNames
            var next = first
            if direct:
              check first.agrees
              check not first.retire
            else:
              # PgBouncer recorded the name when it saw the skipped Parse,
              # so another Parse of it would end the connection.
              check first.retire
              pool.release(first)
              firstReleased = true
              check not first.isOpen # closed on release
              next = waitFor pool.acquire()
              check next != first
              check next.preparedNames.len == 0
            try:
              let again = waitFor next.runBatch(@[item(tripled, [param(3)]),
                                                  item(tripled, [param(4)])])
              checkpoint describe(again)
              check again.len == 2 and again.allIt(it.ok)
              check again[0].result.value == "9" and
                again[1].result.value == "12"
              check tripled.name in next.preparedNames
              check next.isOpen and not next.retire
              if direct: check next.agrees
            finally:
              if next != first: pool.release(next)
          finally:
            if not firstReleased: pool.release(first)
            pool.close()

        if direct:
          test label & ": " & case4:
            let conn = waitFor connectPg(target, session)
            try:
              let filled = cacheFiller()
              let fill = waitFor conn.runBatch(filled.mapIt(item(it)))
              check fill.allIt(it.ok)
              # Vacuity: the cache is full.
              check conn.preparedNames.len == SessionStatementCache
              check conn.agrees
              # Two new statements in one batch: the two least recently used
              # make room.
              let two = waitFor conn.runBatch(@[item(newStatement(1)),
                                                item(newStatement(2))])
              checkpoint describe(two)
              check two.allIt(it.ok)
              check conn.preparedNames.len == SessionStatementCache
              check filled[0].name notin conn.preparedNames and
                filled[1].name notin conn.preparedNames
              check conn.agrees # and so they are gone from the server too
              # A new statement after a failing one: its Close of the least
              # recently used statement, filled[2], is skipped with it.
              let skipped = waitFor conn.runBatch(@[item(failing),
                                                    item(newStatement(3))])
              checkpoint describe(skipped)
              check skipped.len == 2 and skipped[0].sqlState == "22012" and
                skipped[1].aborted
              check filled[2].name in conn.preparedNames
              check newStatement(3).name notin conn.preparedNames
              check conn.preparedNames.len == SessionStatementCache
              check conn.agrees
              # Still prepared, so only bound: another Parse would fail with
              # 42P05.
              let kept = waitFor conn.runBatch(@[item(filled[2])])
              checkpoint describe(kept)
              check kept[0].ok and kept[0].result.value == "3"
              let taken = waitFor conn.runBatch(@[item(newStatement(3))])
              checkpoint describe(taken)
              check taken[0].ok and taken[0].result.value == "1003"
              check conn.preparedNames.len == SessionStatementCache
              check conn.agrees
            finally:
              conn.close()

        test label & ": " & parseControl:
          let conn = waitFor connectPg(target, profile)
          try:
            let control = waitFor conn.serverError(typo.sql)
            checkpoint describe(@[control])
            check not control.ok and not control.aborted
            check control.sqlState == "42601"
            check syntaxError in control.message
            check ("LINE 1: " & typo.sql) in control.message # the position
            check conn.preparedNames.len == 0 and not conn.retire
          finally:
            conn.close()

        test label & ": " & case5:
          let conn = waitFor connectPg(target, profile)
          try:
            let control = waitFor conn.serverError(typo.sql)
            check typo.name notin conn.preparedNames # vacuity: new to the connection
            let outs = waitFor conn.runBatch(@[item(typo)])
            checkpoint describe(outs)
            check outs.len == 1 and not outs[0].ok and not outs[0].aborted
            check outs[0].sqlState == "42601"
            check outs[0].sqlState == control.sqlState
            check outs[0].message == control.message
            # `query` raises the statement's error, not PgPipelineAborted.
            let raised = waitFor conn.queryError(typoByQuery)
            check raised != nil
            if raised != nil:
              checkpoint raised.msg
              check raised of PgServerError
              check not (raised of PgPipelineAborted)
              check raised.sqlState == "42601"
              check syntaxError in raised.msg
            # Refused, so not prepared.
            check typo.name notin conn.preparedNames
            check typoByQuery.name notin conn.preparedNames
            if direct:
              check conn.agrees
              check not conn.retire
            else:
              # PgBouncer recorded the names when it saw their Parse.
              check conn.retire
          finally:
            conn.close()

        test label & ": " & case6:
          let conn = waitFor connectPg(target, profile)
          try:
            let control = waitFor conn.serverError(typoInBatch.sql)
            check doubled.name notin conn.preparedNames # vacuity: new to the connection
            check tripled.name notin conn.preparedNames
            let outs = waitFor conn.runBatch(@[item(doubled, [param(5)]),
                                               item(typoInBatch),
                                               item(tripled, [param(5)])])
            checkpoint describe(outs)
            check outs.len == 3 and outs[0].ok and outs[0].result.value == "10"
            check not outs[1].ok and not outs[1].aborted
            check outs[1].sqlState == "42601"
            check outs[1].sqlState == control.sqlState
            check outs[1].message == control.message
            check outs[2].aborted and outs[2].sqlState == "42601"
            # Prepared before the failure, so prepared still; refused, or
            # skipped, so not prepared.
            check doubled.name in conn.preparedNames
            check typoInBatch.name notin conn.preparedNames
            check tripled.name notin conn.preparedNames
            if direct:
              check conn.agrees
              check not conn.retire
            else:
              check conn.retire
          finally:
            conn.close()

        if direct:
          test label & ": " & case7:
            let conn = waitFor connectPg(target, session)
            try:
              let filled = cacheFiller()
              let fill = waitFor conn.runBatch(filled.mapIt(item(it)))
              check fill.allIt(it.ok)
              # Vacuity: the cache is full.
              check conn.preparedNames.len == SessionStatementCache
              check conn.agrees
              # The new statement evicts filled[0], the least recently used,
              # and the use of filled[0] after it evicts filled[1] and
              # prepares filled[0] again. After the failing statement the
              # server skips both Closes and both Parses.
              let skipped = waitFor conn.runBatch(@[item(failing),
                                                    item(newStatement(4)),
                                                    item(filled[0])])
              checkpoint describe(skipped)
              check skipped.len == 3 and skipped[0].sqlState == "22012" and
                skipped[1].aborted and skipped[2].aborted
              check filled[0].name in conn.preparedNames
              check filled[1].name in conn.preparedNames
              check newStatement(4).name notin conn.preparedNames
              check conn.preparedNames.len == SessionStatementCache
              check conn.agrees
              # Still prepared, so only bound: another Parse of either would
              # fail with 42P05.
              let kept = waitFor conn.runBatch(@[item(filled[0]),
                                                 item(filled[1])])
              checkpoint describe(kept)
              check kept.allIt(it.ok)
              check kept[0].result.value == "1" and kept[1].result.value == "2"
              check conn.agrees
              # The same shape without a failure, on filled[2], now the least
              # recently used: the new statement and filled[2] end prepared,
              # and filled[3], evicted to make room for filled[2], is gone.
              let ran = waitFor conn.runBatch(@[item(newStatement(4)),
                                                item(filled[2])])
              checkpoint describe(ran)
              check ran.allIt(it.ok)
              check ran[0].result.value == "1004" and ran[1].result.value == "3"
              check newStatement(4).name in conn.preparedNames
              check filled[2].name in conn.preparedNames
              check filled[3].name notin conn.preparedNames
              check conn.preparedNames.len == SessionStatementCache
              check conn.agrees
            finally:
              conn.close()

          test label & ": " & case8:
            # 258 new statements, so that the last two evict the first two;
            # each batch runs on a connection of its own, whose cache starts
            # empty.
            let fresh = cacheFiller() & @[newStatement(5), newStatement(6)]
            block: # without a failure
              let conn = waitFor connectPg(target, session)
              try:
                check conn.preparedNames.len == 0 # vacuity: an empty cache
                let outs = waitFor conn.runBatch(fresh.mapIt(item(it)))
                check outs.len == fresh.len and outs.allIt(it.ok)
                check outs[^1].result.value == "1006"
                check fresh[0].name notin conn.preparedNames and
                  fresh[1].name notin conn.preparedNames
                check fresh[^1].name in conn.preparedNames
                check conn.preparedNames.len == SessionStatementCache
                check conn.agrees # so the first two are gone from the server
              finally:
                conn.close()
            block: # with a failure after the 256th
              let conn = waitFor connectPg(target, session)
              try:
                check conn.preparedNames.len == 0 # vacuity: an empty cache
                let outs = waitFor conn.runBatch(
                  fresh[0 ..< SessionStatementCache].mapIt(item(it)) &
                  @[item(failing), item(fresh[^2]), item(fresh[^1])])
                checkpoint describe(outs[SessionStatementCache .. ^1])
                check outs[0 ..< SessionStatementCache].allIt(it.ok)
                check outs[SessionStatementCache].sqlState == "22012"
                check outs[^2].aborted and outs[^1].aborted
                # Both evictions skipped, so the first two stay; the last two
                # were never prepared.
                check fresh[0].name in conn.preparedNames and
                  fresh[1].name in conn.preparedNames
                check fresh[^2].name notin conn.preparedNames and
                  fresh[^1].name notin conn.preparedNames
                check conn.preparedNames.len == SessionStatementCache
                check conn.agrees
              finally:
                conn.close()
            block: # with a failure before them all
              let conn = waitFor connectPg(target, session)
              try:
                check conn.preparedNames.len == 0 # vacuity: an empty cache
                let outs = waitFor conn.runBatch(@[item(failing)] &
                                                 fresh.mapIt(item(it)))
                checkpoint describe(outs[0 .. 2])
                check outs.len == fresh.len + 1 and outs[0].sqlState == "22012"
                check outs[1 .. ^1].allIt(it.aborted)
                # The batch prepared its first two and evicted them again,
                # all of it skipped: nothing is prepared.
                check conn.preparedNames.len == 0
                check conn.agrees
                # So the next batch that uses the first two prepares them; had
                # the record kept them, it would only bind them, and the
                # server would not know them (26000).
                let next = waitFor conn.runBatch(@[item(fresh[0]),
                                                   item(fresh[1])])
                checkpoint describe(next)
                check next.allIt(it.ok)
                check next[0].result.value == "1" and next[1].result.value == "2"
                check conn.agrees
              finally:
                conn.close()

          test label & ": " & case9:
            let conn = waitFor connectPg(target, session)
            try:
              let filled = cacheFiller()
              let fill = waitFor conn.runBatch(filled.mapIt(item(it)))
              check fill.allIt(it.ok)
              # Vacuity: the cache is full, and the two statements this case
              # prepares are new to it.
              check conn.preparedNames.len == SessionStatementCache
              check rollback.name notin conn.preparedNames
              check newStatement(9).name notin conn.preparedNames
              check conn.agrees
              # The transaction fails; vacuity: the connection reports it.
              let failed = waitFor conn.runBatch(@[item(Statement(
                  sql: "BEGIN")), item(failing)])
              checkpoint describe(failed)
              check failed.len == 2 and failed[0].ok and
                failed[1].sqlState == "22012"
              check conn.transactionStatus == PQTRANS_INERROR
              # A new named ROLLBACK: the Close of filled[0], the least
              # recently used, runs, and so does the ROLLBACK, which ends
              # the transaction.
              let rolledBack = waitFor conn.runBatch(@[item(rollback)])
              checkpoint describe(rolledBack)
              check rolledBack.len == 1 and rolledBack[0].ok
              check conn.transactionStatus == PQTRANS_IDLE
              check filled[0].name notin conn.preparedNames
              check rollback.name in conn.preparedNames
              check conn.preparedNames.len == SessionStatementCache
              check conn.agrees # so filled[0] is gone from the server too
              # The transaction fails again, on a cache full again.
              let again = waitFor conn.runBatch(@[item(Statement(
                  sql: "BEGIN")), item(failing)])
              checkpoint describe(again)
              check again.len == 2 and again[1].sqlState == "22012"
              check conn.transactionStatus == PQTRANS_INERROR
              # The control: the new SELECT's text as an unnamed statement,
              # which adds nothing to the record, is refused.
              let control = waitFor conn.serverError(newStatement(9).sql)
              checkpoint describe(@[control])
              check not control.ok and not control.aborted
              check control.sqlState == "25P02"
              check abortedTransaction in control.message
              # The new SELECT: the Close of filled[1] runs, and the SELECT's
              # own Parse is refused, with the control's error.
              let refused = waitFor conn.runBatch(@[item(newStatement(9))])
              checkpoint describe(refused)
              check refused.len == 1 and not refused[0].ok and
                not refused[0].aborted
              check refused[0].sqlState == control.sqlState
              check refused[0].message == control.message
              check filled[1].name notin conn.preparedNames
              check newStatement(9).name notin conn.preparedNames
              check conn.preparedNames.len == SessionStatementCache - 1
              # The server answers no query here: end the transaction with
              # an unnamed ROLLBACK, which prepares nothing, then compare.
              let ended = waitFor conn.runBatch(@[item(Statement(
                  sql: "ROLLBACK"))])
              checkpoint describe(ended)
              check ended.len == 1 and ended[0].ok
              check conn.transactionStatus == PQTRANS_IDLE
              check conn.agrees # so filled[1] is gone from the server too
            finally:
              conn.close()
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  proc forBoth(names: openArray[string]): seq[string] =
    ## `names` after the label of each target of
    ## test_batch_prepares_a_statement_once, on each server.
    for major in majors:
      for label in [directLabel(major), bouncerLabel(major, "tx256", txPrepared)]:
        for name in names: result.add label & ": " & name

  proc catalogs(profiles: openArray[(string, PoolProfile)];
                direct: bool): seq[string] =
    ## The catalog tests of the matrix for `profiles` (PgBouncer instances)
    ## and, with `direct`, of the session directly, on each server.
    for major in majors:
      for (instance, profile) in profiles:
        result.add bouncerLabel(major, instance, profile) & ": " & catalogRuns
      if direct: result.add directLabel(major) & ": " & catalogRuns

  proc directOnly(name: string): seq[string] =
    for major in majors: result.add directLabel(major) & ": " & name

  type Fault = object
    name: string
    mustFail: seq[string] ## the tests the fault must break
    mustPass: seq[string] ## tests that show the faulty run did run its cases

  let named = catalogs([("tx256", txPrepared), ("tx2", txPrepared)], true)
  let unnamed = catalogs([("tx0", txUnnamed)], false)
  let faultRuns = [
    Fault(name: "per_use", mustFail: forBoth([case1, case2, case3]) & named,
          mustPass: directOnly(case4) & directOnly(selfTestPasses) & unnamed),
    Fault(name: "evict_early", mustFail: directOnly(case4),
          mustPass: forBoth([case1])),
    Fault(name: "deallocate", mustFail: directOnly(case9),
          mustPass: directOnly(case4) & directOnly(case7) & directOnly(case8)),
    Fault(name: "drop_parse_error", mustFail: forBoth([case5, case6]) &
          directOnly(case9),
          mustPass: forBoth([parseControl, case1, case2, case3])),
    Fault(name: "undo_oldest_first", mustFail: directOnly(case7) &
          directOnly(case8), mustPass: forBoth([case1, case2, case3]) &
          directOnly(case4))]

  for fault in faultRuns:
    suite "test_batch_prepares_a_statement_once: falsifying mutation " & fault.name:
      let run = runChild({prepareSwitch: fault.name})
      test "the run with FASTSTREAMS_PG_TEST_PREPARE=" & fault.name & " reported its tests":
        checkpoint run.report
        check run.results.len > 0
      for name in fault.mustFail:
        test "killed by " & fault.name & ": " & name:
          check run.results.hasKey(name)
          check not run.results.getOrDefault(name, true)
      for name in fault.mustPass:
        test "still passes under " & fault.name & ": " & name:
          check run.results.getOrDefault(name, false)
