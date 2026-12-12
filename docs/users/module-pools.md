# Worked example: one pool per login, built from a PREPARE file

This example puts together what an application needs when its database
binds each statement to the login allowed to issue it:

- the statements live in a SQL file of `PREPARE name (types) AS statement;`,
  which the database's own tests prepare and plan, so the application runs
  exactly that text;
- each part of the application logs in as a login of its own, and its pool
  may run only the statements meant for that login (a catalog);
- every new connection checks that it really logged in as that login (an
  on-connect hook);
- a statement whose plan depends on its parameters always gets a plan made
  for the values it is given (a statement setting).

The schema is generic: an inventory of items, a group role `inventory_reader`
whose login reads it, and a group role `inventory_writer` whose login writes
it. The example uses `faststreams_pg/asyncdispatch`; the chronos adapter and
the blocking facade take the same arguments (on chronos the hook is a
`{.async: (raises: [CatchableError]).}` procedure, in the blocking facade an
ordinary procedure).

## The file

`inventory.sql`, in the database's repository:

```sql
-- Reads one item.
-- Issued by: inventory_reader.
PREPARE read_item (int8) AS
  SELECT id, label, quantity FROM inventory.items WHERE id = $1;

-- Items of a category; the categories differ in size by orders of
-- magnitude, so a plan made for one value suits another badly.
-- Issued by: inventory_reader.
-- Plan: custom.
PREPARE items_in_category (text, int4) AS
  SELECT id, label FROM inventory.items WHERE category = $1
   ORDER BY id LIMIT $2;

-- Records a delivery.
-- Issued by: inventory_writer.
PREPARE record_delivery (int8, int4) AS
  UPDATE inventory.items SET quantity = quantity + $2 WHERE id = $1;
```

The `-- Issued by:` and `-- Plan:` lines are this application's own
convention: the library hands every comment line directly above a statement
to the application (`PrepareDecl.comments`), and gives them no meaning.

## The pools

```nim
import std/[asyncdispatch, strutils, tables]
import faststreams_pg/asyncdispatch

type ModulePool = object
  pool: PgPool
  statements: Table[string, Statement] ## by the file's names

proc loginCheck(group: string): OnConnect =
  ## Refuses a connection unless its login is a member of `group` and of no
  ## other `inventory_` group. It only reads, so it suits every profile.
  result = proc (c: PgConnection): Future[void] {.async, gcsafe.} =
    {.cast(gcsafe).}: # runs on the pool's own thread
      let r = await c.query(statement(
        "SELECT pg_has_role(session_user, $1, 'MEMBER') AND NOT EXISTS (" &
        "SELECT 1 FROM pg_roles g WHERE g.rolname LIKE 'inventory\\_%' " &
        "AND g.rolname <> $1 AND NOT g.rolcanlogin " &
        "AND pg_has_role(session_user, g.oid, 'MEMBER'))", [TextOid]),
        [param(group)])
      if r.rows[0].values[0].get != "t":
        raise newException(ValueError, "the login of a " & group &
                           " pool must be a member of " & group & " alone")

proc modulePool(group, target, prepareFile: string): ModulePool =
  ## A pool for the login of `group`, whose catalog holds the statements of
  ## `prepareFile` that `group` issues.
  var catalog: seq[Statement]
  for d in parsePrepareScript(readFile(prepareFile)):
    if ("Issued by: " & group & ".") notin d.comments: continue
    var s = d.toStatement
    if "Plan: custom." in d.comments:
      s = s.withSettings([("plan_cache_mode", "force_custom_plan")])
    result.statements[d.name] = s
    catalog.add s
  result.pool = newPgPool(group, target, txPrepared, catalog = catalog,
                          onConnect = loginCheck(group))
```

`toStatement` makes each declaration a statement of the library, prepared at
the protocol level, so the pools work through PgBouncer's transaction pooling
(`txPrepared`), where an SQL `PREPARE` would last only as long as the server
connection it ran on. The parameter types are the file's names (`int8`,
`text`); the pool resolves them for its database when it starts, and a name
that does not resolve fails its start.

## Using them

```nim
proc main() {.async.} =
  let target = "host=/run/pgbouncer port=6432 dbname=inventory"
  var reader = modulePool("inventory_reader",
                          target & " user=inventory_app_reader",
                          "inventory.sql")
  await reader.pool.start() # the self-test, the type names, the login check

  let c = await reader.pool.acquire()
  try:
    let item = await c.query(reader.statements["read_item"], [param(42)])
    let page = await c.query(reader.statements["items_in_category"],
                             [param("fasteners"), param(50)])
    discard (item, page)
    # Refused before anything is sent: not this login's statement.
    # discard await c.exec("UPDATE inventory.items SET quantity = 0")
  finally:
    reader.pool.release(c)

waitFor main()
```

What each part does:

- **The catalog.** A statement outside it, such as the commented `UPDATE`,
  raises `PgUsageError` before anything is sent. `BEGIN`, `COMMIT` and the
  other statements that only control a transaction are always allowed.
- **The hook.** It runs on every connection the pool opens, those of its
  self-test included. If it raises, the connection is closed: `start` fails
  with `PgPoolRefused` carrying the hook's message; a warm pool's refill
  counts a failed replacement and tries again after its back-off; and an
  `acquire` that opens a connection fails with the hook's own error.
- **The setting.** `items_in_category` runs with `plan_cache_mode` set to
  `force_custom_plan` for its transaction only, sent as
  `set_config('plan_cache_mode', 'force_custom_plan', true)` right before
  it in the same batch, so the next transaction on the same server
  connection is back to the server's default.
- **Errors.** A statement the server refuses carries every field of the
  error (`Outcome.error`, or `PgServerError.fields`): a check constraint's
  name is in `constraintName`, a unique violation's key in `detail`.
- **After a failed COMMIT.** `rollbackIfOpen` sends `ROLLBACK` only when the
  connection is still inside a transaction, so it never draws the server's
  25P01 warning.

## On a session instead

A `session` pool, to PostgreSQL directly, can also keep its statements in
SQL: its hook runs the file as a script (`runScript`) on every new
connection, and the statements run by the file's names, `external("read_item")`.
The transaction profiles refuse an external statement before anything is
sent, since PgBouncer could run it on a server connection that never ran the
script. The protocol-level import above works under every profile, so it is
the one to start from.
