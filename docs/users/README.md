# nim-faststreams-pg user guide

nim-faststreams-pg is a PostgreSQL client library for [Nim](https://nim-lang.org/)
programs that must not block the event loop they run on, and for the
command-line tools beside them.

> **Status:** there is no release yet. The first part of the library is in
> place (see [What works today](#what-works-today)), and its interface will
> still change before the first release. The rest of what this guide describes
> is being built.

## What works today

`import faststreams_pg/asyncdispatch` gives a program on `std/asyncdispatch`
the following; `import faststreams_pg/chronos` gives the same, under the same
names, to a program on [chronos](https://github.com/status-im/nim-chronos) 4,
with chronos futures; and `import faststreams_pg/blocking` gives the same to
blocking code, such as a command-line tool, each call returning its value
once it is done:

- connections opened without blocking the event loop, or with their whole
  handshake on a helper thread (`offLoop`), bounded by a connect timeout. A
  target that names a host, without `hostaddr`, always opens on a helper
  thread, since libpq looks the name up synchronously; give `hostaddr` too
  to open it on the loop;
- batches of statements in libpq's pipeline mode, with owned results that
  outlive any number of awaits and borrowed rows that are views into libpq's
  buffer, and a value written into a faststreams `OutputStream`
  (`streamColumnTo`);
- `LISTEN` and notifications on a session;
- pools whose capability profile (`txPrepared` and `txUnnamed` for PgBouncer's
  transaction pooling, `session` otherwise) is proved by a self-test when the
  pool starts, on demand or kept warm with a jittered background refill. A
  `session` connection keeps up to 256 named statements prepared, and makes
  room for a new one by closing the least recently used at the protocol
  level, which the server allows even inside a transaction that has failed,
  so the new statement runs as it would with room to spare;
- deadlines: a batch (`runBatch`, and `query`, `forEachRow` and `exec`) given
  a deadline (`deadlineIn`, `deadlineAt`: an instant of the monotonic clock)
  fails with `PgDeadlineExceeded` when it passes. The library cancels the
  statement running on the server, without blocking an event loop, over a
  cancel connection with the connection's own TLS settings (from a helper
  thread, for a connection opened on one, so that the cancel's TLS handshake
  stays off the loop too), and reads the rest of the batch before the
  connection is used again; if that has not happened within the cancel grace
  period (`cancelGraceMs`, 2 s unless set on the pool or on `connectPg`), it
  closes the connection. On an event loop the batch fails in the turn of the
  loop in which its deadline passes, and the rest goes on in the background: a
  batch or a wait for notifications started on the connection meanwhile waits
  for it first, and a connection released meanwhile goes back to its pool once
  it is done. The blocking facade does it all before the call returns, which
  is therefore at the latest at the deadline plus the grace period. A batch
  that failed at its deadline may have run all, some or none of its
  statements, and a `COMMIT` in it may have committed: treat it as you would a
  lost connection. On chronos a deadline can also be given as a chronos
  `Duration` (`deadlineIn(200.milliseconds)`). `acquire` takes a deadline too,
  and a pool reports what its deadlines and cancels did (`stats`);
- abandoning a batch: on `std/asyncdispatch` and chronos, a batch given a
  `Canceller` (`newCanceller`) fails with `PgCancelled` when the canceller is
  triggered (`cancel`), for instance because the request it serves has
  gone, and so does a batch whose connection is released while it is in
  flight. Either way the batch is cancelled on the server and read to its
  end, as at a deadline, and the connection goes back to its pool only then.
  On chronos, cancelling a batch's future does the same, and the future ends
  as cancelled. A canceller can serve several batches; once triggered, it
  fails each batch given it at once, before anything is sent, also a batch
  still waiting for the end of an earlier batch's cancel on its connection
  (that work goes on without it). A canceller belongs to the thread that
  created it, as a connection does: a batch given another thread's
  canceller fails with `PgUsageError`, before anything is sent. A row
  callback may release its batch's connection on every adapter, the
  blocking facade included, where the call then drains the batch before it
  raises `PgCancelled`; a row callback may trigger its batch's canceller
  too. Once it has done either, it is not called again, nor is a
  notification handler, for that batch. A row callback or a notification handler may also
  close its batch's connection: the batch then stops reading and fails with
  `PgConnectionError` (`08003`), and the pool replaces the connection when
  it is released. On an event loop, a connection closed by another task
  while a batch waits on it fails that batch at once, also with
  `PgConnectionError` (`08003`);
- every field of a server's error (`ServerFields`: the severity, the
  SQLSTATE, the message, the detail, the hint, the positions, the internal
  query, the context, the schema, table, column, data type and constraint
  names, and the server's source file, line and routine), on a statement's
  outcome (`Outcome.error`) and on the `PgServerError` that `query`,
  `forEachRow`, `exec` and `raiseFor` raise (`fields`). A field the server
  did not send is empty. Tell refusals apart by them, for instance by
  `constraintName`;
- server notices (`RAISE NOTICE`, warnings and the rest), with the same
  fields, delivered to a notice handler, the pool's (`newPgPool(...,
onNotice = ...)`) or a connection's (`c.onNotice = ...`), and never written
  to stderr. Without a handler they are counted (`noticesDropped`, and a
  pool's `stats`) and dropped. A handler runs where notification handlers
  do, never inside libpq;
- scripts (`runScript`): a text of several statements without parameters,
  sent by the simple query protocol, as migrations and `PREPARE` files need.
  The first statement that fails raises `PgServerError` with every field,
  and the connection is back in pipeline mode afterwards;
- files of `PREPARE name (types) AS statement;` (`parsePrepareScript`),
  read into declarations whose body is the file's text byte for byte, with
  the comment lines directly above each; a file holding anything else is
  refused with `PgUsageError`. `toStatement` turns a declaration into a
  statement of the library, which runs under every profile, PgBouncer's
  transaction pools included, where an SQL `PREPARE` does not survive. A
  `session` connection can also run the file as a script and then run its
  statements by name (`external(name)`), which the transaction profiles
  refuse before anything is sent;
- parameter types given by name (`statement(sql, ["int8", "text"])`),
  which a pool resolves for its database when it starts;
- statement catalogs: a pool given `catalog` refuses, before anything is
  sent, every statement outside it (`PgUsageError`), except those that only
  control the transaction, and refuses scripts. Give each pool the
  statements its login may issue;
- a pool's on-connect hook (`newPgPool(..., onConnect = ...)`), which runs
  on every new connection before it is used, the self-test's included: a
  hook that raises refuses the connection, so the pool's `start` fails with
  `PgPoolRefused`, a warm pool's refill counts a failed replacement and
  backs off, and an `acquire` that opens a connection fails with the hook's
  error. Use it to check a connection's login, or, on `session`, to set up
  the session (settings, a `PREPARE` script, `LISTEN`);
- statement settings (`withSettings`), such as `plan_cache_mode =
force_custom_plan`, sent with `set_config(name, value, true)` right before
  the statement: they hold for the statement's transaction and no longer;
- `rollbackIfOpen`, which sends `ROLLBACK` only when the connection is
  inside a transaction, so that after a refused `COMMIT` it sends nothing.
  [A worked example](module-pools.md) puts pools, a `PREPARE` file,
  catalogs, a login check and a plan setting together;
- re-resolution of a credential rotated outside the process, after the server
  refuses a password;
- a policy that refuses, before connecting, a connection string that does not
  verify the server's certificate and name. A pool whose connection string
  it refuses when the pool starts fails its self-test, and refuses every
  `acquire` with the policy's reason;
- connections and pools that belong to the thread and the process that
  created them: used from another thread, or in a process forked from
  theirs, each of their operations raises `PgUsageError` before it reaches
  libpq. A program that forks creates its pools after the fork, in each
  process that uses them;
- an event loop chosen by the module you import, and by nothing else: the
  library reads no build-wide define, and sets none. One program can use
  several adapters, each from modules of its own; a connection or a pool
  belongs to the adapter whose module created it, and reached through
  another adapter's module, each of its operations raises `PgUsageError`
  before anything is sent. faststreams' own `asyncBackend` define, which
  selects faststreams' async layer, can be set as the rest of the program
  needs: the library imports faststreams selectively, so faststreams'
  async names never reach your modules through it.

On chronos, each procedure declares what it raises in chronos's `raises`
list, and a future can be cancelled: it then ends at once, and leaves
nothing behind. A cancelled batch is cancelled on the server and read to its
end before its connection is used again, as after a deadline.

The blocking facade waits in `poll(2)` on the calling thread, so it must
never run on an event loop's thread. Nothing runs in the background there: a
warm pool is filled by `start`, and a connection it closed is replaced when
the program calls `refill`.

## Errors

Every error the library raises derives from `PgError`, a `CatchableError`
with a `sqlState` field, and is of one of the kinds below. Catch a kind to
handle one condition, or `PgError` to handle them all. What your own code
raises inside the library, in a row callback, a notification handler or a
pool's `reresolve` callback, reaches you unchanged. A row callback or a
notification handler that raises abandons its batch: the rest of the batch
is cancelled on the server and read to its end, as at a deadline, before
the connection is used again (on an event loop in the background, in the
blocking facade before the call raises), and the batch may have run all,
some or none of its statements.

| Kind                 | Raised when                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | `sqlState`                                                                             |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------- |
| `PgServerError`      | The server rejected a statement run by `query`, `forEachRow` or `exec`, or `raiseFor` is given the outcome of a statement the server rejected. In a batch (`runBatch`), each statement's error is its outcome, and the batch itself does not raise.                                                                                                                                                                                                                                                                                                                                                                                                                      | The server's, and the message is the server's                                          |
| `PgPipelineAborted`  | `raiseFor` is given the outcome of a statement the server did not run, because an earlier statement of its batch failed.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | The earlier statement's                                                                |
| `PgConnectionError`  | The connection could not be made: the server cannot be reached, refuses the connection or its credential, or does not answer within the connect timeout, or the connection string is refused before anything is sent, because libpq cannot parse it or the verified-TLS policy refuses it. Or the connection was lost while in use, or is closed. The message names the target with every secret masked.                                                                                                                                                                                                                                                                 | `08001` when it could not be made, `08006` when it was lost, `08003` when it is closed |
| `PgDeadlineExceeded` | `acquire` found no connection before its deadline, or within the pool's acquire timeout when it was given none; or a batch did not end before its deadline, and is cancelled on the server.                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | empty                                                                                  |
| `PgPoolRefused`      | The pool refuses to serve: its self-test failed (`start` raises it, and so does every `acquire` until a later `start` passes), it is withheld, or it was not started. The message says why.                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | empty                                                                                  |
| `PgUsageError`       | A programming error. These are refused before anything is sent: a connection or a pool used from another thread, in a forked process or through another adapter's module; a `Canceller` triggered on another thread than the one that created it, or given to a batch on another thread; a connection opened with a libpq older than 17; a handshake off the loop with a libpq built without thread safety; `LISTEN` on a connection of a transaction profile; a batch or a wait for notifications on a connection already in use. And a borrowed row's value read as what it does not hold: `getInt64` on NULL or on a value that is not an integer, `getBool` on NULL. | empty                                                                                  |
| `PgCancelled`        | The caller abandoned a batch: it triggered the batch's `Canceller`, or released its connection while the batch was in flight. The batch is cancelled on the server and may have run all, some or none of its statements.                                                                                                                                                                                                                                                                                                                                                                                                                                                 | empty                                                                                  |
| `PgResultTooLarge`   | Not raised yet. It will be raised for an owned result larger than its pool allows, once pools set that limit.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | empty                                                                                  |

A `sqlState` is a [PostgreSQL error code](https://www.postgresql.org/docs/current/errcodes-appendix.html).
The kinds with an empty `sqlState` are conditions of the client, which have
no code of their own: tell them apart by their type. On chronos, a future you
cancel ends as cancelled, with chronos's own `CancelledError`, not with an
error of the library.

An event loop's own error does not reach you: when `std/asyncdispatch`,
chronos, or `poll(2)` in the blocking facade, fails to watch a connection's
socket, as it can when the process has run out of descriptors, the library
raises a `PgConnectionError` in its place, which keeps its message: `08001`
while the connection opens, `08006` once it is open.

## What it is being built to provide

- **Batches over libpq pipelines.** Statements reach the server in batches,
  over [libpq](https://www.postgresql.org/docs/current/libpq.html) connections
  in non-blocking [pipeline mode](https://www.postgresql.org/docs/current/libpq-pipeline-mode.html).
- **Connection pools,** for direct connections to PostgreSQL and for
  connections through [PgBouncer](https://www.pgbouncer.org/) in transaction
  pooling mode, with or without its tracking of prepared statements.
- **Deadlines and cancellation.** A caller bounds a batch with a deadline.
  When the deadline passes, or the caller abandons the work, the statement
  running on the server is cancelled without blocking the event loop, and the
  connection returns to its pool clean or is closed.
- **faststreams buffering and output.** Results are kept in
  [faststreams](https://github.com/status-im/nim-faststreams) buffers, and a
  value can be written straight into a faststreams `OutputStream`.
- **One library for every kind of program.** You choose the event loop by the
  module you import: `std/asyncdispatch`,
  [chronos](https://github.com/status-im/nim-chronos), the event loop of nginx
  worker processes running the [ngx-isonim](https://github.com/metacraft-labs/ngx-isonim)
  module, or a blocking interface for tools and scripts.

## Requirements

- Nim 2.2 or later.
- [nim-faststreams](https://github.com/status-im/nim-faststreams) 0.6 or later,
  and [nim-stew](https://github.com/status-im/nim-stew), which it requires;
  Nimble installs both from the package's `requires`.
- [chronos](https://github.com/status-im/nim-chronos) 4.4.1 or later, which
  Nimble also installs; only `faststreams_pg/chronos` imports it.
- libpq 17 or later, the PostgreSQL client library: it is the first libpq
  that cancels a running statement without blocking
  ([PQcancelStart](https://www.postgresql.org/docs/17/libpq-cancel.html)),
  and the first that closes a prepared statement at the protocol level
  ([PQsendClosePrepared](https://www.postgresql.org/docs/17/libpq-async.html#LIBPQ-PQSENDCLOSEPREPARED)),
  which a `session` connection does to make room for a new statement. The
  library links it as a system library (`-lpq`); install your system's libpq
  development package, or take it from PostgreSQL 17 or later. Before it
  opens a connection, the library asks the libpq it runs with for its
  version ([PQlibVersion](https://www.postgresql.org/docs/17/libpq-misc.html#LIBPQ-PQLIBVERSION)),
  and refuses an older one with `PgUsageError`, before anything is sent. A
  program linked to bind every function when it starts (`-z now`) does not
  get that far with an older libpq: the system refuses to start it, since
  that libpq lacks functions the library calls.
- Linux or macOS. Windows is not supported yet.

The tests run against PostgreSQL 16 and 17, directly and through PgBouncer
1.25.

## Licence

nim-faststreams-pg is licensed under the [Apache License 2.0](../../LICENSE).
