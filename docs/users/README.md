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
  pool starts, on demand or kept warm with a jittered background refill;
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
nothing behind. A cancelled batch's connection is closed, since the library
does not yet cancel a running statement on the server; a pool replaces it.

The blocking facade waits in `poll(2)` on the calling thread, so it must
never run on an event loop's thread. Nothing runs in the background there: a
warm pool is filled by `start`, and a connection it closed is replaced when
the program calls `refill`.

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
  ([PQcancelStart](https://www.postgresql.org/docs/17/libpq-cancel.html)). The
  library links it as a system library (`-lpq`); install your system's libpq
  development package, or take it from PostgreSQL 17 or later.
- Linux or macOS. Windows is not supported yet.

The tests run against PostgreSQL 16 and 17, directly and through PgBouncer
1.25.

## Licence

nim-faststreams-pg is licensed under the [Apache License 2.0](../../LICENSE).
