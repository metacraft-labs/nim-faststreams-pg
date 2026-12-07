# nim-faststreams-pg user guide

nim-faststreams-pg is a PostgreSQL client library for [Nim](https://nim-lang.org/)
programs that must not block the event loop they run on, and for the
command-line tools beside them.

> **Status:** there is no release yet, and the repository holds no library code
> so far: only its build, its test environment and this documentation. The
> sections below describe what the library is being built to do. Nothing here
> is ready to use.

## What it will provide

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
