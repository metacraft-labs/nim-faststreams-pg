# nim-faststreams-pg

A non-blocking PostgreSQL client library for [Nim](https://nim-lang.org/).

> **Status:** early development. There is no release yet: the first part of
> the library, on `std/asyncdispatch` and chronos and for blocking code, is in
> place, and its interface will change before the first release.

nim-faststreams-pg is designed for Nim programs that query PostgreSQL without
blocking the event loop they run on, and for the command-line tools beside
them:

- **libpq pipelines.** Statements reach the server in batches, over
  [libpq](https://www.postgresql.org/docs/current/libpq.html) connections in
  non-blocking pipeline mode.
- **Connection pools,** for direct connections to PostgreSQL and for
  connections through [PgBouncer](https://www.pgbouncer.org/)'s transaction
  pooling.
- **Deadlines and cancellation.** A caller bounds a batch with a deadline.
  When the deadline passes, or the caller abandons the work, the statement
  running on the server is cancelled without blocking the event loop, and the
  connection goes back to its pool clean or is closed.
- **faststreams output.** Results are buffered in
  [faststreams](https://github.com/status-im/nim-faststreams) buffers, and a
  value can be written straight into a faststreams `OutputStream`.
- **Adapters** for the code that uses it: `std/asyncdispatch`,
  [chronos](https://github.com/status-im/nim-chronos), nginx worker processes
  running the [ngx-isonim](https://github.com/metacraft-labs/ngx-isonim)
  module, and blocking code such as command-line tools and migration scripts.

## Documentation

- [User guide](docs/users/README.md): what the library provides and what it
  needs.
- [Contributor guide](docs/contributors/README.md): building, testing and the
  checks a change must pass.

## Contributing

Contributors start with the [contributor guide](docs/contributors/README.md),
and agents with [AGENTS.md](AGENTS.md).

## Licence

nim-faststreams-pg is licensed under the [Apache License 2.0](LICENSE).
