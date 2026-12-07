# The test harness

Every test of the library runs against real servers: PostgreSQL 16 and 17,
and PgBouncer in the configurations the library's pool modes are tested
against. The harness (`tests/harness.nim`, with its parts in `tests/harness/`)
starts them for one test program and tears them down at its end. There is no
in-process fake of libpq, of PostgreSQL or of the wire protocol.

## What a run starts

`startHarness()` creates, in this order:

1. **A run directory**, `faststreams-pg-<random>` under `TMPDIR`. Everything
   below lives in it: data directories, sockets, certificates, configuration
   files and logs. Inside `nix develop`, whose shells each get a private
   `TMPDIR` (`nix-shell.<random>`), it goes to the caller's `TMPDIR`
   instead, so the socket paths stay short and every run's directory is in
   one place.
2. **A test certificate authority** and a server certificate it signs, for
   `localhost`, `127.0.0.1` and `::1` (ECDSA P-256, made with `openssl`).
3. **One PostgreSQL cluster per major version** (16 and 17 by default):
   `initdb` (both at once, since it is the slow step), then a postmaster that
   listens on a Unix socket and on a loopback TCP port, with TLS. The
   clusters trust local and loopback connections and are tuned to be thrown
   away (`fsync`, synchronous commit and full-page writes off).
4. **Three PgBouncer instances** in transaction pooling mode. Each pools
   every cluster, as the databases `pg16` and `pg17`, listens on a Unix socket
   and on loopback TCP, and accepts TLS. They differ in
   `max_prepared_statements`, a setting PgBouncer reads for the whole process,
   so each value is an instance of its own:
   - `tx256`, with 256: PgBouncer tracks each client's named statements and
     prepares them again on whichever server connection a transaction lands
     on. This is the setting deployments use.
   - `tx2`, with 2: the same, with so few slots that PgBouncer evicts
     statements and prepares them again.
   - `tx0`, with 0: no tracking. Only unnamed statements work across
     transactions, and a client that relies on named ones must fail.

`startHarness()` returns once every server accepts connections on both its
socket and its TCP port (`pg_isready`).

## Connecting

`h.target(cluster, transport)` and `h.target(bouncer, database, transport)`
return libpq connection strings, one per transport:

- `unixSocket`: the server's Unix socket.
- `tcp`: `127.0.0.1`, without TLS (`sslmode=disable`).
- `tcpVerifyFull`: `host=localhost hostaddr=127.0.0.1 sslmode=verify-full`,
  trusting the run's CA, so the name is verified and nothing is resolved.

The database of a PgBouncer target is a pooled cluster (`poolDatabase(17)`)
or the console (`adminDatabase`). Because libpq takes every parameter a
connection string leaves out from `PG*` environment variables, the harness
removes those variables from the test's environment when it starts.

## Teardown, including after a failure

- `h.stop()` stops every server (PgBouncer with SIGQUIT, PostgreSQL with a
  fast shutdown, SIGKILL after a grace period), reaps it, and removes the run
  directory. A test calls it in a `finally`.
- `startHarness()` does the same itself when a step fails part-way, and raises
  `HarnessError` naming the step.
- **A test that dies without either** (a crash, SIGKILL, Ctrl-C): on Linux,
  every server was started with a parent-death signal (`PR_SET_PDEATHSIG`),
  so the kernel shuts it down as soon as the test process is gone. Its run
  directory stays behind until the next run: each run holds a `flock` on
  `owner.lock` in its directory while it lives, and at start every run removes
  the sibling directories whose lock it can take, which are those of dead
  runs. macOS has no parent-death signal; there, a PostgreSQL server left
  behind shuts down once its directory is removed, and a PgBouncer left behind
  has to be stopped by hand.

## Where the servers come from

The dev shell sets the variables the harness reads:

| Variable                                             | Meaning                                       |
| ---------------------------------------------------- | --------------------------------------------- |
| `FASTSTREAMS_PG_TEST_PG16_BINDIR`, `..._PG17_BINDIR` | The `bin` directory of each PostgreSQL major. |
| `FASTSTREAMS_PG_TEST_PGBOUNCER`                      | The `pgbouncer` executable (1.23 or later).   |

`openssl` comes from `PATH`. The harness checks every server's version before
it starts anything, and fails with the variable's name when one is missing.

Two more variables help when debugging:

- `FASTSTREAMS_PG_TEST_KEEP=1` keeps the run directory, with every server's
  log and data, and prints its path.
- `FASTSTREAMS_PG_TEST_PORTS=<low>-<high>` sets the range TCP ports are
  picked from (default 20000-32767, below the operating systems' ephemeral
  ranges). A port is used only after binding it succeeds, and a server that
  finds its port taken is started again on another one.

`TMPDIR` must be at most 57 characters long, so that the longest Unix socket
path a run creates fits the operating systems' limit (macOS's default
`TMPDIR`, about 50 characters, fits), and contain only letters, digits and
`/ . _ - +`; the harness says so when it is not.
