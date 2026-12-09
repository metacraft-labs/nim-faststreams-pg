# SPDX-License-Identifier: Apache-2.0

## The test harness: real PostgreSQL servers and PgBouncer pools, started for
## one test run and torn down at its end. There is no in-process fake of
## libpq, of PostgreSQL or of the wire protocol anywhere in the test suite.
##
## A run (`startHarness`) creates:
##
## - one directory under `TMPDIR` holding everything below (rundir.nim,
##   which also says why a `nix develop` shell's own `TMPDIR` is skipped);
## - a certificate authority and a server certificate for `localhost`,
##   `127.0.0.1` and `::1` (tls.nim);
## - a PostgreSQL cluster per major version, 16 and 17 by default, each on a
##   Unix socket and on a loopback TCP port, with TLS (postgres.nim);
## - three PgBouncer instances in transaction pooling mode, pooling every
##   cluster, with `max_prepared_statements` 256, 2 and 0 (pgbouncer.nim).
##   A test may ask for other instances, or none, in its `HarnessConfig`,
##   such as one in session pooling, or one that requires passwords.
##
## The clusters trust every connection, and so do the standard PgBouncer
## instances. A test that needs a server to refuse a password adds its own
## rules to a cluster's `pg_hba.conf` (`prependHbaRules`, postgres.nim), or
## asks for a PgBouncer instance that checks passwords with SCRAM and sets
## them with `setAuthUsers` (pgbouncer.nim).
##
## `stop` tears all of it down: the servers are stopped and reaped and the
## directory is removed. `startHarness` does the same itself when it fails
## part-way. What happens when a test dies without either is in procs.nim
## (Linux children die with it) and rundir.nim (the next run removes the
## directory).
##
## Targets are libpq connection strings in keyword/value form
## (https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-CONNSTRING),
## one per `Transport`. Because libpq fills in every parameter a connection
## string leaves out from `PG*` environment variables
## (https://www.postgresql.org/docs/17/libpq-envars.html), `startHarness`
## removes those variables from the test's environment, so a target means
## exactly what it says on any developer's machine.
##
## Where the servers come from (the dev shell sets all of these):
##
## - `FASTSTREAMS_PG_TEST_PG<major>_BINDIR`: the `bin` directory of
##   PostgreSQL `<major>`, for each major the run starts;
## - `FASTSTREAMS_PG_TEST_PGBOUNCER`: the `pgbouncer` executable;
## - `openssl` from `PATH`.
##
## Other knobs: `FASTSTREAMS_PG_TEST_KEEP=1` keeps the run's directory (its
## logs and data) for inspection; `FASTSTREAMS_PG_TEST_PORTS=<low>-<high>`
## sets the range ports are picked from (ports.nim).

import std/[os, posix, strutils, times]
import harness/[procs, ports, rundir, tls, postgres, pgbouncer]

export procs.Child, procs.logTail, procs.dieWithParent
export ports.portIsFree
export tls.TestCa, tls.serverNames
export postgres.PgCluster, postgres.prependHbaRules
export pgbouncer.Bouncer, pgbouncer.BouncerSpec, pgbouncer.PoolMode,
  pgbouncer.BouncerAuth, pgbouncer.setAuthUsers, pgbouncer.standardBouncers
export pgbouncer.adminDatabase, pgbouncer.poolDatabase

type
  HarnessError* = object of CatchableError
    runDir*: string        ## The run's directory (already removed).
    startedPids*: seq[Pid] ## The servers it had started (already stopped).

  Transport* = enum
    unixSocket = "Unix socket"
    tcp = "TCP"                            ## Without TLS (`sslmode=disable`).
    tcpVerifyFull = "TCP with verify-full" ## TLS; certificate and name checked.

  HarnessConfig* = object
    majors*: seq[int]           ## The PostgreSQL servers to start.
    bouncers*: seq[BouncerSpec] ## The PgBouncer instances to start.
    pgbouncerExe*: string       ## Empty: `FASTSTREAMS_PG_TEST_PGBOUNCER`.
    keep*: bool                 ## Leave the run's directory in place.

  Harness* = object
    runDir*: string
    tls*: TestCa
    clusters*: seq[PgCluster]
    bouncers*: seq[Bouncer]
    keep*: bool
    run: RunDir
    stopped: bool

const
  # A Unix socket path must fit `sockaddr_un.sun_path` (104 bytes on macOS,
  # 108 on Linux, with the terminating NUL); PostgreSQL's lock file
  # `.s.PGSQL.<port>.lock` is the longest name in the socket directory.
  maxSocketPath = 103
  longestSocketName = "/.s.PGSQL.65535.lock"
  plainPathChars = {'a' .. 'z', 'A' .. 'Z', '0' .. '9', '/', '.', '_', '-',
                    '+'}

proc defaultConfig*(): HarnessConfig =
  ## PostgreSQL 16 and 17 and the three standard PgBouncer instances.
  let keep = getEnv("FASTSTREAMS_PG_TEST_KEEP") notin ["", "0"]
  HarnessConfig(majors: @[16, 17], bouncers: @standardBouncers, keep: keep)

proc scrubLibpqEnvironment() =
  var names: seq[string]
  for name, _ in envPairs():
    if name.startsWith("PG"):
      names.add name
  for name in names:
    delEnv(name)

proc requireEnv(name, what: string): string =
  result = getEnv(name)
  if result.len == 0:
    raise newException(HarnessError, name & " is not set: it names " & what &
      ". Run the tests in the dev shell (nix develop), which sets it.")

proc checkPlainPath(path: string) =
  ## The configuration files of PostgreSQL and PgBouncer and the connection
  ## strings embed the run's paths unquoted or in single quotes. Refusing
  ## unusual characters keeps all of them correct without escaping.
  for ch in path:
    if ch notin plainPathChars:
      raise newException(HarnessError, "the run directory " & path &
        " contains " & repr(ch) & "; set TMPDIR to a directory whose " &
        "path has only letters, digits and / . _ - +")

proc startedPids(h: Harness): seq[Pid] =
  for c in h.clusters:
    if c.server.pid > 0:
      result.add c.server.pid
  for b in h.bouncers:
    if b.server.pid > 0:
      result.add b.server.pid

proc printLogTails*(h: Harness) =
  ## The end of every server's log, on stderr: what a failing test leaves
  ## for its reader, since `stop` removes the files.
  for c in h.clusters:
    if c.server.logPath.len > 0:
      stderr.writeLine "--- PostgreSQL ", c.major, " (", c.server.logPath, ")"
      stderr.writeLine logTail(c.server.logPath)
  for b in h.bouncers:
    if b.server.logPath.len > 0:
      stderr.writeLine "--- PgBouncer ", b.spec.name, " (", b.server.logPath,
                       ")"
      stderr.writeLine logTail(b.server.logPath)

proc stop*(h: var Harness; printLogs = false) =
  ## Stops every server (PgBouncer first), reaps it, and removes the run's
  ## directory unless the run keeps it. Idempotent. With `printLogs`, prints
  ## the end of each server's log first.
  if h.stopped:
    return
  h.stopped = true
  if printLogs:
    h.printLogTails()
  var problems: seq[string]
  for b in h.bouncers.mitems:
    try:
      b.stop()
    except CatchableError as e:
      problems.add e.msg
  for c in h.clusters.mitems:
    try:
      c.stop()
    except CatchableError as e:
      problems.add e.msg
  if h.keep:
    h.run.markKeep()
    stderr.writeLine "harness: kept ", h.runDir
  try:
    h.run.release()
  except CatchableError as e:
    problems.add "cannot remove " & h.runDir & ": " & e.msg
  if problems.len > 0:
    raise newException(HarnessError, "teardown: " & problems.join("; "))

proc startServers(h: var Harness; cfg: HarnessConfig;
                  initdbs: var seq[Child]) =
  ## Everything `startHarness` starts, in order (see the module comment).
  checkPlainPath(h.runDir)
  let socketDir = h.runDir / "s"
  if socketDir.len + longestSocketName.len > maxSocketPath:
    raise newException(HarnessError, "the socket directory " & socketDir &
      " is too long for a Unix socket; set TMPDIR to a shorter directory")
  createDir(socketDir)
  setFilePermissions(socketDir, {fpUserRead, fpUserWrite, fpUserExec})

  # Every executable is found and checked before anything starts.
  var pgIsReady = ""
  for major in cfg.majors:
    let binDir = requireEnv("FASTSTREAMS_PG_TEST_PG" & $major & "_BINDIR",
                            "the bin directory of PostgreSQL " & $major)
    h.clusters.add newCluster(major, binDir, h.runDir, socketDir)
    pgIsReady = binDir / "pg_isready"
  var pgbouncerExe = cfg.pgbouncerExe
  var pgbouncerVersion = ""
  if cfg.bouncers.len > 0:
    if pgbouncerExe.len == 0:
      pgbouncerExe = requireEnv("FASTSTREAMS_PG_TEST_PGBOUNCER", "PgBouncer")
    pgbouncerVersion = bouncerVersion(pgbouncerExe)

  h.tls = createTestCa(h.runDir / "tls")

  # initdb is the slow step, so every cluster is initialised at once.
  for c in h.clusters:
    initdbs.add c.startInitdb()
  for i, c in h.clusters:
    c.finishInitdb(initdbs[i])

  var usedPorts: seq[int]
  for c in h.clusters.mitems:
    c.start(h.tls, usedPorts)
  for spec in cfg.bouncers:
    h.bouncers.add newBouncer(spec, pgbouncerExe, pgbouncerVersion, h.runDir,
                              socketDir)
    h.bouncers[^1].start(h.clusters, h.tls, pgIsReady, usedPorts)

proc startHarness*(cfg = defaultConfig()): Harness =
  ## Starts everything `cfg` asks for and returns when every server accepts
  ## connections. On failure, stops what it had started, removes the run's
  ## directory and raises `HarnessError`.
  if cfg.majors.len == 0:
    raise newException(HarnessError, "a run needs a PostgreSQL server")
  scrubLibpqEnvironment()
  let base = runBase()
  discard sweepAbandonedRuns(base)
  result.run = createRunDir(base)
  result.runDir = result.run.path
  result.keep = cfg.keep
  var initdbs: seq[Child]
  try:
    result.startServers(cfg, initdbs)
  except CatchableError as e:
    let pids = result.startedPids
    var reason = e.msg
    result.keep = false
    try:
      # An initdb still running when another step failed goes first: its
      # cluster's directory is about to be removed.
      for child in initdbs.mitems:
        child.stopChild(SIGKILL, initDuration(seconds = 1))
      result.stop()
    except CatchableError as teardown:
      reason.add "\n(and the teardown failed too: " & teardown.msg & ")"
    let error = newException(HarnessError,
      "the harness did not start: " & reason, e)
    error.runDir = result.runDir
    error.startedPids = pids
    raise error

proc cluster*(h: Harness; major: int): PgCluster =
  ## The run's PostgreSQL `major` cluster.
  for c in h.clusters:
    if c.major == major:
      return c
  raise newException(KeyError, "this run has no PostgreSQL " & $major)

proc bouncer*(h: Harness; name: string): Bouncer =
  ## The run's PgBouncer instance named `name` ("tx256").
  for b in h.bouncers:
    if b.spec.name == name:
      return b
  raise newException(KeyError, "this run has no PgBouncer " & name)

proc connValue(value: string): string =
  ## A value in a keyword/value connection string: as it is when it needs no
  ## quoting, else in single quotes with `\` and `'` escaped.
  if value.len > 0 and value.allCharsInSet(plainPathChars + {':'}):
    value
  else:
    "'" & value.multiReplace(("\\", "\\\\"), ("'", "\\'")) & "'"

proc targetFor(h: Harness; socketDir: string; port: int; transport: Transport;
               dbname, user: string): string =
  var params: seq[(string, string)]
  case transport
  of unixSocket:
    params = @[("host", socketDir), ("sslmode", "disable")]
  of tcp:
    params = @[("host", "127.0.0.1"), ("sslmode", "disable")]
  of tcpVerifyFull:
    params = @[("host", "localhost"), ("hostaddr", "127.0.0.1"),
               ("sslmode", "verify-full"), ("sslrootcert", h.tls.caCert)]
  params.add [("port", $port), ("dbname", dbname), ("user", user)]
  var parts: seq[string]
  for (key, value) in params:
    parts.add key & "=" & connValue(value)
  parts.join(" ")

proc target*(h: Harness; c: PgCluster; transport: Transport;
             dbname = "postgres"; user = "postgres"): string =
  ## A connection string to cluster `c` over `transport`.
  h.targetFor(c.socketDir, c.port, transport, dbname, user)

proc target*(h: Harness; b: Bouncer; database: string; transport: Transport;
             user = "postgres"): string =
  ## A connection string to `database` through PgBouncer `b` over `transport`:
  ## a pooled cluster (`poolDatabase(17)`) or the console (`adminDatabase`).
  h.targetFor(b.socketDir, b.port, transport, database, user)
