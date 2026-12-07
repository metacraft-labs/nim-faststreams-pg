# SPDX-License-Identifier: Apache-2.0

## PgBouncer instances in front of the run's PostgreSQL clusters.
##
## Each instance pools every cluster of the run, as the database `pg<major>`
## (`pg16`, `pg17`), in transaction pooling mode, and listens on the run's
## socket directory and on 127.0.0.1, where it also accepts TLS with the run's
## server certificate. The instances differ in `max_prepared_statements`,
## which PgBouncer reads for the whole process and not per database, so each
## value the tests need is an instance of its own:
##
## - 256: PgBouncer tracks the protocol-level prepared statements of each
##   client and prepares them again on whichever server connection a
##   transaction lands on. The setting deployments use.
## - 2: the same, with so few that PgBouncer has to evict statements and
##   prepare them again.
## - 0: no tracking; only unnamed statements work across transactions. It is
##   also where a client relying on named statements must fail.
##
## PgBouncer connects to the clusters over their Unix sockets and authenticates
## no one (`auth_type = trust`, the clusters trust local connections too).
## Its console, the database `pgbouncer`, admits the user `postgres`.
## https://www.pgbouncer.org/config.html, https://www.pgbouncer.org/usage.html

import std/[monotimes, os, osproc, posix, strutils, times]
import procs, ports, tls, postgres

type
  PgBouncerError* = object of CatchableError

  BouncerSpec* = object ## One PgBouncer instance a test run needs.
    name*: string       ## Names its directory and log: "tx256".
    maxPreparedStatements*: int

  Bouncer* = object
    spec*: BouncerSpec
    exe*: string
    version*: string        ## "1.25.1", as `pgbouncer --version` reports it.
    root*: string
    socketDir*: string
    port*: int
    configPath*: string
    databases*: seq[string] ## The pooled databases: "pg16", "pg17".
    server*: Child

const
  standardBouncers* = [
    BouncerSpec(name: "tx256", maxPreparedStatements: 256),
    BouncerSpec(name: "tx2", maxPreparedStatements: 2),
    BouncerSpec(name: "tx0", maxPreparedStatements: 0)]
    ## The instances every run starts (see the module comment).
  adminDatabase* = "pgbouncer"
    ## PgBouncer's console.
  minimumVersion = (1, 23)
    ## Prepared statements in transaction pooling need 1.21; SIGQUIT as the
    ## immediate shutdown this harness stops PgBouncer with needs 1.23.
  startTimeout = initDuration(seconds = 30)
  stopGrace = initDuration(seconds = 5)

proc poolDatabase*(major: int): string =
  ## The name under which every PgBouncer instance pools PostgreSQL `major`.
  "pg" & $major

proc bouncerVersion*(exe: string): string =
  ## "1.25.1" from the first line of `pgbouncer --version`, "PgBouncer
  ## 1.25.1". Raises when it is older than the harness supports.
  if not fileExists(exe):
    raise newException(PgBouncerError, "no PgBouncer at " & exe)
  let output = execProcess(exe, args = ["--version"],
                           options = {poStdErrToStdOut})
  let words = output.strip.splitLines()[0].splitWhitespace
  if words.len < 2 or words[0] != "PgBouncer":
    raise newException(PgBouncerError,
      exe & " --version printed something unexpected: " & output)
  result = words[1]
  let parts = result.split('.')
  var supported = false
  try:
    supported = (parseInt(parts[0]), parseInt(parts[1])) >= minimumVersion
  except ValueError, IndexDefect:
    discard
  if not supported:
    let needed = $minimumVersion[0] & "." & $minimumVersion[1]
    raise newException(PgBouncerError, exe & " is PgBouncer " & result &
      "; the harness needs " & needed & " or later")

proc newBouncer*(spec: BouncerSpec; exe, version, runDir,
                 socketDir: string): Bouncer =
  let root = runDir / ("pgbouncer-" & spec.name)
  createDir(root)
  Bouncer(spec: spec, exe: exe, version: version, root: root,
          socketDir: socketDir, configPath: root / "pgbouncer.ini")

proc writeConfig(b: var Bouncer; clusters: openArray[PgCluster];
                 tls: TestCa) =
  ## The configuration of the attempt to start on `b.port`.
  var lines = @[
    ";; Written by the test harness (tests/harness/pgbouncer.nim).",
    "[databases]"]
  b.databases = @[]
  for c in clusters:
    let name = poolDatabase(c.major)
    b.databases.add name
    lines.add name & " = host=" & c.socketDir & " port=" & $c.port &
      " dbname=postgres"
  let userlist = b.root / "userlist.txt"
  writeFile(userlist, "\"postgres\" \"\"\n")
  lines.add [
    "",
    "[pgbouncer]",
    "listen_addr = 127.0.0.1",
    "listen_port = " & $b.port,
    "unix_socket_dir = " & b.socketDir,
    "auth_type = trust",
    "auth_file = " & userlist,
    "admin_users = postgres",
    "pool_mode = transaction",
    "max_prepared_statements = " & $b.spec.maxPreparedStatements,
    "max_client_conn = 200",
    "default_pool_size = 10",
    "client_tls_sslmode = allow",
    "client_tls_key_file = " & tls.serverKey,
    "client_tls_cert_file = " & tls.serverCert]
  writeFile(b.configPath, lines.join("\n") & "\n")

proc isReady(b: Bouncer; pgIsReady: string): bool =
  ## `pg_isready` answers 0 from the console over both the socket and TCP.
  let log = b.root / "pg_isready.log"
  for host in [b.socketDir, "127.0.0.1"]:
    let args = ["-q", "-h", host, "-p", $b.port, "-U", "postgres",
                "-d", adminDatabase]
    if toolExitCode(pgIsReady, args, log) != 0:
      return false
  true

proc awaitReady(b: var Bouncer; pgIsReady: string): bool =
  ## True once the instance answers; false when it exited because its port
  ## was taken. Raises on any other failure.
  let what = "PgBouncer " & b.spec.name
  let deadline = getMonoTime() + startTimeout
  while true:
    if not b.server.running:
      let log = logTail(b.server.logPath)
      if "Address already in use" in log:
        return false
      raise newException(PgBouncerError, what & " exited during start (" &
        b.server.describeExit & "):\n" & log)
    if b.isReady(pgIsReady):
      return true
    if getMonoTime() >= deadline:
      raise newException(PgBouncerError, what & " was not ready within " &
        $startTimeout & ":\n" & logTail(b.server.logPath))
    sleep(20)

proc start*(b: var Bouncer; clusters: openArray[PgCluster]; tls: TestCa;
            pgIsReady: string; usedPorts: var seq[int]) =
  ## Starts the instance and waits until it answers on its socket and its TCP
  ## port, replacing a port another process took in the meantime, up to five
  ## times. `pgIsReady` is any `pg_isready` executable.
  for attempt in 1 .. 5:
    b.port = pickPort(usedPorts)
    b.writeConfig(clusters, tls)
    # SIGQUIT, an immediate shutdown, if the test dies first (procs.nim).
    b.server = spawnChild("pgbouncer-" & b.spec.name, b.exe, [b.configPath],
                          b.root / "pgbouncer.log", SIGQUIT)
    if b.awaitReady(pgIsReady):
      usedPorts.add b.port
      return
  raise newException(PgBouncerError,
    "PgBouncer " & b.spec.name & " found its port taken five times")

proc stop*(b: var Bouncer) =
  ## SIGQUIT, PgBouncer's immediate shutdown, then SIGKILL after five seconds.
  if b.server.pid > 0:
    b.server.stopChild(SIGQUIT, stopGrace)
