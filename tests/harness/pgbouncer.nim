# SPDX-License-Identifier: Apache-2.0

## PgBouncer instances in front of the run's PostgreSQL clusters.
##
## Each instance pools every cluster of the run, as the database `pg<major>`
## (`pg16`, `pg17`), in the pool mode of its spec, and listens on the run's
## socket directory and on 127.0.0.1, where it also accepts TLS with the run's
## server certificate. The standard instances use transaction pooling and
## differ in `max_prepared_statements`, which PgBouncer reads for the whole
## process and not per database, so each value the tests need is an instance
## of its own:
##
## - 256: PgBouncer tracks the protocol-level prepared statements of each
##   client and prepares them again on whichever server connection a
##   transaction lands on. The setting deployments use.
## - 2: the same, with so few that PgBouncer has to evict statements and
##   prepare them again.
## - 0: no tracking; only unnamed statements work across transactions. It is
##   also where a client relying on named statements must fail.
##
## Those three are the standard instances every run starts. A test that needs
## another kind passes a spec of its own in its `HarnessConfig`: one in
## session pooling (`poolMode = sessionPooling`), where a client keeps one
## server connection for as long as it stays connected; one that requires
## passwords (`auth = scramAuth`, below); or one whose pools hold fewer
## server connections than the standard 10 (`poolSize`, PgBouncer's
## `default_pool_size`), such as a single one, which every client's
## transactions then take in turn while the other clients wait in
## PgBouncer's queue.
##
## PgBouncer connects to the clusters over their Unix sockets, where the
## clusters trust every connection, so it never needs a password of its own
## to reach them. By default it authenticates no client either
## (`auth_type = trust`), and its console, the database `pgbouncer`, admits
## the user `postgres`.
##
## An instance with `auth = scramAuth` checks every client's password with
## SCRAM-SHA-256 against its auth file instead (`auth_type = scram-sha-256`),
## and refuses a wrong one itself, with its own message ("SASL authentication
## failed"). The file starts with no password for anyone; a test sets the
## users and their passwords, and changes them later, with `setAuthUsers`.
## Its console then admits no one, since `postgres` has no password there.
## https://www.pgbouncer.org/config.html, https://www.pgbouncer.org/usage.html

import std/[monotimes, os, osproc, posix, strutils, times]
import procs, ports, tls, postgres

type
  PgBouncerError* = object of CatchableError

  PoolMode* = enum ## PgBouncer's `pool_mode`.
    transactionPooling = "transaction"
    sessionPooling = "session"

  BouncerAuth* = enum           ## PgBouncer's `auth_type`, as the harness offers it.
    trustAuth = "trust"         ## no client authentication
    scramAuth = "scram-sha-256" ## SCRAM against the passwords of the auth file

  BouncerSpec* = object ## One PgBouncer instance a test run needs.
    name*: string       ## Names its directory and log: "tx256".
    maxPreparedStatements*: int
    poolMode*: PoolMode ## Transaction pooling unless a spec says otherwise.
    auth*: BouncerAuth  ## No client authentication unless a spec says otherwise.
    poolSize*: int      ## Server connections per pool (`default_pool_size`);
                        ## 0 for the standard 10.

  Bouncer* = object
    spec*: BouncerSpec
    exe*: string
    version*: string        ## "1.25.1", as `pgbouncer --version` reports it.
    root*: string
    socketDir*: string
    port*: int
    configPath*: string
    authFile*: string       ## Its `auth_file` (`setAuthUsers` rewrites it).
    databases*: seq[string] ## The pooled databases: "pg16", "pg17".
    server*: Child

const
  standardBouncers* = [
    BouncerSpec(name: "tx256", maxPreparedStatements: 256),
    BouncerSpec(name: "tx2", maxPreparedStatements: 2),
    BouncerSpec(name: "tx0", maxPreparedStatements: 0)]
    ## The instances every run starts (see the module comment).
  standardPoolSize = 10
    ## The server connections per pool of an instance whose spec gives none.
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
          socketDir: socketDir, configPath: root / "pgbouncer.ini",
          authFile: root / "userlist.txt")

proc authFileLine(user, password: string): string =
  ## One line of an auth file: the user name and the password, each in double
  ## quotes, a double quote inside either written twice
  ## (https://www.pgbouncer.org/config.html#authentication-file-format).
  "\"" & user.replace("\"", "\"\"") & "\" \"" &
    password.replace("\"", "\"\"") & "\"\n"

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
  # `postgres`, with no password: the console's user under `trust`.
  writeFile(b.authFile, authFileLine("postgres", ""))
  lines.add [
    "",
    "[pgbouncer]",
    "listen_addr = 127.0.0.1",
    "listen_port = " & $b.port,
    "unix_socket_dir = " & b.socketDir,
    "auth_type = " & $b.spec.auth,
    "auth_file = " & b.authFile,
    "admin_users = postgres",
    "pool_mode = " & $b.spec.poolMode,
    "max_prepared_statements = " & $b.spec.maxPreparedStatements,
    "max_client_conn = 200",
    "default_pool_size = " & $(if b.spec.poolSize > 0: b.spec.poolSize
    else: standardPoolSize),
    "client_tls_sslmode = allow",
    # Named even though no client presents a certificate: `allow` makes
    # PgBouncer accept one and check it, so it loads a CA file at start.
    # Without this setting that is a system-wide file whose path is fixed
    # when PgBouncer is built (/etc/ssl/cert.pem in nixpkgs' build), and
    # PgBouncer exits on a host that has no such file, as NixOS has none.
    # https://www.pgbouncer.org/config.html#client_tls_ca_file
    "client_tls_ca_file = " & tls.caCert,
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

proc setAuthUsers*(b: Bouncer; users: openArray[(string, string)]) =
  ## Replaces the instance's auth file with `users`, each a user name and its
  ## password in plain text (which PgBouncer accepts for SCRAM), and has
  ## PgBouncer reload its configuration (SIGHUP), which reads the file again.
  ##
  ## PgBouncer reads the file again only when the file looks changed to it:
  ## another inode, size or modification time in whole seconds (`auth_loaded`
  ## in https://github.com/pgbouncer/pgbouncer/blob/pgbouncer_1_25_1/src/loader.c).
  ## Two passwords of the same length written within one second would look
  ## alike, so the new file is written beside the old one and renamed over
  ## it, which gives it an inode of its own. The reload is asynchronous: a
  ## test waits until a connection shows the change in force.
  var content = authFileLine("postgres", "")
  for (user, password) in users:
    content.add authFileLine(user, password)
  let fresh = b.authFile & ".new"
  writeFile(fresh, content)
  moveFile(fresh, b.authFile)
  if b.server.pid <= 0 or posix.kill(b.server.pid, SIGHUP) != 0:
    raise newException(PgBouncerError, "cannot signal PgBouncer " &
      b.spec.name & " to reload its configuration")

proc stop*(b: var Bouncer) =
  ## SIGQUIT, PgBouncer's immediate shutdown, then SIGKILL after five seconds.
  if b.server.pid > 0:
    b.server.stopChild(SIGQUIT, stopGrace)
