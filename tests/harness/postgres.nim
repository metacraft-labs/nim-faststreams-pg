# SPDX-License-Identifier: Apache-2.0

## Ephemeral PostgreSQL clusters: `initdb` into the run's directory, then a
## postmaster that listens on a Unix socket in the run's socket directory and
## on 127.0.0.1, with TLS, until the harness stops it.
##
## The cluster trusts every local and loopback connection (`initdb
## --auth=trust`) and is tuned to be thrown away: `fsync`, synchronous commit
## and full-page writes are off. Its settings go into `harness.conf`, which
## `postgresql.conf` includes, so `ALTER SYSTEM` (which writes
## `postgresql.auto.conf`, read later) still overrides them.
## https://www.postgresql.org/docs/17/app-initdb.html,
## https://www.postgresql.org/docs/17/config-setting.html

import std/[monotimes, os, osproc, posix, strutils, times]
import procs, ports, tls

type
  PgClusterError* = object of CatchableError

  PgCluster* = object
    major*: int        ## 16, 17, ...: the server the cluster runs.
    version*: string   ## "17.9", as `postgres --version` reports it.
    binDir*: string    ## Where its `initdb`, `postgres` and `pg_isready` are.
    root*: string      ## Its directory in the run's directory.
    dataDir*: string
    socketDir*: string ## Shared by every server of the run.
    port*: int         ## Its TCP port, and the number of its Unix socket.
    server*: Child     ## The postmaster.

const
  startTimeout = initDuration(seconds = 60)
  stopGrace = initDuration(seconds = 15)

proc serverVersion*(binDir: string): string =
  ## The server version of the PostgreSQL installation in `binDir`: "17.9"
  ## from `postgres (PostgreSQL) 17.9`.
  let exe = binDir / "postgres"
  if not fileExists(exe):
    raise newException(PgClusterError, "no PostgreSQL server at " & exe)
  let output = execProcess(exe, args = ["--version"],
                           options = {poStdErrToStdOut})
  let words = output.strip.splitWhitespace
  if words.len < 3 or words[1] != "(PostgreSQL)":
    raise newException(PgClusterError,
      exe & " --version printed something unexpected: " & output)
  words[2]

proc majorOf*(version: string): int =
  ## 17 for "17.9", 16 for "16.13".
  try:
    parseInt(version.split('.')[0])
  except ValueError:
    raise newException(PgClusterError, "not a PostgreSQL version: " & version)

proc newCluster*(major: int; binDir, runDir, socketDir: string): PgCluster =
  ## A cluster in `<runDir>/pg<major>`, checked to be the right server.
  let version = serverVersion(binDir)
  if majorOf(version) != major:
    raise newException(PgClusterError, binDir & " holds PostgreSQL " &
      version & ", not PostgreSQL " & $major)
  let root = runDir / ("pg" & $major)
  createDir(root)
  PgCluster(major: major, version: version, binDir: binDir, root: root,
            dataDir: root / "data", socketDir: socketDir)

proc startInitdb*(c: PgCluster): Child =
  ## Starts `initdb` for the cluster; `finishInitdb` waits for it, so several
  ## clusters can be initialised at once.
  let args = ["--pgdata=" & c.dataDir, "--username=postgres", "--auth=trust",
              "--encoding=UTF8", "--locale=C", "--no-sync",
              "--no-instructions"]
  spawnChild("initdb-" & $c.major, c.binDir / "initdb", args,
             c.root / "initdb.log", SIGKILL)

proc finishInitdb*(c: PgCluster; child: var Child) =
  let what = "initdb for PostgreSQL " & $c.major
  if not child.waitExit(startTimeout):
    child.stopChild(SIGKILL, initDuration(seconds = 1))
    raise newException(PgClusterError, what & " hung")
  if not child.exitedCleanly:
    raise newException(PgClusterError, what & " failed (" &
      child.describeExit & "):\n" & logTail(child.logPath))
  let f = open(c.dataDir / "postgresql.conf", fmAppend)
  defer:
    f.close()
  f.write("\n# The test harness's settings (tests/harness/postgres.nim).\n")
  f.write("include 'harness.conf'\n")

proc writeHarnessConf(c: PgCluster; tls: TestCa) =
  ## The settings of the attempt to start on `c.port`. The harness checked
  ## that the paths need no quoting beyond the single quotes.
  let lines = [
    "listen_addresses = '127.0.0.1'",
    "port = " & $c.port,
    "unix_socket_directories = '" & c.socketDir & "'",
    "unix_socket_permissions = 0700",
    "max_connections = 100",
    "shared_buffers = 32MB",
    "fsync = off",
    "synchronous_commit = off",
    "full_page_writes = off",
    "ssl = on",
    "ssl_cert_file = '" & tls.serverCert & "'",
    "ssl_key_file = '" & tls.serverKey & "'",
    "log_line_prefix = '%m [%p] %q%u@%d '"]
  writeFile(c.dataDir / "harness.conf", lines.join("\n") & "\n")

proc isReady(c: PgCluster): bool =
  ## `pg_isready` answers 0 over both the Unix socket and TCP.
  ## https://www.postgresql.org/docs/17/app-pg-isready.html
  let probe = c.binDir / "pg_isready"
  let log = c.root / "pg_isready.log"
  for host in [c.socketDir, "127.0.0.1"]:
    let args = ["-q", "-h", host, "-p", $c.port, "-U", "postgres",
                "-d", "postgres"]
    if toolExitCode(probe, args, log) != 0:
      return false
  true

proc awaitReady(c: var PgCluster): bool =
  ## True once the server accepts connections; false when it exited because
  ## its port was taken. Raises on any other failure.
  let what = "PostgreSQL " & $c.major
  let deadline = getMonoTime() + startTimeout
  while true:
    if not c.server.running:
      let log = logTail(c.server.logPath)
      if "Address already in use" in log:
        return false
      raise newException(PgClusterError, what & " exited during start (" &
        c.server.describeExit & "):\n" & log)
    if c.isReady:
      return true
    if getMonoTime() >= deadline:
      raise newException(PgClusterError, what & " was not ready within " &
        $startTimeout & ":\n" & logTail(c.server.logPath))
    sleep(50)

proc start*(c: var PgCluster; tls: TestCa; usedPorts: var seq[int]) =
  ## Starts the postmaster and waits until it accepts connections on both its
  ## socket and its TCP port. A port another process took in the meantime is
  ## replaced by a new one, up to five times.
  for attempt in 1 .. 5:
    c.port = pickPort(usedPorts)
    c.writeHarnessConf(tls)
    # SIGQUIT, an immediate shutdown, if the test dies first (procs.nim).
    c.server = spawnChild("postgres-" & $c.major, c.binDir / "postgres",
                          ["-D", c.dataDir], c.root / "postgres.log", SIGQUIT)
    if c.awaitReady():
      usedPorts.add c.port
      return
  raise newException(PgClusterError,
    "PostgreSQL " & $c.major & " found its port taken five times")

proc prependHbaRules*(c: PgCluster; rules: openArray[string]) =
  ## Puts `rules` at the top of the cluster's `pg_hba.conf` and has the
  ## server reload its configuration (SIGHUP to the postmaster). The first
  ## line that matches a connection decides how it authenticates, so these
  ## rules take precedence over the `trust` rules `initdb` wrote: a test can
  ## require a password of one role, over one transport, and leave every
  ## other connection trusted.
  ## https://www.postgresql.org/docs/17/auth-pg-hba-conf.html
  ##
  ## The server applies a reload asynchronously; a test that depends on the
  ## new rules waits until a connection shows them in force.
  let path = c.dataDir / "pg_hba.conf"
  let previous = readFile(path)
  writeFile(path, "# Rules added by a test (tests/harness/postgres.nim).\n" &
            rules.join("\n") & "\n" & previous)
  if c.server.pid <= 0 or posix.kill(c.server.pid, SIGHUP) != 0:
    raise newException(PgClusterError, "cannot signal PostgreSQL " &
      $c.major & " to reload its configuration")

proc stop*(c: var PgCluster) =
  ## A fast shutdown (SIGINT: open sessions are ended), then SIGKILL if the
  ## server is still there after 15 seconds.
  ## https://www.postgresql.org/docs/17/server-shutdown.html
  if c.server.pid > 0:
    c.server.stopChild(SIGINT, stopGrace)
