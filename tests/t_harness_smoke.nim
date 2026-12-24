# SPDX-License-Identifier: Apache-2.0

## Smoke test of the test harness (tests/harness.nim): the servers a run
## starts are real, and each one is reachable the way later tests reach it.
##
## Scenarios
## - PostgreSQL 16 and 17, each over its Unix socket, over loopback TCP and
##   over TCP with `sslmode=verify-full`: `SELECT 1` answers 1, and the
##   server is the major version the run asked for.
## - Each of the three PgBouncer instances, over the same three transports:
##   its console answers `SHOW VERSION` as PgBouncer and shows the instance's
##   `max_prepared_statements` and transaction pooling, and `SELECT 1`
##   through each pooled database reaches the cluster that database names.
## - After `stop`: every server has exited and been reaped, the run's
##   directory is gone and every port is free again.
##
## Set-up: one harness for the whole file, in its default configuration:
## PostgreSQL 16 and 17, and PgBouncer with `max_prepared_statements` 256, 2
## and 0.
##
## Assertions, each of which also keeps the test from passing vacuously:
## - `server_version_num` is 16xxxx for the 16 cluster and 17xxxx for the 17
##   cluster, directly and through every PgBouncer database;
## - the transport is the one asked for, as the server sees it: for a
##   cluster, `inet_server_addr()` is NULL over the Unix socket and
##   `inet_server_port()` is the cluster's port over TCP; for PgBouncer, its
##   `SHOW CLIENTS` gives the console connection the address `unix` over the
##   socket and 127.0.0.1 over TCP;
## - TLS: `PQsslInUse` is 1 on every verify-full connection and 0 on every
##   other one, and the server agrees: `pg_stat_ssl` for a cluster, the `tls`
##   column of `SHOW CLIENTS` for PgBouncer;
## - PgBouncer: `SHOW VERSION` on the console names PgBouncer and the version
##   of the executable the run started, and after the pooled queries
##   `SHOW POOLS` lists a server connection for each pooled database;
## - PgBouncer trusts the run's own CA file (`client_tls_ca_file`), so its
##   start does not depend on a CA file of the host, which a host that has
##   one would hide;
## - the number of connections that answered equals the size of the matrix,
##   so no loop over servers or transports ran empty;
## - the matrix itself, by value: PostgreSQL 16 and 17, and PgBouncer with
##   `max_prepared_statements` 256, 2 and 0, so a changed default cannot pass
##   by starting other servers than the later suites need.
##
## Negative controls:
## - verify-full is refused when the host name is one the certificate does
##   not carry, so a verify-full connection that succeeds did verify the name;
## - PostgreSQL itself rejects `SHOW VERSION`, so the console's answer
##   identifies PgBouncer;
## - while the run is up, every server's port is taken (`portIsFree` is
##   false), so the "free again" assertion after `stop` is able to fail.
##
## Stand-ins: none. Every server is a real PostgreSQL or PgBouncer process.
##
## Why libpq through a minimal binding rather than psql: whether a connection
## uses TLS is libpq's own answer (`PQsslInUse`), which psql shows only as
## text meant for people. The binding below declares just the blocking calls
## this test makes (https://www.postgresql.org/docs/17/libpq.html); it is test
## code, not the library's binding.

import std/[exitprocs, os, sequtils, strutils, unittest]
import harness

{.passL: "-lpq".}

type
  PGconn = distinct pointer
  PGresult = distinct pointer
  PqError = object of CatchableError

  Rows = object
    columns: seq[string]
    values: seq[seq[string]]

const
  connectionOk = 0.cint   ## CONNECTION_OK
  pgresCommandOk = 1.cint ## PGRES_COMMAND_OK
  pgresTuplesOk = 2.cint  ## PGRES_TUPLES_OK

{.push importc, header: "libpq-fe.h".}
proc PQlibVersion(): cint
proc PQconnectdb(conninfo: cstring): PGconn
proc PQstatus(conn: PGconn): cint
proc PQerrorMessage(conn: PGconn): cstring
proc PQsslInUse(conn: PGconn): cint
proc PQfinish(conn: PGconn)
proc PQexec(conn: PGconn; query: cstring): PGresult
proc PQresultStatus(res: PGresult): cint
proc PQresultErrorMessage(res: PGresult): cstring
proc PQntuples(res: PGresult): cint
proc PQnfields(res: PGresult): cint
proc PQfname(res: PGresult; column: cint): cstring
proc PQgetvalue(res: PGresult; row, column: cint): cstring
proc PQclear(res: PGresult)
{.pop.}

proc connect(target: string): PGconn =
  ## A connection, or `PqError` with libpq's reason. Bounded, so a server
  ## that does not answer fails the test instead of hanging it.
  result = PQconnectdb(cstring(target & " connect_timeout=10"))
  if pointer(result) == nil:
    raise newException(PqError, "libpq could not allocate a connection")
  if PQstatus(result) != connectionOk:
    let reason = strip($PQerrorMessage(result))
    PQfinish(result)
    raise newException(PqError, reason)

proc query(conn: PGconn; sql: string): Rows =
  ## Runs `sql` with the simple query protocol and returns every value as
  ## text, or raises `PqError` with the server's message.
  let res = PQexec(conn, sql.cstring)
  if pointer(res) == nil:
    raise newException(PqError, strip($PQerrorMessage(conn)))
  defer:
    PQclear(res)
  let status = PQresultStatus(res)
  if status != pgresTuplesOk and status != pgresCommandOk:
    raise newException(PqError, strip($PQresultErrorMessage(res)))
  for column in 0 ..< PQnfields(res):
    result.columns.add $PQfname(res, column)
  for row in 0 ..< PQntuples(res):
    var values: seq[string]
    for column in 0 ..< PQnfields(res):
      values.add $PQgetvalue(res, row, column)
    result.values.add values

proc value(conn: PGconn; sql: string): string =
  ## The single value `sql` returns.
  let rows = conn.query(sql)
  if rows.values.len != 1 or rows.columns.len != 1:
    raise newException(PqError, sql & " returned " & $rows.values.len &
      " rows of " & $rows.columns.len & " columns, not one value")
  rows.values[0][0]

proc columnIndex(rows: Rows; name: string): int =
  result = rows.columns.find(name)
  if result < 0:
    raise newException(PqError, "no column " & name & " in " & $rows.columns)

proc rowWhere(rows: Rows; column, value: string): seq[string] =
  ## The one row whose `column` is `value`.
  let index = rows.columnIndex(column)
  for row in rows.values:
    if row[index] == value:
      if result.len > 0:
        raise newException(PqError, "two rows with " & column & " " & value)
      result = row
  if result.len == 0:
    raise newException(PqError, "no row with " & column & " " & value)

proc setting(config: Rows; key: string): string =
  ## The value of `key` in PgBouncer's `SHOW CONFIG`.
  let keyColumn = config.columnIndex("key")
  let valueColumn = config.columnIndex("value")
  for row in config.values:
    if row[keyColumn] == key:
      return row[valueColumn]
  raise newException(PqError, "SHOW CONFIG has no " & key)

proc serverConnections(pools: Rows; database: string): int =
  ## The server connections, in any state, that PgBouncer's `SHOW POOLS`
  ## lists for `database`.
  let databaseColumn = pools.columnIndex("database")
  for row in pools.values:
    if row[databaseColumn] == database:
      for i, name in pools.columns:
        if name.startsWith("sv_"):
          result += parseInt(row[i])

proc majorOf(conn: PGconn): int =
  ## The server's major version, from `server_version_num` (170009 is 17.9).
  let num = conn.value("SELECT current_setting('server_version_num')")
  parseInt(num) div 10000

proc expectedTls(transport: Transport): cint =
  ## What `PQsslInUse` must answer for a connection over `transport`.
  if transport == tcpVerifyFull: 1 else: 0

proc refusal(target: string): string =
  ## libpq's reason for refusing `target`, or "" when it connected.
  try:
    PQfinish(connect(target))
  except PqError as e:
    result = e.msg

const transports = Transport.high.ord + 1

var h = startHarness()
let expectedAnswers = h.clusters.len * transports +
  h.bouncers.len * transports * (1 + h.clusters.len)
var answered = 0

try:
  suite "harness: servers of one run":
    test "libpq is version 17 or later":
      check PQlibVersion() >= 170000

    for c in h.clusters:
      for transport in Transport:
        test "PostgreSQL " & $c.major & " over " & $transport:
          let conn = connect(h.target(c, transport))
          try:
            check conn.value("SELECT 1") == "1"
            check conn.majorOf == c.major
            check PQsslInUse(conn) == expectedTls(transport)
            let ssl = conn.value("SELECT ssl FROM pg_stat_ssl " &
                                 "WHERE pid = pg_backend_pid()")
            check ssl == (if transport == tcpVerifyFull: "t" else: "f")
            if transport == unixSocket:
              check conn.value("SELECT inet_server_addr() IS NULL") == "t"
            else:
              check conn.value("SELECT inet_server_port()") == $c.port
            inc answered
          finally:
            PQfinish(conn)

    for b in h.bouncers:
      for transport in Transport:
        test "PgBouncer " & b.spec.name & " over " & $transport:
          # A name of its own, to find this connection in SHOW CLIENTS.
          let name = "smoke-" & b.spec.name & "-" & $ord(transport)
          let console = connect(h.target(b, adminDatabase, transport) &
                                " application_name=" & name)
          try:
            check PQsslInUse(console) == expectedTls(transport)
            # How PgBouncer sees this client: its address ("unix" over the
            # socket) and its TLS session (empty without TLS).
            let clients = console.query("SHOW CLIENTS")
            let me = clients.rowWhere("application_name", name)
            check me[clients.columnIndex("addr")] ==
              (if transport == unixSocket: "unix" else: "127.0.0.1")
            check (me[clients.columnIndex("tls")].len > 0) ==
              (transport == tcpVerifyFull)
            let version = console.value("SHOW VERSION")
            check version.startsWith("PgBouncer " & b.version)
            let config = console.query("SHOW CONFIG")
            check config.setting("max_prepared_statements") ==
              $b.spec.maxPreparedStatements
            check config.setting("pool_mode") == "transaction"
            check config.setting("client_tls_ca_file") == h.tls.caCert
            inc answered
            for c in h.clusters:
              let database = poolDatabase(c.major)
              let conn = connect(h.target(b, database, transport))
              try:
                check conn.value("SELECT 1") == "1"
                check conn.majorOf == c.major
                check PQsslInUse(conn) == expectedTls(transport)
                inc answered
              finally:
                PQfinish(conn)
            let pools = console.query("SHOW POOLS")
            for c in h.clusters:
              check pools.serverConnections(poolDatabase(c.major)) >= 1
          finally:
            PQfinish(console)

    test "verify-full refuses a host name the certificate does not carry":
      let targets = [h.target(h.clusters[^1], tcpVerifyFull),
                     h.target(h.bouncers[0], adminDatabase, tcpVerifyFull)]
      for target in targets:
        let wrong = target.replace("host=localhost",
                                   "host=not-in-the-certificate.invalid")
        check wrong != target
        check "does not match host name" in refusal(wrong)

    test "PostgreSQL rejects SHOW VERSION, which PgBouncer's console answers":
      let conn = connect(h.target(h.clusters[^1], unixSocket))
      try:
        var rejection = ""
        try:
          discard conn.query("SHOW VERSION")
        except PqError as e:
          rejection = e.msg
        check "unrecognized configuration parameter" in rejection
      finally:
        PQfinish(conn)

    test "every server's port is taken while the run is up":
      for c in h.clusters:
        check not portIsFree(c.port)
      for b in h.bouncers:
        check not portIsFree(b.port)

    test "the run is the expected matrix, and every connection answered":
      check h.clusters.mapIt(it.major) == @[16, 17]
      check h.bouncers.mapIt(it.spec.maxPreparedStatements) == @[256, 2, 0]
      check answered == expectedAnswers
finally:
  # The servers go whether the tests above passed or not.
  h.stop(printLogs = getProgramResult() != 0)

suite "harness: after stop":
  test "every server has exited and been reaped":
    for c in h.clusters:
      check c.server.reaped
    for b in h.bouncers:
      check b.server.reaped

  test "the run's directory is gone":
    check h.runDir.len > 0
    check not dirExists(h.runDir)

  test "every server's port is free again":
    for c in h.clusters:
      check portIsFree(c.port)
    for b in h.bouncers:
      check portIsFree(b.port)
