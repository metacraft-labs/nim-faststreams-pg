# SPDX-License-Identifier: Apache-2.0

## The blocking facade's part of test_dropped_connection_gives_up_its_socket
## (t_dropped_connection.nim), which describes the scenarios, and what its
## other parts share: what a run found (`DropRun`), the observer that ends a
## backend, and a connection's socket. In a module of its own, since the
## blocking facade's names and an event-loop adapter's cannot meet in one
## module. The observer is a blocking connection, so that ending a backend
## runs no event loop: a test's own loop then does nothing it did not ask
## for.

import std/strutils
import faststreams_pg/blocking
import faststreams_pg/core/connection
import faststreams_pg/private/libpq
import ./descriptors

type
  DropRun* = object
    ## What one adapter's run of the scenario found.
    dropError*: string ## the SQLSTATE the dropped connection's next query raised; "none" if none
    socketGone*: bool ## libpq closed that connection's socket, whose number was then free
    reused*: bool ## the next connection's socket took that number
    outcome*: string ## how the next connection opened and ran a query: "served", or the error
    servedAfter*: bool ## it still served after the dropped connection's wait below
    oldRefused*: string ## the SQLSTATE the dropped connection's wait for notifications raised then

proc socketOf*(c: PgConnection): cint =
  ## The connection's socket as libpq has it; -1 for none.
  PQsocket(c.libpqConn)

proc observe*(target: string): PgConnection =
  ## The observer's connection: a blocking one (module header).
  connectPg(target, session)

proc terminate*(observer: PgConnection; pid: int) =
  ## Ends the backend `pid` from the observer's session, and returns once it
  ## has exited: `pg_terminate_backend` waits for that when given a timeout
  ## (https://www.postgresql.org/docs/17/functions-admin.html#FUNCTIONS-ADMIN-SIGNAL).
  ## The backend sends its client a FATAL error and closes the connection.
  let r = observer.query(statement("SELECT pg_terminate_backend($1, 10000)",
                                   [Int4Oid]), [param(pid)])
  doAssert r.rows[0].values[0] == some("t"), "the backend did not exit in time"

proc serves(c: PgConnection): bool =
  c.query("SELECT 'served'").rows[0].values[0] == some("served")

proc droppedOnBlocking*(target: string; observer: PgConnection): DropRun =
  ## The scenario on the blocking facade (t_dropped_connection.nim).
  let a = connectPg(target, session)
  let n = socketOf(a)
  observer.terminate(a.backendPid)
  try:
    discard a.query("SELECT 1")
    result.dropError = "none"
  except PgConnectionError as e:
    result.dropError = e.sqlState
  result.socketGone = socketOf(a) < 0 and not isOpen(n)
  let placeholders = occupyBelow(n)
  var b: PgConnection = nil
  try:
    b = connectPg(target, session)
    result.outcome = if b.serves: "served" else: "did not serve"
  except CatchableError as e:
    result.outcome = $e.name & ": " & e.msg.splitLines()[0]
  finally:
    release(placeholders)
  result.reused = isOpen(n) and (b == nil or socketOf(b) == n)
  try:
    discard a.pumpNotifications(50)
    result.oldRefused = "none"
  except PgConnectionError as e:
    result.oldRefused = e.sqlState
  result.servedAfter = b != nil and b.serves
  if b != nil: b.close()
  a.close()
