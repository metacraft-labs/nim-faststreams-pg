# SPDX-License-Identifier: Apache-2.0

## Waiting, inside a callback, until the server runs a statement.
##
## A cancel names a server process, not a statement, and PostgreSQL discards
## one that finds the process waiting for a command
## (https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-CANCELING-REQUESTS).
## A callback that abandons its batch before the server has read the
## statement therefore cancels nothing. The first row proves to a row
## callback that the statement runs; nothing proves it to a notification
## handler, whose notifications may have waited on the socket since before
## the batch was sent.
##
## The look goes over a blocking connection of its own, so it can be taken
## from code that must not turn an event loop: a handler runs inside the
## batch's step.
##
## Stand-ins: none. A real connection to the real server.

import std/[monotimes, os, strutils, times]
import faststreams_pg/blocking

proc awaitRunning*(target, tag: string; withinMs = 5000) =
  ## Returns once a server process runs a statement tagged `tag`, looked for
  ## every millisecond. After `withinMs` it says on the output that it saw
  ## none, and returns, so the scenario goes on and its tests judge it.
  let observer = connectPg(target, session)
  defer: observer.close()
  let started = getMonoTime()
  while (getMonoTime() - started).inMilliseconds < withinMs:
    let r = observer.query(statement("SELECT count(*)::int4 FROM " &
        "pg_stat_activity WHERE state = 'active' AND " &
        "pid <> pg_backend_pid() AND position($1 in query) > 0", [TextOid]),
        [param(tag)])
    if parseInt(r.rows[0].values[0].get) > 0: return
    sleep(1)
  echo "    the statement tagged ", tag, " was not seen running within ",
       withinMs, " ms"
