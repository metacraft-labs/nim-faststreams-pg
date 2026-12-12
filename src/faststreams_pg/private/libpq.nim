# SPDX-License-Identifier: Apache-2.0

## Bindings to the part of libpq the library uses: opening connections,
## libpq's asynchronous command API in pipeline mode, reading results, and
## parsing connection strings.
##
## The declarations follow `libpq-fe.h` of libpq 17. They name no header, so
## the C compiler sees Nim's own declarations of the functions and the
## library is linked by name (`-lpq`).
##
## References:
## - https://www.postgresql.org/docs/17/libpq-connect.html
## - https://www.postgresql.org/docs/17/libpq-async.html
## - https://www.postgresql.org/docs/17/libpq-pipeline-mode.html
## - https://www.postgresql.org/docs/17/libpq-exec.html
## - https://www.postgresql.org/docs/17/libpq-cancel.html

{.passL: "-lpq".}

type
  PGconn* = distinct pointer
  PGresult* = distinct pointer
  PGcancelConn* = distinct pointer
    ## A connection over which a cancel request is sent (`PQcancelCreate`),
    ## new in libpq 17.

  ConnStatusType* {.size: sizeof(cint).} = enum
    ## Every value `libpq-fe.h` declares: `PQstatus` reports the states of a
    ## connection that is still being opened too.
    CONNECTION_OK, CONNECTION_BAD, CONNECTION_STARTED, CONNECTION_MADE,
    CONNECTION_AWAITING_RESPONSE, CONNECTION_AUTH_OK, CONNECTION_SETENV,
    CONNECTION_SSL_STARTUP, CONNECTION_NEEDED, CONNECTION_CHECK_WRITABLE,
    CONNECTION_CONSUME, CONNECTION_GSS_STARTUP, CONNECTION_CHECK_TARGET,
    CONNECTION_CHECK_STANDBY, CONNECTION_ALLOCATED

  PostgresPollingStatusType* {.size: sizeof(cint).} = enum
    PGRES_POLLING_FAILED = 0, PGRES_POLLING_READING, PGRES_POLLING_WRITING,
    PGRES_POLLING_OK, PGRES_POLLING_ACTIVE

  ExecStatusType* {.size: sizeof(cint).} = enum
    PGRES_EMPTY_QUERY = 0, PGRES_COMMAND_OK, PGRES_TUPLES_OK, PGRES_COPY_OUT,
    PGRES_COPY_IN, PGRES_BAD_RESPONSE, PGRES_NONFATAL_ERROR, PGRES_FATAL_ERROR,
    PGRES_COPY_BOTH, PGRES_SINGLE_TUPLE, PGRES_PIPELINE_SYNC,
    PGRES_PIPELINE_ABORTED, PGRES_TUPLES_CHUNK

  PGTransactionStatusType* {.size: sizeof(cint).} = enum
    PQTRANS_IDLE = 0, PQTRANS_ACTIVE, PQTRANS_INTRANS, PQTRANS_INERROR,
    PQTRANS_UNKNOWN

  PGnotify* {.bycopy.} = object
    relname*: cstring
    be_pid*: cint
    extra*: cstring
    next: pointer

  PQconninfoOption* {.bycopy.} = object
    ## One keyword of a parsed connection string (`PQconninfoParse`).
    keyword*: cstring
    envvar*: cstring
    compiled*: cstring
    val*: cstring
    label*: cstring
    dispchar*: cstring
    dispsize*: cint

  Oid* = uint32
    ## A PostgreSQL object identifier, as libpq declares it (`unsigned int`).

const
  PG_DIAG_SQLSTATE* = cint('C')
  PG_COPYRES_TUPLES* = cint(0x02)
    ## `PQcopyResult`: copy the rows (and the column descriptions with them).

proc isNil*(c: PGconn): bool {.borrow.}
proc isNil*(r: PGresult): bool {.borrow.}
proc isNil*(c: PGcancelConn): bool {.borrow.}

# The version of the libpq the program runs with: its major version times
# 10000, plus its minor version, for libpq 10 and later
# (https://www.postgresql.org/docs/17/libpq-misc.html#LIBPQ-PQLIBVERSION)
proc PQlibVersion*(): cint {.importc, cdecl.}

# Whether libpq was built thread-safe, which handing a connection from a
# helper thread to another thread needs
# (https://www.postgresql.org/docs/17/libpq-threading.html)
proc PQisthreadsafe*(): cint {.importc, cdecl.}

# Opening and closing a connection
proc PQconnectdb*(conninfo: cstring): PGconn {.importc, cdecl.}
proc PQconnectStart*(conninfo: cstring): PGconn {.importc, cdecl.}
proc PQconnectPoll*(conn: PGconn): PostgresPollingStatusType {.importc, cdecl.}
proc PQstatus*(conn: PGconn): ConnStatusType {.importc, cdecl.}
proc PQerrorMessage*(conn: PGconn): cstring {.importc, cdecl.}
proc PQfinish*(conn: PGconn) {.importc, cdecl.}
proc PQsocket*(conn: PGconn): cint {.importc, cdecl.}
proc PQport*(conn: PGconn): cstring {.importc, cdecl.}
proc PQbackendPID*(conn: PGconn): cint {.importc, cdecl.}
proc PQtransactionStatus*(conn: PGconn): PGTransactionStatusType {.importc, cdecl.}

# The asynchronous command API, in pipeline mode
proc PQsetnonblocking*(conn: PGconn; arg: cint): cint {.importc, cdecl.}
proc PQenterPipelineMode*(conn: PGconn): cint {.importc, cdecl.}
proc PQpipelineSync*(conn: PGconn): cint {.importc, cdecl.}
proc PQsendQueryParams*(conn: PGconn; command: cstring; nParams: cint;
                        paramTypes: ptr Oid; paramValues: cstringArray;
                        paramLengths: ptr cint; paramFormats: ptr cint;
                        resultFormat: cint): cint {.importc, cdecl.}
proc PQsendPrepare*(conn: PGconn; stmtName, query: cstring; nParams: cint;
                    paramTypes: ptr Oid): cint {.importc, cdecl.}
proc PQsendQueryPrepared*(conn: PGconn; stmtName: cstring; nParams: cint;
                          paramValues: cstringArray; paramLengths: ptr cint;
                          paramFormats: ptr cint;
                          resultFormat: cint): cint {.importc, cdecl.}
# A Close of a prepared statement at the protocol level, new in libpq 17
# (https://www.postgresql.org/docs/17/libpq-async.html#LIBPQ-PQSENDCLOSEPREPARED)
proc PQsendClosePrepared*(conn: PGconn; stmtName: cstring): cint {.importc, cdecl.}
proc PQflush*(conn: PGconn): cint {.importc, cdecl.}
proc PQconsumeInput*(conn: PGconn): cint {.importc, cdecl.}
proc PQisBusy*(conn: PGconn): cint {.importc, cdecl.}
proc PQgetResult*(conn: PGconn): PGresult {.importc, cdecl.}
proc PQsetSingleRowMode*(conn: PGconn): cint {.importc, cdecl.}
proc PQnotifies*(conn: PGconn): ptr PGnotify {.importc, cdecl.}

# Notices: libpq hands each NoticeResponse, as a result holding its fields,
# to the connection's notice receiver, whose default writes it to stderr
# (https://www.postgresql.org/docs/17/libpq-notice-processing.html).
type PQnoticeReceiver* = proc (arg: pointer; res: PGresult) {.cdecl, gcsafe,
    raises: [].}
proc PQsetNoticeReceiver*(conn: PGconn; receiver: PQnoticeReceiver;
                          arg: pointer): PQnoticeReceiver {.importc, cdecl.}

# Leaving and re-entering pipeline mode, and a query by the simple query
# protocol outside it, which may hold several statements
# (https://www.postgresql.org/docs/17/libpq-pipeline-mode.html,
# https://www.postgresql.org/docs/17/libpq-async.html#LIBPQ-PQSENDQUERY)
proc PQexitPipelineMode*(conn: PGconn): cint {.importc, cdecl.}
proc PQsendQuery*(conn: PGconn; command: cstring): cint {.importc, cdecl.}

# Cancelling a command in progress over a cancel connection of its own, new
# in libpq 17 (https://www.postgresql.org/docs/17/libpq-cancel.html):
# `PQcancelStart` and `PQcancelPoll` without blocking, `PQcancelBlocking`
# blocking. `PQcancelCreate` returns NULL only when it runs out of memory;
# otherwise a failure shows in `PQcancelStatus` as `CONNECTION_BAD`.
proc PQcancelCreate*(conn: PGconn): PGcancelConn {.importc, cdecl.}
proc PQcancelStart*(cancelConn: PGcancelConn): cint {.importc, cdecl.}
proc PQcancelBlocking*(cancelConn: PGcancelConn): cint {.importc, cdecl.}
proc PQcancelPoll*(cancelConn: PGcancelConn): PostgresPollingStatusType {.
    importc, cdecl.}
proc PQcancelStatus*(cancelConn: PGcancelConn): ConnStatusType {.importc, cdecl.}
proc PQcancelSocket*(cancelConn: PGcancelConn): cint {.importc, cdecl.}
proc PQcancelErrorMessage*(cancelConn: PGcancelConn): cstring {.importc, cdecl.}
proc PQcancelFinish*(cancelConn: PGcancelConn) {.importc, cdecl.}

# Results
proc PQresultStatus*(res: PGresult): ExecStatusType {.importc, cdecl.}
proc PQresultErrorMessage*(res: PGresult): cstring {.importc, cdecl.}
proc PQresultErrorField*(res: PGresult; fieldcode: cint): cstring {.importc, cdecl.}
proc PQntuples*(res: PGresult): cint {.importc, cdecl.}
proc PQnfields*(res: PGresult): cint {.importc, cdecl.}
proc PQfname*(res: PGresult; column: cint): cstring {.importc, cdecl.}
proc PQgetvalue*(res: PGresult; row, column: cint): cstring {.importc, cdecl.}
proc PQgetlength*(res: PGresult; row, column: cint): cint {.importc, cdecl.}
proc PQgetisnull*(res: PGresult; row, column: cint): cint {.importc, cdecl.}
proc PQcmdTuples*(res: PGresult): cstring {.importc, cdecl.}
proc PQcopyResult*(src: PGresult; flags: cint): PGresult {.importc, cdecl.}
proc PQclear*(res: PGresult) {.importc, cdecl.}
proc PQfreemem*(p: pointer) {.importc, cdecl.}

# Parsing a connection string without connecting to its server
# (https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-PQCONNINFOPARSE)
proc PQconninfoParse*(conninfo: cstring;
    errmsg: ptr cstring): ptr UncheckedArray[

PQconninfoOption] {.importc, cdecl.}
proc PQconninfoFree*(options: ptr UncheckedArray[PQconninfoOption]) {.importc, cdecl.}
