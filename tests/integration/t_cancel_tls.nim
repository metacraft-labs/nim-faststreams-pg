# SPDX-License-Identifier: Apache-2.0

## test_cancel_connection_honours_sslmode: the cancel request of a batch
## whose deadline passes goes over a cancel connection with the
## connection's own `sslmode` (src/faststreams_pg/core/cancel.nim, THE
## CANCEL): over TLS when the connection uses TLS.
##
## On PostgreSQL 17, through a recording relay to its TCP port, on the
## std/asyncdispatch adapter (cancel_asyncdispatch.nim; the cancel
## connection is the core's and libpq's, the same on every adapter): a
## connection with `sslmode=verify-full`, which trusts the run's test CA
## and verifies the server's name, runs `SELECT pg_sleep(30)` with a
## deadline 200 ms away. The batch fails with `PgDeadlineExceeded`; the
## relay saw the cancel connection, the second connection it accepted,
## begin with an SSLRequest (80877103), as the connection itself did; and
## the cancel was effective: the drain read the statement's cancellation
## (57014), the cancel request completed, and the next batch on the
## connection returns its own result.
##
## Negative control: the same with `sslmode=disable`, where the relay sees
## the connection begin with a StartupMessage (196608) and the cancel
## connection with a CancelRequest (80877102), so the relay tells the two
## kinds of cancel connection apart.
##
## Vacuity guard: in each case the relay accepted exactly two connections,
## the connection and its cancel connection, so the second first message it
## recorded is the cancel connection's.
##
## Stand-ins: the relay (tests/helpers/relay.nim) stands for the network
## between the library and the server, to see what each connection sends
## first; it relays bytes unchanged, TLS included. Everything else is a
## real PostgreSQL.

import std/[exitprocs, unittest]
import ../harness, ../helpers/relay
import ./cancel_scenarios, ./cancel_asyncdispatch

const
  tlsName = "verify-full: the cancel connection begins with an SSLRequest, and the cancel is effective"
  plainName = "negative control, sslmode=disable: the cancel connection begins with a CancelRequest"
  vacuityName = "vacuity: the relay saw the connection and its cancel connection, and nothing else"

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  let r = startRelay(h.cluster(17).port)
  let base = " port=" & $r.port & " dbname=postgres user=postgres " &
             "gssencmode=disable"
  let tls = tlsCancel("host=localhost hostaddr=127.0.0.1 sslmode=verify-full " &
                      "sslrootcert=" & h.tls.caCert & base, r,
                      "t_cancel_tls_verify_full")
  let plain = tlsCancel("host=127.0.0.1 sslmode=disable" & base, r,
                        "t_cancel_tls_disable")
  r.stop()
  echo "    verify-full: ", tls
  echo "    disable: ", plain
  suite "test_cancel_connection_honours_sslmode":
    test vacuityName:
      check tls.accepted == 2
      check plain.accepted == 2
    test tlsName:
      check tls.raised.kind == "PgDeadlineExceeded"
      check tls.connectionFirst == SslRequestCode
      check tls.cancelFirst == SslRequestCode
      check tls.drain.cancelCompleted and tls.drain.kept
      check tls.drain.sqlState == "57014"
      check tls.next == "next"
    test plainName:
      check plain.raised.kind == "PgDeadlineExceeded"
      check plain.connectionFirst == StartupCode
      check plain.cancelFirst == CancelRequestCode
      check plain.drain.cancelCompleted and plain.drain.sqlState == "57014"
      check plain.next == "next"
finally:
  h.stop(printLogs = getProgramResult() != 0)
