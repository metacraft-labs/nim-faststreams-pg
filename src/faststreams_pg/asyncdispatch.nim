# SPDX-License-Identifier: Apache-2.0

## nim-faststreams-pg on the std/asyncdispatch event loop: the module a
## program imports to use the library from `{.async.}` procedures.
##
## ```nim
## import std/asyncdispatch
## import faststreams_pg/asyncdispatch
##
## proc main() {.async.} =
##   let pool = newPgPool("app", "host=/run/postgresql dbname=app", session)
##   await pool.start()
##   let c = await pool.acquire()
##   try:
##     let r = await c.query(statement("SELECT $1::int4 + 1", [Int4Oid]),
##                           [param(41)])
##     echo r.rows[0].values[0].get
##   finally:
##     pool.release(c)
##
## waitFor main()
## ```
##
## It brings in:
## - driver.nim: connections, batches, owned and borrowed results, LISTEN;
## - pool.nim: pools and their capability profiles and self-tests;
## - rotating_target.nim: credential re-resolution;
## - verified_tls.nim: the verified-TLS policy.
##
## Every future it returns is a std/asyncdispatch future, and it registers
## its sockets with the dispatcher of the thread that opened them, so use a
## connection or a pool only on the thread that created it.

import ./driver, ./pool, ./rotating_target, ./verified_tls

export driver, pool, rotating_target, verified_tls
