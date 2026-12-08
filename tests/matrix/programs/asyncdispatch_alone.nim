# SPDX-License-Identifier: Apache-2.0

## A program of the build matrix (tests/matrix/t_adapter_matrix.nim): the
## std/asyncdispatch adapter, in a module that also imports
## std/asyncdispatch and uses its names unqualified (`async`, `Future`,
## `sleepAsync`, `waitFor`), as an application does. Those names would be
## ambiguous here if another event loop's names reached this module through
## the library. It runs one query against the server
## `FASTSTREAMS_PG_TEST_MATRIX_TARGET` names and prints its answer.

import std/[asyncdispatch, os]
import faststreams_pg/asyncdispatch

proc answer(target: string): Future[string] {.async.} =
  await sleepAsync(1)
  let c = await connectPg(target, session)
  try:
    let r = await c.query("SELECT 41 + 1")
    return r.rows[0].values[0].get
  finally:
    c.close()

echo "asyncdispatch: ", waitFor answer(getEnv("FASTSTREAMS_PG_TEST_MATRIX_TARGET"))
