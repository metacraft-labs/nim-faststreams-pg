# SPDX-License-Identifier: Apache-2.0

## The std/asyncdispatch module of the build matrix's program with every
## adapter (together.nim), using std/asyncdispatch's names unqualified.

import std/asyncdispatch
import faststreams_pg/asyncdispatch

proc answer(target: string): Future[string] {.async.} =
  await sleepAsync(1)
  let c = await connectPg(target, session)
  try:
    let r = await c.query("SELECT 41 + 1")
    return r.rows[0].values[0].get
  finally:
    c.close()

proc answerOnAsyncdispatch*(target: string): string =
  waitFor answer(target)
