# SPDX-License-Identifier: Apache-2.0

## The chronos module of the build matrix's program with every adapter
## (together.nim), using chronos's names unqualified.

import chronos
import faststreams_pg/chronos

proc answer(target: string): Future[string] {.async.} =
  await sleepAsync(1.milliseconds)
  let c = await connectPg(target, session)
  try:
    let r = await c.query("SELECT 41 + 1")
    return r.rows[0].values[0].get
  finally:
    c.close()

proc answerOnChronos*(target: string): string =
  waitFor answer(target)
