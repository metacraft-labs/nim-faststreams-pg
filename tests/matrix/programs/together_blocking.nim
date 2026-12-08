# SPDX-License-Identifier: Apache-2.0

## The blocking module of the build matrix's program with every adapter
## (together.nim).

import faststreams_pg/blocking

proc answerOnBlocking*(target: string): string =
  let c = connectPg(target, session)
  try:
    c.query("SELECT 41 + 1").rows[0].values[0].get
  finally:
    c.close()
