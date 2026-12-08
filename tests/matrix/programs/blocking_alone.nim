# SPDX-License-Identifier: Apache-2.0

## A program of the build matrix (tests/matrix/t_adapter_matrix.nim): the
## blocking facade alone, which is also the library without an event loop.
## It runs one query against the server `FASTSTREAMS_PG_TEST_MATRIX_TARGET`
## names and prints its answer.

import std/os
import faststreams_pg/blocking

let c = connectPg(getEnv("FASTSTREAMS_PG_TEST_MATRIX_TARGET"), session)
try:
  echo "blocking: ", c.query("SELECT 41 + 1").rows[0].values[0].get
finally:
  c.close()
