# SPDX-License-Identifier: Apache-2.0

## A program of the build matrix (tests/matrix/t_adapter_matrix.nim): every
## adapter in one program, each in a module of its own (together_*.nim), as
## an application may use more than one. Each module opens its own
## connection and runs one query on it; this module prints the three
## answers.

import std/os
import ./[together_asyncdispatch, together_blocking, together_chronos]

let target = getEnv("FASTSTREAMS_PG_TEST_MATRIX_TARGET")
echo "together: ", answerOnAsyncdispatch(target), " ",
     answerOnChronos(target), " ", answerOnBlocking(target)
