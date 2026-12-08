# SPDX-License-Identifier: Apache-2.0

## The negative control of the build matrix (tests/matrix/t_adapter_matrix.nim):
## a module that imports faststreams whole, as the library does not, together
## with std/asyncdispatch. faststreams exports the event loop that its
## build-wide define names, so with that define set to chronos, chronos's
## `async`, `Future`, `sleepAsync` and `waitFor` meet std/asyncdispatch's
## here, and the module does not build; with it unset, it builds and runs.

import std/asyncdispatch
import faststreams

proc pause(): Future[void] {.async.} =
  await sleepAsync(1)

waitFor pause()
echo "faststreams whole: built"
