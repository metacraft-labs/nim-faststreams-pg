# SPDX-License-Identifier: Apache-2.0

# Nim reads this file for every module compiled under this checkout (the
# tests included). The library's modules live under `src/`.
switch("path", thisDir() & "/src")

# The Nim libraries the library is built on: faststreams, and stew under it.
# Inside the dev shell, FASTSTREAMS_PG_NIM_PATHS names their source trees,
# pinned by flake.lock; outside it, Nim finds them where Nimble installed
# them (`nimble install --depsOnly`). docs/contributors/dependencies.md has
# the details.
import std/strutils
for dir in getEnv("FASTSTREAMS_PG_NIM_PATHS").split(':'):
  if dir.len > 0:
    switch("path", dir)
