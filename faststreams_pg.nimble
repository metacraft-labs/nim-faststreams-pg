# SPDX-License-Identifier: Apache-2.0

# The single source of the package version: `just bump-version` rewrites this
# line, and the Nix package reads it from here. 0.0.0 until the first release.
version = "0.0.0"
author = "Metacraft Labs"
description = "Non-blocking PostgreSQL client for Nim: libpq pipelines, pools, deadlines and cancellation, faststreams output; for asyncdispatch, chronos, nginx and blocking code."
license = "Apache-2.0"
srcDir = "src"
skipDirs = @["tests"]

# Dependencies are added together with the code that uses them; the dev
# shell pins the same ones in flake.lock (docs/contributors/dependencies.md).
# The library also links libpq 17 or later, which is a system library rather
# than a Nimble package (see docs/users/README.md).
requires "nim >= 2.2.0",
         "faststreams >= 0.6.0",
         "chronos >= 4.4.1"

task test, "Run the test suite (starts PostgreSQL and PgBouncer servers)":
  exec "just test"
