# SPDX-License-Identifier: Apache-2.0

## Reprobuild project file for nim-faststreams-pg (the `faststreams_pg`
## package): https://github.com/metacraft-labs/reprobuild
##
## It declares the package, so that a project built with Reprobuild can name
## it in `uses:` (by its directory name, `"nim-faststreams-pg"`) and pin it in
## its `repro.lock`, and it declares this repository's development
## environment.
##
## - `uses:` is the toolchain floor, matching the nimble file's
##   `requires "nim >= 2.2.0"`.
## - `library faststreams_pg` exports `src/`, the library's Nim sources, to a
##   consumer's Nim path.
## - `devEnv:` is this repository's flake dev shell, which also provides the
##   PostgreSQL and PgBouncer servers the tests start.
##
## The build and the tests are the Justfile's (`just build`, `just test`):
## every test program starts PostgreSQL 16 and 17 and three PgBouncer
## instances of its own, which the Justfile runs from the dev shell.

import repro_project_dsl
import repro_dsl_stdlib/foreign_env

package faststreams_pg:
  defaultToolProvisioning "path"

  uses:
    "nim >=2.2"

  library faststreams_pg

  devEnv:
    when not defined(windows):
      useFlakeDevShell()
