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
## The Nim libraries the library builds on, faststreams and stew, and chronos
## and results for its chronos adapter, are pinned by flake.lock and reach
## every build through that dev shell
## (`FASTSTREAMS_PG_NIM_PATHS`, which config.nims reads); the nimble file
## declares the same dependency for Nimble users. They are not `uses:`
## entries, which would pin each one a second time, in `repro.lock`
## (docs/contributors/dependencies.md).
##
## The build and the tests are the Justfile's (`just build`, `just test`):
## a test program starts the PostgreSQL and PgBouncer servers it needs, of
## its own, which the Justfile runs from the dev shell.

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
