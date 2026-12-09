# Dependencies

The library depends on three things outside the Nim standard library:

| Dependency                                                                                                                                             | What for                                                                                                                               | Licence                  |
| ------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------- | ------------------------ |
| [libpq](https://www.postgresql.org/docs/current/libpq.html) 17 or later                                                                                | The PostgreSQL client library: connections, pipeline mode, results. Linked as a system library (`-lpq`).                               | PostgreSQL Licence       |
| [nim-faststreams](https://github.com/status-im/nim-faststreams), and its dependency [nim-stew](https://github.com/status-im/nim-stew)                  | Output streams: `streamColumnTo` writes a value into a faststreams `OutputStream`. The library uses only faststreams' synchronous API. | Apache-2.0 or MIT (each) |
| [nim-chronos](https://github.com/status-im/nim-chronos) 4, and its dependencies [nim-results](https://github.com/arnetheduck/nim-results) and nim-stew | The chronos adapter (`src/faststreams_pg/chronos.nim`), the only module that imports chronos.                                          | Apache-2.0 or MIT (each) |

Every licence here is compatible with the library's Apache-2.0. Check the
licence of a new dependency before adding it.

The library carries its own SHA-256 (`src/faststreams_pg/private/sha256.nim`,
from FIPS 180-4), which names prepared statements, so it needs no
cryptographic library at run time.

## Where each one comes from

**In the dev shell** (`nix develop`), everything is pinned by `flake.lock`:

- libpq is PostgreSQL 17's, in the shell's `buildInputs`, so `nim c` finds its
  headers and library. 17 is the oldest libpq the library runs with: before
  it opens a connection, it refuses an older one with `PgUsageError`
  (`src/faststreams_pg/core/connection.nim`, THE LIBPQ FLOOR), which
  `tests/unit/t_libpq_floor.nim` checks.
- faststreams and stew are flake inputs that are source trees, not flakes
  (`flake = false`), each at an upstream release tag: `nim-faststreams` at
  `v0.6.0` and `nim-stew` at `v0.6.5`, the newest releases when they were
  added (faststreams 0.6.0 needs stew 0.6.0 or later). The shell names their
  store paths in `FASTSTREAMS_PG_NIM_PATHS`, separated by `:`, and
  `config.nims` puts each one on Nim's search path for every module compiled
  under the checkout, the tests included.
- chronos and results are flake inputs of the same kind: `nim-chronos` at
  `v4.4.1` and `nim-results` at `v0.5.1`, the newest releases when they were
  added (chronos 4.4.1 needs results 0.5.0 or later and stew 0.5.0 or
  later). Only these are pinned of chronos's own requirements: chronos also
  requires bearssl, httputils and unittest2, which only modules of chronos
  that the library does not import use (its TLS streams, its HTTP client
  and server, and its test helpers).

**For a Nimble user**, `faststreams_pg.nimble` declares
`requires "faststreams >= 0.6.0"` and `requires "chronos >= 4.4.1"`, and
Nimble resolves stew and results through their own requirements. Nimble has
no optional requirements, so it installs chronos for every user of the
package, although only a program that imports `faststreams_pg/chronos`
compiles any of it. libpq has to come from the system (see the
[user guide](../users/README.md#requirements)).

**Outside the dev shell**, `FASTSTREAMS_PG_NIM_PATHS` is unset, and Nim finds
faststreams, stew, chronos and results where Nimble installed them
(`nimble install --depsOnly`), as for any Nimble package.

## Keeping the pins in step

The nimble file's floor and the flake's pin say the same thing: the version
the tests run against. To move to a newer release of faststreams (chronos
moves the same way, with results beside it):

1. change the tag in `flake.nix` (`github:status-im/nim-faststreams/<tag>`),
   and stew's if the new faststreams needs a newer one;
2. run `nix flake update nim-faststreams nim-stew`, which records the new
   commits in `flake.lock` and moves nothing else;
3. raise the floor in `faststreams_pg.nimble` if the library now uses
   something the old release lacks;
4. run `just lint` and `just test`.

To try a local checkout of faststreams without changing any file, override
the input for one command, for example
`nix develop --override-input nim-faststreams path:../nim-faststreams`, or set
`FASTSTREAMS_PG_NIM_PATHS` yourself.

## Why not a `uses:` entry in `repro.nim`

A `uses:` entry pins a source checkout of the dependency in Reprobuild's
`repro.lock`. faststreams, stew, chronos and results are already pinned by
`flake.lock`, and
they reach every build through the dev shell, which `repro.nim` uses as its
development environment (`useFlakeDevShell()`); a `uses:` entry would add a
second pin of each library, which could point at a different revision. So
`repro.nim` names only the Nim toolchain in `uses:`, like the nimble file's
`requires "nim"`.
