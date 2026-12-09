# Contributing to nim-faststreams-pg

This guide covers building and testing the library and the checks a change
must pass. Agents start with [AGENTS.md](../../AGENTS.md), which also states
the rules for branches, commit messages and this public repository.
[core-and-adapters.md](core-and-adapters.md) explains how the library is
built: a core that never waits, and an adapter per event loop that drives
it.

## The development environment

Everything comes from the repository's Nix flake: Nim 2.2.4, libpq 17
(headers and library), the source trees of the Nim libraries the library
builds on (faststreams and stew, and chronos and results for its chronos
adapter), PostgreSQL 16 and 17 servers, PgBouncer
1.25, nginx, OpenSSL, `just`, and the linters and formatters. Enter it with
`nix develop`, or let [direnv](https://direnv.net/) do it (`.envrc` is
`use flake`; run `direnv allow` once). Every command below runs inside it.
[dependencies.md](dependencies.md) says where each dependency comes from and
how to move its pin.

## Building and testing

| Command               | What it does                                                                                                                                            |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `just build`          | Compiles every test program (`t_*.nim` in `tests/`, `tests/unit/`, `tests/integration/`, `tests/conformance/` and `tests/matrix/`) into `build/tests/`. |
| `just test`           | Builds, then runs every test program, each with real servers of its own, and names every failed program and skipped test.                               |
| `just test-one NAME`  | Builds and runs one test program, for example `just test-one t_profiles`.                                                                               |
| `just lint`           | Runs every check CI runs (see below). Changes nothing.                                                                                                  |
| `just fmt`            | Formats the Nim files (nimpretty), `flake.nix` (nixfmt) and Markdown, YAML and JSON (prettier).                                                         |
| `nix build .#default` | Builds the source package consumers use.                                                                                                                |

Output also goes to `test-logs/`, one file per test program and all of it
in `test.log`. `just test` ends with a summary: the programs that failed, and
every test that was skipped, which is how a timing bound reported NOT
MEASURED shows up (see below); "all passed, none skipped" is the only fully
green result. The tests start real PostgreSQL and PgBouncer servers and stop
them when they end; [test-harness.md](test-harness.md) explains how, and what
the environment variables it reads do.

Tests run against real servers only. Do not write an in-process fake of libpq,
of PostgreSQL or of the wire protocol. A test that stands something in for a
real component (a server that never answers, a relay that stops forwarding)
says why in its header comment, and every test file opens with a comment that
describes its scenarios, its set-up and what it asserts.

### Showing that a test can fail

A test of the library names what keeps it from passing vacuously, and, where
a fault in the library can be named, shows that the fault makes it fail. The
faults are the library's test switches
(`src/faststreams_pg/private/test_switches.nim`): environment variables that
only a build with `-d:faststreamsPgTestSwitches` reads, which every test
program is built with (`tests/config.nims`). An unset switch means the
library's own behaviour. A test program runs itself again as a child process
with one switch set (`tests/helpers/faults.nim`) and asserts that the tests
the fault must break failed there, while the tests that show the child ran
its cases still passed. Run a fault by hand by setting its variable, for
example
`FASTSTREAMS_PG_TEST_BORROWED=copy build/tests/t_borrowed_and_owned`.
A fault that makes the library hang runs with a timeout, and a scenario
that can hang or crash runs in a child process of its own under a watchdog
(`runChild`'s `timeoutMs`), so that a hang fails its tests instead of
stopping the suite.

### Timing bounds

A test asserts a timing bound only over a quiet window, and reports it NOT
MEASURED (the test is skipped) otherwise; it never loosens a bound to pass.
`tests/helpers/quiet.nim` measures the window by how late the test's own
event loop runs its timers. Keep every check that is not about timing out of
a test that can be skipped this way: a skip replaces whatever the test found
before it, a failure included.

## The checks

`just lint` runs:

- `nim check` over every Nim module (the library without the test switches,
  the test programs with them), and a nimpretty check that fails when
  `just fmt` would change a Nim file;
- `scripts/check-license.sh`: the Apache-2.0 `LICENSE`, the nimble file's
  `license`, and an `SPDX-License-Identifier: Apache-2.0` line at the top of
  every Nim, nimble, shell and Nix file;
- `scripts/check-public-hygiene.sh`: no internal planning identifiers, no
  references to repositories outside the allow-list of public ones, no paths
  from a developer's machine and no links out of the repository (its header
  lists the rules);
- `nixfmt --check`, `shellcheck`, `actionlint`, `prettier --check` and
  `editorconfig-checker`.

The same checks run on every commit once the hooks are installed:

```sh
prek install --install-hooks
```

The hooks (`.pre-commit-config.yaml`) run `just lint`, the organisation's
standard hooks (refusing added files over 1 MB, and the formatters), a check
that the licence file is present, and the hygiene check on the commit message.

## Continuous integration

`.github/workflows/ci.yml` runs `just lint`, `just test` and
`nix build .#default` on pull requests into `dev` and `stable` and on pushes
to them, on Linux x64, Linux arm64 and macOS arm64 (lint on Linux x64 only).
Nothing runs on the `agents` branch: run `just lint` and `just test` yourself
before pushing there.

## Repository layout

| Path                                   | Contents                                                                                                                                                                                                                                                                                                      |
| -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `src/faststreams_pg/asyncdispatch.nim` | The std/asyncdispatch adapter: the module a program imports to use the library on std/asyncdispatch.                                                                                                                                                                                                          |
| `src/faststreams_pg/blocking.nim`      | The blocking facade: the same procedures for code without an event loop, waiting in poll(2).                                                                                                                                                                                                                  |
| `src/faststreams_pg/chronos.nim`       | The chronos adapter: the same procedures for a program on chronos 4, with chronos futures.                                                                                                                                                                                                                    |
| `src/faststreams_pg/core/`             | The core, which every adapter drives: connections, batches, deadlines and cancellation, pools, profiles, credential re-resolution.                                                                                                                                                                            |
| `src/faststreams_pg/private/`          | libpq bindings, SHA-256 (statement names), secret masking in connection strings and the test switches.                                                                                                                                                                                                        |
| `tests/harness.nim`                    | The test harness that tests import.                                                                                                                                                                                                                                                                           |
| `tests/harness/`                       | Its parts: processes, ports, the run directory, TLS, PostgreSQL, PgBouncer.                                                                                                                                                                                                                                   |
| `tests/t_*.nim`                        | The harness's own test programs.                                                                                                                                                                                                                                                                              |
| `tests/unit/`, `tests/integration/`    | The library's test programs. `just test` runs every `t_*.nim` of these directories and the two below.                                                                                                                                                                                                         |
| `tests/conformance/`                   | The conformance suite, which every adapter must pass, and each adapter's view of it.                                                                                                                                                                                                                          |
| `tests/matrix/`                        | The build matrix: programs that use each adapter alone and all together, built under each value of faststreams' own define.                                                                                                                                                                                   |
| `tests/helpers/`                       | Fault runs, and scenarios that can hang, in child processes, with a timeout when asked (`faults.nim`), the quiet-window measure for timing bounds (`quiet.nim`), a stand-in server (`standin_server.nim`) and a TCP relay to a real server that can stop relaying (`relay.nim`), each on a thread of its own. |
| `tests/config.nims`                    | Builds every test program with the library's test switches.                                                                                                                                                                                                                                                   |
| `scripts/`                             | The licence and public-hygiene checks.                                                                                                                                                                                                                                                                        |
| `docs/users/`                          | Documentation for users of the library.                                                                                                                                                                                                                                                                       |
| `docs/contributors/`                   | This guide, the core and its adapters, the test harness and the dependencies.                                                                                                                                                                                                                                 |
| `faststreams_pg.nimble`                | The Nimble package; its `version` is the package's one version number.                                                                                                                                                                                                                                        |
| `repro.nim`                            | The package declaration for projects built with Reprobuild.                                                                                                                                                                                                                                                   |
| `flake.nix`, `flake.lock`              | The development environment and the source package.                                                                                                                                                                                                                                                           |
