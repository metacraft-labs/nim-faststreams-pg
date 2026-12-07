# Contributing to nim-faststreams-pg

This guide covers building and testing the library and the checks a change
must pass. Agents start with [AGENTS.md](../../AGENTS.md), which also states
the rules for branches, commit messages and this public repository.

## The development environment

Everything comes from the repository's Nix flake: Nim 2.2.4, libpq 17
(headers and library), PostgreSQL 16 and 17 servers, PgBouncer 1.25, nginx,
OpenSSL, `just`, and the linters and formatters. Enter it with
`nix develop`, or let [direnv](https://direnv.net/) do it (`.envrc` is
`use flake`; run `direnv allow` once). Every command below runs inside it.

## Building and testing

| Command               | What it does                                                                                    |
| --------------------- | ----------------------------------------------------------------------------------------------- |
| `just build`          | Compiles every test program (`tests/t_*.nim`) into `build/tests/`.                              |
| `just test`           | Builds, then runs every test program, each with real servers of its own.                        |
| `just test-one NAME`  | Builds and runs one test program, for example `just test-one t_harness_smoke`.                  |
| `just lint`           | Runs every check CI runs (see below). Changes nothing.                                          |
| `just fmt`            | Formats the Nim files (nimpretty), `flake.nix` (nixfmt) and Markdown, YAML and JSON (prettier). |
| `nix build .#default` | Builds the source package consumers use.                                                        |

Output also goes to `test-logs/`. The tests start real PostgreSQL and
PgBouncer servers and stop them when they end; [test-harness.md](test-harness.md)
explains how, and what the environment variables it reads do.

Tests run against real servers only. Do not write an in-process fake of libpq,
of PostgreSQL or of the wire protocol. A test that stands something in for a
real component (a server that never answers, a relay that stops forwarding)
says why in its header comment, and every test file opens with a comment that
describes its scenarios, its set-up and what it asserts.

## The checks

`just lint` runs:

- `nim check` over every Nim module, and a nimpretty check that fails when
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

| Path                      | Contents                                                                    |
| ------------------------- | --------------------------------------------------------------------------- |
| `src/`                    | The library (not yet present).                                              |
| `tests/harness.nim`       | The test harness that tests import.                                         |
| `tests/harness/`          | Its parts: processes, ports, the run directory, TLS, PostgreSQL, PgBouncer. |
| `tests/t_*.nim`           | The test programs `just test` runs.                                         |
| `scripts/`                | The licence and public-hygiene checks.                                      |
| `docs/users/`             | Documentation for users of the library.                                     |
| `docs/contributors/`      | This guide and the design notes behind the tests.                           |
| `faststreams_pg.nimble`   | The Nimble package; its `version` is the package's one version number.      |
| `repro.nim`               | The package declaration for projects built with Reprobuild.                 |
| `flake.nix`, `flake.lock` | The development environment and the source package.                         |
