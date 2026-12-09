# nim-faststreams-pg: agent guide

nim-faststreams-pg is a non-blocking PostgreSQL client library for Nim: libpq
pipelines, connection pools, deadlines and cancellation, and faststreams
buffering and output, with adapters for `std/asyncdispatch`, chronos, nginx
worker processes and blocking code. It is in early development: the
repository holds the first part of the library (connections, batches, pools
and their profiles on `std/asyncdispatch` and chronos and in a blocking
facade, and deadlines and cancellation on all three), its build, its test
harness and its documentation.

## This repository is public

Everything in it is published: files, code comments, tests, fixtures, commit
messages, issues and pull requests.

- Never name, link to or cite a private repository, a private specification
  or other private document, or an internal milestone, decision or ticket
  identifier. Explain what a reader needs in your own words.
- Cite public sources in code comments: the PostgreSQL and PgBouncer
  documentation, RFCs, and the documentation of the libraries in use.
- Use generic schemas in test fixtures, never a product's.
- Every dependency must carry a licence compatible with Apache-2.0. Check the
  licence before you add a dependency.
- `just lint` runs `scripts/check-public-hygiene.sh`, which refuses the
  common shapes of such references (planning identifiers, project-management
  repositories, repositories missing from its allow-list of public ones,
  paths from your machine). It cannot know every private name: passing it is
  necessary, not sufficient.

## Building, testing, linting

Work inside the dev shell: `nix develop`, or direnv (`.envrc` is
`use flake`). It provides Nim 2.2.4, libpq 17, PostgreSQL 16 and 17,
PgBouncer 1.25, nginx, OpenSSL and every linter. The first `nix develop` on a
machine builds the Nim compiler, which takes about five minutes.

| Command               | What it does                                                                                                                                            |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `just build`          | Compiles every test program (`t_*.nim` in `tests/`, `tests/unit/`, `tests/integration/`, `tests/conformance/` and `tests/matrix/`) into `build/tests/`. |
| `just test`           | Builds, then runs every test program; each starts its own servers.                                                                                      |
| `just test-one NAME`  | Builds and runs one test program: `just test-one t_profiles`.                                                                                           |
| `just lint`           | Runs every check CI runs, and changes nothing.                                                                                                          |
| `just fmt`            | Formats the Nim, Nix, Markdown, YAML and JSON files.                                                                                                    |
| `nix build .#default` | Builds the source package consumers use.                                                                                                                |

`just lint` covers Nim (`nim check` and nimpretty), the licence statements,
public-tree hygiene, Nix, shell scripts, workflows, Markdown/YAML/JSON and
`.editorconfig`; `docs/contributors/README.md` lists each check.

Install the commit hooks once per clone: `prek install --install-hooks`.
They run `just lint` and check commit messages for private references.

## Tests

- The complete suite (`just test`) took about twenty-two minutes on a
  clean checkout when last measured, on a busy host (load average about
  9), with thirty-three test programs: four and a half minutes compiling,
  and seventeen running them. The longest are the deadline scenarios on
  every adapter with their fault runs (`t_deadlines`, three and a half
  minutes), the conformance suite on every adapter (`t_conformance`, two
  and a half), `t_cancel_race`, 400 races of a deadline against the end of
  its batch, run again under a fault (two minutes), the scenarios of a row
  callback that releases or closes its connection, whose fault runs each
  wait out three 10-second watchdogs (`t_callback_release`, two minutes),
  and the build matrix's own compiles (`t_adapter_matrix`, about 90
  seconds); `t_offloop_connect_timeout` spends 11 seconds in real
  timeouts. It is quick enough to run in full before every push. While
  working on one test, use `just test-one NAME`.
- Tests run through `just test` (not `repro test` or `ct test`), and their
  output is also kept in `test-logs/`. Its summary names every failed program
  and every skipped test (a timing bound NOT MEASURED on a busy host is a
  skipped test); only "all passed, none skipped" is fully green.
- Tests run against real PostgreSQL 16 and 17 servers and real PgBouncer
  instances, which the harness (`tests/harness.nim`) starts for each test
  program and stops at its end. Do not write an in-process fake of libpq, of
  PostgreSQL or of the wire protocol. How the harness works, and the
  variables it reads, is in `docs/contributors/test-harness.md`.
- The harness keeps each run's servers, sockets and logs under `TMPDIR`
  (`/tmp` when unset); point it at a short directory of your own if you need
  to, since a Unix socket path must stay under about 100 characters.
  `FASTSTREAMS_PG_TEST_KEEP=1` keeps a run's files for inspection.
- Every test file opens with a header comment that describes its scenarios,
  its set-up and its assertions, including what keeps them from passing
  vacuously.
- A test that stands something in for a real component, such as a server that
  never answers or a relay that stops forwarding, says why in its header
  comment.
- Assert a timing bound only on a quiet host, and report it as not measured
  otherwise (`tests/helpers/quiet.nim`). Never loosen a bound to make a test
  pass.
- Where a fault in the library can be named, show that it makes the test
  fail: add a test switch to `src/faststreams_pg/private/test_switches.nim`
  (read only in builds with `-d:faststreamsPgTestSwitches`, which the tests
  are), and have the test program run itself again with the switch set
  (`tests/helpers/faults.nim`) and assert which of its tests the fault broke.

## Layout

`src/faststreams_pg/` holds the library: its core and an adapter module per
event loop (`docs/contributors/core-and-adapters.md`); `tests/` the harness
and its own test programs, `tests/unit/` and `tests/integration/` the
library's, `tests/conformance/` the suite every adapter must pass,
`tests/matrix/` the build matrix of the rules by which a program chooses
its adapter, and `tests/helpers/` what they share; `scripts/` the licence and public-hygiene
checks; `docs/users/` and `docs/contributors/` the documentation, the latter
with a full map of the repository.

## Branches

- `dev` is the mainline. Changes reach it only through pull requests, which
  land as merge commits: never squash or rebase a pull request into `dev`.
- Agent work lands on `agents`, by fast-forward push. No CI runs on `agents`,
  so run `just lint` and `just test` locally before you push. `agents`
  reaches `dev` through a promotion pull request, which runs CI
  (`.github/workflows/ci.yml`).
- `stable` is the GitHub default branch and is reserved for releases: never
  push to it. Never create a `main` or `master` branch.

## Commit messages, issues and pull requests

- Write commit subjects in the Conventional Commits style
  (`type(scope): description`, under 72 characters), with a body that says why
  the change was made.
- Keep them user-facing: describe the outcome for a user of the library, not
  internal plans or the history of the work.
- Add no assistant-attribution metadata: no `Co-authored-by:` trailer that
  names an AI assistant or a bot, and no "Generated with" line.

## Agent instruction files

Name agent instruction files `AGENTS.md`. Do not add a `CLAUDE.md`: when both
exist, Claude Code reads only `CLAUDE.md`. `.github/copilot-instructions.md`
and `.agents/AGENTS.md` are symbolic links to this file.
