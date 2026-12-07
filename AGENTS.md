# nim-faststreams-pg: agent guide

nim-faststreams-pg is a non-blocking PostgreSQL client library for Nim: libpq
pipelines, connection pools, deadlines and cancellation, and faststreams
buffering and output, with adapters for `std/asyncdispatch`, chronos, nginx
worker processes and blocking code. It is in early development, and the
repository holds no code yet.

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

## Branches

- `dev` is the mainline. Changes reach it only through pull requests, which
  land as merge commits: never squash or rebase a pull request into `dev`.
- Agent work lands on `agents`, by fast-forward push. No CI runs on `agents`,
  so run the build, the tests and the linters locally before you push.
  `agents` reaches `dev` through a promotion pull request.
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

## Tests

- Tests run against real PostgreSQL servers and a real PgBouncer, which the
  test suite starts for each run. Do not write an in-process fake of libpq, of
  PostgreSQL or of the wire protocol.
- A test that stands something in for a real component, such as a server that
  never answers or a relay that stops forwarding, says why in its header
  comment.
- Assert a timing bound only on a quiet host, and report it as not measured
  otherwise. Never loosen a bound to make a test pass.
- The change that adds the build and the test suite also extends this file:
  the commands that build, test, lint and format, how long the complete suite
  takes, and which focused targets to run while developing.

## Agent instruction files

Name agent instruction files `AGENTS.md`. Do not add a `CLAUDE.md`: when both
exist, Claude Code reads only `CLAUDE.md`.
