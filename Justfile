# Recipes for building, testing, linting and formatting nim-faststreams-pg.
# Run them inside the dev shell (`nix develop`, or direnv with `use flake`),
# which provides every tool and server they use.
#
#   just build          compile every test program into build/tests/
#   just test           run the whole suite (starts PostgreSQL and PgBouncer)
#   just test-one NAME  build and run one test program, e.g. t_harness_smoke
#   just lint           every check CI runs; changes nothing
#   just fmt            format the Nim, Nix, Markdown, YAML and JSON files
#
# Output also goes to test-logs/, which CI keeps as an artifact.

set shell := ["bash", "-euo", "pipefail", "-c"]

alias t := test
alias format := fmt

# Every Nim compile names its output and its nimcache, so nothing lands next
# to the sources and parallel checkouts never share intermediate files.
nim-flags := "--hints:off"

# List the recipes.
default:
    @just --list

# Compile every test program (tests/t_*.nim) without running it.
build:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p test-logs build/tests
    : > test-logs/build.log
    for source in tests/t_*.nim; do
      name="$(basename "$source" .nim)"
      echo "build: $name" | tee -a test-logs/build.log
      nim c {{ nim-flags }} --out:"build/tests/$name" \
        --nimcache:"build/nimcache/$name" "$source" 2>&1 | tee -a test-logs/build.log
    done

# Run every test program. Each one starts the servers it needs for its run
# and stops them at its end; all of them run even when one fails.
test: build
    #!/usr/bin/env bash
    set -uo pipefail
    mkdir -p test-logs
    : > test-logs/test.log
    failed=()
    for source in tests/t_*.nim; do
      name="$(basename "$source" .nim)"
      echo "test: $name" | tee -a test-logs/test.log
      if ! "build/tests/$name" 2>&1 | tee -a test-logs/test.log; then
        failed+=("$name")
      fi
    done
    if (( ${#failed[@]} > 0 )); then
      echo "test: FAILED: ${failed[*]}" | tee -a test-logs/test.log
      exit 1
    fi
    echo "test: all passed" | tee -a test-logs/test.log

# Build and run one test program: `just test-one t_harness_smoke`.
test-one name:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p test-logs build/tests
    nim c {{ nim-flags }} --out:"build/tests/{{ name }}" \
      --nimcache:"build/nimcache/{{ name }}" "tests/{{ name }}.nim"
    "build/tests/{{ name }}" 2>&1 | tee "test-logs/{{ name }}.log"

# Every check: Nim (compile and format), licence, public-tree hygiene,
# Nix, shell scripts, workflows, Markdown/YAML/JSON and .editorconfig.
lint: lint-nim lint-nim-format lint-license lint-public-tree lint-nix lint-shell lint-workflows lint-prettier lint-editorconfig

# `nim check` every Nim module: the test programs and the harness. (The
# nimble file is NimScript for Nimble and repro.nim needs Reprobuild's DSL;
# their own tools read them.)
lint-nim:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p test-logs
    : > test-logs/lint-nim.log
    for source in tests/t_*.nim tests/harness.nim tests/harness/*.nim; do
      name="$(basename "$source" .nim)"
      nim check {{ nim-flags }} --nimcache:"build/nimcache/check-$name" "$source" \
        2>&1 | tee -a test-logs/lint-nim.log
    done

# Fail when nimpretty would change a Nim file (`just fmt` applies it).
lint-nim-format:
    #!/usr/bin/env bash
    set -euo pipefail
    scratch="$(mktemp -d)"
    trap 'rm -rf "$scratch"' EXIT
    status=0
    while IFS= read -r file; do
      nimpretty --out:"$scratch/formatted.nim" "$file"
      if ! diff -u --label "$file" --label "$file (nimpretty)" \
          "$file" "$scratch/formatted.nim"; then
        status=1
      fi
    done < <(just nim-files)
    if (( status != 0 )); then
      echo "lint-nim-format: run 'just fmt' to format the files above" >&2
    fi
    exit "$status"

# The licence file, the nimble licence and the SPDX header of every source.
lint-license:
    scripts/check-license.sh

# No private references in the published tree (see the script's header).
lint-public-tree:
    scripts/check-public-hygiene.sh

lint-nix:
    nixfmt --check flake.nix

lint-shell:
    shellcheck scripts/*.sh

lint-workflows:
    actionlint

lint-prettier:
    prettier --check --log-level=warn "**/*.{md,yml,yaml,json}"

lint-editorconfig:
    editorconfig-checker

# Format the Nim files with nimpretty, flake.nix with nixfmt, and Markdown,
# YAML and JSON with prettier.
fmt:
    #!/usr/bin/env bash
    set -euo pipefail
    just nim-files | while IFS= read -r file; do nimpretty "$file"; done
    nixfmt flake.nix
    prettier --write --log-level=warn "**/*.{md,yml,yaml,json}"

# The Nim files the format check and `fmt` cover: tracked or new, not ignored.
[private]
nim-files:
    @git ls-files --cached --others --exclude-standard -- '*.nim' '*.nims' '*.nimble'

# Set the package version (the `version` line of faststreams_pg.nimble).
bump-version version:
    sed -i.bak -e 's/^version = ".*"$/version = "{{ version }}"/' faststreams_pg.nimble
    rm -f faststreams_pg.nimble.bak
    grep -q '^version = "{{ version }}"$' faststreams_pg.nimble

# Remove build outputs and logs.
clean:
    rm -rf build test-logs
