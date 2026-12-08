# Recipes for building, testing, linting and formatting nim-faststreams-pg.
# Run them inside the dev shell (`nix develop`, or direnv with `use flake`),
# which provides every tool and server they use.
#
#   just build          compile every test program into build/tests/
#   just test           run the whole suite (starts PostgreSQL and PgBouncer)
#   just test-one NAME  build and run one test program, e.g. t_profiles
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

# Compile every test program (see `test-files`) without running it.
build:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p test-logs build/tests
    : > test-logs/build.log
    for source in $(just test-files); do
      name="$(basename "$source" .nim)"
      echo "build: $name" | tee -a test-logs/build.log
      nim c {{ nim-flags }} --out:"build/tests/$name" \
        --nimcache:"build/nimcache/$name" "$source" 2>&1 | tee -a test-logs/build.log
    done

# Run every test program. Each one starts the servers it needs for its run
# and stops them at its end; all of them run even when one fails. The
# summary names the programs that failed and every test that was skipped: a
# timing bound reported NOT MEASURED on a busy host is a skipped test, which
# is not a pass, so it is listed even when nothing failed.
test: build
    #!/usr/bin/env bash
    set -uo pipefail
    mkdir -p test-logs
    : > test-logs/test.log
    failed=()
    skipped=()
    for source in $(just test-files); do
      name="$(basename "$source" .nim)"
      echo "test: $name" | tee -a test-logs/test.log
      if ! "build/tests/$name" 2>&1 | tee "test-logs/$name.log" | tee -a test-logs/test.log; then
        failed+=("$name")
      fi
      # std/unittest prints `  [SKIPPED] <test>` for a skipped test of a suite.
      while IFS= read -r skippedTest; do
        skipped+=("$name: $skippedTest")
      done < <(sed -n 's/^ \{0,2\}\[SKIPPED\] //p' "test-logs/$name.log")
    done
    if (( ${#skipped[@]} > 0 )); then
      echo "test: ${#skipped[@]} test(s) SKIPPED (each says why above; NOT MEASURED is a timing bound on a busy host):" | tee -a test-logs/test.log
      printf 'test:   %s\n' "${skipped[@]}" | tee -a test-logs/test.log
    fi
    if (( ${#failed[@]} > 0 )); then
      echo "test: FAILED: ${failed[*]}" | tee -a test-logs/test.log
      exit 1
    fi
    if (( ${#skipped[@]} > 0 )); then
      echo "test: passed, but ${#skipped[@]} test(s) were SKIPPED (listed above)" | tee -a test-logs/test.log
    else
      echo "test: all passed, none skipped" | tee -a test-logs/test.log
    fi

# Build and run one test program: `just test-one t_profiles`.
test-one name:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p test-logs build/tests
    source="$(just test-files | grep -E "/{{ name }}\.nim$" || true)"
    if [[ -z "$source" ]]; then
      echo "test-one: no test program named {{ name }} (see 'just test-files')" >&2
      exit 1
    fi
    nim c {{ nim-flags }} --out:"build/tests/{{ name }}" \
      --nimcache:"build/nimcache/{{ name }}" "$source"
    "build/tests/{{ name }}" 2>&1 | tee "test-logs/{{ name }}.log"

# The test programs: the harness's own (tests/t_*.nim), the unit tests, the
# integration tests, the conformance suite and the build matrix. Their names
# are unique, since each one builds to build/tests/<name>.
[private]
test-files:
    @ls tests/t_*.nim tests/unit/t_*.nim tests/integration/t_*.nim \
      tests/conformance/t_*.nim tests/matrix/t_*.nim

# Every check: Nim (compile and format), licence, public-tree hygiene,
# Nix, shell scripts, workflows, Markdown/YAML/JSON and .editorconfig.
lint: lint-nim lint-nim-format lint-license lint-public-tree lint-nix lint-shell lint-workflows lint-prettier lint-editorconfig

# `nim check` every Nim module: the library (as a program that is not a
# test builds it, without the test switches), the test programs (with them),
# the harness, the test helpers, the conformance suite's modules and the
# build matrix's programs. (The nimble file is NimScript for Nimble and
# repro.nim needs Reprobuild's DSL; their own tools read them.)
lint-nim:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p test-logs
    : > test-logs/lint-nim.log
    for source in src/faststreams_pg/*.nim src/faststreams_pg/core/*.nim \
        src/faststreams_pg/private/*.nim \
        $(just test-files) tests/harness.nim tests/harness/*.nim tests/helpers/*.nim \
        tests/conformance/conformance_suite.nim tests/conformance/adapter_*.nim \
        tests/matrix/programs/*.nim; do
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

# The Nim files the format check and `fmt` cover: tracked or new, not ignored,
# and not deleted from the working tree.
[private]
nim-files:
    @git ls-files --cached --others --exclude-standard -- '*.nim' '*.nims' '*.nimble' | \
      while IFS= read -r file; do if [[ -e "$file" ]]; then echo "$file"; fi; done

# Set the package version (the `version` line of faststreams_pg.nimble).
bump-version version:
    sed -i.bak -e 's/^version = ".*"$/version = "{{ version }}"/' faststreams_pg.nimble
    rm -f faststreams_pg.nimble.bak
    grep -q '^version = "{{ version }}"$' faststreams_pg.nimble

# Remove build outputs and logs.
clean:
    rm -rf build test-logs
