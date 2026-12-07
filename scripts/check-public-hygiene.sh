#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# This repository is public. Its files and commit messages must make sense
# to any reader, so they must not point into places that reader cannot see:
# an organisation's private repositories, internal plans, or the machine a
# change was written on. This script refuses the generic forms such
# references take. It carries no list of private names: it recognises
# shapes, and an allow-list of the public repositories this tree may name.
#
# A file's name is published with its contents, so the text rules below
# apply to both: `docs/<a planning identifier>.md` is refused even when the
# file itself is clean.
#
# Rules:
#
#   planning-id     an internal planning identifier: a milestone (capital
#                   letters, `-M`, a number, maybe a letter) or a
#                   requirement (capital letters, `-AREQ`, a number);
#   pm-repo         a project-management repository (`<name>-pm`);
#   issue-file      a dated issue file of a planning repository
#                   (`issues/<yyyy>-<mm>-<dd>-<title>.md`);
#   org-repo        a repository of the metacraft-labs organisation that is
#                   not on the allow-list below (add a repository only after
#                   checking that it is public);
#   home-path       an absolute path inside someone's home directory;
#   outside-link    a relative Markdown link that leaves the repository.
#
# Usage:
#   scripts/check-public-hygiene.sh [ROOT]          the tracked files, and the
#                                                   new ones git does not ignore
#   scripts/check-public-hygiene.sh --message-file FILE
#                                                   one commit message (the
#                                                   commit-msg hook)
#   scripts/check-public-hygiene.sh --commits RANGE the messages of the commits
#                                                   in RANGE (`origin/dev..HEAD`)
#
# It prints how many files or messages it read and fails when that is zero,
# so a wrong ROOT or an empty RANGE cannot pass as clean.

set -euo pipefail

# Public repositories of the organisation that this tree may name.
public_repos=(
  nim-faststreams-pg
  nim-faststreams
  isonim
  isonim-docs
  ngx-isonim
  devops-modules
  nix-nim-development
  metacraft-github-actions
  reprobuild
)

planning_id='\b[A-Z][A-Z0-9]{1,9}-(M[0-9]+[a-z]?|AREQ[0-9]+)\b'
pm_repo='\b[a-z][a-z0-9-]*-pm\b'
issue_file='issues/[0-9]{4}-[0-9]{2}-[0-9]{2}-'
home_path='(/home|/Users)/[A-Za-z0-9._-]+/'
# A name may contain dots, but a sentence's full stop is not part of it.
org_repo='metacraft-labs/[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*'

problems=0
report() {
  echo "check-public-hygiene: $*" >&2
  problems=$((problems + 1))
}

is_public_repo() {
  local name="${1%.git}" repo
  for repo in "${public_repos[@]}"; do
    [[ "$name" == "$repo" ]] && return 0
  done
  return 1
}

# check_text LABEL FILE [org]: the text rules, on one file's contents. The
# org-repo rule applies unless the third argument is `no-org`.
check_text() {
  local label="$1" file="$2" org="${3:-org}" line match
  while IFS= read -r line; do
    report "$label: planning-id: $line"
  done < <(grep -EnoI "$planning_id" "$file" || true)
  while IFS= read -r line; do
    report "$label: pm-repo: $line"
  done < <(grep -EnoI "$pm_repo" "$file" || true)
  while IFS= read -r line; do
    report "$label: issue-file: $line"
  done < <(grep -EnoI "$issue_file" "$file" || true)
  while IFS= read -r line; do
    report "$label: home-path: $line"
  done < <(grep -EnoI "$home_path" "$file" || true)
  if [[ "$org" != no-org ]]; then
    while IFS= read -r line; do
      match="${line#*:}"
      if ! is_public_repo "${match#metacraft-labs/}"; then
        report "$label: org-repo: $line (not on the allow-list of public repositories)"
      fi
    done < <(grep -EnoI "$org_repo" "$file" || true)
  fi
}

# Relative links in a Markdown file must resolve inside ROOT.
check_links() {
  local file="$1" root="$2" target path resolved
  while IFS= read -r target; do
    target="${target#](}"
    target="${target%)}"
    target="${target%%#*}"
    target="${target%% *}"
    case "$target" in
      "" | /* | *://* | mailto:*) continue ;;
    esac
    path="$(dirname "$file")/$target"
    resolved="$(realpath -m --relative-to="$root" "$path")"
    if [[ "$resolved" == ".." || "$resolved" == ../* ]]; then
      report "$file: outside-link: $target"
    fi
  done < <(grep -Eo '\]\([^)]+\)' "$file" || true)
}

case "${1:-}" in
  --message-file)
    message="${2:?--message-file needs a file}"
    if [[ ! -s "$message" ]]; then
      report "the commit message $message is empty"
    else
      # Lines starting with '#' are git's comments, not part of the message.
      scratch="$(mktemp)"
      trap 'rm -f "$scratch"' EXIT
      grep -v '^#' "$message" >"$scratch" || true
      check_text "commit message" "$scratch"
      echo "check-public-hygiene: read 1 commit message"
    fi
    ;;
  --commits)
    range="${2:?--commits needs a revision range}"
    scratch="$(mktemp)"
    trap 'rm -f "$scratch"' EXIT
    count=0
    while IFS= read -r commit; do
      count=$((count + 1))
      git log -1 --format=%B "$commit" >"$scratch"
      check_text "commit ${commit:0:12}" "$scratch"
    done < <(git rev-list "$range")
    if ((count == 0)); then
      report "no commits in $range"
    fi
    echo "check-public-hygiene: read $count commit messages"
    ;;
  *)
    root="$(realpath "${1:-$(git rev-parse --show-toplevel)}")"
    cd "$root"
    # Each name goes through a file of its own: check_text reads its input
    # once per rule, which a pipe would allow only once.
    name="$(mktemp)"
    trap 'rm -f "$name"' EXIT
    count=0
    while IFS= read -r -d '' file; do
      [[ -f "$file" ]] || continue
      count=$((count + 1))
      printf '%s\n' "$file" >"$name"
      check_text "$file (file name)" "$name"
      case "$file" in
        # The lock pins the whole input tree of the flake, which every user
        # of the repository fetches; a private input there would break
        # `nix develop` for everyone outside the organisation first.
        flake.lock) check_text "$file" "$file" no-org ;;
        *) check_text "$file" "$file" ;;
      esac
      case "$file" in
        *.md) check_links "$file" "$root" ;;
      esac
    done < <(git ls-files -z --cached --others --exclude-standard)
    if ((count == 0)); then
      report "found no files under $root"
    fi
    echo "check-public-hygiene: read $count files"
    ;;
esac

if ((problems > 0)); then
  echo "check-public-hygiene: $problems problem(s)" >&2
  exit 1
fi
