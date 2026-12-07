#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Checks that the repository carries its licence where every reader and tool
# looks for it:
#
#   1. LICENSE at the root is the Apache License, Version 2.0;
#   2. the nimble file declares `license = "Apache-2.0"`;
#   3. every source file (Nim, NimScript, nimble, shell, Nix) names its
#      licence in an SPDX header in its first five lines:
#      `SPDX-License-Identifier: Apache-2.0` (https://spdx.dev/learn/handling-license-info/).
#
# Usage: scripts/check-license.sh [ROOT]   (ROOT defaults to the repository
# containing the current directory). The files checked are the tracked ones
# and the new ones git does not ignore, so a file is checked before its first
# commit. The script prints how many files it read and fails when that is
# zero, so a wrong ROOT cannot pass as clean.

set -euo pipefail

root="${1:-$(git rev-parse --show-toplevel)}"
cd "$root"

problems=0
report() {
  echo "check-license: $*" >&2
  problems=$((problems + 1))
}

if [[ ! -f LICENSE ]]; then
  report "no LICENSE file at the repository root"
elif ! grep -q 'Apache License' LICENSE ||
  ! grep -q 'Version 2.0, January 2004' LICENSE; then
  report "LICENSE is not the Apache License, Version 2.0"
fi

nimble_files=(*.nimble)
if [[ ! -e "${nimble_files[0]}" ]]; then
  report "no nimble file at the repository root"
else
  for nimble in "${nimble_files[@]}"; do
    if ! grep -Eq '^license *= *"Apache-2\.0"$' "$nimble"; then
      report "$nimble does not declare license = \"Apache-2.0\""
    fi
  done
fi

checked=0
while IFS= read -r -d '' file; do
  [[ -f "$file" ]] || continue
  checked=$((checked + 1))
  if ! head -n 5 "$file" | grep -q 'SPDX-License-Identifier: Apache-2\.0'; then
    report "$file has no 'SPDX-License-Identifier: Apache-2.0' line in its first five lines"
  fi
done < <(git ls-files -z --cached --others --exclude-standard -- \
  '*.nim' '*.nims' '*.nimble' '*.sh' '*.nix')

if ((checked == 0)); then
  report "found no source files under $root"
fi

echo "check-license: read $checked source files"
if ((problems > 0)); then
  echo "check-license: $problems problem(s)" >&2
  exit 1
fi
