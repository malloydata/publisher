#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

# source-lines.sh: how many lines of TypeScript a part of the server holds at a
# git ref, specs, test helpers and fixtures apart, so a release that promises to
# hold less code than the last one can be checked.
#
#   scripts/release/source-lines.sh <ref> [<ref>...] -- <path>...
#
#   scripts/release/source-lines.sh v0.30.0 HEAD -- \
#     packages/server/src/service/package \
#     packages/server/src/service/materialization/serve

set -euo pipefail

refs=()
while [ $# -gt 0 ] && [ "$1" != "--" ]; do
  refs+=("$1")
  shift
done
if [ ${#refs[@]} -eq 0 ] || [ $# -lt 2 ]; then
  echo "usage: source-lines.sh <ref> [<ref>...] -- <path>..." >&2
  exit 2
fi
shift
cd "$(git rev-parse --show-toplevel)"

for dir in "$@"; do
  for ref in "${refs[@]}"; do
    git rev-parse --verify --quiet "$ref^{commit}" >/dev/null || {
      echo "source-lines.sh: no commit $ref" >&2
      exit 2
    }
    lines=$(git ls-tree -r --name-only "$ref" -- "$dir" |
      grep -E '\.tsx?$' |
      grep -vE '\.spec\.tsx?$|(^|/)(test_[^/]*|fixtures)(/|$)' |
      while IFS= read -r f; do git show "$ref:$f"; done | wc -l | tr -d ' ')
    printf '%s\t%s\t%s\n' "$dir" "$ref" "$lines"
  done
done
