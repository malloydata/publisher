#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

# The checks a push runs before it leaves the machine, so a change that would
# fail them in CI fails here first: `bun run test:scripts` (workflow trigger
# paths, CHECKED_DOCS, the release scripts) and `prettier --check` on the
# packages/**/*.{ts,tsx} files the pushed commits change against origin/main,
# the same glob CI checks. Installed as the pre-push hook by
# scripts/dev/install-pre-push.sh; git passes the pushed refs on stdin.
#
#   scripts/dev/pre-push.sh --head               check HEAD by hand
#
# The specs run against the working tree, so commit (or set aside) unrelated
# edits first; a dirty tree is reported. A push that only deletes refs runs
# nothing. SKIP_PREPUSH=1 skips every check, for a person who knows why.

set -euo pipefail

if [ "${SKIP_PREPUSH:-}" = "1" ]; then
  echo "pre-push: SKIP_PREPUSH=1, checks skipped" >&2
  exit 0
fi

root=$(git rev-parse --show-toplevel)
cd "$root"
# A hook runs with git's variables set (GIT_DIR in a linked worktree); a spec
# that makes a scratch repository must not inherit them.
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_PREFIX GIT_OBJECT_DIRECTORY GIT_QUARANTINE_PATH

# The commits being pushed: each non-deleted local sha git gives on stdin, or
# HEAD when run by hand.
shas=()
if [ "${1:-}" = "--head" ] || [ -t 0 ]; then
  shas=("$(git rev-parse HEAD)")
else
  while read -r _local_ref local_sha _remote_ref _remote_sha; do
    [ -n "${local_sha:-}" ] || continue
    if [[ "$local_sha" =~ ^0+$ ]]; then continue; fi
    shas+=("$local_sha")
  done
fi
if [ "${#shas[@]}" -eq 0 ]; then
  echo "pre-push: nothing pushed but deletions; no checks (run with --head to check HEAD)" >&2
  exit 0
fi

if [ ! -d node_modules ]; then
  echo "pre-push: no node_modules in $root; run scripts/dev/worktree-bootstrap.sh (or bun install) first, or push with SKIP_PREPUSH=1" >&2
  exit 1
fi

if [ -n "$(git status --porcelain --untracked-files=no)" ]; then
  echo "pre-push: warning: the working tree has uncommitted changes; the specs run against it, not the pushed commits" >&2
fi
head=$(git rev-parse HEAD)
for sha in "${shas[@]}"; do
  if [ "$sha" != "$head" ]; then
    echo "pre-push: warning: pushing $sha, which is not HEAD; the specs run against the checked-out tree" >&2
  fi
done

failed=0

# prettier on the changed TypeScript under packages/, as CI's "Check formatting"
# (`./packages/**/*.{ts,tsx}`). A git pathspec `*` crosses directories, so
# 'packages/*.ts' is the same set; prettier skips .prettierignore'd paths.
files=()
for sha in "${shas[@]}"; do
  base=$(git merge-base origin/main "$sha" 2> /dev/null || true)
  if [ -z "$base" ]; then
    echo "pre-push: warning: no merge base with origin/main (fetch it); prettier not run for $sha" >&2
    continue
  fi
  while IFS= read -r -d '' f; do
    if [ -f "$f" ]; then files+=("$f"); fi
  done < <(git diff -z --name-only --diff-filter=ACMR "$base" "$sha" -- 'packages/*.ts' 'packages/*.tsx')
done
if [ "${#files[@]}" -gt 0 ]; then
  echo "pre-push: prettier --check on ${#files[@]} changed file(s)" >&2
  if ! node_modules/.bin/prettier --check "${files[@]}"; then
    echo "pre-push: formatting differs; run node_modules/.bin/prettier --write on the files above" >&2
    failed=1
  fi
fi

echo "pre-push: bun run test:scripts" >&2
if ! bun run test:scripts > /dev/null 2> "${TMPDIR:-/tmp}/pre-push-test-scripts.$$.log"; then
  # bun test reports to stderr; show the failures and the totals.
  grep -E '^\(fail\)|error:|^ *[0-9]+ (pass|fail)' "${TMPDIR:-/tmp}/pre-push-test-scripts.$$.log" >&2 ||
    tail -n 20 "${TMPDIR:-/tmp}/pre-push-test-scripts.$$.log" >&2
  echo "pre-push: test:scripts failed; full log ${TMPDIR:-/tmp}/pre-push-test-scripts.$$.log" >&2
  failed=1
else
  rm -f "${TMPDIR:-/tmp}/pre-push-test-scripts.$$.log"
fi

if [ "$failed" = 1 ]; then
  echo "pre-push: push refused; fix the above, or push with SKIP_PREPUSH=1 if you know why it fails" >&2
  exit 1
fi
echo "pre-push: checks passed" >&2
