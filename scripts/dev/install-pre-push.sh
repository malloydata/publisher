#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

# Installs the pre-push hook that runs scripts/dev/pre-push.sh (test:scripts,
# and prettier on changed packages/ TypeScript) before every push.
#
#   scripts/dev/install-pre-push.sh              install, or confirm installed
#   scripts/dev/install-pre-push.sh --uninstall  remove it
#
# The hook goes in the repository's hooks directory (`git rev-parse --git-path
# hooks`, which honours core.hooksPath), so every worktree of the clone shares
# it. It is a small shim that runs the pushing worktree's own pre-push.sh, and
# does nothing in a worktree without one (an older branch, release-state/*).
# Idempotent. A hook it did not write is left alone and reported.
#
# To skip the checks for one push: SKIP_PREPUSH=1 git push ...

set -euo pipefail

MARKER="# publisher-pre-push: installed by scripts/dev/install-pre-push.sh"

uninstall=0
for arg in "$@"; do
  case "$arg" in
    --uninstall) uninstall=1 ;;
    -h | --help) sed -n '/^# Installs/,/^set /{/^set /!p;}' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "install-pre-push: unknown argument $arg" >&2; exit 2 ;;
  esac
done

# --git-path is relative to the current directory on git before 2.31.
hooks=$(git rev-parse --git-path hooks)
case "$hooks" in
  /*) ;;
  *) hooks="$PWD/$hooks" ;;
esac
hook="$hooks/pre-push"

ours() { [ -f "$hook" ] && grep -qxF "$MARKER" "$hook"; }

if [ "$uninstall" = 1 ]; then
  if ours; then
    rm -f "$hook"
    echo "install-pre-push: removed $hook"
  elif [ -e "$hook" ]; then
    echo "install-pre-push: $hook was not installed by this script; left alone" >&2
  fi
  exit 0
fi

if [ -e "$hook" ] && ! ours; then
  echo "install-pre-push: $hook exists and was not installed by this script; left alone." >&2
  echo "install-pre-push: to run the checks from it, make its last line: exec \"\$(git rev-parse --show-toplevel)/scripts/dev/pre-push.sh\" \"\$@\" (it reads git's stdin)" >&2
  exit 0
fi

mkdir -p "$hooks"
tmp="$hook.tmp.$$"
cat > "$tmp" << EOF
#!/bin/sh
$MARKER
# Runs the pushing worktree's scripts/dev/pre-push.sh; SKIP_PREPUSH=1 skips it.
check="\$(git rev-parse --show-toplevel)/scripts/dev/pre-push.sh"
[ -x "\$check" ] || exit 0
exec "\$check" "\$@"
EOF
chmod +x "$tmp"
if [ -f "$hook" ] && cmp -s "$tmp" "$hook"; then
  rm -f "$tmp"
  echo "install-pre-push: $hook is current"
else
  mv "$tmp" "$hook"
  echo "install-pre-push: installed $hook (SKIP_PREPUSH=1 skips it for one push)"
fi
