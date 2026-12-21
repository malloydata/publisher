#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

# Opts this worktree in to the pre-push hook that runs scripts/dev/pre-push.sh
# (test:scripts, test:drift and prettier on changed packages/ TypeScript)
# before every push from it.
#
#   scripts/dev/install-pre-push.sh              opt this worktree in
#   scripts/dev/install-pre-push.sh --uninstall  opt it out again
#
# Per worktree, never the clone: the hook goes in a directory under this
# worktree's own git dir (`git rev-parse --absolute-git-dir`/publisher-hooks),
# and `core.hooksPath` points at it in this worktree's config only (`git config
# --worktree`, which needs `extensions.worktreeConfig`). That extension is
# the one shared setting it touches: it turns it on only when it is off, records
# that it did (publisher-hooks-worktree-config in the common git dir), and
# --uninstall turns it off again when it did and no worktree's config.worktree
# still holds a setting. The shared `.git/hooks` is never written, so other
# worktrees and the maintainer's checkout run no hook. A worktree that already sets its own
# core.hooksPath, or a clone with a shared one, is left alone and reported.
#
# --uninstall also removes a shim an older version of this script wrote into
# the shared hooks directory (it carries the marker line below; a hook without
# it is never touched).
#
# Nothing runs this for you: worktree-bootstrap.sh installs it only when given
# --pre-push. To skip the checks for one push: SKIP_PREPUSH=1 git push ...

set -euo pipefail

MARKER="# publisher-pre-push: installed by scripts/dev/install-pre-push.sh"

uninstall=0
for arg in "$@"; do
  case "$arg" in
    --uninstall) uninstall=1 ;;
    -h | --help) sed -n '/^# Opts/,/^set /{/^set /!p;}' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "install-pre-push: unknown argument $arg" >&2; exit 2 ;;
  esac
done

dir="$(git rev-parse --absolute-git-dir)/publisher-hooks"
hook="$dir/pre-push"
common="$(git rev-parse --git-common-dir)"
case "$common" in
  /*) ;;
  *) common="$PWD/$common" ;;
esac
we_set="$common/publisher-hooks-worktree-config"

worktree_path() {
  # Only this worktree's own setting; empty when unset or when the extension is off.
  if [ "$(git config --bool --get extensions.worktreeConfig || true)" = "true" ]; then
    git config --worktree --get core.hooksPath || true
  fi
}

if [ "$uninstall" = 1 ]; then
  if [ "$(worktree_path)" = "$dir" ]; then
    git config --worktree --unset core.hooksPath
    echo "install-pre-push: this worktree no longer runs the pre-push checks"
  fi
  if [ -f "$hook" ] && grep -qxF "$MARKER" "$hook"; then
    rm -f "$hook"
    rmdir "$dir" 2> /dev/null || true
  fi
  # Turn the extension off again if this script turned it on and no worktree
  # still has a setting of its own.
  if [ -f "$we_set" ]; then
    in_use=0
    for f in "$common/config.worktree" "$common"/worktrees/*/config.worktree; do
      if [ -f "$f" ] && [ -n "$(git config -f "$f" --list 2> /dev/null)" ]; then
        in_use=1
      fi
    done
    if [ "$in_use" = 0 ]; then
      git config --unset extensions.worktreeConfig || true
      rm -f "$we_set"
    fi
  fi
  # A shim an older version installed into the shared hooks directory.
  legacy="$common/hooks/pre-push"
  if [ -f "$legacy" ] && grep -qxF "$MARKER" "$legacy"; then
    rm -f "$legacy"
    echo "install-pre-push: removed the shared $legacy an older version installed"
  fi
  exit 0
fi

current=$(worktree_path)
if [ -n "$current" ] && [ "$current" != "$dir" ]; then
  echo "install-pre-push: this worktree already sets core.hooksPath=$current; left alone." >&2
  exit 0
fi
if [ -z "$current" ] && git config --get core.hooksPath > /dev/null; then
  echo "install-pre-push: the clone sets core.hooksPath=$(git config --get core.hooksPath), whose hooks this would bypass in this worktree; left alone." >&2
  exit 0
fi

mkdir -p "$dir"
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
if [ -f "$hook" ] && cmp -s "$tmp" "$hook" && [ "$current" = "$dir" ]; then
  rm -f "$tmp"
  echo "install-pre-push: $hook is current"
  exit 0
fi
mv "$tmp" "$hook"
if [ "$(git config --bool --get extensions.worktreeConfig || true)" != "true" ]; then
  git config extensions.worktreeConfig true
  : > "$we_set"
fi
git config --worktree core.hooksPath "$dir"
echo "install-pre-push: this worktree runs $hook before a push (SKIP_PREPUSH=1 skips it for one push)"
