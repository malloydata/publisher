#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

# spec-slot.sh: run a local spec command in one of N shared slots, so agents
# running in parallel on one machine queue their spec runs instead of starving
# it.
#
#   scripts/dev/spec-slot.sh run [--exclusive] -- <command...>
#   scripts/dev/spec-slot.sh status
#
# A plain run takes the first free slot of $SPEC_SLOTS and frees it on exit,
# even if the command fails or is killed; the run exits with the command's
# code. --exclusive (a run that uses the local Postgres, i.e. sets PG_URL)
# takes the Postgres lock plus one slot: Postgres runs are serialized against
# each other only. Plain runs never read Postgres (its specs skip
# without PG_URL), so they run beside it. A slot or lock whose owner process is
# gone is reclaimed. Waits poll every $SPEC_SLOT_POLL seconds (default 20),
# with no time limit.
#
# A slot limits runs, not processes: one suite or review-tier run starts many.
# So $SPEC_SLOTS, unless set, is sized to the machine's memory:
#
#   (total memory - Docker's VM - 8 GiB for the rest) / 8 GiB per run,
#   rounded down, at least 1 and at most 6.
#
# 48 GiB with a 24 GiB Docker VM gives (48 - 24 - 8) / 8 = 2; without the VM, 5.
# Both 8 GiB figures are estimates: 198 bun processes once held 39 GiB with 6
# slots, about 6.5 GiB a slot, rounded up. The VM counts at its full limit, which
# it can grow to. Only macOS has one to subtract: on Linux, containers share the
# host's memory and are not counted, so set SPEC_SLOTS lower beside big ones.
# Free memory at the moment is not consulted: macOS has no reliable figure for
# it, and a size that moved as runs started would count those runs twice.
#
# Never make a run wait for every slot to drain at once. An exclusive run that
# needed all slots waited 94 minutes while plain runs kept refilling them.
# Serialize only what actually conflicts: here, the one local Postgres.
#
# The slots live in $SPEC_SLOT_DIR (default ${TMPDIR:-/tmp}/publisher-spec-slots),
# which every agent on the machine must share. $SPEC_SLOT_LABEL, if set, is
# written beside the owner's pid so `status` says whose run holds a slot.

set -euo pipefail

tmp="${TMPDIR:-/tmp}"
DIR="${SPEC_SLOT_DIR:-${tmp%/}/publisher-spec-slots}"

total_mib() { # the machine's memory; empty if unknown
  local bytes
  if [ "$(uname -s)" = Darwin ]; then
    bytes=$(sysctl -n hw.memsize) || return 0
  else
    bytes=$(($(getconf _PHYS_PAGES) * $(getconf PAGE_SIZE))) || return 0
  fi
  echo $((bytes / 1048576))
}

docker_vm_mib() { # $1 = total MiB; 0 when Docker has no VM or is not running
  local bytes rc=0
  if [ "$(uname -s)" != Darwin ]; then
    echo 0
    return
  fi
  # A stuck daemon never answers and macOS has no `timeout`, so stop asking after
  # 5 s and assume half the machine, Docker Desktop's default limit.
  bytes=$(
    exec 2>/dev/null
    docker info --format '{{.MemTotal}}' &
    pid=$!
    (sleep 5 && kill -9 "$pid") >/dev/null &
    watchdog=$!
    rc=0
    wait "$pid" || rc=$?
    kill "$watchdog" || true
    exit "$rc"
  ) || rc=$?
  if [ "$rc" = 137 ]; then
    echo $(($1 / 2))
    return
  fi
  case "$bytes" in '' | *[!0-9]*) bytes=0 ;; esac
  echo $((bytes / 1048576))
}

default_slots() {
  local total n
  total=$(total_mib 2>/dev/null)
  case "$total" in '' | *[!0-9]*)
    echo 1
    return
    ;;
  esac
  n=$(((total - $(docker_vm_mib "$total") - 8192) / 8192))
  if [ "$n" -lt 1 ]; then n=1; fi
  if [ "$n" -gt 6 ]; then n=6; fi
  echo "$n"
}

N="${SPEC_SLOTS:-$(default_slots)}"
POLL="${SPEC_SLOT_POLL:-20}"
case "$N" in '' | *[!0-9]* | 0)
  echo "spec-slot.sh: SPEC_SLOTS must be a positive integer, got '$N'" >&2
  exit 2
  ;;
esac
mkdir -p "$DIR"
held=()

alive() { [ -n "${1:-}" ] && kill -0 "$1" 2>/dev/null; }
owner_pid() { awk '{print $1}' "$1/owner" 2>/dev/null || true; }
older_than_a_minute() { [ -n "$(find "$1" -maxdepth 0 -mmin +1 2>/dev/null)" ]; }

# A slot is stale when its owner and the owner's command are both gone. One
# with no owner file is a take in progress, stale only after a minute (a take
# killed between its mkdir and its owner write).
stale() {
  local d="$1" pid
  pid=$(owner_pid "$d")
  if [ -z "$pid" ]; then
    older_than_a_minute "$d"
    return
  fi
  ! alive "$pid" && ! alive "$(cat "$d/child" 2>/dev/null || true)"
}

# Remove $1 if it is stale, under a short-lived lock so two waiters that both
# saw it stale cannot remove a slot the other has just taken.
reclaim() {
  local d="$1"
  if ! mkdir "$d.reclaim" 2>/dev/null; then
    # A reclaimer killed mid-reclaim leaves its lock; it takes milliseconds.
    if older_than_a_minute "$d.reclaim"; then rmdir "$d.reclaim" 2>/dev/null || true; fi
    return 1
  fi
  if stale "$d"; then rm -rf "$d"; fi
  rmdir "$d.reclaim"
}

try_take() { # $1 = slot dir; succeeds if we now own it
  local d="$1"
  if mkdir "$d" 2>/dev/null; then
    echo "$$ $(date -u +%FT%TZ) ${SPEC_SLOT_LABEL:-}" >"$d/owner"
    held+=("$d")
    return 0
  fi
  if stale "$d" && reclaim "$d" && mkdir "$d" 2>/dev/null; then
    echo "$$ $(date -u +%FT%TZ) ${SPEC_SLOT_LABEL:-}" >"$d/owner"
    held+=("$d")
    return 0
  fi
  return 1
}

release() {
  local d
  for d in "${held[@]:-}"; do
    [ -n "$d" ] || continue
    if [ "$(owner_pid "$d")" = "$$" ]; then rm -rf "$d"; fi
  done
}

status() {
  local i
  for i in $(seq 1 "$N"); do
    printf 'slot %s: %s\n' "$i" "$(cat "$DIR/slot$i/owner" 2>/dev/null || echo free)"
  done
  printf 'postgres lock: %s\n' "$(cat "$DIR/pg/owner" 2>/dev/null || echo free)"
}

usage="usage: spec-slot.sh run [--exclusive] -- <command...> | status"
case "${1:-}" in
  status)
    status
    exit 0
    ;;
  run) shift ;;
  *)
    echo "$usage" >&2
    exit 2
    ;;
esac

excl=0
if [ "${1:-}" = "--exclusive" ]; then
  excl=1
  shift
fi
if [ "${1:-}" = "--" ]; then shift; fi
if [ $# -eq 0 ]; then
  echo "spec-slot.sh: no command" >&2
  exit 2
fi

child=""
stop() {
  if [ -n "$child" ]; then kill "$child" 2>/dev/null || true; fi
  exit "$1"
}
trap release EXIT
trap 'stop 130' INT
trap 'stop 143' TERM

if [ "$excl" = 1 ]; then
  until try_take "$DIR/pg"; do sleep "$POLL"; done
fi
while :; do
  for i in $(seq 1 "$N"); do
    if try_take "$DIR/slot$i"; then break 2; fi
  done
  sleep "$POLL"
done

echo "spec-slot: $$ holds ${held[*]}" >&2
# The command runs in the background so a signal reaches the trap at once, and
# its pid is recorded so a slot is not reclaimed while it outlives a killed
# wrapper. The explicit <&0 keeps its stdin. A script's background command starts
# with SIGINT ignored, and so would everything it starts; perl restores it (bash
# cannot) and execs the command under the same pid.
perl -e '$SIG{INT} = "DEFAULT"; exec { $ARGV[0] } @ARGV or do { warn "spec-slot.sh: $ARGV[0]: $!\n"; exit 127 }' -- "$@" <&0 &
child=$!
for d in "${held[@]}"; do echo "$child" >"$d/child"; done
rc=0
wait "$child" || rc=$?
exit "$rc"
