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
# gone, with everything it started, is reclaimed. Waits poll every
# $SPEC_SLOT_POLL seconds (default 20), with no time limit.
#
# A slot is held until every process of the run is gone, or the next run would
# start beside them. The command gets its own process group. When the command
# ends, or the wrapper gets INT or TERM, whatever is left in the group gets TERM,
# then KILL after $SPEC_SLOT_GRACE seconds (default 10). If something is still
# there after as long again, the wrapper says so and exits, and the slot stays
# taken until it goes. A process that moves to a group of its own is not seen.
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
# it can grow to. If `docker info` gives no size (docker is missing, fails, or is
# silent for 5 s), the process list decides: with no VM process there is nothing
# to subtract; with one, or no list, its size is unknown and the default is 1.
# The VM is subtracted on macOS only. On Linux nothing is: not containers, which
# share the host's memory, not a Docker Desktop VM, and not a memory limit on a
# container this runs in. Set SPEC_SLOTS lower for those.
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
# Needs perl and ps.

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

vm_may_run() { # is a VM that could be Docker's running? yes if unknown
  local list
  list=$(ps -axo comm= 2>/dev/null) || return 0
  grep -Eiq 'virtualmachine|com\.docker\.|qemu-system|hyperkit|vfkit|krunkit|orbstack' <<<"$list"
}

docker_vm_mib() { # 0 when there is no VM to subtract; empty if its size is unknown
  local bytes rc=0
  if [ "$(uname -s)" != Darwin ]; then
    echo 0
    return
  fi
  # A stuck daemon never answers, and macOS has no `timeout`.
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
  case "$bytes" in '' | *[!0-9]* | 0) rc=1 ;; esac
  if [ "$rc" = 0 ]; then
    echo $((bytes / 1048576))
  elif ! vm_may_run; then
    echo 0
  fi
}

default_slots() {
  local total vm n
  total=$(total_mib 2>/dev/null)
  vm=$(docker_vm_mib)
  case "$total" in *[!0-9]*) total="" ;; esac
  if [ -z "$total" ] || [ -z "$vm" ]; then
    echo 1
    return
  fi
  n=$(((total - vm - 8192) / 8192))
  if [ "$n" -lt 1 ]; then n=1; fi
  if [ "$n" -gt 6 ]; then n=6; fi
  echo "$n"
}

N="${SPEC_SLOTS:-$(default_slots)}"
POLL="${SPEC_SLOT_POLL:-20}"
GRACE="${SPEC_SLOT_GRACE:-10}"
case "$N" in '' | *[!0-9]* | 0*)
  echo "spec-slot.sh: SPEC_SLOTS must be a positive integer, got '$N'" >&2
  exit 2
  ;;
esac
case "$GRACE" in '' | *[!0-9]*)
  echo "spec-slot.sh: SPEC_SLOT_GRACE must be whole seconds, got '$GRACE'" >&2
  exit 2
  ;;
esac
if ! mkdir -p "$DIR" || ! [ -w "$DIR" ]; then
  echo "spec-slot.sh: cannot write to $DIR" >&2
  exit 2
fi
held=()

alive() { [ -n "${1:-}" ] && kill -0 "$1" 2>/dev/null; }
owner_pid() { awk '{print $1}' "$1/owner" 2>/dev/null || true; }
older_than_a_minute() { [ -n "$(find "$1" -maxdepth 0 -mmin +1 2>/dev/null)" ]; }

# Is anything left of the run whose command had pid $1, which is also its process
# group? Zombies hold no memory and do not count. If ps fails, assume so.
run_alive() {
  local list
  [ -n "${1:-}" ] || return 1
  list=$(ps -axo pgid=,pid=,stat= 2>/dev/null) || return 0
  awk -v g="$1" '($1 == g || $2 == g) && $3 !~ /^Z/ { found = 1 } END { exit !found }' <<<"$list"
}

# A slot is stale when its owner and the owner's whole run are both gone. One
# with no owner file is a take in progress, stale only after a minute (a take
# killed between its mkdir and its owner write).
stale() {
  local d="$1" pid
  pid=$(owner_pid "$d")
  if [ -z "$pid" ]; then
    older_than_a_minute "$d"
    return
  fi
  ! alive "$pid" && ! run_alive "$(cat "$d/child" 2>/dev/null || true)"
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

for tool in perl ps; do
  command -v "$tool" >/dev/null || {
    echo "spec-slot.sh: needs $tool" >&2
    exit 2
  }
done
if [ -t 0 ]; then exec </dev/null; fi # another process group cannot read the terminal

signal_run() { # $1 = signal, $2 = the run; the pid alone if it has no group yet
  kill "-$1" -- "-$2" 2>/dev/null || kill "-$1" "$2" 2>/dev/null || true
}

wait_gone() { # $1 = the run; fails if it is still there after $GRACE seconds
  local end=$((SECONDS + GRACE))
  while run_alive "$1"; do
    if [ "$SECONDS" -ge "$end" ]; then return 1; fi
    sleep 0.2
  done
}

end_run() { # $1 = the run; fails if some of it will not die
  if ! run_alive "$1"; then return 0; fi
  signal_run TERM "$1"
  if wait_gone "$1"; then return 0; fi
  signal_run KILL "$1"
  wait_gone "$1"
}

# Every way out goes through here. $! is the command, set as soon as it exists.
finish() {
  trap '' INT TERM
  local run="${!:-}"
  if [ -n "$run" ] && ! end_run "$run"; then
    echo "spec-slot: process group $run survived KILL; ${held[*]} stays taken until it is gone" >&2
    return
  fi
  release
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

queued=0
wait_turn() { # $1 = what we wait for
  if [ "$queued" = 0 ]; then
    echo "spec-slot: $$ waits for $1 in $DIR" >&2
    queued=1
  fi
  sleep "$POLL"
}

if [ "$excl" = 1 ]; then
  until try_take "$DIR/pg"; do wait_turn "the Postgres lock"; done
  queued=0
fi
while :; do
  for i in $(seq 1 "$N"); do
    if try_take "$DIR/slot$i"; then break 2; fi
  done
  wait_turn "one of $N slots"
done

echo "spec-slot: $$ holds ${held[*]}" >&2
# The command runs in the background so a signal reaches the trap at once, and
# its pid is recorded so a slot is not reclaimed while it outlives a killed
# wrapper. The explicit <&0 keeps its stdin. perl gives it its own process group
# and restores SIGINT, which a script's background command starts with ignored
# (bash cannot undo that), then execs it under the same pid.
perl -e 'setpgrp(0, 0); $SIG{INT} = "DEFAULT"; exec { $ARGV[0] } @ARGV or do { warn "spec-slot.sh: $ARGV[0]: $!\n"; exit 127 }' -- "$@" <&0 &
child=$!
for d in "${held[@]}"; do echo "$child" >"$d/child"; done
rc=0
wait "$child" || rc=$?
exit "$rc"
