#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

# spec-slot.sh: run a local spec command in one of N shared slots, so agents
# running in parallel on one machine queue their spec runs instead of starving
# it.
#
#   scripts/dev/spec-slot.sh run [--exclusive] [--places <n>] -- <command...>
#   scripts/dev/spec-slot.sh status
#
# A plain run takes the first free slot of $SPEC_SLOTS and frees it on exit,
# even if the command fails or is killed; the run exits with the command's
# code. --exclusive (a run that uses the local Postgres, i.e. sets PG_URL)
# takes the Postgres lock plus its slot: Postgres runs are serialized against
# each other only. Plain runs never read Postgres (its specs skip
# without PG_URL), so they run beside it. A slot or lock whose owner process is
# gone, with everything it started, is reclaimed. Waits for a slot poll every
# $SPEC_SLOT_POLL seconds (default 20), in no order and with no time limit; they
# end if the slot folder goes.
#
# --places 2 is for a run as heavy as two, such as one with containers or a JVM
# build. It takes all its places or none: when it cannot get them all it gives
# back what it took and tries again after a random pause, so two such runs never
# hold one each and wait. It asks for at most $SPEC_SLOTS places, so it still runs
# where there is one. While it waits, runs of one place stand back for it, so a
# steady stream of such runs holds the others back.
#
# With its slot in hand, a run waits while the machine is busy: while the
# one-minute load average is $SPEC_SLOT_LOAD_MAX or more. The default is twice
# the number of cores. An 18-core machine at normal work with several agents
# showed 16 to 28, which is no reason to wait, and 58 to 97 when it was
# overloaded; the default there is 36. 0 turns the check off. After
# $SPEC_SLOT_LOAD_WAIT seconds (default 1800) the run starts all the same, with a
# warning: the wait lets a peak pass, and a machine that stays busy must not turn
# work away. The slots still bound how many run. The wait holds the slot, so runs
# do not all start at once when the load falls.
#
# A run may take $SPEC_SLOT_TIME_LIMIT seconds (default 10800, 3 hours; 0 for no
# limit), then it is stopped and exits 124. The longest normal run, a full
# review tier on a busy machine, has taken about 100 minutes. Set it higher for
# a load run of hours. Time the machine spends asleep does not count.
#
# A slot is held until every process of the run is gone, or the next run would
# start beside them. The command gets its own process group, and a guard process
# outside it watches. When the command ends, passes the time limit, or the
# wrapper gets INT or TERM or is gone, even by KILL, the guard sends whatever is
# left in the group TERM, then KILL after $SPEC_SLOT_GRACE seconds (default 10).
# If something is still there after as long again, the wrapper says so and exits,
# and the slot stays taken until it goes. The guard is the command's parent and
# collects its exit code last, so the group's number cannot pass to a process of
# someone else while signals go to it. Not covered: a process that moves to a
# group of its own, and a guard that is itself killed with KILL.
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
# Serialize only what actually conflicts: here, the one local Postgres. --places
# may ask for every slot, and does not starve only because single runs stand back.
# An older copy of this script does not know the wide-<pid> marker and keeps taking
# the slot that comes free: beside one, a --places run can still wait for ever.
#
# The slot folder. Another project's script on this machine may share it, to take
# places in the same queue. spec-slot.spec.ts pins this format; change neither
# alone.
#
#   path         $SPEC_SLOT_DIR, by default publisher-spec-slots-<user id> in
#                ${TMPDIR:-/tmp}. Everyone must use the same one, so set the
#                variable where TMPDIR differs. Mode 700 and owned by the user; a
#                symlink, or a folder others own or can write to, is refused,
#                since files written there could be redirected.
#   slot1..slotN a taken place is a folder with that name; a free one does not
#                exist. N is $SPEC_SLOTS and is not stored: everyone must use the
#                same number, so set the variable for all.
#   pg           the same kind of folder, for the local Postgres.
#   */owner      one line, "<pid> <UTC time as 2026-01-02T03:04:05Z> <label>": the
#                process that holds the place. The label is $SPEC_SLOT_LABEL or
#                empty; `status` shows it.
#   */child      the number of the process group the holder started. Absent until
#                there is one. A holder of several places writes the same owner
#                and child in each.
#   wide-<pid>   an empty file: that process waits for several places. While one
#                was touched within the last minute, do not take a single place.
#                Its owner touches it at every try, so it lapses if the owner dies.
#   reclaim.lock, take.*, gone.*  this script's own working files; leave them.
#
# To take a place, make the folder with its owner file under a name of your own
# in the slot folder, then rename(2) it to slot<i>, which fails if it is taken. To
# free it, rename it away, then delete it. A place is stale when the owner's pid
# and every process of the child group are gone. Remove a stale one only while
# holding flock(2) on reclaim.lock, and look again once you have it. A slot folder
# holds nothing but those two files: this script removes nothing else, and
# refuses to run when something else has a slot's name.
#
# Needs perl and ps.

set -euo pipefail

tmp="${TMPDIR:-/tmp}"
DIR="${SPEC_SLOT_DIR:-${tmp%/}/publisher-spec-slots-$(id -u)}"
DIR="${DIR%/}" # a trailing slash would hide a symlink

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
LOAD_WAIT="${SPEC_SLOT_LOAD_WAIT:-1800}"
TIME_LIMIT="${SPEC_SLOT_TIME_LIMIT:-10800}"
LOAD_MAX="${SPEC_SLOT_LOAD_MAX:-$(($(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 0) * 2))}"
case "$N" in '' | *[!0-9]* | 0*)
  echo "spec-slot.sh: SPEC_SLOTS must be a positive integer, got '$N'" >&2
  exit 2
  ;;
esac
for setting in GRACE LOAD_WAIT TIME_LIMIT LOAD_MAX; do
  case "${!setting}" in '' | *[!0-9]* | 0?*) # bash would read 08 as octal
    echo "spec-slot.sh: SPEC_SLOT_$setting must be a whole number, got '${!setting}'" >&2
    exit 2
    ;;
  esac
done
refuse() {
  echo "spec-slot.sh: $1" >&2
  exit 2
}
mkdir -p -m 700 "$DIR" || refuse "cannot create $DIR"
if [ -L "$DIR" ]; then refuse "$DIR is a symlink; set SPEC_SLOT_DIR to a folder of your own"; fi
if ! [ -O "$DIR" ]; then refuse "$DIR is not owned by you; set SPEC_SLOT_DIR to a folder of your own"; fi
if [ -n "$(find "$DIR" -maxdepth 0 \( -perm -020 -o -perm -002 \))" ]; then
  refuse "others can write to $DIR; chmod go-w it if it is yours alone"
fi
if ! [ -w "$DIR" ]; then refuse "cannot write to $DIR"; fi
held=()

alive() { [ -n "${1:-}" ] && kill -0 "$1" 2>/dev/null; }
owner_pid() { awk '{print $1}' "$1/owner" 2>/dev/null || true; }
older_than_a_minute() { [ -n "$(find "$1" -maxdepth 0 -mmin +1 2>/dev/null)" ]; }

# Is anything left of the run whose process group is $1? Zombies hold no memory
# and do not count. If ps fails, assume so.
run_alive() {
  local list
  [ -n "${1:-}" ] || return 1
  list=$(ps -axo pgid=,pid=,stat=,ppid= 2>/dev/null) || return 0
  awk -v g="$1" '$1 == g && $3 !~ /^Z/ { found = 1 } END { exit !found }' <<<"$list"
}

# Is $1 a slot this script made: a real folder of ours, holding nothing but the
# owner file we write and perhaps a child file?
ours() {
  local d="$1" entry
  if [ -L "$d" ] || ! [ -d "$d" ] || ! [ -O "$d" ]; then return 1; fi
  for entry in "$d"/* "$d"/.[!.]* "$d"/..?*; do
    if ! [ -e "$entry" ] && ! [ -L "$entry" ]; then continue; fi # an unmatched glob
    case "${entry##*/}" in owner | child) ;; *) return 1 ;; esac
    if [ -L "$entry" ] || ! [ -f "$entry" ]; then return 1; fi
  done
  grep -Eq '^[0-9]+ [0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}Z( |$)' "$d/owner" 2>/dev/null
}

# A slot is stale when its owner and the owner's whole run are both gone.
stale() {
  local d="$1" pid
  ours "$d" || return 1
  pid=$(owner_pid "$d")
  if [ -z "$pid" ] || alive "$pid" || run_alive "$(cat "$d/child" 2>/dev/null || true)"; then return 1; fi
  # Freed and taken again meanwhile? Then what we read is of two owners.
  [ "$(owner_pid "$d")" = "$pid" ]
}

# Remove slot $1, which must be ours. It is moved aside whole, so nobody sees half
# a slot, and then only our two files go: rmdir fails on anything else.
discard() {
  local t
  t=$(mktemp -d "$DIR/gone.XXXXXX") || return 1
  if mv "$1" "$t/slot"; then rm -f "$t/slot/child" "$t/slot/owner" && rmdir "$t/slot"; fi
  rmdir "$t"
}

# Remove $1 if it is stale, under a lock so two waiters that both saw it stale
# cannot remove a slot the other has just taken. The system drops the lock when
# this subshell ends, however it ends.
reclaim() (
  exec 9>>"$DIR/reclaim.lock" || exit 1
  perl -e 'open(LOCK, ">&=9") && flock(LOCK, 6) or exit 1' || exit 1
  stale "$1" && discard "$1"
)

# Put a complete slot at $1, in one step so that it never exists without its
# owner file. The rename fails if someone else's slot got there first.
place() {
  local t rc=1
  if [ -e "$1" ] || [ -L "$1" ]; then return 1; fi
  t=$(mktemp -d "$DIR/take.XXXXXX") || return 1
  if mkdir "$t/slot" && echo "$$ $(date -u +%FT%TZ) ${SPEC_SLOT_LABEL:-}" >"$t/slot/owner" &&
    perl -e 'rename($ARGV[0], $ARGV[1]) or exit 1' "$t/slot" "$1"; then
    rc=0
  else
    rm -f "$t/slot/owner"
    rmdir "$t/slot"
  fi
  rmdir "$t"
  return "$rc"
}

try_take() { # $1 = slot dir; succeeds if we now own it
  local d="$1"
  if place "$d" || { stale "$d" && reclaim "$d" && place "$d"; }; then
    held+=("$d")
    return 0
  fi
  # A slot released or taken while we looked can seem not to be ours, but it is
  # then gone or new.
  if ! ours "$d" && older_than_a_minute "$d"; then
    refuse "$d is not a slot this script made, so it is left alone; move it, or set SPEC_SLOT_DIR to another folder"
  fi
  return 1
}

release() {
  local d
  for d in "${held[@]:-}"; do
    [ -n "$d" ] || continue
    if ! ours "$d"; then
      echo "spec-slot: $d holds something this script did not write; left in place" >&2
    elif [ "$(owner_pid "$d")" = "$$" ]; then
      discard "$d" || true
    fi
  done
  held=()
}

# Take $places slots or none.
take_slots() {
  local i got=0
  for i in $(seq 1 "$N"); do
    if try_take "$DIR/slot$i"; then got=$((got + 1)); fi
    if [ "$got" = "$places" ]; then return 0; fi
  done
  release
  return 1
}

# Does a run that needs several places wait? Its marker counts for a minute.
# One that has lapsed is deleted: its owner died, or will write it again.
wide_waits() {
  find "$DIR" -maxdepth 1 -type f -name 'wide-[0-9]*' -mmin +1 -delete 2>/dev/null || true
  [ -n "$(find "$DIR" -maxdepth 1 -name 'wide-*' ! -mmin +1 2>/dev/null)" ]
}

status() {
  local i
  for i in $(seq 1 "$N"); do
    printf 'slot %s: %s\n' "$i" "$(cat "$DIR/slot$i/owner" 2>/dev/null || echo free)"
  done
  printf 'postgres lock: %s\n' "$(cat "$DIR/pg/owner" 2>/dev/null || echo free)"
}

usage="usage: spec-slot.sh run [--exclusive] [--places <n>] -- <command...> | status"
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
places=1
while :; do
  case "${1:-}" in
    --exclusive) excl=1 ;;
    --places)
      places="${2:-}"
      case "$places" in '' | *[!0-9]* | 0*) refuse "--places needs a positive integer, got '$places'" ;; esac
      shift
      ;;
    *) break ;;
  esac
  shift
done
if [ "$places" -gt "$N" ]; then places="$N"; fi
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

# Every way out goes through here. $! is the guard, set as soon as it exists;
# before that bash 3.2 calls it unbound.
child=""
collected=0
finish() {
  trap '' INT TERM
  rm -f "$DIR/wide-$$"
  set +u
  local guard="$!"
  set -u
  if [ -n "$guard" ]; then
    # Once collected, its pid may be another process's.
    if [ "$collected" = 0 ]; then
      kill "$guard" 2>/dev/null || true
      wait "$guard" 2>/dev/null || true
    fi
    child=$(cat "${held[0]}/child" 2>/dev/null || true)
  fi
  if run_alive "$child"; then
    echo "spec-slot: process group $child is still running; ${held[*]} ${pg_held[*]:-} stays taken until it is gone" >&2
    return
  fi
  release
  held=("${pg_held[@]:-}")
  release
}
pg_held=()
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

queued=0
wait_turn() { # $1 = what we wait for, $2 = seconds
  if [ "$queued" = 0 ]; then
    echo "spec-slot: $$ waits for $1 in $DIR" >&2
    queued=1
  fi
  sleep "$2"
  # With its folder gone, a run would wait for ever.
  if ! [ -d "$DIR" ]; then refuse "$DIR is gone"; fi
}

if [ "$excl" = 1 ]; then
  until try_take "$DIR/pg"; do wait_turn "the Postgres lock" "$POLL"; done
  pg_held=("${held[@]}")
  held=()
  queued=0
fi
if [ "$places" = 1 ]; then
  while wide_waits || ! take_slots; do wait_turn "one of $N slots" "$POLL"; done
else
  until take_slots; do
    touch "$DIR/wide-$$"
    # Half to one and a half polls, so that two such runs fall out of step.
    pause=$(perl -e 'printf "%.2f", $ARGV[0] * (0.5 + rand)' "$POLL")
    wait_turn "$places of $N slots" "$pause"
  done
  rm -f "$DIR/wide-$$"
fi

load() { # the one-minute load average, rounded down; empty if unknown
  LC_ALL=C uptime 2>/dev/null | sed -nE 's/.*load averages?: *([0-9]+).*/\1/p' || true
}
if [ "$LOAD_MAX" -gt 0 ]; then
  waiting=0
  end=$((SECONDS + LOAD_WAIT))
  while now=$(load) && [ -n "$now" ] && [ "$now" -ge "$LOAD_MAX" ]; do
    if [ "$SECONDS" -ge "$end" ]; then
      echo "spec-slot: warning: the load average is still $now after $LOAD_WAIT s, and the limit is $LOAD_MAX (SPEC_SLOT_LOAD_MAX). The run starts all the same; a timeout in it may be the machine's" >&2
      break
    fi
    if [ "$waiting" = 0 ]; then
      echo "spec-slot: $$ waits: the load average is $now, and the limit is $LOAD_MAX" >&2
      waiting=1
    fi
    sleep "$POLL"
  done
fi

if [ "$excl" = 1 ]; then held+=("${pg_held[@]}"); pg_held=(); fi
echo "spec-slot: $$ holds ${held[*]}" >&2
# Read now, not when the wait began: the folder may have moved on since.
if commit=$(git rev-parse HEAD 2>/dev/null) && top=$(git rev-parse --show-toplevel 2>/dev/null); then
  if [ -n "$(GIT_OPTIONAL_LOCKS=0 git status --porcelain 2>/dev/null)" ]; then commit="$commit with uncommitted changes"; fi
  echo "spec-slot: runs in $top at commit $commit" >&2
else
  echo "spec-slot: runs in $PWD, which has no git commit" >&2
fi

# The guard, described at the top. It runs in the background so a signal reaches
# the trap at once. The explicit <&0 keeps the command's stdin. The command waits
# for its group and the child files before it starts, so a slot is not reclaimed
# while it outlives a killed wrapper; and it gets SIGINT back, which a script's
# background command starts with ignored.
perl -e '
  use strict;
  use POSIX ();
  my ($owner, $limit, $grace, $n) = splice @ARGV, 0, 4;
  my @slots = splice @ARGV, 0, $n;
  my ($why, $ended) = ("", 0);
  $SIG{TERM} = sub { $why ||= "asked" };
  # Only when it ends, not when it is stopped or goes on.
  my $on_end = POSIX::SigAction->new(sub { $ended = 1 }, POSIX::SigSet->new, POSIX::SA_NOCLDSTOP());
  $on_end->safe(1); # or perl runs it in the middle of anything, and crashes
  POSIX::sigaction(POSIX::SIGCHLD(), $on_end);
  setpgrp(0, 0);
  pipe(my $go, my $tell) or die "spec-slot.sh: pipe: $!\n";
  my $pid = fork() // die "spec-slot.sh: fork: $!\n";
  if (!$pid) {
    $SIG{$_} = "DEFAULT" for qw(TERM CHLD INT);
    close $tell;
    <$go> or exit 1;
    close $go;
    exec { $ARGV[0] } @ARGV or do { warn "spec-slot.sh: $ARGV[0]: $!\n"; exit 127 };
  }
  # Never set $0 here: on macOS, ps would then show the environment to everyone.
  close $go;
  setpgrp($pid, $pid);
  if (getppid() == $owner) {
    for my $slot (@slots) {
      my $f;
      open($f, ">", "$slot/child") && print($f "$pid\n") && close($f) or die "spec-slot.sh: $slot/child: $!\n";
    }
    print $tell "go\n";
  }
  close $tell;

  my ($ran, $last) = (0, time);
  until ($ended || $why) {
    select(undef, undef, undef, 0.2);
    my $step = time - $last;
    $last += $step;
    $ran += $step if $step > 0 && $step < 60; # more is sleep, or a changed clock
    if (getppid() != $owner) { $why = "gone" }
    elsif ($limit && $ran >= $limit) { $why = "late" }
  }
  warn "spec-slot: the run passed its limit of $limit s (SPEC_SLOT_TIME_LIMIT); stopping it\n" if $why eq "late";

  # The command is not collected yet, so its number, and its group, are still its own.
  sub left {
    my @list = qx(ps -axo pgid=,pid=,stat= 2>/dev/null);
    return 1 if $? || !@list;
    return scalar grep { /^\s*$pid\s+\d+\s+[^Z\s]/ } @list;
  }
  for my $signal ("TERM", "KILL") {
    last if !left();
    kill("-$signal", $pid);
    my $end = time + $grace;
    select(undef, undef, undef, 0.2) while left() && time < $end;
  }
  exit 124 if $why eq "late";
  exit 143 if $why || waitpid($pid, POSIX::WNOHANG()) != $pid;
  exit($? & 127 ? 128 + ($? & 127) : $? >> 8);
' -- "$$" "$TIME_LIMIT" "$GRACE" "${#held[@]}" "${held[@]}" "$@" <&0 &
rc=0
# If the guard is killed, bash would print its whole program here.
wait "$!" 2>/dev/null || rc=$?
collected=1
exit "$rc"
