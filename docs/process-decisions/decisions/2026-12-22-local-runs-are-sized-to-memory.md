---
date: 2026-12-22
---

2026-12-22: local spec runs are sized to memory, not to a fixed count. A machine shared by parallel
agents ran out of memory and rebooted: 198 bun processes held 39 GiB beside a 24 GiB Docker VM, on
48 GiB, with the spec queue at its default of 6 slots. A slot limits runs, not processes, and one
run starts many. `scripts/dev/spec-slot.sh` now takes its default from total memory less Docker's
VM, and no suite or load loop runs outside it. The reboot also wiped the scratchpad: committed work
survived in the clone, while uncommitted work and unposted reviews did not. So agents commit early,
post a review once it is written, and record worktree heads before any `git worktree prune`. Reopen
if the queue still exhausts memory, or leaves most of it idle while runs wait (Kyle).
