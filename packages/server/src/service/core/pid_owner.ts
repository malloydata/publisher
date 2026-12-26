// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a directory named for process `pid` is still that process's: a live
 * pid's, or, for this process's own pid, one newer than this process, since a
 * restarted container reuses pids. Pids are not shared across PID namespaces,
 * so a directory shared by two of them can be taken for a dead one's.
 */
export function ownerAlive(
   pid: number,
   mtimeMs: () => number,
   startedAtMs: number,
   ownPid: number = process.pid,
): boolean {
   if (pid === ownPid) return mtimeMs() >= startedAtMs;
   try {
      process.kill(pid, 0);
      return true;
   } catch (err) {
      // EPERM is a process this one may not signal.
      return (err as NodeJS.ErrnoException).code === "EPERM";
   }
}
