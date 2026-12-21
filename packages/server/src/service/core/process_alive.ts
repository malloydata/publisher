// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Whether a process with `pid` exists; EPERM is one this process may not signal. */
export function processAlive(pid: number): boolean {
   try {
      process.kill(pid, 0);
      return true;
   } catch (err) {
      return (err as NodeJS.ErrnoException).code === "EPERM";
   }
}
