// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { ownerAlive } from "./pid_owner";

// Above Linux's and macOS's pid ceilings, so never a live process.
const DEAD_PID = 2 ** 30;
const unread = () => {
   throw new Error("the directory was read for another process's pid");
};

describe("ownerAlive", () => {
   it("keeps this process's own directory only when it is newer than the process", () => {
      expect(ownerAlive(process.pid, () => 2000, 1000)).toBe(true);
      expect(ownerAlive(process.pid, () => 500, 1000)).toBe(false);
   });

   it("decides another process's directory by its pid alone, never reading the directory", () => {
      expect(ownerAlive(process.ppid, unread, 1000)).toBe(true);
      expect(ownerAlive(DEAD_PID, unread, 1000)).toBe(false);
   });
});
