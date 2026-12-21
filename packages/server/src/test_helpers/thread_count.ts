// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { execFileSync } from "child_process";
import * as fs from "fs";

/** This process's OS thread count, or undefined where it cannot be read. */
export function threadCount(): number | undefined {
   if (process.platform === "linux") {
      const status = fs.readFileSync("/proc/self/status", "utf8");
      return Number(/^Threads:\s+(\d+)/m.exec(status)?.[1]);
   }
   if (process.platform === "darwin") {
      const out = execFileSync("ps", ["-M", "-p", String(process.pid)]);
      return out.toString().trim().split(/\r?\n/).length - 1;
   }
   return undefined;
}
