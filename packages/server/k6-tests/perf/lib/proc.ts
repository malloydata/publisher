// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What the operating system says about the server process. On Linux: private
// and file-backed memory apart, open files, threads and CPU, from /proc. On
// macOS: resident size and CPU from ps, and open files from lsof; its resident
// size never falls when memory is freed, so memory is judged on Linux only.

import { spawnSync } from "bun";
import { existsSync, readFileSync, readdirSync } from "fs";

export interface ProcSample {
   rssBytes?: number;
   /** Private (anonymous) memory. Linux only. */
   anonBytes?: number;
   /** Mapped files, DuckDB's library among them. Linux only. */
   fileBytes?: number;
   openFiles?: number;
   threads?: number;
   /** CPU seconds since the process started, all threads. */
   cpuS?: number;
}

const TICKS_PER_S = 100;

export function procSample(pid: number): ProcSample {
   if (existsSync(`/proc/${pid}/status`)) {
      const status = readFileSync(`/proc/${pid}/status`, "utf8");
      const field = (name: string): number | undefined => {
         const m = new RegExp(`^${name}:\\s+(\\d+)`, "m").exec(status);
         return m ? Number(m[1]) : undefined;
      };
      const bytes = (name: string): number | undefined => {
         const kib = field(name);
         return kib === undefined ? undefined : kib * 1024;
      };
      // The command name, in parentheses, may hold spaces: count from after it.
      const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
      const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
      return {
         rssBytes: bytes("VmRSS"),
         anonBytes: bytes("RssAnon"),
         fileBytes: bytes("RssFile"),
         openFiles: readdirSync(`/proc/${pid}/fd`).length,
         threads: field("Threads"),
         cpuS: (Number(fields[11]) + Number(fields[12])) / TICKS_PER_S,
      };
   }
   const ps = spawnSync(["ps", "-o", "rss=,time=", "-p", String(pid)])
      .stdout.toString()
      .trim()
      .split(/\s+/);
   if (ps.length < 2) return {};
   const lsof = spawnSync(["lsof", "-n", "-P", "-p", String(pid)])
      .stdout.toString()
      .trim();
   return {
      rssBytes: Number(ps[0]) * 1024,
      cpuS: ps[1]!.split(":").reduce((s, part) => s * 60 + Number(part), 0),
      openFiles: lsof ? lsof.split("\n").length - 1 : undefined,
   };
}

/**
 * A memory limit the kernel enforces on the server: a cgroup of its own, made
 * with sudo. Undefined where there is none to make (macOS, or no
 * passwordless sudo).
 */
export class MemoryLimit {
   private constructor(
      readonly bytes: number,
      private readonly dir: string,
   ) {}

   static create(bytes: number): MemoryLimit | undefined {
      if (
         process.platform !== "linux" ||
         !existsSync("/sys/fs/cgroup/cgroup.controllers")
      ) {
         return undefined;
      }
      const dir = `/sys/fs/cgroup/publisher-load-${process.pid}`;
      const made = spawnSync([
         "sudo",
         "-n",
         "sh",
         "-c",
         'mkdir -p "$1" && echo "$2" > "$1/memory.max" && echo 0 > "$1/memory.swap.max"',
         "sh",
         dir,
         String(bytes),
      ]);
      return made.exitCode === 0 ? new MemoryLimit(bytes, dir) : undefined;
   }

   /** Put before a command, runs it inside the limit under the same pid. */
   get wrap(): string[] {
      return [
         "sh",
         "-c",
         'sudo -n sh -c \'echo "$1" > "$2/cgroup.procs"\' sh "$$" "$0" && exec "$@"',
         this.dir,
      ];
   }

   /** Processes the kernel has killed here for want of memory. */
   kills(): number {
      const events = readFileSync(`${this.dir}/memory.events`, "utf8");
      return Number(/^oom_kill (\d+)/m.exec(events)?.[1] ?? 0);
   }

   /** Memory that cannot be dropped: not the page cache, which fills any limit. */
   unreclaimableBytes(): number {
      const stat = readFileSync(`${this.dir}/memory.stat`, "utf8");
      const of = (k: string): number =>
         Number(new RegExp(`^${k} (\\d+)`, "m").exec(stat)?.[1] ?? 0);
      return of("anon") + of("kernel") + of("shmem") - of("slab_reclaimable");
   }

   remove(): void {
      spawnSync(["sudo", "-n", "rmdir", this.dir]);
   }
}
