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

/** What Linux's /proc/<pid>/status and /proc/<pid>/stat say. */
export function parseProc(status: string, stat: string): ProcSample {
   const field = (name: string): number | undefined => {
      const m = new RegExp(`^${name}:\\s+(\\d+)`, "m").exec(status);
      return m ? Number(m[1]) : undefined;
   };
   const bytes = (name: string): number | undefined => {
      const kib = field(name);
      return kib === undefined ? undefined : kib * 1024;
   };
   // The command name, in parentheses, may hold spaces: count from after it.
   const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
   return {
      rssBytes: bytes("VmRSS"),
      anonBytes: bytes("RssAnon"),
      fileBytes: bytes("RssFile"),
      threads: field("Threads"),
      cpuS: (Number(fields[11]) + Number(fields[12])) / TICKS_PER_S,
   };
}

export function procSample(pid: number): ProcSample {
   if (existsSync(`/proc/${pid}/status`)) {
      const read = (f: string): string =>
         readFileSync(`/proc/${pid}/${f}`, "utf8");
      return {
         ...parseProc(read("status"), read("stat")),
         openFiles: readdirSync(`/proc/${pid}/fd`).length,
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
