// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// CPU per thread, memory and main-thread stalls of one server, once a second, as JSON lines.
// A process of its own, so that the load generator's work never delays a sample.
//
//   bun sampler.ts --pid N --out FILE [--url http://127.0.0.1:4700] [--cgroup 1] [--metrics-every 5] [--probe-ms 50]
//
// Linux: per thread from /proc/<pid>/task (nanoseconds from schedstat where readable), the whole
// container from its cgroup. macOS: from ps, for trying the scripts only.
// A row covers the second that ends at its "t". "cpu" is seconds of CPU since the last row; what
// threads that ended used, and the kernel's part, is in "cpu" and in no thread.
import { spawnSync } from "bun";
import { appendFileSync, existsSync, readFileSync, writeFileSync } from "fs";
import { threads } from "./threads.ts";

const arg = (name: string, fallback = ""): string => {
   const i = process.argv.indexOf(`--${name}`);
   return i < 0 ? fallback : process.argv[i + 1]!;
};
const pid = Number(arg("pid"));
const out = arg("out");
const url = arg("url");
const every = Number(arg("metrics-every", "5"));
const probeMs = Number(arg("probe-ms", "50"));
const linux = process.platform === "linux";
const read = (f: string): string => readFileSync(f, "utf8");

const cgroup =
   linux && arg("cgroup")
      ? "/sys/fs/cgroup" + read(`/proc/${pid}/cgroup`).trim().split("::")[1]
      : undefined;
const field = (text: string, name: string): number =>
   Number(new RegExp(`^${name} (\\d+)`, "m").exec(text)?.[1] ?? NaN);

/** CPU seconds of everything, threads that ended included. */
function total(now: Map<string, { cpu: number }>): number {
   if (cgroup) return field(read(`${cgroup}/cpu.stat`), "usage_usec") / 1e6;
   if (linux) {
      const stat = read(`/proc/${pid}/stat`);
      const f = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
      return (Number(f[11]) + Number(f[12])) / 100;
   }
   return [...now.values()].reduce((s, t) => s + t.cpu, 0);
}

const MIB = 2 ** 20;
function memory(): Record<string, number> {
   if (!linux)
      return {
         rss:
            Number(
               spawnSync([
                  "ps",
                  "-o",
                  "rss=",
                  "-p",
                  String(pid),
               ]).stdout.toString(),
            ) / 1024,
      };
   const status = read(`/proc/${pid}/status`);
   const kib = (k: string): number =>
      Number(new RegExp(`^${k}:\\s+(\\d+)`, "m").exec(status)?.[1]) / 1024;
   const m: Record<string, number> = {
      rss: kib("VmRSS"),
      anon: kib("RssAnon"),
   };
   if (cgroup) {
      const s = read(`${cgroup}/memory.stat`);
      // What the kernel could not take back: the page cache fills any limit.
      m.held =
         (field(s, "anon") +
            field(s, "kernel") +
            field(s, "shmem") -
            field(s, "slab_reclaimable")) /
         MIB;
      m.oom = field(read(`${cgroup}/memory.events`), "oom_kill");
   }
   return m;
}

const WANTED: Record<string, string> = {
   malloy_package_load_duration_count: "loads",
   malloy_package_load_compile_duration_count: "compiles",
   publisher_event_loop_lag_max_ms: "lagMax",
   publisher_heap_used_bytes: "heap",
   publisher_load_worker_heap_used_bytes: "workerHeap",
   publisher_memory_backpressure_active: "refusing",
   publisher_query_admission_rejections_total: "rejections",
};
let metrics: Record<string, number> | undefined;
async function scrape(): Promise<void> {
   const sums: Record<string, number> = {};
   const text = await (
      await fetch(`${url}/metrics`, { signal: AbortSignal.timeout(4000) })
   ).text();
   for (const line of text.split("\n")) {
      const name = /^[a-z_]+/.exec(line)?.[0] ?? "";
      const as = WANTED[name];
      // The value follows the labels; a timestamp may follow the value.
      const value = Number(
         line
            .slice(
               line.lastIndexOf("}") > 0
                  ? line.lastIndexOf("}") + 1
                  : name.length,
            )
            .trim()
            .split(" ")[0],
      );
      if (as && Number.isFinite(value)) sums[as] = (sums[as] ?? 0) + value;
   }
   metrics = sums;
}

// A main thread that is busy answers nothing: the longest answer to the cheapest request is its longest stall.
let stall = 0;
let probes = 0;
let asked = 0;
if (url && probeMs > 0) {
   void (async () => {
      for (;;) {
         asked = performance.now();
         try {
            await (await fetch(`${url}/health/liveness`)).text();
            stall = Math.max(stall, performance.now() - asked);
            probes++;
         } catch {
            // Not listening yet, or no longer.
         }
         const took = performance.now() - asked;
         asked = 0;
         await Bun.sleep(Math.max(1, probeMs - took));
      }
   })();
}

writeFileSync(out, "");
let before = threads(pid);
let cpuBefore = total(before);
let last = performance.now();
let late = 0;
process.on("SIGTERM", () => process.exit(0));
for (let n = 1; existsSync(`/proc/${pid}`) || !linux; n++) {
   const due = last + 1000;
   await Bun.sleep(Math.max(0, due - performance.now()));
   const now = performance.now();
   late = now - due;
   try {
      const after = threads(pid);
      if (after.size === 0) break;
      const cpu = total(after);
      const by: Record<string, number> = {};
      for (const [id, t] of after) {
         const used = t.cpu - (before.get(id)?.cpu ?? 0);
         if (used > 0.0005)
            by[`${t.name}#${id.split("/")[0]}`] = Math.round(used * 1e4) / 1e4;
      }
      // A stall that has not ended yet counts for the second it is in, too.
      const open = asked ? now - asked : 0;
      const row = {
         t: Date.now(),
         s: (now - last) / 1000,
         cpu: cpu - cpuBefore,
         by,
         threads: after.size,
         ...memory(),
         stall: Math.max(stall, open > probeMs * 2 ? open : 0),
         probes,
         ...(metrics ? { m: metrics } : {}),
         ...(late > 100 ? { late } : {}),
      };
      appendFileSync(out, JSON.stringify(row) + "\n");
      before = after;
      cpuBefore = cpu;
      stall = 0;
      probes = 0;
      metrics = undefined;
   } catch {
      break; // The server ended.
   }
   last = now;
   if (url && every > 0 && n % every === 0)
      void scrape().catch(() => undefined);
}
process.exit(0);
