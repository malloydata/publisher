// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The Linux check before the 0.31.0 plan's M4: does a budget on loaded
// versions (packageLoad.loadedVersionsMaxBytes, D27) keep the process where the
// estimate says? fleet.ts's M0 probe measured what a version costs while a
// server fills up, on macOS. This measures, on the system it runs on:
//
//   steps     live heap and RSS per loaded version, bound and unbound; under
//             Node, also how close the heap comes to its ceiling
//   replace   RSS while versions are replaced at each budget, slowly and fast
//   unload    after unloading: does the runtime collect on its own, what does a
//             collection return, and do the process's RSS and the kernel's agree
//   governor  cross the memory governor's high-water mark with idle versions
//             loaded: does it unload more than it needs to
//   saved     versions loaded from a save; skipped until C2a writes one
//
// Run under Bun, in the Docker image or on a Linux machine; docs/load-test.md,
// "Checking the budget on Linux", has the commands. Before M4 there is no
// budget to set, so the script holds the number of loaded versions the budget
// would allow, and unloads with DELETE, which drains the same way.

import {
   cpSync,
   existsSync,
   mkdirSync,
   readFileSync,
   rmSync,
   writeFileSync,
} from "fs";
import path from "path";
import { loadedVersions, m0Manifest, m0Versions, slope } from "./lib/m0.ts";
import { promSum } from "./lib/sampler.ts";
import { descendants, startServer, type Server } from "./lib/server.ts";

const MIB = 2 ** 20;
const ENV = "m0";
const PKG = "pkg";
const SEED = 42;
/** Longer than RETIRED_CONNECTION_DRAIN_MS (30 s), which holds an unloaded version. */
const DRAIN_MS = 40_000;
const PROBE = path.join(import.meta.dir, "lib", "memory-probe.mjs");

const CHECKS = ["steps", "replace", "unload", "governor", "saved"] as const;
type Check = (typeof CHECKS)[number];
type Shape = "unbound" | "bound";

/** Per preset: M0's encoded size (compiled-model-size.ts), and the versions `steps` loads. */
const PRESETS: Record<string, { encodedMib: number; steps: number[] }> = {
   small: { encodedMib: 1.09, steps: [1, 10, 50, 100] },
   medium: { encodedMib: 8.12, steps: [1, 10, 30, 60] },
   large: { encodedMib: 41.2, steps: [1, 5, 10, 15] },
};

const USAGE = `usage: bun k6-tests/perf/loaded-version-memory.ts [options]

  --out DIR              results, logs, generated data and server roots (default k6-tests/results/loaded-version-memory)
  --checks a,b           ${CHECKS.join(",")} (default all)
  --presets a,b          ${Object.keys(PRESETS).join(",")} (default all)
  --shapes a,b           steps: unbound,bound (default both)
  --steps 1,10           steps: versions to load, instead of the preset's own
  --runtime bun|node     what runs the server (default bun); node must be on PATH, 24 or newer
  --budgets-mib a,b      replace, unload: budgets to hold (default 1024,512; unload uses the first)
  --factor N             estimate: live heap per encoded byte (default 2.4 on Bun, 3.5 on Node)
  --overhead-mib N       estimate: fixed cost per version (default 10)
  --minutes N            replace: replace for at least this long; unload: how long to watch (default 5)
  --turnovers N          replace: and at least until every version held has been replaced N times (default 2)
  --slow-s N --fast-s N  replace: seconds between replacements (default 10 and 2)
  --governor-minutes N   governor: how long to watch (default 20; a version must idle 5 minutes first)
  --governor-max-mib N   governor: memory.maxBytes (default: the versions cross 80% of it partway)
  --max-rss-mib N        load no further version past this RSS (default 85% of the cgroup's limit, else 6000)
  --port N               the server's; the next two are used too (default 4711)`;

const args = new Map<string, string>();
for (let i = 2; i < process.argv.length; i += 2) {
   const name = process.argv[i]!;
   const value = process.argv[i + 1];
   if (!USAGE.includes(`${name} `) || !name.startsWith("--") || !value) {
      console.error(USAGE);
      process.exit(2);
   }
   args.set(name.slice(2), value);
}
const num = (name: string, byDefault: number): number => {
   const n = Number(args.get(name) ?? byDefault);
   if (!Number.isFinite(n) || n <= 0)
      throw new Error(`--${name}: not a number`);
   return n;
};
const list = <T extends string>(name: string, all: readonly T[]): T[] =>
   (args.get(name)?.split(",") ?? [...all]).map((v) => {
      if (!all.includes(v as T)) throw new Error(`--${name}: unknown ${v}`);
      return v as T;
   });

const out = path.resolve(
   args.get("out") ??
      path.join(import.meta.dir, "..", "results", "loaded-version-memory"),
);
const checks = list("checks", CHECKS);
const presets = list("presets", Object.keys(PRESETS));
const shapes = list<Shape>("shapes", ["unbound", "bound"]);
const runtime = args.get("runtime") ?? "bun";
if (runtime !== "bun" && runtime !== "node")
   throw new Error("--runtime: bun or node");
const budgets = (args.get("budgets-mib") ?? "1024,512").split(",").map(Number);
const factor = num("factor", runtime === "node" ? 3.5 : 2.4);
const overheadMib = num("overhead-mib", 10);
const minutes = num("minutes", 5);
const turnovers = num("turnovers", 2);
const governorMinutes = num("governor-minutes", 20);
const port = num("port", 4711);
const cgroupFile = (name: string): string | undefined => {
   const file = `/sys/fs/cgroup/${name}`;
   return existsSync(file) ? readFileSync(file, "utf8").trim() : undefined;
};
const cgroupLimit = Number(cgroupFile("memory.max") ?? NaN); // "max" is NaN too
const maxRss =
   num("max-rss-mib", cgroupLimit > 0 ? (cgroupLimit * 0.85) / MIB : 6000) *
   MIB;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const mib = (bytes: number | undefined): string =>
   bytes === undefined ? "?" : (bytes / MIB).toFixed(0);
const median = (xs: number[]): number =>
   [...xs].sort((a, b) => a - b)[Math.floor(xs.length / 2)] ?? NaN;
/** What the plan's estimate, plus the fixed cost, gives one loaded version. */
const estimate = (preset: string): number =>
   (PRESETS[preset]!.encodedMib * factor + overheadMib) * MIB;

interface Probe {
   rssBytes: number;
   heapBytes: number;
   heapLimitBytes?: number;
}
interface Sample extends Probe {
   /** Seconds since the check started. `rssBytes` is the process's own reading, the governor's. */
   s: number;
   /** The kernel's: VmRSS of /proc/<pid>/status (ps where there is no /proc). */
   kernelRssBytes: number;
   cgroupBytes?: number;
   /** The heap gauge less the load workers' part: the main thread's, garbage included. */
   gaugeHeapBytes?: number;
   workerHeapBytes?: number;
   loaded: number;
}

/** A check that ran but could not reach what it measures: neither an answer nor a fault. */
class Unanswered extends Error {}

const results: Record<string, unknown>[] = [];
const save = (check: Check | "exit", data: Record<string, unknown>): void => {
   results.push({ check, ...data });
   writeFileSync(
      path.join(out, "loaded-version-memory.json"),
      JSON.stringify(
         {
            platform: `${process.platform}-${process.arch}`,
            runtime,
            cgroupLimitBytes: cgroupLimit > 0 ? cgroupLimit : null,
            factor,
            overheadMib,
            results,
         },
         null,
         2,
      ),
   );
};

let interrupted = false;
/** Once a signal has arrived nothing more may start; the handler ends the process. */
const parkIfInterrupted = async (): Promise<void> => {
   if (interrupted) await new Promise(() => {});
};
/** Killed itself, the script takes its server with it. SIGKILL cannot be caught. */
async function interrupt(exitCode: number): Promise<void> {
   if (interrupted) return;
   interrupted = true;
   console.log("\ninterrupted: stopping the server");
   // Listed again each time: a server may have been starting. The image has no
   // ps to list with; there the running server is asked by its own pid.
   const running = (): number[] =>
      [...new Set([...serverPids, ...descendants(process.pid)])].filter((pid) =>
         sendSignal(pid, 0),
      );
   for (let i = 0; running().length > 0; i++) {
      // SIGTERM once a second for 15 seconds, then SIGKILL.
      if (i % 10 === 0) {
         for (const pid of running()) {
            sendSignal(pid, i < 150 ? "SIGTERM" : "SIGKILL");
         }
      }
      await sleep(100);
   }
   process.exit(exitCode);
}
/** The servers started and not yet stopped. */
const serverPids = new Set<number>();
/** Whether the process was there to be signalled; 0 only asks. */
function sendSignal(pid: number, signal: NodeJS.Signals | 0): boolean {
   try {
      process.kill(pid, signal);
      return true;
   } catch {
      return false;
   }
}
process.on("SIGHUP", () => void interrupt(129));
process.on("SIGINT", () => void interrupt(130));
process.on("SIGTERM", () => void interrupt(143));

/** The server under measurement, over one package's published versions. */
class Subject {
   private server?: Server;
   private stopping = false;
   private startedAt = Date.now();
   private last?: Sample;

   constructor(
      readonly name: string,
      private readonly root: string,
      private readonly config: string,
      private readonly source: string,
   ) {}

   private get url(): string {
      return `${this.server!.baseUrl}/api/v0/environments/${ENV}/packages/${PKG}`;
   }

   async start(init: boolean, env: Record<string, string> = {}): Promise<void> {
      await parkIfInterrupted();
      this.stopping = false;
      this.startedAt = Date.now();
      const log = path.join(out, `${this.name}.${Date.now()}.server.log`);
      const server = await startServer({
         server: { kind: "local" },
         runtime:
            runtime === "node"
               ? ["node", "--expose-gc", "--import", PROBE]
               : ["bun", "run"],
         serverRoot: this.root,
         configPath: this.config,
         port,
         mcpPort: port + 1,
         logFile: log,
         init,
         env: {
            PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
            M0_PROBE_PORT: String(port + 2),
            // `bun run` reads a preload given as a separate word as its script.
            ...(runtime === "bun" ? { BUN_OPTIONS: `--preload=${PROBE}` } : {}),
            ...env,
         },
      });
      this.server = server;
      const { pid } = server.proc;
      serverPids.add(pid);
      // A server killed by a signal logs nothing, so its end is recorded here.
      void server.proc.exited.then((code) => {
         serverPids.delete(pid);
         if (this.stopping || interrupted) return;
         const end = {
            at: new Date().toISOString(),
            code,
            signal: server.proc.signalCode,
            cgroupEvents: cgroupFile("memory.events"),
            last: this.last,
            log,
         };
         console.log(`  SERVER EXITED ON ITS OWN ${JSON.stringify(end)}`);
         save("exit", { server: this.name, ...end });
      });
   }

   async stop(): Promise<void> {
      this.stopping = true;
      await this.server?.stop();
      this.server = undefined;
   }

   async send(
      what: string,
      url: string,
      method = "GET",
      body?: unknown,
   ): Promise<string> {
      const res = await fetch(url, {
         method,
         ...(body
            ? {
                 headers: { "content-type": "application/json" },
                 body: JSON.stringify(body),
              }
            : {}),
      });
      const text = await res.text();
      if (!res.ok)
         throw new Error(`${what}: ${res.status} ${text.slice(0, 200)}`);
      return text;
   }

   publish(location: string): Promise<string> {
      const url = this.url.slice(0, this.url.lastIndexOf("/"));
      return this.send(`publish ${location}`, url, "POST", {
         name: PKG,
         location,
      });
   }

   async bind(
      k: number,
      tables: Parameters<typeof m0Manifest>[1],
   ): Promise<void> {
      const id = `1.0.${k}`;
      const plan = await this.send(
         `plan ${id}`,
         `${this.url}/build-plan?versionId=${id}`,
      );
      const file = path.join(out, "manifests", `${this.name}-${k}.json`);
      mkdirSync(path.dirname(file), { recursive: true });
      writeFileSync(file, JSON.stringify(m0Manifest(JSON.parse(plan), tables)));
      await this.send(
         `bind ${id}`,
         `${this.url}/versions/${id}/manifest`,
         "PUT",
         {
            manifestLocation: file,
         },
      );
   }

   /** Load version k with a query. */
   load(k: number): Promise<string> {
      const versionId = `1.0.${k}`;
      return this.send(
         `query ${versionId}`,
         `${this.url}/models/index.malloy/query`,
         "POST",
         {
            query: `run: ${this.source} -> kpis`,
            versionId,
            compactJson: true,
         },
      );
   }

   /** The rollup of a bound version must be answered from its table. */
   async checkBound(k: number, rollup: string): Promise<void> {
      const text = await this.send(
         "bound query",
         `${this.url}/models/index.malloy/query`,
         "POST",
         {
            query: `run: ${rollup} -> { select: * }`,
            versionId: `1.0.${k}`,
            compactJson: true,
         },
      );
      const { servedFrom } = JSON.parse(text) as { servedFrom?: unknown };
      if (servedFrom !== "database") {
         throw new Error(
            `1.0.${k} is not bound: servedFrom ${String(servedFrom)}`,
         );
      }
   }

   remove(k: number): Promise<string> {
      return this.send(
         `delete 1.0.${k}`,
         `${this.url}/versions/1.0.${k}`,
         "DELETE",
      );
   }

   kernelRss(): number {
      const pid = this.server!.proc.pid;
      const status = `/proc/${pid}/status`;
      const kib = existsSync(status)
         ? /^VmRSS:\s+(\d+)/m.exec(readFileSync(status, "utf8"))?.[1]
         : Bun.spawnSync([
              "ps",
              "-o",
              "rss=",
              "-p",
              String(pid),
           ]).stdout.toString();
      return Number(kib) * 1024;
   }

   async metrics(): Promise<string> {
      return this.send("metrics", `${this.server!.baseUrl}/metrics`);
   }

   async sample(collect = false): Promise<Sample> {
      const text = await this.metrics();
      const status = await this.send(
         "status",
         `${this.server!.baseUrl}/api/v0/status`,
      );
      const probe = JSON.parse(
         await this.send(
            "probe",
            `http://127.0.0.1:${port + 2}/${collect ? "gc" : "nogc"}`,
         ),
      ) as Probe;
      const heap = promSum(text, "publisher_heap_used_bytes");
      const workers = promSum(text, "publisher_load_worker_heap_used_bytes");
      const cgroup = cgroupFile("memory.current");
      this.last = {
         s: Math.round((Date.now() - this.startedAt) / 1000),
         ...probe,
         kernelRssBytes: this.kernelRss(),
         ...(cgroup ? { cgroupBytes: Number(cgroup) } : {}),
         gaugeHeapBytes: heap === undefined ? undefined : heap - (workers ?? 0),
         workerHeapBytes: workers,
         loaded: loadedVersions(JSON.parse(status), ENV, PKG),
      };
      return this.last;
   }

   /** Sample every `everyMs` for `ms`, without collecting. */
   async watch(ms: number, everyMs = 10_000): Promise<Sample[]> {
      const samples: Sample[] = [];
      for (const end = Date.now() + ms; Date.now() < end; ) {
         await sleep(everyMs);
         samples.push(await this.sample());
      }
      return samples;
   }
}

const line = (what: string, p: Sample): void =>
   console.log(
      `  ${what}: ${p.loaded} loaded, RSS ${mib(p.kernelRssBytes)} MiB (process says ${mib(p.rssBytes)}), heap ${mib(p.heapBytes)}, workers ${mib(p.workerHeapBytes)}`,
   );

/**
 * Publish `count` versions of a preset once, keep that server root, and hand
 * back a fresh copy of it: the checks delete versions. The server records its
 * root's path, so the copy always sits in the same place.
 */
async function subject(
   preset: string,
   shape: Shape,
   count: number,
): Promise<Subject> {
   const v = await m0Versions(
      path.join(out, "data"),
      preset,
      shape,
      count,
      SEED,
   );
   const name = `${preset}-${shape}`;
   const root = path.join(out, "roots", name);
   const kept = `${root}.published`;
   const progress = `${root}.progress`;
   const config = `${root}.config.json`;
   mkdirSync(path.dirname(root), { recursive: true });
   writeFileSync(
      config,
      JSON.stringify({
         frozenConfig: false,
         environments: [
            {
               name: ENV,
               packages: [{ name: PKG, location: v.dirs[0] }],
               connections: v.connections,
            },
         ],
      }),
   );
   const s = new Subject(name, root, config, v.source);
   const done = existsSync(progress)
      ? Number(readFileSync(progress, "utf8"))
      : 0;
   rmSync(root, { recursive: true, force: true });
   if (done > 0)
      cpSync(kept, root, { recursive: true, verbatimSymlinks: true });
   else mkdirSync(root, { recursive: true });
   if (done < count) {
      console.log(`  publishing ${name} versions ${done + 1} to ${count}`);
      await s.start(done === 0);
      try {
         for (let k = done + 1; k <= count; k++) {
            if (k > 1) await s.publish(v.dirs[k - 1]!);
            if (shape === "bound") await s.bind(k, v.tables);
            // A publish leaves its version loaded; a restart drops them.
            if (s.kernelRss() > maxRss / 2) {
               await s.stop();
               await s.start(false);
            }
         }
         if (shape === "bound") await s.checkBound(count, v.tables[0]!.source);
      } finally {
         await s.stop();
      }
      rmSync(progress, { force: true });
      rmSync(kept, { recursive: true, force: true });
      cpSync(root, kept, { recursive: true, verbatimSymlinks: true });
      writeFileSync(progress, String(count));
   }
   return s;
}

/** Load versions from..to, stopping short at the RSS limit; the last one loaded. */
async function fill(s: Subject, from: number, to: number): Promise<number> {
   for (let k = from; k <= to; k++) {
      if (s.kernelRss() > maxRss) {
         console.log(`  stopped at ${k - 1} versions: RSS over --max-rss-mib`);
         return k - 1;
      }
      await s.load(k);
   }
   return to;
}

async function steps(preset: string, shape: Shape): Promise<void> {
   const at =
      args.get("steps")?.split(",").map(Number) ?? PRESETS[preset]!.steps;
   const s = await subject(preset, shape, at.at(-1)!);
   await s.start(false);
   try {
      const points: { before: Sample; after: Sample }[] = [];
      const take = async (): Promise<void> => {
         await sleep(1000);
         points.push({ before: await s.sample(), after: await s.sample(true) });
         line("collected", points.at(-1)!.after);
      };
      await take();
      let loaded = 0;
      for (const step of at) {
         const reached = await fill(s, loaded + 1, step);
         if (reached > loaded) await take();
         loaded = reached;
         if (reached < step) break;
      }
      // Without the point before any load: the first load warms the server up
      // once, which is no part of what one more version costs.
      const warm = points.slice(1);
      const per = (read: (p: (typeof points)[number]) => number) =>
         slope(
            warm.map((p) => p.after.loaded),
            warm.map(read),
         );
      const heap = per((p) => p.after.heapBytes);
      const rss = per((p) => p.before.kernelRssBytes);
      const encoded = PRESETS[preset]!.encodedMib * MIB;
      const limit = points.at(-1)!.after.heapLimitBytes;
      const top = Math.max(...points.map((p) => p.before.heapBytes));
      console.log(
         `  per version: live heap ${((heap ?? NaN) / MIB).toFixed(1)} MiB (${((heap ?? NaN) / encoded).toFixed(2)} x encoded), RSS ${((rss ?? NaN) / MIB).toFixed(1)} MiB, so ${(((rss ?? NaN) - (heap ?? NaN)) / MIB).toFixed(1)} MiB beside the heap` +
            (limit
               ? `; heap reached ${((100 * top) / limit).toFixed(0)}% of its ${mib(limit)} MiB ceiling`
               : ""),
      );
      save("steps", {
         preset,
         shape,
         heapPerVersion: heap,
         rssPerVersion: rss,
         factor: heap && heap / encoded,
         points,
      });
      if (heap === undefined) {
         throw new Unanswered("a cost per version needs two steps to compare");
      }
   } finally {
      await s.stop();
   }
}

async function replace(
   preset: string,
   budgetMib: number,
   pace: "slow" | "fast",
): Promise<void> {
   const everyMs = num(`${pace}-s`, pace === "slow" ? 10 : 2) * 1000;
   const held = Math.max(1, Math.floor((budgetMib * MIB) / estimate(preset)));
   const most = Math.ceil(
      Math.max((minutes * 60_000) / everyMs, turnovers * held),
   );
   const s = await subject(preset, "unbound", held + most + 1);
   await s.start(false);
   try {
      const start = await s.sample();
      line("start", start);
      const filled = await fill(s, 1, held);
      const full = await s.sample();
      line("full", full);
      const samples: Sample[] = [];
      let k = filled;
      const began = Date.now();
      let sampled = began;
      const enough = (): boolean =>
         k - filled >= turnovers * filled &&
         Date.now() - began >= minutes * 60_000;
      while (k - filled < most && !enough() && s.kernelRss() <= maxRss) {
         const t = Date.now();
         k++;
         await s.load(k);
         await s.remove(k - filled);
         if (Date.now() - sampled >= 10_000) {
            sampled = Date.now();
            samples.push(await s.sample());
         }
         await sleep(Math.max(0, everyMs - (Date.now() - t)));
      }
      samples.push(await s.sample());
      const rss = samples.map((p) => p.kernelRssBytes);
      const lastHalf = samples.slice(Math.floor(samples.length / 2));
      const perSecond = slope(
         lastHalf.map((p) => p.s),
         lastHalf.map((p) => p.kernelRssBytes),
      );
      const perMinute = perSecond === undefined ? undefined : perSecond * 60;
      const settled = median(rss.slice(Math.floor((rss.length * 3) / 4)));
      const drained = (await s.watch(DRAIN_MS, DRAIN_MS))[0]!;
      const collected = await s.sample(true);
      line("after the last, drained and collected", collected);
      console.log(
         `  ${budgetMib} MiB held ${filled} ${preset}, ${k - filled} replaced (${pace}, ${((k - filled) / filled).toFixed(1)} turnovers): RSS ${mib(settled)} MiB over the last quarter, peak ${mib(Math.max(...rss))}, ${mib(settled - start.kernelRssBytes)} over the start; ${perMinute === undefined ? "too few samples for a rate" : `${mib(perMinute)} MiB a minute over the last half`}`,
      );
      save("replace", {
         preset,
         budgetMib,
         pace,
         everyMs,
         held: filled,
         replaced: k - filled,
         turnovers: (k - filled) / filled,
         settledRssBytes: settled,
         rssPerMinute: perMinute,
         start,
         full,
         samples,
         drained,
         collected,
      });
      if (filled < held || k - filled < turnovers * filled) {
         throw new Unanswered(
            `RSS passed --max-rss-mib with ${filled} of ${held} versions held and ${k - filled} replaced, so where it settles is not known`,
         );
      }
   } finally {
      await s.stop();
   }
}

async function unload(preset: string): Promise<void> {
   const held = Math.max(2, Math.floor((budgets[0]! * MIB) / estimate(preset)));
   // One more is published: `latest` is loaded at start and stays.
   const s = await subject(preset, "unbound", held + 1);
   await s.start(false);
   try {
      const start = await s.sample();
      const filled = await fill(s, 1, held);
      const full = await s.sample();
      line("full", full);
      for (let k = 1; k <= filled; k++) await s.remove(k);
      // Sampled throughout, so a collection late in the wait is seen too.
      const draining = await s.watch(DRAIN_MS, 2000);
      const drained = draining.at(-1)!;
      line("unloaded and drained", drained);
      const idle = await s.watch(minutes * 60_000);
      line(`${minutes} minutes later, no collection forced`, idle.at(-1)!);
      const collected = await s.sample(true);
      line("collected", collected);
      const after = await s.watch(minutes * 60_000);
      line(`${minutes} minutes later`, after.at(-1)!);
      // The versions are gone once less than half their live heap is held. A
      // collection early in the drain returns only what loading left behind,
      // so a mere fall in the heap does not show it.
      const half =
         collected.heapBytes +
         (filled * PRESETS[preset]!.encodedMib * factor * MIB) / 2;
      const own = [...draining, ...idle].find((p) => p.heapBytes < half);
      const apart = Math.max(
         ...[full, drained, ...idle, collected, ...after].map(
            (p) => Math.abs(p.rssBytes - p.kernelRssBytes) / p.kernelRssBytes,
         ),
      );
      console.log(
         `  the runtime ${own ? `collected the versions on its own, ${own.s - full.s} s after the last load` : "did not collect the versions on its own"}; the two RSS readings differ by at most ${(apart * 100).toFixed(0)}%`,
      );
      save("unload", {
         preset,
         held: filled,
         collectedOnItsOwnAfterS: own ? own.s - full.s : null,
         rssReadingsApart: apart,
         start,
         full,
         draining,
         idle,
         collected,
         after,
      });
      if (full.heapBytes < half) {
         throw new Unanswered(
            "the versions held too little heap to tell whether the runtime collected them",
         );
      }
   } finally {
      await s.stop();
   }
}

async function governor(preset: string): Promise<void> {
   const count = Math.max(
      4,
      Math.floor((budgets[0]! * MIB) / estimate(preset)),
   );
   const s = await subject(preset, "unbound", count + 1);
   await s.start(false);
   const idle = await s.sample();
   await s.stop();
   // A limit whose high-water mark (80%) the versions cross partway.
   const max = args.has("governor-max-mib")
      ? num("governor-max-mib", 0) * MIB
      : Math.round((idle.rssBytes + 0.6 * count * estimate(preset)) / 0.8);
   await s.start(false, { PUBLISHER_MEMORY_MAX_BYTES: String(max) });
   try {
      const pressed = async () =>
         promSum(await s.metrics(), "publisher_memory_backpressure_active") ===
         1;
      let k = 0;
      while (k < count && !(await pressed()) && s.kernelRss() <= maxRss) {
         k++;
         // Back-pressure may set in between the check and the load.
         try {
            await s.load(k);
         } catch (error) {
            if (await pressed()) break;
            throw error;
         }
      }
      // The governor samples every few seconds.
      for (let i = 0; i < 15 && !(await pressed()); i++) await sleep(1000);
      const low = promSum(
         await s.metrics(),
         "publisher_memory_low_water_bytes",
      )!;
      const crossed = await pressed();
      const at = await s.sample();
      line(crossed ? "back-pressure on" : "back-pressure never set in", at);
      if (!crossed) {
         save("governor", { preset, maxBytes: max, crossed, at });
         throw new Unanswered(
            `back-pressure never set in with ${k} versions asked for and memory.maxBytes at ${mib(max)} MiB; lower --governor-max-mib`,
         );
      }
      const samples: (Sample & { backpressure: boolean })[] = [];
      for (
         const end = Date.now() + governorMinutes * 60_000;
         Date.now() < end;

      ) {
         await sleep(5000);
         samples.push({ ...(await s.sample()), backpressure: await pressed() });
      }
      const last = samples.at(-1)!;
      line(`${governorMinutes} minutes later`, last);
      const collected = await s.sample(true);
      line("collected", collected);
      const unloaded = at.loaded - last.loaded;
      const needed = Math.max(
         0,
         Math.ceil((at.rssBytes - low) / estimate(preset)),
      );
      const cleared = samples.find((p) => !p.backpressure);
      console.log(
         `  unloaded ${unloaded}, ${needed} needed by the estimate to reach the low-water mark (${mib(low)} MiB); back-pressure ${cleared ? `cleared after ${cleared.s - at.s} s` : "never cleared"}`,
      );
      save("governor", {
         preset,
         maxBytes: max,
         lowWaterBytes: low,
         crossed,
         unloaded,
         needed,
         clearedAfterS: cleared && cleared.s - at.s,
         at,
         samples,
         collected,
      });
   } finally {
      await s.stop();
   }
}

mkdirSync(out, { recursive: true });
let failed = 0;
let unanswered = 0;
const run = async (
   what: string,
   check: Check,
   f: () => Promise<void>,
): Promise<void> => {
   if (!checks.includes(check)) return;
   console.log(`\n== ${what}`);
   try {
      await f();
   } catch (error) {
      await parkIfInterrupted();
      const message = error instanceof Error ? error.message : String(error);
      if (error instanceof Unanswered) {
         unanswered++;
         console.log(`  NOT ANSWERED: ${message}`);
         save(check, { what, unanswered: message });
         return;
      }
      failed++;
      console.log(`  FAILED: ${message}`);
      save(check, { what, failed: message });
   }
};
console.log(
   `${process.platform}-${process.arch}, server under ${runtime}, ${cgroupLimit > 0 ? `cgroup limit ${mib(cgroupLimit)} MiB` : "no cgroup limit"}, RSS limit ${mib(maxRss)} MiB`,
);
for (const preset of presets) {
   for (const shape of shapes) {
      await run(`steps: ${preset}, ${shape}`, "steps", () =>
         steps(preset, shape),
      );
   }
   for (const budget of budgets) {
      for (const pace of ["slow", "fast"] as const) {
         await run(
            `replace: ${preset} at ${budget} MiB, ${pace}`,
            "replace",
            () => replace(preset, budget, pace),
         );
      }
   }
   await run(`unload: ${preset}`, "unload", () => unload(preset));
   await run(`governor: ${preset}`, "governor", () => governor(preset));
}
await run("saved", "saved", async () => {
   console.log("  SKIPPED: nothing writes a saved compiled model yet (C2a)");
   save("saved", { skipped: "C2a does not exist" });
});
console.log(
   `\n${failed} check(s) failed, ${unanswered} not answered; results in ${path.join(out, "loaded-version-memory.json")}`,
);
process.exit(failed + unanswered > 0 ? 1 : 0);
