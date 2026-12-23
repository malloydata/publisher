// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The client side of the duckdb and storage scenarios: requests whose answers
// are compared by value, closed-loop load, memory samples, and the checks a
// report prints. Under Bun, not k6: a phase starts on what the last one
// measured, and every answer is held against lib/answers.ts.

import {
   difference,
   readTag,
   total,
   type Answer,
   type Row,
} from "./answers.ts";
import { procSample, type ProcSample } from "./proc.ts";
import { promSum } from "./sampler.ts";
import type { Server } from "./server.ts";

export const sleep = (ms: number): Promise<void> =>
   new Promise((r) => setTimeout(r, ms));

export const MIB = 2 ** 20;

// ── Checks ────────────────────────────────────────────────────────────────

/**
 * `known fault`: fails today, with a fix on its way; never counted as a pass.
 * `pending`: needs work that has not landed; the detail names it.
 * `not judged`: this run or this machine cannot answer it.
 */
export type Outcome =
   | "holds"
   | "FAILS"
   | "known fault"
   | "reported"
   | "not judged"
   | "pending";

export interface Check {
   scenario: "duckdb" | "storage";
   id: string;
   claim: string;
   outcome: Outcome;
   detail: string;
   /** Figures by name; compare.ts puts the two builds' side by side. */
   figures: Record<string, number>;
}

/** Bars against the baseline, by the start of a figure's name: new/old at most this. */
export const BASELINE_BARS: ReadonlyArray<
   readonly [prefix: string, bar: number]
> = [
   ["D1 private MiB per sandbox", 1.25],
   ["D2 p95 ms", 1.25],
   ["D4 p95 ms", 1.25],
   ["S1 ready ms", 1.25],
   ["S1 CPU s to ready", 1.25],
];

export class Checks {
   readonly list: Check[] = [];
   constructor(private readonly scenario: Check["scenario"]) {}

   add(
      id: string,
      claim: string,
      outcome: Outcome | boolean,
      detail: string,
      figures: Record<string, number | undefined> = {},
   ): void {
      const check: Check = {
         scenario: this.scenario,
         id,
         claim,
         outcome:
            outcome === true ? "holds" : outcome === false ? "FAILS" : outcome,
         detail,
         figures: Object.fromEntries(
            Object.entries(figures).filter(
               (f): f is [string, number] =>
                  f[1] !== undefined && Number.isFinite(f[1]),
            ),
         ),
      };
      this.list.push(check);
      console.log(`[fleet]   ${id} ${check.outcome}: ${claim}: ${detail}`);
   }

   pending(id: string, claim: string, waitsFor: string): void {
      this.add(id, claim, "pending", `waits for ${waitsFor}`);
   }

   /** Run one phase; one that throws is a failure of that phase, not the end of the run. */
   async phase(id: string, run: () => Promise<void>): Promise<void> {
      const t0 = Date.now();
      console.log(`[fleet] ${id}`);
      try {
         await run();
      } catch (err) {
         this.add(
            id,
            "the phase runs to its end",
            false,
            err instanceof Error ? err.message : String(err),
         );
      }
      console.log(
         `[fleet]   ${id} took ${((Date.now() - t0) / 1000).toFixed(0)}s`,
      );
   }
}

// ── Requests ──────────────────────────────────────────────────────────────

export interface Reply {
   status: number;
   ms: number;
   text: string;
   rows: Row[];
   servedFrom?: string | null;
   reason?: string;
}

export interface QueryOptions {
   versionId?: string;
   timeoutMs?: number;
   signal?: AbortSignal;
}

export class Client {
   constructor(
      private readonly server: Server,
      private readonly env: string,
   ) {}

   private url(pkg: string, rest = ""): string {
      return `${this.server.baseUrl}/api/v0/environments/${this.env}/packages/${pkg}${rest}`;
   }

   async send(
      url: string,
      method = "GET",
      body?: unknown,
      signal?: AbortSignal,
   ): Promise<{ status: number; ms: number; text: string }> {
      const t0 = performance.now();
      const res = await fetch(url, {
         method,
         signal,
         ...(body === undefined
            ? {}
            : {
                 headers: { "content-type": "application/json" },
                 body: JSON.stringify(body),
              }),
         // Bun's own five minutes would end a long build's or load's wait.
         timeout: false,
      } as RequestInit);
      const text = await res.text();
      return { status: res.status, ms: performance.now() - t0, text };
   }

   /** `send`, for a request that has to succeed; answers its JSON. */
   async must<T>(url: string, method = "GET", body?: unknown): Promise<T> {
      const r = await this.send(url, method, body);
      if (r.status < 200 || r.status > 299) {
         throw new Error(
            `${method} ${new URL(url).pathname}: ${r.status} ${r.text.slice(0, 300)}`,
         );
      }
      return (r.text ? JSON.parse(r.text) : undefined) as T;
   }

   async query(
      pkg: string,
      malloy: string,
      o: QueryOptions = {},
   ): Promise<Reply> {
      const r = await this.send(
         this.url(pkg, "/models/index.malloy/query"),
         "POST",
         {
            query: malloy,
            compactJson: true,
            ...(o.versionId ? { versionId: o.versionId } : {}),
            ...(o.timeoutMs ? { timeoutMs: o.timeoutMs } : {}),
         },
         o.signal,
      );
      let body: Record<string, unknown> = {};
      try {
         body = JSON.parse(r.text) as Record<string, unknown>;
      } catch {
         // Not JSON: the status says enough.
      }
      return {
         ...r,
         rows:
            r.status === 200 ? (JSON.parse(String(body.result)) as Row[]) : [],
         servedFrom: body.servedFrom as string | null | undefined,
         reason: body.reason as string | undefined,
      };
   }

   /** Ask, and say what is wrong with the reply, if anything. */
   async ask(
      pkg: string,
      a: Answer,
      o: QueryOptions = {},
   ): Promise<{ reply: Reply; wrong?: string }> {
      const reply = await this.query(pkg, a.malloy, o);
      if (reply.status !== 200) {
         return {
            reply,
            wrong: `${reply.status} ${reply.text.slice(0, 200)}`,
         };
      }
      return { reply, wrong: difference(reply.rows, a.rows) };
   }

   /** Publish a package folder; the version is the one its publisher.json declares. */
   publish(pkg: string, location: string): Promise<unknown> {
      return this.must(this.url("").replace(/\/$/, ""), "POST", {
         name: pkg,
         location,
      });
   }

   deleteVersion(pkg: string, id: string): Promise<unknown> {
      return this.must(this.url(pkg, `/versions/${id}`), "DELETE");
   }

   async versionIds(pkg: string): Promise<string[]> {
      const list = await this.must<{ versionId?: string; id?: string }[]>(
         this.url(pkg, "/versions"),
      );
      return list.map((v) => v.versionId ?? v.id ?? "");
   }

   buildPlan(
      pkg: string,
      versionId: string,
   ): Promise<{ status: number; ms: number; text: string }> {
      return this.send(this.url(pkg, `/build-plan?versionId=${versionId}`));
   }

   /** Build everything the package's `latest` stores, and wait for the run to settle. */
   async build(pkg: string): Promise<Build> {
      const t0 = Date.now();
      let run = await this.must<Build>(
         this.url(pkg, "/materializations"),
         "POST",
         { forceRefresh: true },
      );
      while (!SETTLED.has(run.status)) {
         await sleep(100);
         run = await this.must<Build>(
            this.url(pkg, `/materializations/${run.id}`),
         );
      }
      return { ...run, ms: Date.now() - t0 };
   }

   async metrics(): Promise<string> {
      return (await this.send(`${this.server.baseUrl}/metrics`)).text;
   }

   /** Versions of `pkg` in memory, or of every package. */
   async loaded(pkg?: string): Promise<number> {
      const s = await this.must<{
         environments?: {
            name: string;
            packages?: { name: string; loaded?: boolean }[];
         }[];
      }>(`${this.server.baseUrl}/api/v0/status`);
      return (
         s.environments
            ?.find((e) => e.name === this.env)
            ?.packages?.filter(
               (p) => p.loaded === true && (!pkg || p.name === pkg),
            ).length ?? 0
      );
   }
}

export interface Build {
   id: string;
   status: string;
   error?: string | null;
   manifest?: {
      entries?: Record<string, { physicalTableName: string }>;
      failures?: Record<string, unknown>;
   } | null;
   ms: number;
}
const SETTLED = new Set([
   "MANIFEST_FILE_READY",
   "FAILED",
   "CANCELLED",
   "MANIFEST_FAILED",
]);

// ── Load ──────────────────────────────────────────────────────────────────

/** One request of a load: what is wrong with its answer, if anything. */
export interface Job {
   name: string;
   run: () => Promise<{ reply: Reply; wrong?: string }>;
}

export interface LoadResult {
   requests: number;
   /** Answered 200 with the wrong rows. */
   wrong: string[];
   wrongCount: number;
   /** Not answered: an error status other than a 503, or no reply. */
   failed: string[];
   failedCount: number;
   /** 503s, which name a limit the server is holding to. */
   refused: number;
   latencies: Map<string, number[]>;
}

export const percentile = (values: number[], p: number): number =>
   [...values].sort((a, b) => a - b)[
      Math.min(values.length - 1, Math.floor(values.length * p))
   ] ?? NaN;

/** Ask a tagged package which one it is; `allowed` says whether it may be that one. */
export async function askTag(
   client: Client,
   pkg: string,
   rows: number,
   allowed: (tag: number) => boolean,
   versionId?: string,
): ReturnType<Job["run"]> {
   const reply = await client.query(pkg, "run: fact -> { aggregate: tagged }", {
      versionId,
   });
   if (reply.status !== 200) {
      return { reply, wrong: `${reply.status} ${reply.text.slice(0, 200)}` };
   }
   const got = readTag(reply.rows);
   const want = total(rows);
   return {
      reply,
      wrong:
         got.total !== want
            ? `total ${got.total}, not ${want}`
            : allowed(got.version)
              ? undefined
              : `the answer is number ${got.version}'s`,
   };
}

/** Every latency of a load, or one job's. */
export const latenciesOf = (r: LoadResult, name?: string): number[] =>
   name ? (r.latencies.get(name) ?? []) : [...r.latencies.values()].flat();

/** `clients` loops, each asking the next job as its last answers, until `until` settles. */
export async function load(
   clients: number,
   next: (n: number) => Job,
   until: Promise<unknown>,
): Promise<LoadResult> {
   const result: LoadResult = {
      requests: 0,
      wrong: [],
      wrongCount: 0,
      failed: [],
      failedCount: 0,
      refused: 0,
      latencies: new Map(),
   };
   let done = false;
   const ended = until.finally(() => {
      done = true;
   });
   let n = 0;
   const one = async (): Promise<void> => {
      while (!done) {
         const job = next(n++);
         let reply: Reply | undefined;
         let wrong: string | undefined;
         try {
            ({ reply, wrong } = await job.run());
         } catch (err) {
            wrong = err instanceof Error ? err.message : String(err);
         }
         result.requests++;
         if (reply?.status === 503) {
            result.refused++;
            // As a client told to come back would.
            await sleep(250);
            continue;
         }
         if (wrong) {
            const said = `${job.name}: ${wrong}`;
            if (reply?.status === 200) {
               result.wrongCount++;
               if (result.wrong.length < 10) result.wrong.push(said);
            } else {
               result.failedCount++;
               if (result.failed.length < 10) result.failed.push(said);
            }
            // A dead server refuses at once: do not spin on it.
            if (!reply) await sleep(250);
            continue;
         }
         const seen = result.latencies.get(job.name) ?? [];
         seen.push(reply!.ms);
         result.latencies.set(job.name, seen);
      }
   };
   await Promise.all([ended, ...Array.from({ length: clients }, one)]);
   return result;
}

/** Every request that was not refused with a 503 got its right answer. */
export const clean = (r: LoadResult): boolean =>
   r.wrongCount === 0 && r.failedCount === 0;

/** What a load came to, in a check's words. */
export const summary = (r: LoadResult): string =>
   `${r.requests} requests, ${r.wrongCount} wrong answers, ${r.failedCount} errors, ${r.refused} refused with a 503${[...r.wrong.slice(0, 3), ...r.failed.slice(0, 3)].map((s) => `; ${s}`).join("")}`;

// ── Memory ────────────────────────────────────────────────────────────────

export interface Memory extends ProcSample {
   /** Seconds since the watch began. */
   s: number;
   mainHeapBytes?: number;
   workerHeapBytes?: number;
   /** Live buffers by DuckDB's own count. */
   duckdbBytes?: number;
   sandboxes?: number;
   instances?: number;
   /** Private memory less the three above: what none of them explains. */
   unexplainedBytes?: number;
}

export async function sampleMemory(
   server: Server,
   metrics: string,
   s = 0,
): Promise<Memory> {
   const heap = promSum(metrics, "publisher_heap_used_bytes");
   const workerHeapBytes = promSum(
      metrics,
      "publisher_load_worker_heap_used_bytes",
   );
   const mainHeapBytes =
      heap === undefined ? undefined : heap - (workerHeapBytes ?? 0);
   const duckdbBytes = promSum(metrics, "publisher_duckdb_memory_bytes");
   const proc = procSample(server.proc.pid);
   return {
      s,
      ...proc,
      mainHeapBytes,
      workerHeapBytes,
      duckdbBytes,
      sandboxes: promSum(metrics, "publisher_duckdb_package_sandboxes"),
      instances: promSum(metrics, "publisher_duckdb_instances"),
      unexplainedBytes:
         proc.anonBytes === undefined || heap === undefined
            ? undefined
            : proc.anonBytes - heap - (duckdbBytes ?? 0),
   };
}

/** Private memory where the system says, else resident. */
export const held = (m: Memory): number | undefined =>
   m.anonBytes ?? m.rssBytes;

export const mibOf = (b: number | undefined): string =>
   b === undefined ? "?" : (b / MIB).toFixed(0);

/** A sample as figures, each name starting with `prefix`. */
export function memoryFigures(
   prefix: string,
   m: Memory,
): Record<string, number | undefined> {
   const inMib = (b: number | undefined): number | undefined =>
      b === undefined ? undefined : b / MIB;
   return {
      [`${prefix} RSS MiB`]: inMib(m.rssBytes),
      [`${prefix} private MiB`]: inMib(m.anonBytes),
      [`${prefix} file MiB`]: inMib(m.fileBytes),
      [`${prefix} main heap MiB`]: inMib(m.mainHeapBytes),
      [`${prefix} worker heap MiB`]: inMib(m.workerHeapBytes),
      [`${prefix} DuckDB's count MiB`]: inMib(m.duckdbBytes),
      [`${prefix} unexplained MiB`]: inMib(m.unexplainedBytes),
      [`${prefix} open files`]: m.openFiles,
      [`${prefix} threads`]: m.threads,
   };
}

/** Samples a server every `everyMs` until stopped. A sample that fails is left out. */
export class Watch {
   readonly samples: Memory[] = [];
   private readonly started = Date.now();
   private stopped = false;
   private readonly running: Promise<void>;

   constructor(
      private readonly server: Server,
      private readonly client: Client,
      everyMs: number,
      private readonly each: () => void = () => {},
   ) {
      this.running = (async () => {
         while (!this.stopped) {
            try {
               this.each();
               this.samples.push(
                  await sampleMemory(
                     this.server,
                     await this.client.metrics(),
                     (Date.now() - this.started) / 1000,
                  ),
               );
            } catch {
               // Busy or gone; the load says which.
            }
            await sleep(everyMs);
         }
      })();
   }

   async stop(): Promise<Memory[]> {
      this.stopped = true;
      await this.running;
      return this.samples;
   }
}

/** Poll until `read` satisfies `good` or `ms` pass; the last reading, and how long it took. */
export async function settle<T>(
   read: () => Promise<T>,
   good: (v: T) => boolean,
   ms: number,
): Promise<{ value: T; ms: number; settled: boolean }> {
   const t0 = Date.now();
   for (;;) {
      const value = await read();
      const took = Date.now() - t0;
      if (good(value)) return { value, ms: took, settled: true };
      if (took > ms) return { value, ms: took, settled: false };
      await sleep(250);
   }
}
