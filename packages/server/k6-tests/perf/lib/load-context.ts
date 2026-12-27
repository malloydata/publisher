// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What fleet.ts hands the duckdb and storage scenarios: where to write, how to
// start and stop the one server a scenario has at a time, and the size.

import type { Server, ServerKind } from "./server.ts";
import { MemoryLimit } from "./memory-limit.ts";
import {
   LIMITED,
   MIB,
   mibOf,
   sleep,
   type Checks,
   type LoadResult,
} from "./drive.ts";

export interface LoadSize {
   // duckdb
   /** Small packages, each with a sandbox of its own (D1). */
   sandboxes: number;
   rows: { parquet: number; csv: number; json: number; small: number };
   clients: number;
   /** Seconds of each loaded window. */
   loadS: number;
   /** Seconds of the steady run (D10). */
   steadyS: number;
   /** Seconds of each run under a memory limit (D10b, S7). */
   ceilingS: number;
   ceilingMib: number;
   maxRows: number;
   maxBytes: number;
   spill: { rows: number; memoryLimit: string };
   /** Builds, and replacements, made under load. */
   rounds: number;
   // storage
   /** Versions of each of the three packages. */
   versions: number;
   /** The gen-package preset of their models. */
   preset: string;
}

export const LOAD_SIZES: Record<string, LoadSize> = {
   smoke: {
      sandboxes: 3,
      rows: { parquet: 200_000, csv: 20_000, json: 20_000, small: 10_000 },
      clients: 4,
      loadS: 5,
      steadyS: 15,
      ceilingS: 15,
      ceilingMib: 2048,
      maxRows: 20_000,
      maxBytes: 4_000_000,
      spill: { rows: 4_000_000, memoryLimit: "128MB" },
      rounds: 2,
      versions: 3,
      preset: "small",
   },
   default: {
      sandboxes: 30,
      rows: {
         parquet: 5_000_000,
         csv: 1_000_000,
         json: 500_000,
         small: 50_000,
      },
      clients: 16,
      loadS: 60,
      steadyS: 600,
      ceilingS: 180,
      ceilingMib: 4096,
      maxRows: 100_000,
      maxBytes: 50_000_000,
      spill: { rows: 20_000_000, memoryLimit: "256MB" },
      rounds: 10,
      versions: 20,
      preset: "medium",
   },
   large: {
      sandboxes: 100,
      rows: {
         parquet: 50_000_000,
         csv: 10_000_000,
         json: 5_000_000,
         small: 200_000,
      },
      clients: 32,
      loadS: 180,
      steadyS: 3600,
      ceilingS: 900,
      ceilingMib: 8192,
      maxRows: 100_000,
      maxBytes: 50_000_000,
      spill: { rows: 100_000_000, memoryLimit: "1GB" },
      rounds: 30,
      versions: 100,
      preset: "medium",
   },
};

/** The phases of each scenario: what --checks takes. */
export const CHECK_IDS = {
   duckdb: [
      "D1",
      "D2",
      "D3",
      "D4",
      "D5",
      "D6",
      "D6b",
      "D7",
      "D8",
      "D9",
      "D10",
      "D10b",
   ],
   storage: [
      "S1",
      "S2",
      "S3",
      "S4",
      "S5",
      "S6",
      "S7",
      "S7b",
      "S8",
      "S9",
      "S10",
   ],
} as const;
export type CheckId = (typeof CHECK_IDS)[keyof typeof CHECK_IDS][number];

export interface StartRequest {
   root: string;
   configPath: string;
   init: boolean;
   log: string;
   env?: Record<string, string>;
   limit?: MemoryLimit;
   /** Another build than the run's own: what S10 upgrades from. */
   kind?: ServerKind;
}

export interface LoadContext {
   size: LoadSize;
   /** Gone when the run ends. */
   tmp: string;
   dataDir: string;
   server: ServerKind;
   /** Phases to run, by id; undefined runs them all. */
   only?: ReadonlySet<CheckId>;
   /** Fail the run when a check could not take a reading it needs. */
   mustMeasure: boolean;
   /** A Postgres the harness may create databases in, for the extract (D7). */
   extractPostgres?: string;
   /** The release S10 upgrades from; undefined skips it. */
   upgradeFrom?: ServerKind;
   start(o: StartRequest): Promise<Server>;
   stop(): Promise<void>;
   /** Ask the server's probe (lib/memory-probe.mjs) to collect, or to flush DuckDB's allocator. */
   probe(what: "gc" | "flush"): Promise<void>;
}

/** Memory is judged on Linux: elsewhere resident size does not fall when memory is freed. */
export const JUDGES_MEMORY = process.platform === "linux";

export const wants = (x: LoadContext, id: CheckId): boolean =>
   !x.only || x.only.has(id);

/** The phases of `scenario` --checks named; none when it named none. */
export const asked = (
   x: LoadContext,
   scenario: keyof typeof CHECK_IDS,
): readonly CheckId[] =>
   x.only ? CHECK_IDS[scenario].filter((id) => x.only!.has(id)) : [];

/** The settings of a run under a memory limit: the governor on, at the same figure. */
export const ceilingEnv = (
   mib: number,
   workers?: number,
): Record<string, string> => ({
   PUBLISHER_MEMORY_MAX_BYTES: String(mib * MIB),
   PUBLISHER_MEMORY_CHECK_INTERVAL_MS: "1000",
   ...(workers ? { PUBLISHER_PACKAGE_LOAD_WORKERS: String(workers) } : {}),
});

/**
 * Run `work` against a server inside a memory limit the kernel enforces, with
 * the governor on, once with the default number of load workers and once with
 * four. `work` answers the load it ran, and what else was wrong, if anything.
 */
export async function underCeiling(
   x: LoadContext,
   checks: Checks,
   id: string,
   start: { root: string; configPath: string; env?: Record<string, string> },
   work: (
      server: Server,
   ) => Promise<{ load: LoadResult; wrong?: string; more: string }>,
): Promise<void> {
   const mib = x.size.ceilingMib;
   const missing =
      x.server.kind === "npm" && x.server.runtime !== "bun"
         ? "needs a server that runs under Bun"
         : MemoryLimit.missing();
   for (const workers of [undefined, 4]) {
      const named = workers
         ? `${workers} load workers`
         : "default load workers";
      const limit = missing
         ? undefined
         : MemoryLimit.create(mib * MIB, x.tmp, x.dataDir);
      try {
         const server = await x.start({
            ...start,
            init: false,
            log: `${id}-${workers ?? "default"}`,
            env: { ...start.env, ...ceilingEnv(mib, workers) },
            limit,
         });
         const { load, wrong, more } = await work(server);
         // A killed server's exit reaches us a moment after its sockets close.
         await sleep(500);
         const alive = server.proc.exitCode === null && !server.proc.killed;
         checks.answers(
            id,
            `right answers under a ${mib} MiB limit, ${named}`,
            [load],
            {
               floor: LIMITED,
               wrong: alive ? wrong : "THE SERVER EXITED",
               more,
            },
         );
         const killed = limit?.killed() ?? false;
         const peak = limit?.peakBytes();
         checks.add(
            id,
            `the process stays under ${mib} MiB, ${named}`,
            killed || !alive
               ? false
               : peak === undefined
                 ? "not measured"
                 : peak < mib * MIB,
            limit
               ? `most memory the kernel could not take back ${mibOf(peak)} MiB, ${killed ? "KILLED FOR MEMORY" : "nothing killed"}`
               : `no memory limit made: ${missing}`,
            {
               [`${id} peak MiB, ${named}`]:
                  peak === undefined ? undefined : peak / MIB,
            },
         );
      } finally {
         await x.stop();
         limit?.remove();
      }
   }
}
