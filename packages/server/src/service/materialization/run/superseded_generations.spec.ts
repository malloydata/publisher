// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The retention rule for an extract's generations
 * (Reclaimer.reclaimSupersededGenerations; docs/extracts.md, "Garbage
 * collection"), over a DuckLake destination on local files
 * (test_helpers/extract_lake.ts): N standalone full builds write N
 * generation tables, and once the newest run commits and binds, all but the
 * bound generation, the previous one and any generation something else
 * names are dropped, their snapshots expired. A host-owned version's
 * generations, and a line its package did not bind, are left alone.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../../logger";
import type { Materialization } from "../../../storage/DatabaseInterface";
import { buildExtracts } from "../../../test_helpers/extract_builds";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import type { PlannedExtract } from "../domain/extract_generation";
import type { ManifestEntry } from "../domain/types";
import { autoExtractOrders } from "./extract_auto_orders";
import type { ExtractBuildContext } from "./extract_build";
import { installSettings } from "../../../test_helpers/settings_env";
import { ManifestUnusableError } from "./manifest_loader";
import { Reclaimer, supersededGraceFrom } from "./reclaimer";
import { packageOwner } from "./table_mark_sql";

const A = "orders__x0123456789abcdef";
const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pa";
const HOUR = 3_600_000;

let lake: FileLake;

beforeEach(async () => {
   lake = await fileLake();
});

afterEach(() => {
   lake.restore();
});

/** A full (not incremental) extract of a stubbed Postgres origin. */
const planned: PlannedExtract = {
   sourceEntityId: A,
   sourceID: "orders_extract@a.malloy",
   target: "credible.orders",
   connection: "credible",
   table: "orders",
   address: A,
   queryName: "orders_extract",
   modelPath: "a.malloy",
   line: 0,
   destination: { name: "lake", schema: "main" },
   originConnection: "pg",
   originDialect: "postgres",
   sql: "SELECT * FROM origin_rows",
   columns: [{ name: "id", type: "number" }],
   upstreams: [],
   upstreamAddresses: {},
   exactCompare: [],
};

function context(): ExtractBuildContext {
   return {
      owner: packageOwner(ENV, PKG),
      environment: {
         getApiConnection: () => ({ name: "pg", type: "postgres" }) as never,
         getStorageDestination: () => lake.destination,
         getEnvironmentPath: () => lake.environmentPath,
      },
      managedSchemas: async () => new Set(),
      deps: {
         federate: async () => ({
            handle: "wh",
            sourceType: "postgres" as const,
            close: async () => {},
         }),
         read: async (_session, _type, _handle, sql) => ({
            selectSQL: sql.replace(
               "FROM origin_rows",
               "FROM (SELECT 1::BIGINT AS id) origin_rows",
            ),
            jobId: null,
            cost: null,
         }),
         numericColumns: async () => ({ columns: [], numeric: [] }),
      },
      originReads: new Map([
         [
            "postgres",
            () => ({
               wrap: (sql: string) => sql,
               checks: [],
               findings: () => [],
            }),
         ],
      ]),
   };
}

/** Build `n` full generations in turn, as successive standalone runs do. */
async function buildGenerations(n: number): Promise<ManifestEntry[]> {
   const ctx = context();
   const out: ManifestEntry[] = [];
   let prior: Record<string, ManifestEntry> = {};
   for (let i = 0; i < n; i++) {
      const orders = await autoExtractOrders([planned], prior, {
         environment: ctx.environment,
         runId: `run-${i}`,
         reseed: false,
      });
      const result = await buildExtracts(orders, ctx);
      expect(result.failures).toEqual({});
      out.push(result.entries[A]);
      prior = result.entries;
   }
   return out;
}

/** A committed run naming `entries`, committed `hour` hours after epoch. */
function run(
   id: string,
   hour: number,
   entries: ManifestEntry[],
   options: {
      mode?: string;
      version?: string | null;
      /** What its package's load of it recorded; a bound run's is "loaded". */
      autoLoad?: string;
   } = {},
): Materialization {
   const at = new Date(hour * HOUR);
   return {
      id,
      environmentId: ENV_ID,
      packageName: PKG,
      version: options.version ?? null,
      status: "MANIFEST_FILE_READY",
      manifest: {
         entries: Object.fromEntries(entries.map((e) => [e.sourceEntityId, e])),
      },
      metadata: {
         mode: options.mode ?? "auto",
         autoLoad: options.autoLoad ?? "loaded",
      },
      error: null,
      createdAt: at,
      completedAt: at,
   } as unknown as Materialization;
}

async function tablesInLake(): Promise<string[]> {
   const rows = await lake.query(
      `SELECT table_name AS t FROM duckdb_tables() WHERE database_name = 'lake' AND starts_with(table_name, '${A}__g') ORDER BY table_name`,
   );
   return rows.map((r) => String(r.t)).sort();
}

async function snapshotsInLake(): Promise<number[]> {
   const rows = await lake.query(
      "SELECT snapshot_id AS s FROM ducklake_snapshots('lake') ORDER BY snapshot_id",
   );
   return rows.map((r) => Number(r.s));
}

function reclaimer(
   runs: Materialization[],
   options: {
      versions?: {
         packageName: string;
         versionId: string;
         manifestPath: string | null;
         hostOwned: boolean;
         archived?: boolean;
      }[];
      manifests?: Record<string, ManifestEntry[]>;
      bound?: string[];
      /** Each unversioned slot's manifest, loaded or not. */
      unversioned?: { packageName: string; location: string }[];
      /** Run under the run lock, before the decision there. */
      underLock?: () => void;
      /** The grace in ms; null reads it from the settings. */
      graceMs?: number | null;
      /** Locations that hold no usable manifest (ManifestUnusableError). */
      unusable?: string[];
      /** Versions a host owns in this server's memory, their rows not. */
      heldByHost?: string[];
      /** Each manifest read, by location. */
      reads?: string[];
   } = {},
): Reclaimer {
   const versions = options.versions ?? [];
   const loaded = {
      getPackageName: () => PKG,
      boundTableNames: () => [],
      boundStorageTableNames: () => options.bound ?? [],
      getManifestLocation: () => undefined,
      getMalloyConnection: async () => undefined,
   };
   const environment = {
      getEnvironmentName: () => ENV,
      getLoadedPackages: () => [loaded],
      getVersionService: () => (versions.length > 0 ? {} : null),
      peekVersion: () => undefined,
      getPackage: async () => loaded,
      getMalloyConnection: async () => undefined,
      getStorageDestination: () => lake.destination,
      getEnvironmentPath: () => lake.environmentPath,
      isVersionHostOwned: (row: { versionId: string; hostOwned: boolean }) =>
         row.hostOwned || (options.heldByHost ?? []).includes(row.versionId),
      // The registry's manifests, as Environment.registeredManifests lists
      // them: each version's (archived flagged) and each unversioned slot's.
      registeredManifests: async () => [
         ...versions
            .filter((v) => v.manifestPath)
            .map((v) => ({
               packageName: v.packageName,
               versionId: v.versionId,
               manifestLocation: v.manifestPath!,
               archived: v.archived ?? false,
               loaded: false,
            })),
         ...(options.unversioned ?? []).map((u) => ({
            packageName: u.packageName,
            manifestLocation: u.location,
            archived: false,
            loaded: false,
         })),
      ],
      readRegisteredManifest: async (location: string) => {
         options.reads?.push(location);
         if (options.unusable?.includes(location)) {
            throw new ManifestUnusableError(
               "not_found",
               `No build manifest at ${location}`,
            );
         }
         const entries = options.manifests?.[location];
         if (!entries) throw new Error(`no manifest at ${location}`);
         return {
            tableNameManifest: {},
            extractEntries: Object.fromEntries(
               entries.map((e) => [e.physicalTableName, e]),
            ),
         };
      },
   };
   const repository = {
      getEnvironmentByName: async () => ({ id: ENV_ID }),
      listMaterializations: async () => runs,
      listVersionsByEnvironment: async () =>
         versions.map((v) => ({ archived: false, ...v })),
      getVersion: async (_e: string, packageName: string, versionId: string) =>
         versions.find(
            (v) => v.packageName === packageName && v.versionId === versionId,
         ) ?? null,
   };
   const r: Reclaimer = new Reclaimer({
      repository: () => repository as never,
      host: { getEnvironment: async () => environment } as never,
      lifecycle: {} as never,
      dropManifestEntries: (...args) => r.dropManifestEntries(...args),
      withRunLock: async (_e, _i, _p, _v, fn) => {
         options.underLock?.();
         return fn();
      },
      ...(options.graceMs === null
         ? {}
         : { supersededGraceMs: options.graceMs ?? HOUR / 2 }),
   });
   return r;
}

const name = (e: ManifestEntry) => e.physicalTableName;

/** The generations a logger spy saw reclaimed, in order. */
const reclaimedBy = (spy: { mock: { calls: unknown[][] } }) =>
   (spy.mock.calls as [string, { generation?: number }][])
      .filter(([m]) => m === "Reclaimed a superseded extract generation")
      .map(([, fields]) => fields.generation);

describe("superseded extract generations", () => {
   it("keeps only the bound generation and the previous one after N full builds, and expires the dropped ones' snapshots", async () => {
      const gens = await buildGenerations(5);
      expect(await tablesInLake()).toEqual(gens.map(name).sort());
      const runs = gens.map((g, i) => run(String(i + 1), i + 1, [g]));
      const info = spyOn(logger, "info");
      try {
         await reclaimer(runs).reclaimSupersededGenerations(
            ENV,
            PKG,
            "5",
            {},
            true,
         );
         expect(await tablesInLake()).toEqual([name(gens[3]), name(gens[4])]);
         const snapshots = await snapshotsInLake();
         for (const g of gens.slice(0, 3)) {
            expect(snapshots).not.toContain(g.extract!.snapshot!);
         }
         for (const g of gens.slice(3)) {
            expect(snapshots).toContain(g.extract!.snapshot!);
         }
         expect(reclaimedBy(info)).toEqual([1, 2, 3]);
      } finally {
         info.mockRestore();
      }
      // A second pass finds nothing left to drop, and logs nothing.
      const again = spyOn(logger, "info");
      try {
         await reclaimer(runs).reclaimSupersededGenerations(
            ENV,
            PKG,
            "5",
            {},
            true,
         );
         expect(reclaimedBy(again)).toEqual([]);
      } finally {
         again.mockRestore();
      }
   });

   it("keeps a generation a run off the line, a loaded copy or a registered manifest names", async () => {
      const gens = await buildGenerations(6);
      const runs = [
         ...gens.map((g, i) => run(String(i + 1), i + 1, [g])),
         // A host's instructed run of version 2.0.0 names generation 1.
         run("h", 0, [gens[0]], { mode: "orchestrated", version: "2.0.0" }),
      ];
      await reclaimer(runs, {
         versions: [
            {
               packageName: PKG,
               versionId: "2.0.0",
               manifestPath: "s3://m/2.json",
               hostOwned: true,
            },
            // Registered, not loaded: its manifest names generation 3.
            {
               packageName: "other",
               versionId: "1.0.0",
               manifestPath: "s3://m/other.json",
               hostOwned: true,
            },
         ],
         manifests: {
            // Names nothing superseded: only the run off the line keeps
            // generation 1.
            "s3://m/2.json": [],
            "s3://m/other.json": [gens[2]],
         },
         // A loaded copy still bound to generation 2.
         bound: [name(gens[1])],
      }).reclaimSupersededGenerations(ENV, PKG, "6", {}, true);
      expect(await tablesInLake()).toEqual(
         [gens[0], gens[1], gens[2], gens[4], gens[5]].map(name).sort(),
      );
   });

   it("drops nothing while a registered manifest cannot be read", async () => {
      const gens = await buildGenerations(4);
      const runs = gens.map((g, i) => run(String(i + 1), i + 1, [g]));
      await reclaimer(runs, {
         versions: [
            {
               packageName: PKG,
               versionId: "2.0.0",
               manifestPath: "s3://m/missing.json",
               hostOwned: true,
            },
         ],
      }).reclaimSupersededGenerations(ENV, PKG, "4", {}, true);
      expect(await tablesInLake()).toEqual(gens.map(name).sort());
   });

   it("expires the snapshots of a superseded generation an earlier reclaim dropped, when that expiry failed", async () => {
      const gens = await buildGenerations(4);
      const runs = gens.map((g, i) => run(String(i + 1), i + 1, [g]));
      // An earlier reclaim dropped generation 1's table, and its snapshot
      // expiry failed after the drop: the snapshot is still there.
      const [where] = await lake.query(
         `SELECT schema_name AS s FROM duckdb_tables() WHERE database_name = 'lake' AND table_name = '${name(gens[0])}'`,
      );
      await lake.query(
         `DROP TABLE lake."${String(where.s)}"."${name(gens[0])}"`,
      );
      expect(await snapshotsInLake()).toContain(gens[0].extract!.snapshot!);

      await reclaimer(runs).reclaimSupersededGenerations(
         ENV,
         PKG,
         "4",
         {},
         true,
      );
      expect(await tablesInLake()).toEqual([gens[2], gens[3]].map(name).sort());
      const snapshots = await snapshotsInLake();
      for (const g of gens.slice(0, 2)) {
         expect(snapshots).not.toContain(g.extract!.snapshot!);
      }
      for (const g of gens.slice(2)) {
         expect(snapshots).toContain(g.extract!.snapshot!);
      }
   });

   it("starts no generation's grace at a run whose bind failed, only at the next bound run", async () => {
      const gens = await buildGenerations(4);
      const now = Date.now() / HOUR;
      // Generation 1 bound; generation 2's run committed two hours ago, but
      // its bind failed, so generation 1 served on until generation 3's run
      // bound just now.
      const runs = [
         run("1", now - 3, [gens[0]]),
         run("2", now - 2, [gens[1]], { autoLoad: "failed" }),
         run("3", now, [gens[2]]),
      ];
      await reclaimer(runs).reclaimSupersededGenerations(
         ENV,
         PKG,
         "3",
         {},
         true,
      );
      // Not dropped the instant the bound run lands: its grace starts now.
      expect(await tablesInLake()).toEqual(
         [gens[0], gens[1], gens[2], gens[3]].map(name).sort(),
      );
      // Once that bound run is older than the grace, a later run drops it.
      const later = [
         run("1", now - 4, [gens[0]]),
         run("2", now - 3, [gens[1]], { autoLoad: "failed" }),
         run("3", now - 1, [gens[2]]),
         run("4", now, [gens[3]]),
      ];
      await reclaimer(later).reclaimSupersededGenerations(
         ENV,
         PKG,
         "4",
         {},
         true,
      );
      expect(await tablesInLake()).toEqual([gens[2], gens[3]].map(name).sort());
   });

   it("reclaims past a registered location that holds no usable manifest, which names nothing", async () => {
      const gens = await buildGenerations(4);
      const runs = gens.map((g, i) => run(String(i + 1), i + 1, [g]));
      await reclaimer(runs, {
         versions: [
            {
               packageName: "other",
               versionId: "2.0.0",
               manifestPath: "s3://m/gone.json",
               hostOwned: true,
            },
            {
               packageName: "other",
               versionId: "3.0.0",
               manifestPath: "s3://m/3.json",
               hostOwned: true,
            },
         ],
         unusable: ["s3://m/gone.json"],
         // A readable manifest still keeps what it names.
         manifests: { "s3://m/3.json": [gens[0]] },
      }).reclaimSupersededGenerations(ENV, PKG, "4", {}, true);
      expect(await tablesInLake()).toEqual(
         [gens[0], gens[2], gens[3]].map(name).sort(),
      );
   });

   it("reads each registered manifest once per reclaim, before its run lock", async () => {
      const gens = await buildGenerations(4);
      const runs = gens.map((g, i) => run(String(i + 1), i + 1, [g]));
      const reads: string[] = [];
      let readsBeforeLock = -1;
      await reclaimer(runs, {
         versions: [
            {
               packageName: "other",
               versionId: "1.0.0",
               manifestPath: "s3://m/1.json",
               hostOwned: true,
            },
            {
               packageName: "other",
               versionId: "2.0.0",
               manifestPath: "s3://m/2.json",
               hostOwned: true,
            },
         ],
         manifests: { "s3://m/1.json": [], "s3://m/2.json": [] },
         reads,
         underLock: () => (readsBeforeLock = reads.length),
      }).reclaimSupersededGenerations(ENV, PKG, "4", {}, true);
      expect(await tablesInLake()).toEqual([gens[2], gens[3]].map(name).sort());
      expect(reads.sort()).toEqual(["s3://m/1.json", "s3://m/2.json"]);
      expect(readsBeforeLock).toBe(2);
   });

   it("leaves a host-owned version's generations, and a line its package did not bind, untouched", async () => {
      const gens = await buildGenerations(4);
      const versioned = gens.map((g, i) =>
         run(String(i + 1), i + 1, [g], { version: "2.0.0" }),
      );
      await reclaimer(versioned, {
         versions: [
            {
               packageName: PKG,
               versionId: "2.0.0",
               manifestPath: null,
               hostOwned: true,
            },
         ],
      }).reclaimSupersededGenerations(
         ENV,
         PKG,
         "4",
         { versionId: "2.0.0" },
         true,
      );
      expect(await tablesInLake()).toEqual(gens.map(name).sort());
      const unversioned = gens.map((g, i) => run(String(i + 1), i + 1, [g]));
      await reclaimer(unversioned).reclaimSupersededGenerations(
         ENV,
         PKG,
         "4",
         {},
         false,
      );
      expect(await tablesInLake()).toEqual(gens.map(name).sort());
   });

   it("leaves the generations of a version a host owns in memory only, its row unmarked", async () => {
      const gens = await buildGenerations(4);
      const versioned = gens.map((g, i) =>
         run(String(i + 1), i + 1, [g], { version: "2.0.0" }),
      );
      await reclaimer(versioned, {
         versions: [
            {
               packageName: PKG,
               versionId: "2.0.0",
               manifestPath: null,
               hostOwned: false,
            },
         ],
         heldByHost: ["2.0.0"],
      }).reclaimSupersededGenerations(
         ENV,
         PKG,
         "4",
         { versionId: "2.0.0" },
         true,
      );
      expect(await tablesInLake()).toEqual(gens.map(name).sort());
   });

   it("drops nothing when a host takes the version over while the manifests are read", async () => {
      const gens = await buildGenerations(4);
      const versioned = gens.map((g, i) =>
         run(String(i + 1), i + 1, [g], { version: "2.0.0" }),
      );
      const version = {
         packageName: PKG,
         versionId: "2.0.0",
         manifestPath: null as string | null,
         hostOwned: false,
      };
      await reclaimer(versioned, {
         versions: [version],
         // Bound and cleared again before the lock: the registered
         // manifests read the same, but the version is now the host's.
         underLock: () => {
            version.hostOwned = true;
         },
      }).reclaimSupersededGenerations(
         ENV,
         PKG,
         "4",
         { versionId: "2.0.0" },
         true,
      );
      expect(await tablesInLake()).toEqual(gens.map(name).sort());
   });

   it("keeps a generation superseded within the grace, and decides nothing for a run that is not the newest", async () => {
      const gens = await buildGenerations(4);
      // Run 3 and run 4 commit ten minutes apart, after the earlier ones.
      const runs = [
         run("1", 1, [gens[0]]),
         run("2", 2, [gens[1]]),
         run("3", Date.now() / HOUR - 1 / 6, [gens[2]]),
         run("4", Date.now() / HOUR, [gens[3]]),
      ];
      await reclaimer(runs).reclaimSupersededGenerations(
         ENV,
         PKG,
         "3",
         {},
         true,
      );
      expect(await tablesInLake()).toEqual(gens.map(name).sort());
      await reclaimer(runs).reclaimSupersededGenerations(
         ENV,
         PKG,
         "4",
         {},
         true,
      );
      // Generation 1 was superseded hours ago; generation 2 only ten minutes
      // ago, inside the half-hour grace.
      expect(await tablesInLake()).toEqual(
         [gens[1], gens[2], gens[3]].map(name).sort(),
      );
   });

   it("keeps a generation an unversioned slot's manifest names, loaded or not, and drops nothing when the manifests change under the lock", async () => {
      const gens = await buildGenerations(4);
      const runs = gens.map((g, i) => run(String(i + 1), i + 1, [g]));
      await reclaimer(runs, {
         unversioned: [{ packageName: "idle", location: "s3://m/idle.json" }],
         manifests: { "s3://m/idle.json": [gens[0]] },
      }).reclaimSupersededGenerations(ENV, PKG, "4", {}, true);
      expect(await tablesInLake()).toEqual(
         [gens[0], gens[2], gens[3]].map(name).sort(),
      );
      const unversioned = [{ packageName: "idle", location: "s3://m/a.json" }];
      await reclaimer(runs, {
         unversioned,
         manifests: { "s3://m/a.json": [], "s3://m/b.json": [gens[1]] },
         // A placement lands between the read and the lock.
         underLock: () => {
            unversioned[0] = { packageName: "idle", location: "s3://m/b.json" };
         },
      }).reclaimSupersededGenerations(ENV, PKG, "4", {}, true);
      expect(await tablesInLake()).toEqual(
         [gens[0], gens[2], gens[3]].map(name).sort(),
      );
   });

   describe("the grace, from the query timeouts", () => {
      it("is the longest timeout, never under an hour, and an hour when the cap is 0", () => {
         const MIN = 60_000;
         expect(supersededGraceFrom({ maxTimeoutMs: 0, timeoutMs: MIN })).toBe(
            HOUR,
         );
         expect(supersededGraceFrom({ maxTimeoutMs: 0, timeoutMs: 0 })).toBe(
            HOUR,
         );
         expect(
            supersededGraceFrom({ maxTimeoutMs: 2 * HOUR, timeoutMs: MIN }),
         ).toBe(2 * HOUR);
         expect(
            supersededGraceFrom({ maxTimeoutMs: 0, timeoutMs: 3 * HOUR }),
         ).toBe(3 * HOUR);
      });

      for (const [label, env, kept] of [
         [
            "a cap of 0 keeps a generation superseded 30 minutes ago",
            {
               PUBLISHER_QUERY_MAX_TIMEOUT_MS: "0",
               PUBLISHER_QUERY_TIMEOUT_MS: "1000",
            },
            true,
         ],
         [
            "a 2 h cap keeps one superseded 90 minutes ago",
            { PUBLISHER_QUERY_MAX_TIMEOUT_MS: String(2 * HOUR) },
            true,
         ],
         ["the defaults drop one superseded 90 minutes ago", {}, false],
      ] as const) {
         it(label, async () => {
            const { restore } = installSettings({ env: { ...env } });
            try {
               const gens = await buildGenerations(4);
               const now = Date.now() / HOUR;
               const ago = label.includes("30 minutes") ? 0.5 : 1.5;
               const runs = [
                  run("1", 1, [gens[0]]),
                  run("2", 2, [gens[1]]),
                  // Generation 2 was superseded `ago` hours ago.
                  run("3", now - ago, [gens[2]]),
                  run("4", now, [gens[3]]),
               ];
               await reclaimer(runs, {
                  graceMs: null,
               }).reclaimSupersededGenerations(ENV, PKG, "4", {}, true);
               expect(await tablesInLake()).toEqual(
                  (kept ? [gens[1], gens[2], gens[3]] : [gens[2], gens[3]])
                     .map(name)
                     .sort(),
               );
            } finally {
               restore();
            }
         });
      }
   });
});
