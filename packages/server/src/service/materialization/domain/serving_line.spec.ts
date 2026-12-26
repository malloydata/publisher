// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { Materialization } from "../../../storage/DatabaseInterface";
import {
   newestIncrementalEntries,
   newestServingEntries,
   ownedVersionOf,
   SUPERSEDED_TABLES_KEY,
   withForgottenGenerations,
   withWriteRecord,
   withWriteTargets,
   WRITES_KEY,
   writeRecordsIn,
   writeTargetsIn,
   writtenGenerationsIn,
   generationsRecordedBy,
} from "./serving_line";
import { runStoreBindingResolverFor } from "../run/run_history";
import { runColumnsOf } from "../../../test_helpers/materialization_test_fixtures";

function run(
   id: string,
   overrides: Partial<Materialization> & { tables?: string[] } = {},
): Materialization {
   const { tables, ...rest } = overrides;
   return {
      ...runColumnsOf(rest.metadata),
      id,
      environmentId: "env",
      packageName: "pkg",
      status: "MANIFEST_FILE_READY",
      manifest: {
         strict: false,
         entries: Object.fromEntries(
            (tables ?? [`t_${id}`]).map((table) => [
               `eid-${table}`,
               { sourceEntityId: `eid-${table}`, physicalTableName: table },
            ]),
         ),
      } as Materialization["manifest"],
      startedAt: null,
      completedAt: null,
      error: null,
      metadata: null,
      version: null,
      createdAt: new Date(),
      updatedAt: new Date(),
      revision: 1,
      ...rest,
   };
}

const tablesOf = (entries: Record<string, { physicalTableName: string }>) =>
   Object.values(entries).map((e) => e.physicalTableName);

describe("ownedVersionOf", () => {
   const pkg = (versionId: string | undefined, scope?: string) => ({
      getVersionId: () => versionId,
      getPackageMetadata: () => ({ scope }),
   });

   it("is the version under scope version, and nothing otherwise", () => {
      expect(ownedVersionOf(pkg("1.0.0", "version"))).toBe("1.0.0");
      expect(ownedVersionOf(pkg("1.0.0", "package"))).toBeUndefined();
      expect(ownedVersionOf(pkg("1.0.0"))).toBeUndefined();
      expect(ownedVersionOf(pkg(undefined, "version"))).toBeUndefined();
   });

   it("reads the scope alone when the package offers it, never the whole metadata", () => {
      const scoped = (scope: string) => ({
         getVersionId: () => "1.0.0",
         getPackageMetadata: (): never => {
            throw new Error("built the whole metadata");
         },
         getMaterializationScope: () => scope,
      });
      expect(ownedVersionOf(scoped("version"))).toBe("1.0.0");
      expect(ownedVersionOf(scoped("package"))).toBeUndefined();
   });
});

describe("newestServingEntries", () => {
   const owned = (id: string, version: string) =>
      run(id, { version, metadata: { scope: "version" } });
   const at = (minute: number) => new Date(Date.UTC(2026, 0, 1, 0, minute));

   it("serves no run that recorded its manifest but did not finish: loading, or interrupted and settled FAILED", () => {
      const runs = [
         run("loading", { status: "MANIFEST_ROWS_READY" }),
         run("interrupted", { status: "FAILED" }),
         run("done"),
      ];
      expect(tablesOf(newestServingEntries(runs, {}))).toEqual(["t_done"]);
   });

   it("F-17: never serves a FAILED run's failures-only manifest, even the newest", () => {
      const failed = run("failed", {
         status: "FAILED",
         manifest: {
            strict: false,
            entries: {},
            failures: {
               "eid-t_done": {
                  sourceEntityId: "eid-t_done",
                  reason: "Binder Error",
               },
            },
         } as Materialization["manifest"],
      });
      expect(tablesOf(newestServingEntries([failed, run("done")], {}))).toEqual(
         ["t_done"],
      );
      expect(newestServingEntries([failed], {})).toEqual({});
   });

   it("reads a version's own runs only", () => {
      const runs = [owned("b", "2.0.0"), owned("a", "1.0.0"), run("legacy")];
      expect(
         tablesOf(
            newestServingEntries(runs, { versionId: "1.0.0", owned: "1.0.0" }),
         ),
      ).toEqual(["t_a"]);
   });

   it("reads no shared run a deleted version of the same id built", () => {
      const runs = [run("shared", { version: "1.0.0" })];
      expect(
         newestServingEntries(runs, { versionId: "1.0.0", owned: "1.0.0" }),
      ).toEqual({});
   });

   it("never reads a version-owned run as one of the package's", () => {
      const runs = [owned("b", "2.0.0"), run("shared", { version: "1.0.0" })];
      expect(tablesOf(newestServingEntries(runs, {}))).toEqual(["t_shared"]);
      expect(
         tablesOf(newestServingEntries(runs, { versionId: "2.0.0" })),
      ).toEqual(["t_shared"]);
   });

   it("skips the run asking, and runs that did not commit", () => {
      const runs = [
         run("self"),
         run("failed", { status: "FAILED" }),
         run("committed"),
      ];
      expect(tablesOf(newestServingEntries(runs, {}, "self"))).toEqual([
         "t_committed",
      ]);
   });

   it("takes the run that committed last, not the one created last", () => {
      const runs = [
         run("created-later", { createdAt: at(5), completedAt: at(6) }),
         run("committed-later", { createdAt: at(1), completedAt: at(9) }),
      ];
      expect(tablesOf(newestServingEntries(runs, {}))).toEqual([
         "t_committed-later",
      ]);
   });

   it("leaves out the tables a later run superseded", () => {
      const runs = [
         run("committed", {
            tables: ["orders", "items"],
            metadata: { [SUPERSEDED_TABLES_KEY]: ["orders"] },
         }),
      ];
      expect(tablesOf(newestServingEntries(runs, {}))).toEqual(["items"]);
   });

   it("never counts another version's run with instructions as one of the package's", () => {
      const runs = [
         run("instructed", {
            version: "1.0.0",
            metadata: { mode: "orchestrated", scope: "package" },
            completedAt: at(9),
         }),
         run("auto", {
            version: "2.0.0",
            metadata: { mode: "auto", scope: "package" },
            completedAt: at(5),
         }),
      ];
      expect(
         tablesOf(newestServingEntries(runs, { versionId: "2.0.0" })),
      ).toEqual(["t_auto"]);
      // Its own version reads it.
      expect(
         tablesOf(newestServingEntries(runs, { versionId: "1.0.0" })),
      ).toEqual(["t_instructed"]);
      // A package with no versions reads every run, as before.
      expect(tablesOf(newestServingEntries(runs, {}))).toEqual([
         "t_instructed",
      ]);
   });

   it("answers nothing when no run committed", () => {
      expect(
         newestServingEntries([run("x", { status: "PENDING" })], {}),
      ).toEqual({});
   });
});

describe("runStoreBindingResolverFor", () => {
   const keyed = {
      v: 1,
      dialect: "duckdb",
      columns: [{ name: "id", nativeType: "INTEGER" }],
      keys: { "rollup:id": { unique: true, level: "rollup" } },
   };
   const committed = (): Materialization => {
      const r = run("a");
      const entries = (
         r.manifest as { entries: Record<string, Record<string, unknown>> }
      ).entries;
      entries["eid-t_a"]!.contract = keyed;
      return r;
   };
   const resolve = (runs: Materialization[]) =>
      runStoreBindingResolverFor(
         { listMaterializations: async () => runs },
         "env",
      )("pkg", {});

   it("binds each contract as stored when no run is active", async () => {
      const entries = await resolve([committed()]);
      expect(entries["eid-t_a"]?.contract).toEqual(keyed);
   });

   it("binds no passed key check while a run may be rewriting a table, and keeps the rest of the contract", async () => {
      const entries = await resolve([
         committed(),
         run("b", { status: "PENDING", manifest: null, tables: [] }),
      ]);
      const { keys: _keys, ...rest } = keyed;
      expect(entries["eid-t_a"]?.contract).toEqual(rest);
   });

   it("keeps a check that found its key repeated, or could not run, while a run is active: it only declines", async () => {
      const repeated = { unique: false, level: "parent" };
      const unverified = { unique: false, level: "leaf", unverified: true };
      const r = committed();
      (
         r.manifest as { entries: Record<string, Record<string, unknown>> }
      ).entries["eid-t_a"]!.contract = {
         ...keyed,
         keys: {
            ...keyed.keys,
            "parent:orders@m.malloy.id": repeated,
            "leaf:items.item_id": unverified,
         },
      };
      const entries = await resolve([
         r,
         run("b", { status: "PENDING", manifest: null, tables: [] }),
      ]);
      expect(
         (entries["eid-t_a"]?.contract as { keys?: unknown } | undefined)?.keys,
      ).toEqual({
         "parent:orders@m.malloy.id": repeated,
         "leaf:items.item_id": unverified,
      });
   });
});

describe("newestIncrementalEntries", () => {
   const ledger = { coveredThrough: "2026-01-01" };
   /** A committed run at `at` recording `entries` as [address, table, ledger?]. */
   function committedRun(
      id: string,
      at: number,
      entries: [string, string, boolean][],
      metadata: Record<string, unknown> | null = null,
   ): Materialization {
      return run(id, {
         completedAt: new Date(at),
         metadata,
         manifest: {
            strict: false,
            entries: Object.fromEntries(
               entries.map(([address, table, incremental]) => [
                  address,
                  {
                     sourceEntityId: address,
                     physicalTableName: table,
                     connectionName: "warehouse",
                     ...(incremental ? { ledger } : {}),
                  },
               ]),
            ),
         } as Materialization["manifest"],
      });
   }

   it("takes each incremental source's newest entry, from whichever run recorded it", () => {
      const entries = newestIncrementalEntries(
         [
            committedRun("old", 1, [["x", "t_x", true]]),
            committedRun("new", 2, [["b", "t_b", false]]),
         ],
         {},
      );
      expect(Object.keys(entries)).toEqual(["x"]);
      expect(entries.x?.physicalTableName).toBe("t_x");
   });

   it("ignores an entry its run has marked superseded", () => {
      const entries = newestIncrementalEntries(
         [
            committedRun("old", 1, [["x", "t_x", true]], {
               [SUPERSEDED_TABLES_KEY]: ["t_x"],
            }),
            committedRun("new", 2, [["b", "t_b", false]]),
         ],
         {},
      );
      expect(entries).toEqual({});
   });

   it("ignores an entry for a table a later committed run recorded again, for another source or as no increment", () => {
      for (const later of [
         ["y", "T_X", true],
         ["x", "t_x", false],
      ] as [string, string, boolean][]) {
         const entries = newestIncrementalEntries(
            [
               committedRun("old", 1, [["x", "t_x", true]]),
               committedRun("new", 2, [later]),
            ],
            {},
         );
         expect(entries.x).toBeUndefined();
      }
   });

   it("keeps an entry for the same name in another destination", () => {
      const old = committedRun("old", 1, [["x", "t_x", true]]);
      const newer = committedRun("new", 2, [["y", "t_x", true]]);
      (
         newer.manifest as {
            entries: Record<string, Record<string, unknown>>;
         }
      ).entries.y!.storageDestinationName = "lake";
      expect(
         newestIncrementalEntries([old, newer], {}).x?.physicalTableName,
      ).toBe("t_x");
   });
});

describe("a run's write records", () => {
   const target = (table: string, generation?: number) => ({
      sourceEntityId: `eid-${table}`,
      physicalTableName: table,
      connectionName: "duckdb",
      ...(generation !== undefined ? { generation } : {}),
   });

   it("keeps a run's rebuilds when its targets are written, and its targets when a rebuild is", () => {
      const rebuilt = { ...target("a", 3), rebuilt: true as const };
      let metadata: Record<string, unknown> = withWriteTargets(
         { mode: "auto" },
         [target("a", 3), target("b", 1)],
      );
      metadata = withWriteRecord(metadata, rebuilt);
      expect(writeTargetsIn(metadata)).toEqual([
         target("a", 3),
         target("b", 1),
      ]);
      // A reclaim that dropped `b` rewrites the targets alone.
      metadata = withWriteTargets(metadata, [target("a", 3)]);
      expect(writeRecordsIn(metadata)).toEqual([target("a", 3), rebuilt]);
      expect(withWriteTargets({ mode: "auto" }, [])).toEqual({
         mode: "auto",
      });
      expect(metadata.mode).toBe("auto");
   });

   it("reads the targets an earlier release recorded, and folds them in on the next write", () => {
      const legacy = {
         writesTargets: [target("a")],
         reseededTables: [{ table: "a", at: "2026-01-01T00:00:00.000Z" }],
      };
      expect(writeTargetsIn(legacy)).toEqual([target("a")]);
      const written = withWriteRecord(legacy, {
         ...target("a", 2),
         rebuilt: true,
      });
      // Its reseed is still read as it was recorded (rebuiltSince).
      expect(Object.keys(written).sort()).toEqual([
         "reseededTables",
         WRITES_KEY,
      ]);
      expect(writeTargetsIn(written)).toEqual([target("a")]);
   });

   it("drops a record that is not one", () => {
      expect(
         writeRecordsIn({
            [WRITES_KEY]: [
               target("a", 1),
               { physicalTableName: "x" },
               { ...target("b"), generation: 0 },
               { ...target("c"), rebuilt: "yes" },
            ],
         }),
      ).toEqual([target("a", 1)]);
   });
});

describe("the generations a run wrote", () => {
   const written = {
      sourceEntityId: "a",
      physicalTableName: "t_a",
      connectionName: "duckdb",
      generation: 3,
   };
   const ungenerated = {
      sourceEntityId: "b",
      physicalTableName: "t_b",
      connectionName: "duckdb",
   };

   it("outlive a target a reclaim dropped and forgot", () => {
      const before = withWriteTargets(null, [written, ungenerated]);
      const after = withWriteTargets(
         withForgottenGenerations(before, [written, ungenerated]),
         [],
      );
      expect(writeRecordsIn(after)).toEqual([]);
      expect(writtenGenerationsIn(after)).toEqual([
         { address: "a", generation: 3 },
      ]);
      // A later write of the targets keeps them.
      expect(
         writtenGenerationsIn(withWriteTargets(after, [ungenerated])),
      ).toEqual([{ address: "a", generation: 3 }]);
   });

   it("ignore a malformed kept generation", () => {
      expect(
         writtenGenerationsIn({
            forgottenGenerations: [
               { address: "a", generation: 0 },
               { address: 1, generation: 2 },
               "x",
            ],
         }),
      ).toEqual([]);
   });
});

describe("the generations a run recorded", () => {
   it("include those its manifest names, at the address each was built at", () => {
      const metadata = withWriteTargets(null, [
         {
            sourceEntityId: "a",
            physicalTableName: "t_a",
            connectionName: "duckdb",
            generation: 4,
         },
      ]);
      expect(
         generationsRecordedBy({
            metadata,
            manifest: {
               entries: {
                  b: {
                     sourceName: "b",
                     physicalTableName: "t_b",
                     builtAddress: "b",
                     generation: 2,
                  },
                  // Built at another address than it is filed under.
                  c: {
                     sourceName: "c",
                     physicalTableName: "t_c",
                     builtAddress: "c0",
                     generation: 3,
                  },
                  // An extract counts at its own address.
                  x: {
                     sourceName: "x",
                     physicalTableName: "t_x",
                     builtAddress: "x",
                     extract: { address: "x0" },
                     generation: 6,
                  },
                  // Names no address, or no generation: counted nowhere.
                  d: {
                     sourceName: "d",
                     physicalTableName: "t_d",
                     generation: 5,
                  },
                  e: {
                     sourceName: "e",
                     physicalTableName: "t_e",
                     builtAddress: "e",
                  },
               },
            } as never,
         }),
      ).toEqual([
         { address: "a", generation: 4 },
         { address: "b", generation: 2 },
         { address: "c0", generation: 3 },
         { address: "x0", generation: 6 },
      ]);
   });
});
