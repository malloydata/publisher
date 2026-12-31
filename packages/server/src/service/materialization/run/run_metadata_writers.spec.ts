// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every writer of another run's metadata writes it whole, read-modify-write,
 * so they must not interleave: a run-record delete's forgetting of the
 * uniqueness passes (forgetUniquenessPasses) and a run start's superseded
 * marks (TableClaims.markSuperseded) both hold the package's table lock. So
 * does what the cleanup of replaced tables records once its drops are done.
 */

import { describe, expect, it } from "bun:test";
import type * as sinon from "sinon";
import type { Materialization } from "../../../storage/DatabaseInterface";
import {
   createMocks,
   UNVERSIONED_ENVIRONMENT,
} from "../../../test_helpers/materialization_service_harness";
import { makeMaterialization } from "../../../test_helpers/materialization_test_fixtures";
import { SUPERSEDED_TABLES_KEY, writeRecordsIn } from "../domain/serving_line";
import type { BuildInstruction } from "../domain/types";
import { INLINE_UNIQUENESS_KEY, uniquenessPassesIn } from "./inline_uniqueness";
import { KeyedLock } from "../../locks";
import { RENAMED_TABLES_KEY, type Reclaimer } from "./reclaimer";
import type { TableClaims } from "./table_claims";

/** A run store over a map, whose next listing can be held at a gate. */
function storeOver(
   ctx: ReturnType<typeof createMocks>,
   runs: Materialization[],
) {
   const rows = new Map(runs.map((r) => [r.id, structuredClone(r)]));
   let hold: { reached: () => void; gate: Promise<void> } | undefined;
   ctx.repository.listMaterializations.callsFake(async () => {
      const snapshot = [...rows.values()].map((r) => structuredClone(r));
      const held = hold;
      hold = undefined;
      if (held) {
         held.reached();
         await held.gate;
      }
      return snapshot;
   });
   ctx.repository.getMaterializationById.callsFake(async (id: string) =>
      rows.has(id) ? structuredClone(rows.get(id)!) : null,
   );
   ctx.repository.updateMaterialization.callsFake(
      async (id: string, updates: Partial<Materialization>) => {
         const row = rows.get(id);
         if (!row) throw new Error(`no run ${id}`);
         Object.assign(row, structuredClone(updates));
         return structuredClone(row);
      },
   );
   ctx.repository.deleteMaterialization.callsFake(async (id: string) => {
      rows.delete(id);
   });
   return {
      rows,
      /** Hold the next listing after it has read the rows; resolves once it is held. */
      holdNextListing(): { reached: Promise<void>; release: () => void } {
         let reached!: () => void;
         let release!: () => void;
         const atGate = new Promise<void>((r) => (reached = r));
         const gate = new Promise<void>((r) => (release = r));
         hold = { reached, gate };
         return { reached: atGate, release };
      },
   };
}

describe("writers of another run's metadata", () => {
   it("a run-record delete forgetting passes never undoes a superseded mark written meanwhile", async () => {
      const ctx = createMocks();
      const committed = (id: string, over: Partial<Materialization>) =>
         makeMaterialization({
            id,
            status: "MANIFEST_FILE_READY",
            completedAt: new Date("2026-01-02"),
            ...over,
         });
      const store = storeOver(ctx, [
         committed("gone", { metadata: { mode: "auto" } }),
         // Records a uniqueness pass, and an entry for `orders_t` built from
         // definition A.
         committed("prev", {
            metadata: {
               mode: "auto",
               [INLINE_UNIQUENESS_KEY]: {
                  passes: {
                     d: {
                        joinedAddress: "address-J",
                        joinedTable: "customers_t",
                     },
                  },
                  checks: [],
               },
            },
            manifest: {
               builtAt: "2026-01-02T00:00:00Z",
               entries: {
                  a: {
                     sourceEntityId: "address-A",
                     physicalTableName: "orders_t",
                     connectionName: "duckdb",
                  },
               },
               strict: false,
            } as unknown as Materialization["manifest"],
         }),
         makeMaterialization({ id: "next", status: "PENDING" }),
      ]);

      // A pass the reader keeps, so the check below sees it forgotten.
      expect(
         Object.keys(uniquenessPassesIn(store.rows.get("prev")!.metadata)!),
      ).toEqual(["d"]);

      // The delete reads the runs, and is held before it writes them back.
      const held = store.holdNextListing();
      const deletion = ctx.service.deleteMaterialization(
         "my-env",
         "pkg",
         "gone",
      );
      await held.reached;

      // Meanwhile a run starts that rebuilds `orders_t` from definition B,
      // which marks prev's entry superseded.
      const claims = (ctx.service as unknown as { claims: TableClaims }).claims;
      const claim = claims.claimTables("env-1", "pkg", "next", [
         {
            sourceEntityId: "address-B",
            physicalTableName: "orders_t",
            connectionName: "duckdb",
         } as unknown as BuildInstruction,
      ]);
      // Give the claim every chance to land before the delete resumes.
      for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
      held.release();
      await Promise.all([deletion, claim]);

      const prev = store.rows.get("prev")!;
      expect(prev.metadata?.[SUPERSEDED_TABLES_KEY]).toEqual(["orders_t"]);
      expect(uniquenessPassesIn(prev.metadata)).toEqual({});
      expect(store.rows.has("gone")).toBe(false);
   });

   it("a cleanup of replaced tables never undoes a mark written during its drops", async () => {
      const ctx = createMocks();
      const packageLock = new KeyedLock("package");
      (ctx.environmentStore.getEnvironment as sinon.SinonStub).resolves({
         ...UNVERSIONED_ENVIRONMENT,
         getPackage: async () => ({
            getVersionId: () => undefined,
            getMalloyConnection: async () => undefined,
         }),
         withPackageLock: (name: string, fn: () => Promise<unknown>) =>
            packageLock.withLock(name, fn),
         getLoadedPackages: () => [],
         getVersionService: () => null,
      });
      const entry = (physicalTableName: string) => ({
         sourceEntityId: "address-A",
         physicalTableName,
         connectionName: "duckdb",
      });
      const committed = (
         id: string,
         day: number,
         table: string,
         metadata: Record<string, unknown> = {},
      ) =>
         makeMaterialization({
            id,
            status: "MANIFEST_FILE_READY",
            createdAt: new Date(Date.UTC(2026, 0, day)),
            completedAt: new Date(Date.UTC(2026, 0, day)),
            metadata: { mode: "auto", ...metadata },
            manifest: {
               builtAt: "2026-01-02T00:00:00Z",
               entries: { "address-A": entry(table) },
               strict: false,
            } as unknown as Materialization["manifest"],
         });
      const store = storeOver(ctx, [
         committed("old", 1, "orders__p1a2b3c4d"),
         committed("now", 2, "orders_t", {
            [RENAMED_TABLES_KEY]: [
               {
                  sourceEntityId: "address-A",
                  previousName: "orders__p1a2b3c4d",
                  physicalTableName: "orders_t",
                  connectionName: "duckdb",
               },
            ],
         }),
         makeMaterialization({
            id: "next",
            status: "FAILED",
            version: "1.0.0",
         }),
      ]);
      const { claims, reclaimer } = ctx.service as unknown as {
         claims: TableClaims;
         reclaimer: Reclaimer;
      };

      const dropped: string[] = [];
      const { deps } = reclaimer as unknown as {
         deps: { dropManifestEntries: (...args: unknown[]) => Promise<[]> };
      };
      deps.dropManifestEntries = async (...args) => {
         dropped.push(
            ...(args[5] as { physicalTableName: string }[]).map(
               (e) => e.physicalTableName,
            ),
         );
         // Meanwhile a version's run starts, which takes the table lock and
         // not the package's, to build `orders_t` from definition B.
         await claims.claimTables("env-1", "pkg", "next", [
            {
               sourceEntityId: "address-B",
               physicalTableName: "orders_t",
               connectionName: "duckdb",
            } as unknown as BuildInstruction,
         ]);
         return [];
      };
      await reclaimer.reclaimRenamedTables(
         "my-env",
         "pkg",
         "now",
         {},
         async () => true,
      );

      expect(dropped).toEqual(["orders__p1a2b3c4d"]);
      const now = store.rows.get("now")!;
      expect(now.metadata?.[RENAMED_TABLES_KEY]).toBeUndefined();
      expect(now.metadata?.[SUPERSEDED_TABLES_KEY]).toEqual(["orders_t"]);
   });

   it("a run-record delete forgetting passes never undoes a reseed a building run records meanwhile", async () => {
      const ctx = createMocks();
      const passes = {
         passes: {
            d: { joinedAddress: "address-J", joinedTable: "customers_t" },
         },
         checks: [],
      };
      const store = storeOver(ctx, [
         makeMaterialization({
            id: "gone",
            status: "MANIFEST_FILE_READY",
            completedAt: new Date("2026-01-02"),
            metadata: { mode: "auto" },
         }),
         // A run still building, whose record carries passes.
         makeMaterialization({
            id: "building",
            status: "PENDING",
            metadata: { mode: "auto", [INLINE_UNIQUENESS_KEY]: passes },
         }),
      ]);

      // The delete reads the runs, and is held before it writes them back.
      const held = store.holdNextListing();
      const deletion = ctx.service.deleteMaterialization(
         "my-env",
         "pkg",
         "gone",
      );
      await held.reached;

      // Meanwhile the building run records a reseed, without the table
      // lock (it writes from inside its build).
      const claims = (ctx.service as unknown as { claims: TableClaims }).claims;
      const record = {
         sourceEntityId: "addr",
         physicalTableName: "orders_t",
         connectionName: "duckdb",
         generation: 3,
      };
      await claims.recordReseed("building", record);
      held.release();
      await deletion;

      const building = store.rows.get("building")!;
      expect(writeRecordsIn(building.metadata ?? null)).toEqual([
         { ...record, rebuilt: true },
      ]);
      expect(store.rows.has("gone")).toBe(false);
   });
});

describe("a run record's delete", () => {
   /** The environment the service resolves, with real package and version locks. */
   function lockedEnvironment(
      ctx: ReturnType<typeof createMocks>,
      versioned: boolean,
   ) {
      const packageLock = new KeyedLock("package");
      const versionLock = new KeyedLock("versionSlot");
      const environment = {
         ...UNVERSIONED_ENVIRONMENT,
         getPackage: async () => ({ getVersionId: () => undefined }),
         withPackageLock: (name: string, fn: () => Promise<unknown>) =>
            packageLock.withLock(name, fn),
         getVersionService: () =>
            versioned
               ? {
                    withVersionLock: (
                       name: string,
                       version: string,
                       fn: () => Promise<unknown>,
                    ) => versionLock.withLock(`${name}@${version}`, fn),
                 }
               : null,
      };
      (ctx.environmentStore.getEnvironment as sinon.SinonStub).resolves(
         environment,
      );
      return { packageLock, versionLock };
   }

   /** Whether the delete reached the store while `hold` was held, then after. */
   async function deletedWhileHeld(
      ctx: ReturnType<typeof createMocks>,
      hold: (fn: () => Promise<void>) => Promise<void>,
      deleteIt: () => Promise<void>,
   ): Promise<[boolean, boolean]> {
      let release!: () => void;
      const gate = new Promise<void>((r) => (release = r));
      let held!: () => void;
      const holding = new Promise<void>((r) => (held = r));
      const holder = hold(async () => {
         held();
         await gate;
      });
      await holding;
      const deletion = deleteIt();
      for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
      const during = ctx.repository.deleteMaterialization.called;
      release();
      await Promise.all([holder, deletion]);
      return [during, ctx.repository.deleteMaterialization.called];
   }

   it("of an unversioned run waits for the package lock a reclaim of its line holds", async () => {
      const ctx = createMocks();
      storeOver(ctx, [
         makeMaterialization({ id: "gone", status: "MANIFEST_FILE_READY" }),
      ]);
      const { packageLock } = lockedEnvironment(ctx, false);
      expect(
         await deletedWhileHeld(
            ctx,
            (fn) => packageLock.withLock("pkg", fn),
            () => ctx.service.deleteMaterialization("my-env", "pkg", "gone"),
         ),
      ).toEqual([false, true]);
   });

   it("of a version's run waits for that version's lock a reclaim of its line holds", async () => {
      const ctx = createMocks();
      storeOver(ctx, [
         makeMaterialization({
            id: "gone",
            status: "MANIFEST_FILE_READY",
            version: "1.0.0",
         }),
      ]);
      const { versionLock } = lockedEnvironment(ctx, true);
      // The service resolves the version the route names; this spec names
      // none, so the record's own version decides the lock.
      (
         ctx.service as unknown as {
            getMaterialization: (...args: unknown[]) => Promise<unknown>;
         }
      ).getMaterialization = async () =>
         makeMaterialization({
            id: "gone",
            status: "MANIFEST_FILE_READY",
            version: "1.0.0",
         });
      (
         ctx.service as unknown as {
            committer: { rebindLoadedVersions: () => Promise<boolean> };
         }
      ).committer.rebindLoadedVersions = async () => true;
      expect(
         await deletedWhileHeld(
            ctx,
            (fn) => versionLock.withLock("pkg@1.0.0", fn),
            () => ctx.service.deleteMaterialization("my-env", "pkg", "gone"),
         ),
      ).toEqual([false, true]);
   });
});
