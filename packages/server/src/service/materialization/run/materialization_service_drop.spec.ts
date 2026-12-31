// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as sinon from "sinon";
import { InvalidStateTransitionError } from "../../../errors";
import { makeMaterialization } from "../../../test_helpers/materialization_test_fixtures";
import {
   buildEnvironmentStub,
   createMocks,
   UNVERSIONED_ENVIRONMENT,
   withQueryMetadataOn,
} from "../../../test_helpers/materialization_service_harness";
import { Reclaimer, tablesIngested } from "./reclaimer";
import { resetMaterializationTelemetryForTesting } from "../../../materialization_metrics";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../../test_helpers/metrics_harness";
import { installSettings } from "../../../test_helpers/settings_env";

/**
 * Delete and cleanup: deleteMaterialization (state guards, record-only,
 * serve-binding rebinds), and the reclaim's table drop and its telemetry.
 */

describe("deleteMaterialization", () => {
   let ctx: ReturnType<typeof createMocks>;

   beforeEach(() => {
      ctx = createMocks();
   });

   describe("deleteMaterialization rebinds serve bindings (both tiers)", () => {
      const storageEntry = {
         se1: {
            sourceEntityId: "se1",
            sourceName: "daily",
            physicalTableName: "daily__mabc",
            connectionName: "wh",
            storageDestinationName: "lake",
            schema: [{ name: "a", type: "BIGINT" }],
         },
      };

      function setupEnv(): {
         storageSpy: sinon.SinonStub;
         databaseSpy: sinon.SinonStub;
      } {
         const storageSpy = sinon.stub().resolves();
         const databaseSpy = sinon.stub().resolves();
         (ctx.environmentStore.getEnvironment as sinon.SinonStub).resolves({
            ...UNVERSIONED_ENVIRONMENT,
            getPackage: sinon
               .stub()
               .resolves({ getMalloyConnection: async () => ({}) }),
            getApiConnection: () => ({ name: "lake", type: "duckdb" }),
            getEnvironmentName: () => "env",
            getEnvironmentPath: () => "/test",
            withPackageLock: async (_n: string, fn: () => Promise<unknown>) =>
               fn(),
            // What the rebind read binds: database always, storage= when
            // the read returns it.
            rebindPackageFromStore: async (
               packageName: string,
               read: () => Promise<{
                  database: unknown;
                  extracts?: unknown;
               }>,
            ) => {
               const { database, extracts } = await read();
               await databaseSpy(packageName, database);
               if (extracts !== undefined)
                  await storageSpy(packageName, extracts);
            },
         });
         ctx.repository.getMaterializationById.resolves(
            makeMaterialization({
               status: "MANIFEST_FILE_READY",
               // eslint-disable-next-line @typescript-eslint/no-explicit-any
               manifest: { entries: {} } as any,
            }),
         );
         return { storageSpy, databaseSpy };
      }

      it("re-derives storage and database bindings from the next-latest materialization", async () => {
         const { restore } = installSettings({
            env: {},
         });
         try {
            const { storageSpy, databaseSpy } = setupEnv();
            // The latest REMAINING successful run carries a storage entry.
            ctx.repository.listMaterializations.resolves([
               makeMaterialization({
                  id: "m-prev",
                  status: "MANIFEST_FILE_READY",
                  // eslint-disable-next-line @typescript-eslint/no-explicit-any
                  manifest: { entries: storageEntry } as any,
               }),
            ]);

            await ctx.service.deleteMaterialization("my-env", "pkg", "mat-1");

            expect(storageSpy.calledOnce).toBe(true);
            expect(Object.keys(storageSpy.firstCall.args[1])).toContain("se1");
            // Database is re-derived too (with no database entries ⇒ cleared).
            expect(databaseSpy.calledOnce).toBe(true);
            expect(databaseSpy.firstCall.args[1]).toEqual({});
         } finally {
            restore();
         }
      });

      it("clears both tiers' bindings when no successful materialization remains (on)", async () => {
         const { restore } = installSettings({
            env: {},
         });
         try {
            const { storageSpy, databaseSpy } = setupEnv();
            ctx.repository.listMaterializations.resolves([]); // none remain

            await ctx.service.deleteMaterialization("my-env", "pkg", "mat-1");

            expect(storageSpy.calledOnce).toBe(true);
            expect(storageSpy.firstCall.args[1]).toEqual({}); // empty ⇒ serve live
            expect(databaseSpy.calledOnce).toBe(true);
            expect(databaseSpy.firstCall.args[1]).toEqual({});
         } finally {
            restore();
         }
      });

      it("clears both tiers when no materialization remains", async () => {
         const { storageSpy, databaseSpy } = setupEnv();
         ctx.repository.listMaterializations.resolves([]); // none remain
         await ctx.service.deleteMaterialization("my-env", "pkg", "mat-1");
         expect(storageSpy.calledOnce).toBe(true);
         expect(storageSpy.firstCall.args[1]).toEqual({});
         expect(databaseSpy.calledOnce).toBe(true);
         expect(databaseSpy.firstCall.args[1]).toEqual({});
      });
   });

   describe("deleteMaterialization", () => {
      const terminal = ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"] as const;
      for (const status of terminal) {
         it(`deletes a ${status} materialization`, async () => {
            ctx.repository.getMaterializationById.resolves(
               makeMaterialization({ status }),
            );
            await ctx.service.deleteMaterialization("my-env", "pkg", "mat-1");
            expect(
               ctx.repository.deleteMaterialization.calledOnceWith("mat-1"),
            ).toBe(true);
         });
      }

      const active = ["PENDING", "MANIFEST_ROWS_READY"] as const;
      for (const status of active) {
         it(`rejects deleting a ${status} materialization`, async () => {
            ctx.repository.getMaterializationById.resolves(
               makeMaterialization({ status }),
            );
            await expect(
               ctx.service.deleteMaterialization("my-env", "pkg", "mat-1"),
            ).rejects.toThrow(InvalidStateTransitionError);
            expect(ctx.repository.deleteMaterialization.called).toBe(false);
         });
      }

      it("deletes the record only, never dropping a table", async () => {
         const runSQL = sinon.stub().resolves();
         const getMalloyConnection = sinon.stub().resolves({ runSQL });
         (ctx.environmentStore.getEnvironment as sinon.SinonStub).resolves({
            getPackage: sinon.stub().resolves({ getMalloyConnection }),
            withPackageLock: async (_n: string, fn: () => Promise<unknown>) =>
               fn(),
         });
         ctx.repository.getMaterializationById.resolves(
            makeMaterialization({
               status: "MANIFEST_FILE_READY",
               manifest: {
                  builtAt: new Date().toISOString(),
                  strict: false,
                  entries: {
                     b1: {
                        sourceEntityId: "b1",
                        physicalTableName: "orders_mz__p0123abcd",
                        connectionName: "duckdb",
                     },
                  },
               },
            }),
         );

         await ctx.service.deleteMaterialization("my-env", "pkg", "mat-1");

         expect(getMalloyConnection.called).toBe(false);
         expect(runSQL.called).toBe(false);
         expect(
            ctx.repository.deleteMaterialization.calledOnceWith("mat-1"),
         ).toBe(true);
      });
   });
});

/**
 * The drop a reclaim makes (an archived or deleted version's tables, a table
 * a rename replaced), called directly: a run's delete never drops a table.
 */
describe("dropManifestEntries", () => {
   let ctx: ReturnType<typeof createMocks>;

   beforeEach(() => {
      ctx = createMocks();
   });

   const ORDERS = {
      sourceEntityId: "b1",
      physicalTableName: "orders_mz__p0123abcd",
      connectionName: "duckdb",
   };

   function reclaimer(): Reclaimer {
      return new Reclaimer({
         repository: () => ctx.repository,
         host: {} as never,
         lifecycle: {} as never,
         dropManifestEntries: async () => [],
      });
   }

   function drop(
      runSQL: sinon.SinonStub,
      entries: Parameters<Reclaimer["dropManifestEntries"]>[5],
      dialectName = "duckdb",
      environment: unknown = { getApiConnection: () => undefined },
      skipped?: Parameters<Reclaimer["dropManifestEntries"]>[8],
      stillReferenced = new Set<string>(),
   ) {
      return reclaimer().dropManifestEntries(
         environment as never,
         "my-env",
         "pkg",
         "mat-1",
         "reclaim",
         entries,
         stillReferenced,
         async () => ({ runSQL, dialectName }) as never,
         skipped,
      );
   }

   it("routes a storage entry to a destination-aware RW drop, best-effort", async () => {
      // A non-storage destination type refuses the RW drop at its gate
      // (pre-session), exercising the routing and the best-effort failure
      // handling without a live DuckDB attach.
      const environment = buildEnvironmentStub({
         destinations: { lake: { name: "lake", type: "postgres" } },
         environmentPath: "/test",
      });
      const entry = {
         sourceEntityId: "se1",
         sourceName: "daily",
         physicalTableName: "daily__p0123abcd",
         connectionName: "wh",
         storageDestinationName: "lake",
      };

      const owed = await drop(sinon.stub().resolves(), [entry], "duckdb", {
         ...UNVERSIONED_ENVIRONMENT,
         ...environment,
      });

      expect(environment.getStorageDestination.calledWith("lake")).toBe(true);
      expect(owed).toEqual([entry]);
   });

   it("skips a table a run marks as a later release's ingest filled, in a destination or a connection, named with the mark or without, and drops the next entry", async () => {
      const environment = buildEnvironmentStub({
         destinations: { lake: { name: "lake", type: "postgres" } },
         environmentPath: "/test",
      });
      const dlt = { digest: "sha256:0" };
      const landed = {
         sourceEntityId: "se1",
         physicalTableName: "shop.orders",
         connectionName: "lake",
         destination: "lake",
         dlt,
      };
      // As a run that recorded writing it and never committed names it.
      const inConnection = { ...ORDERS, physicalTableName: "shop.items" };
      const ingested = tablesIngested([
         { manifest: { entries: { se1: landed } } },
         { metadata: { writes: [{ ...inConnection, dlt }] } },
      ] as never);
      const runSQL = sinon.stub().resolves();
      const skipped: Parameters<Reclaimer["dropManifestEntries"]>[5] = [];
      const owed = await drop(
         runSQL,
         [landed, inConnection, ORDERS],
         "duckdb",
         { ...UNVERSIONED_ENVIRONMENT, ...environment },
         skipped,
         ingested,
      );

      expect(owed).toEqual([]);
      expect(skipped).toEqual([landed, inConnection]);
      expect(environment.getStorageDestination.called).toBe(false);
      const sent = runSQL.getCalls().map((c) => c.args[0] as string);
      expect(sent).toContain('DROP TABLE IF EXISTS "orders_mz__p0123abcd"');
      expect(sent.filter((q) => q.includes("shop"))).toEqual([]);
   });

   it("drops nothing at an author's name whose place was not reached when its mark was asked for, though it is reached after", async () => {
      const runSQL = sinon.stub().resolves({ rows: [] });
      let reaches = 0;
      const skipped: Parameters<Reclaimer["dropManifestEntries"]>[5] = [];
      const named = { ...ORDERS, physicalTableName: "orders_report" };
      const owed = await reclaimer().dropManifestEntries(
         { getApiConnection: () => undefined } as never,
         "my-env",
         "pkg",
         "mat-1",
         "reclaim",
         [named],
         new Set(),
         async () =>
            reaches++ === 0
               ? undefined
               : ({ runSQL, dialectName: "duckdb" } as never),
         skipped,
      );
      expect(owed).toEqual([]);
      expect(skipped).toEqual([named]);
      expect(runSQL.called).toBe(false);
   });

   for (const deletes of [false, true]) {
      it(`${deletes ? "leaves" : "owes"} a table at an author's name in a destination no longer configured${deletes ? ", when a delete asks" : ""}`, async () => {
         const named = {
            ...ORDERS,
            physicalTableName: "orders_report",
            storageDestinationName: "gone",
         };
         const skipped: Parameters<Reclaimer["dropManifestEntries"]>[5] = [];
         const owed = await reclaimer().dropManifestEntries(
            {
               ...UNVERSIONED_ENVIRONMENT,
               ...buildEnvironmentStub({
                  destinations: {},
                  environmentPath: "/test",
               }),
            } as never,
            "my-env",
            "pkg",
            "mat-1",
            "reclaim",
            [named],
            new Set(),
            async () => undefined,
            skipped,
            false,
            undefined,
            deletes,
         );
         expect(owed).toEqual(deletes ? [] : [named]);
         expect(skipped).toEqual(deletes ? [named] : []);
      });
   }

   it("drops a manifest table and its staging", async () => {
      const runSQL = sinon.stub().resolves();
      expect(await drop(runSQL, [ORDERS])).toEqual([]);
      const dropped = runSQL.getCalls().map((c) => c.args[0] as string);
      expect(dropped).toContain('DROP TABLE IF EXISTS "orders_mz__p0123abcd"');
      expect(dropped.some((s) => s.includes('"orders_mz__p0123abcd_'))).toBe(
         true,
      );
   });

   it("dialect-quotes the drop DDL from the live connection (backtick + container path)", async () => {
      const runSQL = sinon.stub().resolves();
      // Container path on a hyphenated BigQuery project: each segment must
      // be backtick-quoted independently.
      await drop(
         runSQL,
         [
            {
               sourceEntityId: "b1",
               physicalTableName: "my-proj.ds.engaged__p0123abcd",
               connectionName: "bq",
            },
         ],
         "standardsql",
      );
      const dropped = runSQL.getCalls().map((c) => c.args[0] as string);
      expect(dropped).toContain(
         "DROP TABLE IF EXISTS `my-proj`.`ds`.`engaged__p0123abcd`",
      );
   });

   it("returns a table whose drop failed as owed, and never throws", async () => {
      const owed = await drop(sinon.stub().rejects(new Error("boom")), [
         ORDERS,
      ]);
      expect(owed).toEqual([ORDERS]);
   });
});

describe("table drop telemetry", () => {
   let ctx: ReturnType<typeof createMocks>;
   let harness: MetricsHarness;
   withQueryMetadataOn();

   beforeEach(async () => {
      ctx = createMocks();
      harness = await startMetricsHarness();
      // Drop cached instruments so recordDropTables re-binds to this provider.
      resetMaterializationTelemetryForTesting();
   });

   afterEach(async () => {
      resetMaterializationTelemetryForTesting();
      await harness.shutdown();
   });

   const DROP_COUNTER = "publisher_materialization_drop_tables_total";

   function dropOrders(runSQL: sinon.SinonStub) {
      return new Reclaimer({
         repository: () => ctx.repository,
         host: {} as never,
         lifecycle: {} as never,
         dropManifestEntries: async () => [],
      }).dropManifestEntries(
         { getApiConnection: () => undefined } as never,
         "my-env",
         "pkg",
         "mat-1",
         "reclaim",
         [
            {
               sourceEntityId: "b1",
               physicalTableName: "orders_mz__p0123abcd",
               connectionName: "duckdb",
            },
         ],
         new Set(),
         async () => ({ runSQL, dialectName: "duckdb" }) as never,
      );
   }

   it("meters a drop Publisher makes on its own as occasion=reclaim", async () => {
      const runSQL = sinon.stub().resolves();
      const reclaimer = new Reclaimer({
         repository: () => ctx.repository,
         host: {} as never,
         lifecycle: {} as never,
         dropManifestEntries: async () => [],
      });
      const owed = await reclaimer.dropManifestEntries(
         { getApiConnection: () => undefined } as never,
         "my-env",
         "pkg",
         "mat-1",
         "reclaim",
         [
            {
               sourceEntityId: "b1",
               physicalTableName: "orders_mz__p0123abcd",
               connectionName: "duckdb",
            },
         ],
         new Set(),
         async () => ({ runSQL, dialectName: "duckdb" }) as never,
      );

      expect(owed).toEqual([]);
      expect(
         await harness.collectCounter(DROP_COUNTER, {
            outcome: "success",
            tier: "database",
            occasion: "reclaim",
         }),
      ).toBe(1);
   });

   it("tags the retiring drops as ops work", async () => {
      // A drop is warehouse work someone accounts for later, and it is the one
      // statement an operator goes looking for after a table disappears.
      const runSQL = sinon.stub().resolves();
      await dropOrders(runSQL);

      expect(runSQL.callCount).toBeGreaterThan(0);
      for (const call of runSQL.getCalls()) {
         expect(call.args[1]?.queryMetadata).toMatchObject({
            class: "ops",
            environment: "my-env",
            package: "pkg",
            run_id: "mat-1",
         });
      }
   });

   it("meters a failed drop as outcome=failure", async () => {
      // The drop is best-effort: a failure is metered but never surfaces.
      // The ownership probe reads (a probe it cannot read owes the drop
      // instead, reclaim_unread_ownership.spec.ts); the DROP fails.
      const runSQL = sinon.stub();
      runSQL.resolves({ rows: [] });
      runSQL.withArgs(sinon.match(/^DROP/)).rejects(new Error("drop boom"));
      await dropOrders(runSQL);

      expect(
         await harness.collectCounter(DROP_COUNTER, { outcome: "failed" }),
      ).toBe(1);
   });
});
