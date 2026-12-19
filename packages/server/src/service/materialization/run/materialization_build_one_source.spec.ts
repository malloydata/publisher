// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Manifest } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { installSettings } from "../../../test_helpers/settings_env";
import { currentSessionScope } from "../../sessions/scope";
import { applicationName } from "../../sessions/postgres_sessions";
import * as sinon from "sinon";
import { logger } from "../../../logger";
import { BuildInstruction } from "../domain/types";
import { linesMentioning } from "../../../test_helpers/log_lines";
import { fakeSource } from "../../../test_helpers/materialization_test_fixtures";
import {
   createMocks,
   withQueryMetadataOn,
} from "../../../test_helpers/materialization_service_harness";
import { fakeContractReads } from "../../../test_helpers/contract_fixture";

// Builds over fake connections, which answer no catalog query.
fakeContractReads();

/**
 * buildOneSource: the database CTAS/swap, the SQL it issues and the metadata
 * it carries, and the upstream reuse it reports.
 */

describe("buildOneSource", () => {
   let ctx: ReturnType<typeof createMocks>;
   withQueryMetadataOn();
   beforeEach(() => {
      ctx = createMocks();
   });

   function callBuildOneSource(
      connection: { runSQL: sinon.SinonStub },
      physicalTableName: string,
      dialectName?: string,
      manifest: Manifest = new Manifest(),
      metadata?: {
         source?: Record<string, string>;
         package?: Record<string, string>;
         connection?: Record<string, string>;
         context?: Record<string, string | undefined>;
      },
   ): Promise<{ sourceEntityId: string; physicalTableName: string }> {
      const source = fakeSource({
         name: "orders",
         sourceEntityId: "abcdef1234567890",
         sql: "SELECT * FROM t",
         dialectName,
         queryMetadata: metadata?.source,
      });
      const instruction: BuildInstruction = {
         sourceEntityId: "abcdef1234567890",
         materializedTableId: "mt-1",
         generation: 1,
         physicalTableName,
         realization: "COPY",
      };
      return (
         ctx.service.collaborators as unknown as {
            buildOneSource: (options: {
               persistSource: unknown;
               instruction: BuildInstruction;
               connection: unknown;
               manifest: Manifest;
               environment: unknown;
               builtEntries: Record<string, unknown>;
               buildMetadata?: unknown;
            }) => Promise<{
               sourceEntityId: string;
               physicalTableName: string;
            }>;
         }
      ).buildOneSource({
         persistSource: source,
         instruction,
         connection,
         manifest,
         environment: {
            getApiConnection: () => {
               if (metadata?.connection) {
                  return { queryMetadata: metadata.connection };
               }
               throw new Error("no connection config in this database test");
            },
            getEnvironmentName: () => "env",
            getEnvironmentPath: () => "/tmp/env",
         },
         // A database build with no prior storage upstreams.
         builtEntries: {},
         buildMetadata: metadata
            ? {
                 packageMaterialization: metadata.package
                    ? {
                         schedule: null,
                         freshness: null,
                         queryMetadata: metadata.package,
                      }
                    : null,
                 context: metadata.context ?? { queryClass: "materialize" },
              }
            : undefined,
      });
   }

   it("tags every statement of the build with the resolved metadata", async () => {
      // One unit of work: the warehouse's query history has to show the staging
      // drop, the CTAS, the swap and the rename as the same build.
      const runSQL = sinon.stub().resolves();
      await callBuildOneSource({ runSQL }, "orders_v1", undefined, undefined, {
         connection: { deployment: "eu" },
         package: { team: "finance", tier: "bronze" },
         source: { tier: "gold" },
         context: { queryClass: "materialize", runId: "run-7" },
      });

      const bags = runSQL.getCalls().map((c) => c.args[1]?.queryMetadata);
      // The staging drop, the CTAS, the swap, and the read of the built
      // table's column types (database_native_types.ts).
      expect(bags).toHaveLength(4);
      for (const bag of bags) {
         expect(bag).toEqual({
            deployment: "eu",
            team: "finance",
            // The source's own declaration wins over the package's.
            tier: "gold",
            class: "materialize",
            run_id: "run-7",
            source: "orders",
         });
      }
   });

   it("issues untagged statements when nothing declares metadata", async () => {
      // No metadata context (an internal caller) means the statements are exactly
      // what they were before this existed.
      const runSQL = sinon.stub().resolves();
      await callBuildOneSource({ runSQL }, "orders_v1");
      for (const call of runSQL.getCalls()) {
         expect(call.args[1]?.queryMetadata).toBeUndefined();
      }
   });

   it("tags the cleanup drop after a failed build", async () => {
      // The cleanup statement belongs to the same build, and it is the one an
      // operator goes looking for after a failure.
      const runSQL = sinon.stub();
      runSQL.onCall(0).resolves();
      runSQL.onCall(1).rejects(new Error("create boom"));
      runSQL.onCall(2).resolves();
      await expect(
         callBuildOneSource({ runSQL }, "orders_v1", undefined, undefined, {
            source: { team: "finance" },
            context: { queryClass: "materialize" },
         }),
      ).rejects.toThrow("create boom");
      expect(runSQL.lastCall.args[1]?.queryMetadata).toEqual({
         team: "finance",
         class: "materialize",
         source: "orders",
      });
   });

   it("stages, swaps, and renames in a crash-safe order", async () => {
      const runSQL = sinon.stub().resolves();
      const entry = await callBuildOneSource({ runSQL }, "orders_v1");

      const sql = runSQL.getCalls().map((c) => c.args[0] as string);
      // DuckDB: the served table is dropped and replaced in one transaction,
      // so no reader finds the name missing.
      expect(sql).toEqual([
         'DROP TABLE IF EXISTS "orders_v1_abcdef12g001"',
         'CREATE TABLE "orders_v1_abcdef12g001" AS (SELECT * FROM t)',
         'BEGIN TRANSACTION;\nDROP TABLE IF EXISTS "orders_v1";\nALTER TABLE "orders_v1_abcdef12g001" RENAME TO "orders_v1";\nCOMMIT;',
         // Then the built table's column types (database_native_types.ts).
         'DESCRIBE "orders_v1"',
      ]);
      expect(entry.physicalTableName).toBe("orders_v1");
      expect(entry.sourceEntityId).toBe("abcdef1234567890");
   });

   it("qualifies the rename target on a session-relative dialect", async () => {
      // The swap assertions above all use a 1-part name, where the bare and
      // qualified targets are textually identical and cannot discriminate. On a
      // dialect that resolves a bare target against the session, a container-
      // qualified name must reach the RENAME as the same path the CREATE used,
      // or the finished table lands in the session's container instead -- a green
      // build that wrote to the wrong schema.
      const runSQL = sinon.stub().resolves();
      const entry = await callBuildOneSource(
         { runSQL },
         "MY_SCHEMA.orders_v1",
         "snowflake",
      );

      const sql = runSQL.getCalls().map((c) => c.args[0] as string);
      expect(sql).toEqual([
         'DROP TABLE IF EXISTS "MY_SCHEMA"."orders_v1_abcdef12g001"',
         'CREATE TABLE "MY_SCHEMA"."orders_v1_abcdef12g001" AS (SELECT * FROM t)',
         // Snowflake: renamed aside, the new table renamed in, the old dropped.
         'ALTER TABLE "MY_SCHEMA"."orders_v1" RENAME TO "MY_SCHEMA"."orders_v1_oabcdef12345"',
         'ALTER TABLE "MY_SCHEMA"."orders_v1_abcdef12g001" RENAME TO "MY_SCHEMA"."orders_v1"',
         'DROP TABLE IF EXISTS "MY_SCHEMA"."orders_v1_oabcdef12345"',
         "SELECT table_catalog, table_schema, table_name, column_name, data_type, numeric_precision, numeric_scale FROM information_schema.columns WHERE table_name = 'orders_v1' AND table_schema = 'MY_SCHEMA' ORDER BY ordinal_position",
      ]);
      // The manifest keeps the logical name the control plane sent.
      expect(entry.physicalTableName).toBe("MY_SCHEMA.orders_v1");
   });

   it("keeps the rename target bare on a container-relative dialect", async () => {
      // The other direction of the same wiring: BigQuery rejects a qualified
      // rename target, so a container-qualified name must still rename bare.
      const runSQL = sinon.stub().resolves();
      await callBuildOneSource(
         { runSQL },
         "mydataset.orders_v1",
         "standardsql",
      );

      const sql = runSQL.getCalls().map((c) => c.args[0] as string);
      expect(sql[2]).toBe(
         "ALTER TABLE `mydataset`.`orders_v1` RENAME TO `orders_v1_oabcdef12345`",
      );
      expect(sql[3]).toBe(
         "ALTER TABLE `mydataset`.`orders_v1_abcdef12g001` RENAME TO `orders_v1`",
      );
   });

   it("drops the staging table and rethrows when the build SQL fails", async () => {
      const runSQL = sinon.stub();
      runSQL.onCall(0).resolves(); // initial staging drop
      runSQL.onCall(1).rejects(new Error("create boom")); // CREATE TABLE AS
      runSQL.onCall(2).resolves(); // cleanup staging drop
      await expect(callBuildOneSource({ runSQL }, "orders_v1")).rejects.toThrow(
         "create boom",
      );
      expect(runSQL.lastCall.args[0]).toBe(
         'DROP TABLE IF EXISTS "orders_v1_abcdef12g001"',
      );
   });

   it("rethrows the original build error when staging cleanup also fails", async () => {
      const runSQL = sinon.stub();
      runSQL.onCall(0).resolves(); // initial staging drop
      runSQL.onCall(1).rejects(new Error("create boom")); // CREATE TABLE AS
      runSQL.onCall(2).rejects(new Error("cleanup boom")); // cleanup drop fails
      // The cleanup failure is swallowed (logged as a physical leak, a real
      // fault); the original build error is what propagates, so the run is
      // classified by its real cause rather than the cleanup noise.
      const errorSpy = spyOn(logger, "error");
      try {
         await expect(
            callBuildOneSource({ runSQL }, "orders_v1"),
         ).rejects.toThrow("create boom");
         const leaks = linesMentioning(errorSpy, "orders_v1_abcdef12g001");
         expect(leaks).toHaveLength(1);
         expect(String(leaks[0][0])).toContain("physical leak");
      } finally {
         errorSpy.mockRestore();
      }
      expect(runSQL.callCount).toBe(3);
      expect(runSQL.lastCall.args[0]).toBe(
         'DROP TABLE IF EXISTS "orders_v1_abcdef12g001"',
      );
   });

   it("drops staging when the build is cancelled mid-run (no _staging orphan)", async () => {
      // buildOneSource is cancellation-agnostic: a cancel surfaces as a thrown
      // build SQL and takes the same staging-cleanup path as a failure, so a
      // cancelled build leaves no orphaned _staging table behind.
      const runSQL = sinon.stub();
      runSQL.onCall(0).resolves(); // initial staging drop
      runSQL.onCall(1).rejects(new Error("Build cancelled")); // aborted mid-CREATE
      runSQL.onCall(2).resolves(); // cleanup staging drop
      await expect(callBuildOneSource({ runSQL }, "orders_v1")).rejects.toThrow(
         "Build cancelled",
      );
      expect(runSQL.lastCall.args[0]).toBe(
         'DROP TABLE IF EXISTS "orders_v1_abcdef12g001"',
      );
   });

   it("quotes each segment of a container path for a backtick dialect", async () => {
      const runSQL = sinon.stub().resolves();
      // Container path (dataset.table) on a backtick dialect (BigQuery): each
      // segment is quoted independently, and the rename targets the bare name.
      const entry = await callBuildOneSource(
         { runSQL },
         "ds.orders_v1",
         "standardsql",
      );

      const sql = runSQL.getCalls().map((c) => c.args[0] as string);
      expect(sql).toEqual([
         "DROP TABLE IF EXISTS `ds`.`orders_v1_abcdef12g001`",
         "CREATE TABLE `ds`.`orders_v1_abcdef12g001` AS (SELECT * FROM t)",
         "ALTER TABLE `ds`.`orders_v1` RENAME TO `orders_v1_oabcdef12345`",
         "ALTER TABLE `ds`.`orders_v1_abcdef12g001` RENAME TO `orders_v1`",
         "DROP TABLE IF EXISTS `ds`.`orders_v1_oabcdef12345`",
         "SELECT column_name, data_type FROM `ds`.INFORMATION_SCHEMA.COLUMNS WHERE table_name = 'orders_v1' ORDER BY ordinal_position",
      ]);
      expect(entry.physicalTableName).toBe("ds.orders_v1");
   });

   it("database build excludes a storage upstream from its warehouse manifest (mixed chain)", async () => {
      // A database downstream that reads a storage-materialized
      // upstream must NOT get the lake table name in its warehouse build SQL —
      // the warehouse can't resolve it. The storage upstream is excluded (⇒
      // inlined/recomputed); a database upstream is kept. The build SQL is
      // the first render; the second is the permissive full-manifest render
      // the reuse classification compares it with.
      const runSQL = sinon.stub().resolves();
      type SeenManifest = {
         entries?: Record<string, { tableName?: string }>;
         strict?: boolean;
      };
      const seenManifests: (SeenManifest | undefined)[] = [];
      const down = fakeSource({
         name: "down",
         sourceEntityId: "downdowndowndown",
         sql: "SELECT 1",
         onGetSQL: (o) => {
            seenManifests.push(
               (o as { buildManifest?: SeenManifest }).buildManifest,
            );
         },
      });
      const manifest = new Manifest();
      manifest.update("up_storage", { tableName: "daily__mabc" });
      manifest.update("up_pathc", { tableName: '"orders_v1"' });
      const builtEntries = {
         up_storage: {
            sourceEntityId: "up_storage",
            physicalTableName: "daily__mabc",
            storageDestinationName: "lake",
         },
         up_pathc: {
            sourceEntityId: "up_pathc",
            physicalTableName: "orders_v1",
            connectionName: "duckdb",
         },
      };
      await (
         ctx.service.collaborators as unknown as {
            buildOneSource: (...a: unknown[]) => Promise<unknown>;
         }
      ).buildOneSource({
         persistSource: down,
         // No destination: database.
         instruction: {
            sourceEntityId: "downdowndowndown",
            materializedTableId: "mt",
            generation: 1,
            physicalTableName: "down_v1",
            realization: "COPY",
         },
         connection: { runSQL },
         manifest,
         environment: {
            getApiConnection: () => {
               throw new Error("unused in the database build");
            },
            getEnvironmentName: () => "env",
            getEnvironmentPath: () => "/tmp/env",
         },
         builtEntries,
      });
      const [buildRender, compareRender] = seenManifests;
      expect(buildRender?.entries?.up_storage).toBeUndefined();
      expect(buildRender?.entries?.up_pathc?.tableName).toBe('"orders_v1"');
      expect(compareRender?.entries?.up_storage?.tableName).toBe("daily__mabc");
      expect(compareRender?.strict).toBe(false);
   });

   it("records the QUOTED just-built name in the build manifest (matches the CREATE)", async () => {
      // The build manifest feeds a downstream persist's FROM verbatim, so the
      // recorded name must be the SAME quoted path the CREATE used — else a
      // downstream built later in this run misses the case-preserved table on a
      // case-folding engine. buildManifest also passes through Malloy's canonical
      // path validation (requireCanonicalTablePathAnyDialect), so this proves the
      // quoted form is accepted, not just produced.
      const runSQL = sinon.stub().resolves();
      const manifest = new Manifest();
      await callBuildOneSource(
         { runSQL },
         "schema.orders_base",
         "snowflake",
         manifest,
      );
      expect(manifest.buildManifest.entries["abcdef1234567890"].tableName).toBe(
         '"schema"."orders_base"',
      );
      // The logical (unquoted) name is what the CREATE was told to produce, and
      // is exactly what quoteManifestTablePath quoted for the DDL — read mirrors write.
      const created = runSQL
         .getCalls()
         .map((c) => c.args[0] as string)
         .find((s) => s.startsWith("CREATE TABLE"))!;
      expect(created).toContain('"schema"."orders_base_abcdef12g001"');
   });
});

describe("buildOneSource names its run on every statement, with query metadata off", () => {
   let ctx: ReturnType<typeof createMocks>;
   let restore: (() => void) | undefined;
   beforeEach(() => {
      // The shipped default: query.metadataEnabled off.
      restore = installSettings({ env: {} }).restore;
      ctx = createMocks();
   });
   afterEach(() => restore?.());

   /** Build `orders` in `dialect`, recording each statement's bag, lane and session path. */
   async function buildOn(dialect: string) {
      const seen: {
         bag: unknown;
         lane: string | undefined;
         path: string | undefined;
      }[] = [];
      const runSQL = sinon.stub().callsFake(async (_sql, options) => {
         const scope = currentSessionScope();
         seen.push({
            bag: options?.queryMetadata,
            lane: scope?.lane,
            path: scope?.path,
         });
      });
      await (
         ctx.service.collaborators as unknown as {
            buildOneSource: (options: unknown) => Promise<unknown>;
         }
      ).buildOneSource({
         persistSource: fakeSource({
            name: "orders",
            sourceEntityId: "abcdef1234567890",
            sql: "SELECT * FROM t",
            dialectName: dialect,
         }),
         instruction: {
            sourceEntityId: "abcdef1234567890",
            materializedTableId: "mt-1",
            physicalTableName: "orders_v1",
            realization: "COPY",
         },
         connection: { runSQL },
         manifest: new Manifest(),
         environment: {
            getApiConnection: () => ({}),
            getEnvironmentName: () => "env",
            getEnvironmentPath: () => "/tmp/env",
         },
         builtEntries: {},
         buildMetadata: {
            packageMaterialization: null,
            context: { queryClass: "materialize", runId: "caller-run" },
            publisherRunId: "mat-9",
         },
      });
      return seen;
   }

   it.each(["standardsql", "snowflake"])(
      "tags each %s build statement publisher_run, the run's own id",
      async (dialect) => {
         const seen = await buildOn(dialect);
         expect(seen.length).toBeGreaterThan(0);
         for (const { bag } of seen) {
            expect(bag).toEqual({ publisher_run: "mat-9" });
         }
      },
   );

   it("leaves a statement whose tag would be a SQL comment untagged, and names the run in the session's path for application_name", async () => {
      const seen = await buildOn("postgres");
      for (const { bag } of seen) expect(bag).toBeUndefined();
      // The build's own statements; a catalog read goes in its own lane.
      const built = seen.filter((s) => s.lane === "build");
      expect(built.length).toBeGreaterThan(0);
      for (const { path } of built) expect(path).toBe("build/mat-9");
      expect(applicationName("build", "build/mat-9")).toBe(
         "malloy-publisher/build/build/mat-9",
      );
   });
});

describe("buildOneSource names its run on every statement, with query metadata off", () => {
   let ctx: ReturnType<typeof createMocks>;
   let restore: (() => void) | undefined;
   beforeEach(() => {
      // The shipped default: query.metadataEnabled off.
      restore = installSettings({ env: {} }).restore;
      ctx = createMocks();
   });
   afterEach(() => restore?.());

   /** Build `orders` in `dialect`, recording each statement's bag, lane and session path. */
   async function buildOn(dialect: string) {
      const seen: {
         bag: unknown;
         lane: string | undefined;
         path: string | undefined;
      }[] = [];
      const runSQL = sinon.stub().callsFake(async (_sql, options) => {
         const scope = currentSessionScope();
         seen.push({
            bag: options?.queryMetadata,
            lane: scope?.lane,
            path: scope?.path,
         });
      });
      await (
         ctx.service.collaborators as unknown as {
            buildOneSource: (options: unknown) => Promise<unknown>;
         }
      ).buildOneSource({
         persistSource: fakeSource({
            name: "orders",
            sourceEntityId: "abcdef1234567890",
            sql: "SELECT * FROM t",
            dialectName: dialect,
         }),
         instruction: {
            sourceEntityId: "abcdef1234567890",
            materializedTableId: "mt-1",
            physicalTableName: "orders_v1",
            realization: "COPY",
         },
         connection: { runSQL },
         manifest: new Manifest(),
         environment: {
            getApiConnection: () => ({}),
            getEnvironmentName: () => "env",
            getEnvironmentPath: () => "/tmp/env",
         },
         builtEntries: {},
         buildMetadata: {
            packageMaterialization: null,
            context: { queryClass: "materialize", runId: "caller-run" },
            publisherRunId: "mat-9",
         },
      });
      return seen;
   }

   it.each(["standardsql", "snowflake"])(
      "tags each %s build statement publisher_run, the run's own id",
      async (dialect) => {
         const seen = await buildOn(dialect);
         expect(seen.length).toBeGreaterThan(0);
         for (const { bag } of seen) {
            expect(bag).toEqual({ publisher_run: "mat-9" });
         }
      },
   );

   it("leaves a statement whose tag would be a SQL comment untagged, and names the run in the session's path for application_name", async () => {
      const seen = await buildOn("postgres");
      for (const { bag } of seen) expect(bag).toBeUndefined();
      // The build's own statements; a catalog read goes in its own lane.
      const built = seen.filter((s) => s.lane === "build");
      expect(built.length).toBeGreaterThan(0);
      for (const { path } of built) expect(path).toBe("build/mat-9");
      expect(applicationName("build", "build/mat-9")).toBe(
         "malloy-publisher/build/build/mat-9",
      );
   });
});

describe("buildOneSource reports upstreamReuse from the manifest it substituted from", () => {
   let ctx: ReturnType<typeof createMocks>;
   withQueryMetadataOn();
   beforeEach(() => {
      ctx = createMocks();
   });

   // The author model: `rollup` (the source being built) reads `daily`, a
   // persist source over a table.
   const modelDef = {
      contents: {
         orders: { sourceID: "orders@m", type: "table" },
         daily: {
            sourceID: "daily@m",
            type: "query_source",
            persistent: true,
            query: { structRef: "orders@m" },
         },
         rollup: {
            sourceID: "rollup@m",
            type: "query_source",
            persistent: true,
            query: { structRef: "daily@m" },
         },
      },
   };
   const planFacts = {
      persistSourceIds: new Set(["daily@m", "rollup@m"]),
      aliasesBySourceName: {},
      addressBySourceId: { "daily@m": "addr-daily", "rollup@m": "addr-rollup" },
      compilerKeyBySourceId: {
         "daily@m": "addr-daily",
         "rollup@m": "addr-rollup",
      },
   };

   async function build(
      manifest: Manifest,
      builtEntries: Record<string, unknown>,
      onGetSQL?: (sqlOpts: unknown) => void,
   ) {
      const source = fakeSource({
         name: "rollup",
         sourceEntityId: "addr-rollup",
         sql: "SELECT * FROM t",
         modelDef,
         onGetSQL,
      });
      const instruction: BuildInstruction = {
         sourceEntityId: "addr-rollup",
         materializedTableId: "mt-1",
         generation: 1,
         physicalTableName: "rollup_mz",
         realization: "COPY",
      };
      return (
         ctx.service.collaborators as unknown as {
            buildOneSource: (...args: unknown[]) => Promise<{
               upstreamReuse?: string;
            }>;
         }
      ).buildOneSource({
         persistSource: source,
         instruction,
         connection: { runSQL: sinon.stub().resolves(undefined) },
         manifest,
         environment: {
            getApiConnection: () => ({}),
            getEnvironmentName: () => "env",
            getEnvironmentPath: () => "/tmp/env",
         },
         builtEntries,
         planFacts,
      });
   }

   it("reused when the upstream's address is in the manifest, even as a thin reference with no name", async () => {
      const manifest = new Manifest();
      manifest.update("addr-daily", { tableName: "daily__g1" });
      const entry = await build(manifest, {
         "addr-daily": {
            sourceEntityId: "addr-daily",
            physicalTableName: "daily__g1",
            connectionName: "duckdb",
         },
      });
      expect(entry.upstreamReuse).toBe("reused");
   });
});
