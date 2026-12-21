// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The build gate end to end (D8 in docs/testing-design.md): a package whose
 * incremental `#(materialize)` source carries `#(test)` notes is built for
 * real on DuckDB, through the run, the package's own test reading and the
 * database tier. A delta whose rows break a row check never reaches the
 * table, and a full build whose rows break a table check never swaps in:
 * either way the source fails `tests_failed`, and the table built before
 * keeps serving.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";

const MODEL = `##! experimental.persistence
source: ev is duckdb.table('ev')

#(test) not_null=["amt"] description="Every event has an amount"
#(test) unique=["id"]
#(materialize) name="events" refresh="incremental" watermark="loaded_at" merge_key="id"
source: events is ev -> { select: id, loaded_at, amt }

#(materialize) name="ev_count"
source: ev_count is ev -> { aggregate: n is count() }
`;

type Row = Record<string, unknown>;
type Failure = { sourceName?: string; code?: string; reason: string };

describe("the build gate on an incremental #(materialize) source (component)", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restore: () => void;

   async function sql(text: string): Promise<Row[]> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const connection = await pkg.getMalloyConnection("duckdb");
      return (await connection.runSQL(text)).rows as Row[];
   }

   /** Wait for a run to settle, whatever its outcome. */
   async function settled(id: string): Promise<Materialization> {
      const deadline = Date.now() + 60_000;
      for (;;) {
         const m = await repo.getMaterializationById(id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
         ) {
            const running = (
               service as unknown as {
                  runningAbortControllers: Map<string, unknown>;
               }
            ).runningAbortControllers;
            while (running.has(id)) {
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            return (await repo.getMaterializationById(id))!;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   /** Start a run and wait for it to settle, whatever its outcome. */
   async function build(
      options: {
         reseed?: boolean;
         forceRefresh?: boolean;
         skipTestGate?: boolean;
      } = {},
   ): Promise<Materialization> {
      const created = await service.createMaterialization(
         ENV,
         PKG,
         options as never,
      );
      const deadline = Date.now() + 60_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
         ) {
            const running = (
               service as unknown as {
                  runningAbortControllers: Map<string, unknown>;
               }
            ).runningAbortControllers;
            while (running.has(created.id)) {
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            return (await repo.getMaterializationById(created.id))!;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   const failuresOf = (m: Materialization): Failure[] =>
      Object.values(
         ((m.manifest as { failures?: Record<string, Failure> } | null)
            ?.failures ?? {}) as Record<string, Failure>,
      );

   /** What the package serves for `events`, and where from. */
   async function served(): Promise<{ n: number; servedFrom?: string }> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const result = await pkg
         .getModel("m.malloy")!
         .runQuery(
            unrecordedAudit(),
            { query: "run: events -> { aggregate: n is count() }" } as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         );
      const row = (result.compactResult as unknown as Row[])[0];
      return {
         n: Number(row.n),
         servedFrom: result.servedFrom ?? undefined,
      };
   }

   const tick = () => new Promise((resolve) => setTimeout(resolve, 1100));

   beforeEach(async () => {
      restore = installSettings({ env: {} }).restore;
      await __setPackageLoadPoolForTests(null);
      ({ root, envPath, db, repo } = await openTempStorage("build-gate-", {
         id: ENV_ID,
         name: ENV,
      }));
      writePackageFiles(
         path.join(envPath, PKG),
         { "m.malloy": `source: none is duckdb.sql("SELECT 1 AS a")\n` },
         { manifest: { name: PKG, description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, []);
      await env.addPackage(PKG);
      await sql(`CREATE TABLE ev AS SELECT * FROM (VALUES
        (1, date_trunc('second', LOCALTIMESTAMP - INTERVAL 3 HOUR)::TIMESTAMP, 10.0::DOUBLE),
        (2, date_trunc('second', LOCALTIMESTAMP - INTERVAL 2 HOUR)::TIMESTAMP, 20.0)
      ) AS t(id, loaded_at, amt)`);
      fs.writeFileSync(path.join(envPath, PKG, "m.malloy"), MODEL);
      await env.getPackage(parsePackageName(PKG), true);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restore();
      await __setPackageLoadPoolForTests(null);
   });

   it("reads the source's tests into the gate, from the model the source is declared in", async () => {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const gates = [...pkg.buildTestGates().values()].flat();
      expect(gates.map((t) => t.name).sort()).toEqual([
         "events.not_null",
         "events.unique",
      ]);
   });

   it("keeps a delta with a null amount out of the table, and the table built before serves", async () => {
      const seed = await build();
      expect(seed.status).toBe("MANIFEST_FILE_READY");
      expect(await served()).toEqual({ n: 2, servedFrom: "database" });

      await sql(
         `INSERT INTO ev VALUES (3, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP, NULL)`,
      );
      await tick();
      const refused = await build();
      expect(failuresOf(refused)).toEqual([
         expect.objectContaining({
            sourceName: "events",
            code: "tests_failed",
         }),
      ]);
      expect(failuresOf(refused)[0].reason).toContain(
         "events.not_null: 1 failing row, 0 allowed",
      );
      // The delta never reached the table: it still holds the seed's rows.
      expect(await served()).toEqual({ n: 2, servedFrom: "database" });
   }, 120_000);

   it("gates the delta's rows once, and writes the rows it gated though the source changes before the write", async () => {
      await build();
      await sql(
         `INSERT INTO ev VALUES (3, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP, 30.0)`,
      );
      await tick();
      // The source changes after the gate reads the delta and before the
      // write: row 3's amount turns NULL, which the gate refuses.
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const connection = await pkg.getMalloyConnection("duckdb");
      const runSQL = connection.runSQL.bind(connection);
      let changed = false;
      connection.runSQL = (async (text: string, options?: unknown) => {
         const result = await runSQL(text, options as never);
         if (!changed && text.includes("__gate_delta")) {
            changed = true;
            await runSQL("UPDATE ev SET amt = NULL WHERE id = 3");
         }
         return result;
      }) as typeof connection.runSQL;
      try {
         const run = await build();
         expect(run.status).toBe("MANIFEST_FILE_READY");
      } finally {
         connection.runSQL = runSQL;
      }
      expect(changed).toBe(true);
      // The table holds the row as the gate read it, not the changed one.
      expect(
         (await sql("SELECT id, amt FROM events ORDER BY id")).map((r) => [
            Number(r.id),
            r.amt === null ? null : Number(r.amt),
         ]),
      ).toEqual([
         [1, 10],
         [2, 20],
         [3, 30],
      ]);
      // The staged rows were dropped.
      expect(
         await sql(
            "SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'events_%'",
         ),
      ).toEqual([]);
   }, 120_000);

   it("keeps the refused table serving when the run's other sources build", async () => {
      await build();
      expect(await served()).toEqual({ n: 2, servedFrom: "database" });
      await sql(
         `INSERT INTO ev VALUES (2, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP, 5.0)`,
      );
      const partial = await build({ reseed: true });
      expect(failuresOf(partial).map((f) => f.sourceName)).toEqual(["events"]);
      expect(await served()).toEqual({ n: 2, servedFrom: "database" });
   }, 120_000);

   it("keeps a full build with a repeated id from swapping in", async () => {
      await build();
      await sql(
         `INSERT INTO ev VALUES (2, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP, 5.0)`,
      );
      const refused = await build({ reseed: true });
      expect(failuresOf(refused)).toEqual([
         expect.objectContaining({ code: "tests_failed" }),
      ]);
      expect(failuresOf(refused)[0].reason).toContain("events.unique");
      expect(await served()).toEqual({ n: 2, servedFrom: "database" });
   }, 120_000);

   it("keeps the previous table serving when the gate refuses a forced rebuild", async () => {
      await build();
      expect(await served()).toEqual({ n: 2, servedFrom: "database" });
      await sql(
         `INSERT INTO ev VALUES (2, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP, 5.0)`,
      );
      const forced = await build({ forceRefresh: true });
      const [failure] = failuresOf(forced);
      expect(failure).toMatchObject({ code: "tests_failed" });
      // Counts only, by test.
      expect(
         (failure as unknown as { failedTests: unknown[] }).failedTests,
      ).toEqual([{ name: "events.unique", failures: 1, maxFailures: 0 }]);
      // Not live: the table the run before built still serves.
      expect(await served()).toEqual({ n: 2, servedFrom: "database" });
   }, 120_000);

   it("builds past the gate when the run asks to skip it, and records that it did", async () => {
      await build();
      await sql(
         `INSERT INTO ev VALUES (2, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP, 5.0)`,
      );
      const skipped = await build({ reseed: true, skipTestGate: true });
      expect(skipped.status).toBe("MANIFEST_FILE_READY");
      expect(failuresOf(skipped)).toEqual([]);
      expect(
         (skipped.metadata as Record<string, unknown>).testGateSkipped,
      ).toBe(true);
      // The repeated id the gate would have refused now serves.
      expect(await served()).toEqual({ n: 3, servedFrom: "database" });
      // The entry says it was built past the gate, and so does the package
      // while it is bound; the source with no gated tests is not marked.
      const entries = Object.values(
         (
            skipped.manifest as {
               entries?: Record<
                  string,
                  { sourceName?: string; testGateSkipped?: boolean }
               >;
            }
         ).entries ?? {},
      );
      expect(
         entries.find((e) => e.sourceName === "events")?.testGateSkipped,
      ).toBe(true);
      expect(
         entries.find((e) => e.sourceName === "ev_count")?.testGateSkipped,
      ).toBeUndefined();
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const warnings = pkg.getPackageMetadata().warnings ?? [];
      expect(warnings.filter((w) => w.code === "test-gate-skipped")).toEqual([
         expect.objectContaining({
            code: "test-gate-skipped",
            subject: "events",
         }),
      ]);
   }, 120_000);

   /** A package of two full sources, one gated, built by a host's instructions. */
   async function hostRuns() {
      // A full source with a table check, built by a host's instructions.
      fs.writeFileSync(
         path.join(envPath, PKG, "m.malloy"),
         `##! experimental.persistence
source: ev is duckdb.table('ev')

#(test) unique=["id"]
#(materialize) name="uev"
source: uev is ev -> { select: id, amt }

#(materialize) name="uev_n"
source: uev_n is ev -> { aggregate: n is count() }
`,
      );
      const pkg = await env.getPackage(parsePackageName(PKG), true);
      const plan = Object.entries(pkg.getBuildPlan()!.sources);
      const [sourceID, planned] = plan.find(([, s]) => s.name === "uev")!;
      const [countID, counted] = plan.find(([, s]) => s.name === "uev_n")!;
      // Both sources, so the run builds one while the gate refuses the
      // other: a run that builds nothing fails whole, and its host keeps
      // the manifest it bound before.
      // Each instructed run builds the next generation, as a host's does.
      let generation = 0;
      const instruct = (table: string) => {
         generation += 1;
         return service
            .createMaterialization(ENV, PKG, {
               buildInstructions: [
                  {
                     sourceEntityId: planned.sourceEntityId,
                     sourceID,
                     materializedTableId: `mt-${table}`,
                     generation,
                     physicalTableName: table,
                     realization: "COPY",
                  },
                  {
                     sourceEntityId: counted.sourceEntityId,
                     sourceID: countID,
                     materializedTableId: `mt-n-${table}`,
                     generation,
                     physicalTableName: `${table}_n`,
                     realization: "COPY",
                  },
               ],
            } as never)
            .then((created) => settled(created.id));
      };
      return { planned, instruct };
   }

   it("carries the previous entry into a host's run the gate refuses", async () => {
      const { planned, instruct } = await hostRuns();
      const first = await instruct("uev_t1");
      expect(first.status).toBe("MANIFEST_FILE_READY");
      await sql(
         `INSERT INTO ev VALUES (2, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP, 5.0)`,
      );
      const refused = await instruct("uev_t2");
      expect(failuresOf(refused)).toEqual([
         expect.objectContaining({ code: "tests_failed" }),
      ]);
      // The manifest the host binds names the table built before, so the
      // source keeps serving it, never live.
      const entries = (
         refused.manifest as {
            entries?: Record<
               string,
               { physicalTableName?: string; error?: string }
            >;
         }
      ).entries!;
      expect(entries[planned.sourceEntityId]).toMatchObject({
         physicalTableName: "uev_t1",
      });
      expect(entries[planned.sourceEntityId].error).toBeUndefined();
   }, 120_000);

   it("carries the entry the package serves into a host's run on a worker with no history of it", async () => {
      const { planned, instruct } = await hostRuns();
      const first = await instruct("uev_t1");
      expect(first.status).toBe("MANIFEST_FILE_READY");
      // The host binds its manifest by posting it, so there is no location
      // to read again, and this worker keeps no record of the run.
      await env.loadRunManifest({
         packageName: PKG,
         database: {
            [planned.sourceEntityId]: {
               tableName: "uev_t1",
               connectionName: "duckdb",
            },
         },
         extracts: {},
         commit: async () => {},
      });
      await repo.deleteMaterialization(first.id);
      await sql(
         `INSERT INTO ev VALUES (2, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP, 5.0)`,
      );
      const refused = await instruct("uev_t2");
      expect(failuresOf(refused)).toEqual([
         expect.objectContaining({ code: "tests_failed" }),
      ]);
      const entries = (
         refused.manifest as {
            entries?: Record<
               string,
               { physicalTableName?: string; error?: string }
            >;
         }
      ).entries!;
      // The table the package serves, as its binding names it (written as
      // SQL, which a manifest entry may be).
      const kept = entries[planned.sourceEntityId];
      expect(kept.error).toBeUndefined();
      expect(kept.physicalTableName?.replace(/"/g, "")).toBe("uev_t1");
   }, 120_000);

   it("reads the gate again after a publisher.json override, with no model reload", async () => {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const names = () =>
         [...pkg.buildTestGates().values()]
            .flat()
            .map((t) => t.name)
            .sort();
      expect(names()).toEqual(["events.not_null", "events.unique"]);
      // An override that lowers a test to warn takes it out of the gate.
      fs.writeFileSync(
         path.join(envPath, PKG, "publisher.json"),
         JSON.stringify({
            name: PKG,
            description: "fixture",
            tests: { overrides: { "events.unique": { severity: "warn" } } },
         }),
      );
      expect(names()).toEqual(["events.not_null"]);
   });

   it("marks a table built past the gate when any source on its address is gated", async () => {
      // Two sources of one SQL share an address and a table: the first is
      // gated, the second is not, and the table carries the gate of both.
      fs.writeFileSync(
         path.join(envPath, PKG, "m.malloy"),
         `##! experimental.persistence
source: ev is duckdb.table('ev')

#(test) unique=["id"]
#(materialize)
source: sa is ev -> { select: id, amt }

#(materialize)
source: sb is ev -> { select: id, amt }
`,
      );
      const pkg = await env.getPackage(parsePackageName(PKG), true);
      const addresses = new Set(
         Object.values(pkg.getBuildPlan()!.sources).map(
            (s) => s.sourceEntityId,
         ),
      );
      expect(addresses.size).toBe(1);
      const skipped = await build({ skipTestGate: true });
      expect(skipped.status).toBe("MANIFEST_FILE_READY");
      const entry = (
         skipped.manifest as {
            entries?: Record<string, { testGateSkipped?: boolean }>;
         }
      ).entries?.[[...addresses][0]];
      expect(entry?.testGateSkipped).toBe(true);
   }, 120_000);
});
