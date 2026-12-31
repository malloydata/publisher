// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Rollup conformance on a Postgres origin: each `#(rollup)` built in
 * Postgres, beside its base. The shapes are
 * conformance/rollup_postgres_shapes.ts, rendered for the database variant by
 * the conformance fixture's `renderFiles`; the package goes through the real
 * production path (Environment, Package, MaterializationService's build and
 * bind), as database_table_alter_at_bind does.
 *
 * Each query is answered live before the build, then served after it. The
 * served answer must equal live's, by R4's comparison and the strict one
 * (`answer_difference.ts`), and must have been answered as the shape says:
 * from a rollup (or, for the persisted-copy shape, the copy), from the
 * database, or declined and answered live.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a server the test may create
 * and drop databases on, e.g. `postgresql://postgres:pw@127.0.0.1:5432/postgres`.
 */

import { PostgresConnection } from "@malloydata/db-postgres";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as path from "path";
import { unrecordedAudit } from "../../../src/service/governance/access_record";
import { Environment } from "../../../src/service/environment/environment";
import { parsePackageName } from "../../../src/service/core/identity";
import type { MaterializationService } from "../../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../../src/service/query/model_query_request";
import type {
   Materialization,
   ResourceRepository,
} from "../../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../../src/storage/duckdb/DuckDBConnection";
import {
   type Row,
   rowDifference,
   strictRowDifference,
} from "../../../src/test_helpers/conformance/answer_difference";
import { freshLoadPool } from "../../../src/test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../src/test_helpers/temp_storage";
import {
   PG_RAW_MODEL,
   PG_SEED,
   ROLLUP_POSTGRES_SHAPES,
} from "./conformance/rollup_postgres_shapes";
import {
   type ConformanceQuery,
   type Expect,
   renderFiles,
   type Variant,
} from "./conformance/shapes";
import { heldModel } from "../../../src/test_helpers/spec_environment";

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";

setDefaultTimeout(600_000);

/** The conformance fixture's variant the shapes are rendered for. */
const VARIANT: Variant = "materialize_database";

interface Answer {
   rows: Row[];
   servedBy?: string;
   servedFrom: string | null;
   /** Why each rollup the router considered was not read. */
   declined: string[];
}

type Outcome = { answer: Answer } | { error: string };

function expectedOf(q: ConformanceQuery, variant: Variant): Expect {
   return typeof q.expect === "string"
      ? q.expect
      : (q.expect?.[variant] ?? "rollup");
}

describe.skipIf(!POSTGRES_URL)("rollup parity on a Postgres origin", () => {
   const shapes = ROLLUP_POSTGRES_SHAPES.filter(
      (s) => !s.variants || s.variants.includes(VARIANT),
   );
   const token = Math.random().toString(36).slice(2, 8);
   const warehouse = `rollup_pg_wh_${token}`;
   let admin: PostgresConnection;
   let root: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment | undefined;
   let service: MaterializationService;
   let restore = () => {};
   let run: Materialization | undefined;
   let warnings: { code?: string; message?: string }[] = [];
   const live = new Map<ConformanceQuery, Outcome>();
   const served = new Map<ConformanceQuery, Outcome>();

   async function ask(q: ConformanceQuery): Promise<Outcome> {
      const pkg = await env!.getPackage(parsePackageName(PKG), false);
      const model = await heldModel(pkg, q.model!);
      if (!model) return { error: `${q.model} did not load` };
      try {
         const result = await model.runQuery(
            unrecordedAudit(),
            { query: q.malloy } as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         );
         return {
            answer: {
               rows: result.compactResult as unknown as Row[],
               servedBy: result.path?.servedBy?.kind,
               servedFrom: result.servedFrom ?? null,
               declined: (result.path?.considered ?? [])
                  .filter((c) => c.kind === "rollup" && c.reason)
                  .map((c) => String(c.reason)),
            },
         };
      } catch (error) {
         return {
            error: error instanceof Error ? error.message : String(error),
         };
      }
   }

   /** One run of the package, to its settled record. */
   async function build(): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, PKG, {});
      const running = (
         service as unknown as {
            runningAbortControllers: Map<string, unknown>;
         }
      ).runningAbortControllers;
      const deadline = Date.now() + 300_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
         ) {
            while (running.has(created.id)) {
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            return (await repo.getMaterializationById(created.id)) ?? m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 50));
      }
   }

   beforeAll(async () => {
      restore = installSettings({
         env: {},
      }).restore;
      await freshLoadPool();
      ({ root, db, repo } = await openTempStorage("rollup-pg-", {
         id: ENV_ID,
         name: ENV,
      }));
      admin = new PostgresConnection({
         name: "admin",
         connectionString: POSTGRES_URL!,
      });
      // A binary (`C`) warehouse, as the shapes' expectations assume.
      await admin.runSQL(
         `CREATE DATABASE ${warehouse} LOCALE 'C' ENCODING 'UTF8' TEMPLATE template0`,
      );
      const parsed = new URL(POSTGRES_URL!);
      const pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      const seed = new PostgresConnection({
         name: "seed",
         connectionString: `${parsed.protocol}//${parsed.username}:${parsed.password}@${parsed.host}/${warehouse}`,
      });
      for (const sql of PG_SEED) await seed.runSQL(sql);
      await seed.close();

      const files: Record<string, string> = {};
      for (const shape of shapes) {
         Object.assign(files, renderFiles(shape, VARIANT));
      }
      files["raw.malloy"] = PG_RAW_MODEL;
      const envPath = path.join(root, "env");
      writePackageFiles(path.join(envPath, PKG), files, {
         manifest: { name: PKG, description: "rollup parity" },
      });
      env = await Environment.create(ENV, envPath, [
         {
            name: "pg",
            type: "postgres",
            postgresConnection: { ...pg, databaseName: warehouse },
         } as never,
      ]);
      await env.addPackage(PKG);
      service = serviceOverEnvironment(
         () => repo,
         () => env!,
      );
      for (const shape of shapes) {
         for (const q of shape.queries) live.set(q, await ask(q));
      }
      run = await build();
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      warnings = (pkg.getPackageMetadata().warnings ?? []).map((w) => ({
         code: (w as { code?: string }).code,
         message: (w as { message?: string }).message,
      }));
      for (const shape of shapes) {
         for (const q of shape.queries) served.set(q, await ask(q));
      }
   });

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      if (db) await disposeTempStorage({ db, root });
      for (const name of [warehouse]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin?.close().catch(() => undefined);
      restore();
      await freshLoadPool();
   });

   it("builds every rollup, with no failure and no rollup refused", () => {
      expect([run?.status, run?.error ?? null]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      const manifest = run?.manifest as {
         entries: Record<string, { origin?: string }>;
         failures?: Record<string, unknown>;
      };
      expect(manifest.failures ?? {}).toEqual({});
      expect(
         Object.values(manifest.entries).filter((e) => e.origin === "rollup")
            .length,
      ).toBeGreaterThan(0);
      expect(warnings.filter((w) => w.code?.startsWith("rollup-"))).toEqual([]);
   });

   for (const shape of shapes) {
      describe(shape.name, () => {
         for (const q of shape.queries) {
            const want = expectedOf(q, VARIANT);
            const how =
               want === "rollup"
                  ? "served from the rollup"
                  : want === "served"
                    ? "served from the persisted copy"
                    : "declined, answered live";
            it(`${q.name}: ${how}, equal to live`, () => {
               const l = live.get(q)!;
               const s = served.get(q)!;
               if ("error" in l) throw new Error(`live failed: ${l.error}`);
               if ("error" in s) {
                  throw new Error(`served failed: ${s.error}`);
               }
               expect(l.answer.servedBy ?? "live").toBe("live");
               expect(l.answer.rows.length).toBeGreaterThan(0);
               expect(
                  rowDifference(l.answer.rows, s.answer.rows),
               ).toBeUndefined();
               expect(
                  strictRowDifference(l.answer.rows, s.answer.rows),
               ).toBeUndefined();
               if (want === "rollup" || want === "served") {
                  expect(s.answer.servedBy).toBe(
                     want === "rollup" ? "rollup" : "materialized",
                  );
                  expect(s.answer.servedFrom).toBe("database");
               } else {
                  expect(s.answer.servedBy ?? "live").toBe("live");
                  expect(s.answer.declined).toContain(q.reason!);
               }
            });
         }
      });
   }
});
