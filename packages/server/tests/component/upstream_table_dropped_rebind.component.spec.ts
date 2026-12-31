// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * N-07: one file, two stored sources, each over its own upstream table.
 * Build both, drop one upstream table, and bind again. The bind compiles
 * nothing that reads the dropped table, so the file keeps its model, and both
 * sources answer from their tables: a stored table serves within its freshness
 * bound when its upstream changes (docs/inputs.md, §5; `gone` declares no
 * window, so no bound).
 *
 * Postgres only, when `PUBLISHER_TEST_POSTGRES_URL` names one.
 */

import { PostgresConnection } from "@malloydata/db-postgres";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { Package } from "../../src/service/package/package";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { bindTables, heldModel } from "../../src/test_helpers/spec_environment";

const ENV = "e1";
const PKG = "pkg";
const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

const MODEL = `##! experimental { persistence }
#(materialize) name="n07_gone"
source: gone is warehouse.table('public.up_gone') -> {
  group_by: cat
  aggregate: n is count()
}

#(materialize) name="n07_kept"
source: kept is warehouse.table('public.up_kept') -> {
  group_by: cat
  aggregate: n is count()
}
`;

const Q = (s: string) =>
   `run: ${s} -> { group_by: cat, n_text is n::string; order_by: cat }`;

type Answer = { rows: unknown; kind?: string } | { error: string };

describe.skipIf(!POSTGRES_URL)(
   "N-07: an upstream table dropped, then a bind",
   () => {
      let restore: () => void;
      let root: string;
      let env: Environment;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let service: MaterializationService;
      let pkg: Package;
      let admin: PostgresConnection;
      const database = `n07_${process.pid}_${Date.now()}`;

      const ask = async (query: string): Promise<Answer> => {
         try {
            const result = await (await heldModel(pkg, "m.malloy"))!.runQuery(
               unrecordedAudit(),
               { query } as never,
               QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
            );
            return {
               rows: result.compactResult,
               kind: result.path?.servedBy?.kind,
            };
         } catch (e) {
            return { error: (e as Error).message };
         }
      };

      const build = async (): Promise<Materialization> => {
         const created = await service.createMaterialization(ENV, PKG, {});
         const running = (
            service as unknown as {
               runningAbortControllers: Map<string, unknown>;
            }
         ).runningAbortControllers;
         const deadline = Date.now() + 120_000;
         for (;;) {
            const m = await repo.getMaterializationById(created.id);
            if (m && ["MANIFEST_FILE_READY", "FAILED"].includes(m.status)) {
               while (running.has(created.id)) {
                  await new Promise((resolve) => setTimeout(resolve, 10));
               }
               return m;
            }
            if (Date.now() > deadline) throw new Error("run never settled");
            await new Promise((resolve) => setTimeout(resolve, 20));
         }
      };

      let firstRun: Materialization;
      const before: Record<string, Answer> = {};
      const after: Record<string, Answer> = {};

      beforeAll(async () => {
         restore = installSettings({
            env: {
               PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "0",
            },
         }).restore;
         await freshLoadPool();
         admin = new PostgresConnection({
            name: "admin",
            connectionString: POSTGRES_URL,
         });
         await admin.runSQL(`CREATE DATABASE ${database}`);
         const parsed = new URL(POSTGRES_URL!);
         root = fs.realpathSync(
            fs.mkdtempSync(path.join(os.tmpdir(), "upstream-table-dropped-")),
         );
         const envPath = path.join(root, "env");
         fs.mkdirSync(envPath);
         writePackageFiles(
            path.join(envPath, PKG),
            { "m.malloy": MODEL },
            { manifest: { name: PKG, description: "fixture" } },
         );
         db = new DuckDBConnection(":memory:");
         await db.initialize();
         await initializeSchema(db);
         await db.run(
            "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
            ["env-1", ENV, envPath],
         );
         repo = createDuckDBRepository(db);
         env = await Environment.create(
            ENV,
            envPath,
            [
               {
                  name: "warehouse",
                  type: "postgres",
                  postgresConnection: {
                     host: parsed.hostname,
                     port: Number(parsed.port || 5432),
                     userName: decodeURIComponent(parsed.username),
                     password: decodeURIComponent(parsed.password),
                     databaseName: database,
                  },
               } as never,
            ],
            [],
         );
         const warehouse = await env.getMalloyConnection("warehouse");
         await warehouse.runSQL(
            "CREATE TABLE public.up_gone AS SELECT * FROM (VALUES ('a'), ('a'), ('b')) AS x(cat)",
         );
         await warehouse.runSQL(
            "CREATE TABLE public.up_kept AS SELECT * FROM (VALUES ('c'), ('d'), ('d')) AS x(cat)",
         );
         await env.addPackage(PKG);
         pkg = await env.getPackage(parsePackageName(PKG), false);
         service = serviceOverEnvironment(
            () => repo,
            () => env,
         );
         firstRun = await build();
         before.gone = await ask(Q("gone"));
         before.kept = await ask(Q("kept"));

         await warehouse.runSQL("DROP TABLE public.up_gone");
         // No schema that was read before the drop is left to answer from.
         (warehouse as unknown as { schemaCache: object }).schemaCache = {};
         await bindTables(
            pkg,
            pkg.materialization().boundTables().boundDatabaseEntries() ?? {},
         );
         pkg = await env.getPackage(parsePackageName(PKG), false);
         after.gone = await ask(Q("gone"));
         after.kept = await ask(Q("kept"));
      }, 300_000);

      afterAll(async () => {
         await env?.closeAllConnections().catch(() => undefined);
         await db?.close();
         if (root) fs.rmSync(root, { recursive: true, force: true });
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`)
            .catch(() => undefined);
         await admin?.close();
         restore?.();
         await freshLoadPool();
      });

      it("built and served both tables before the drop", () => {
         expect(firstRun.status).toBe("MANIFEST_FILE_READY");
         expect(before.gone).toMatchObject({ kind: "materialized" });
         expect(before.kept).toMatchObject({ kind: "materialized" });
      });

      it("keeps the file's last good model: kept serves its table, no 424", async () => {
         expect(
            (await heldModel(pkg, "m.malloy"))!.getCompilationError(),
         ).toBeUndefined();
         expect(after.kept).toEqual({
            rows: [
               { cat: "c", n_text: "1" },
               { cat: "d", n_text: "2" },
            ],
            kind: "materialized",
         });
      });

      it("keeps answering gone from its table, within its bound, though its upstream is dropped", () => {
         expect(after.gone).toEqual(before.gone);
         expect(after.gone).toMatchObject({ kind: "materialized" });
      });

      it("reads no table as incompatible for an altered upstream", () => {
         const verdicts = pkg
            .materialization()
            .serveVerdicts()
            .filter(
               (v) =>
                  v.reason === "incompatible" &&
                  v.incompatibility?.code === "upstream_altered",
            );
         expect(verdicts).toEqual([]);
      });
   },
);
