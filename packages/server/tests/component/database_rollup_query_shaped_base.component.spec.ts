// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A database rollup over a query-shaped base whose query reads a stored
 * upstream, through the real package bind, on Postgres: the result groups and
 * orders a string the base's own pipeline passes through, so the column has
 * no path from the entry point. The rollup's build read the upstream's table
 * in the same warehouse (its entry's `builtFrom`), so the column is judged
 * by the upstream's recorded contract and the source's field as the bind
 * read it, and the rollup answers, equal to live. A base that computes the
 * string (`upper`) still answers live, and so does the rollup once the
 * upstream's source column is re-collated after the builds (from the next
 * bind, as an entry path's read does).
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
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { heldModel } from "../../src/test_helpers/spec_environment";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

const MODEL = `##! experimental { persistence }
source: raw is warehouse.sql("""
  SELECT * FROM (VALUES
    (1, 'electronics'), (2, 'books'), (3, 'books'), (4, 'Books'), (5, 'toys'),
    (6, 'apple')
  ) AS t(id, category)
""")

#(materialize) name="qb_up"
source: up is raw extend { primary_key: id }

source: base is up -> { group_by: category, id }
source: r_base is base extend {
  #(rollup) grain=["category"]
  measure: rc is count()
}

source: base_upper is up -> { group_by: category_u is upper(category), id }
source: r_upper is base_upper extend {
  #(rollup) grain=["category_u"]
  measure: ru is count()
}
`;

const CASES: { name: string; query: string; leg: string }[] = [
   {
      name: "a string the base passes through, grouped and ordered",
      query: "run: r_base -> { group_by: category; aggregate: rc; order_by: rc desc, category }",
      leg: "rollup",
   },
   {
      name: "a string the base computes",
      query: "run: r_upper -> { group_by: category_u; aggregate: ru; order_by: ru desc, category_u }",
      leg: "live",
   },
];

interface Fixture {
   root: string;
   env: Environment;
   pkg: Package;
   repo: ResourceRepository;
   db: DuckDBConnection;
   service: MaterializationService;
}

async function fixture(warehouse: unknown, model = MODEL): Promise<Fixture> {
   const root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "rollup-query-base-")),
   );
   const envPath = path.join(root, "env");
   fs.mkdirSync(envPath);
   writePackageFiles(
      path.join(envPath, PKG),
      { "m.malloy": model },
      { manifest: { name: PKG, description: "fixture" } },
   );
   const db = new DuckDBConnection(":memory:");
   await db.initialize();
   await initializeSchema(db);
   await db.run(
      "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
      [ENV_ID, ENV, envPath],
   );
   const repo = createDuckDBRepository(db);
   const env = await Environment.create(ENV, envPath, [warehouse as never], []);
   await env.addPackage(PKG);
   const pkg = await env.getPackage(parsePackageName(PKG), false);
   const service = serviceOverEnvironment(
      () => repo,
      () => env,
   );
   return { root, env, pkg, repo, db, service };
}

/** One auto-run, to its settled record. */
async function build(f: Fixture): Promise<Materialization> {
   const created = await f.service.createMaterialization(ENV, PKG, {});
   const running = (
      f.service as unknown as { runningAbortControllers: Map<string, unknown> }
   ).runningAbortControllers;
   const deadline = Date.now() + 60_000;
   for (;;) {
      const m = await f.repo.getMaterializationById(created.id);
      if (
         m &&
         ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
      ) {
         while (running.has(created.id)) {
            await new Promise((resolve) => setTimeout(resolve, 10));
         }
         return (await f.repo.getMaterializationById(created.id)) ?? m;
      }
      if (Date.now() > deadline) throw new Error("run never settled");
      await new Promise((resolve) => setTimeout(resolve, 20));
   }
}

async function ask(
   f: Fixture,
   query: string,
): Promise<{ rows: unknown; kind?: string }> {
   const result = await (await heldModel(f.pkg, "m.malloy"))!.runQuery(
      unrecordedAudit(),
      { query } as never,
      QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
   );
   return {
      rows: result.compactResult,
      kind: result.path?.servedBy?.kind,
   };
}

describe.skipIf(!POSTGRES_URL)(
   "a database rollup over a query-shaped base reading a stored upstream (Postgres)",
   () => {
      let f: Fixture | undefined;
      let admin: PostgresConnection | undefined;
      let database: string | undefined;
      let run: Materialization | undefined;
      const live: Record<string, unknown> = {};
      const served: Record<string, { rows: unknown; kind?: string }> = {};

      beforeAll(async () => {
         await freshLoadPool();
         database = `qb_${process.pid}_${Date.now()}`;
         admin = new PostgresConnection({
            name: "admin",
            connectionString: POSTGRES_URL,
         });
         await admin.runSQL(
            `CREATE DATABASE ${database} LOCALE 'en_US.utf8' ENCODING 'UTF8' TEMPLATE template0`,
         );
         const parsed = new URL(POSTGRES_URL!);
         f = await fixture({
            name: "warehouse",
            type: "postgres",
            postgresConnection: {
               host: parsed.hostname,
               port: Number(parsed.port || 5432),
               userName: decodeURIComponent(parsed.username),
               password: decodeURIComponent(parsed.password),
               databaseName: database,
            },
         });
         for (const c of CASES) live[c.name] = (await ask(f, c.query)).rows;
         run = await build(f);
         for (const c of CASES) served[c.name] = await ask(f, c.query);
      }, 300_000);
      afterAll(async () => {
         await f?.env.closeAllConnections().catch(() => undefined);
         await f?.db.close();
         if (f) fs.rmSync(f.root, { recursive: true, force: true });
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`)
            .catch(() => undefined);
         await admin?.close();
         await freshLoadPool();
      });

      it("builds the upstream and both rollups, each rollup recording the upstream's table", () => {
         expect(run?.status).toBe("MANIFEST_FILE_READY");
         const entries = Object.values(
            (
               run!.manifest as {
                  entries: Record<
                     string,
                     {
                        physicalTableName: string;
                        sourceEntityId: string;
                        builtFrom?: { sourceEntityId: string }[];
                     }
                  >;
               }
            ).entries,
         );
         const up = entries.find((e) => e.physicalTableName.includes("qb_up"));
         expect(up).toBeDefined();
         const rollups = entries.filter((e) => e !== up);
         expect(rollups.length).toBe(2);
         for (const r of rollups) {
            expect(r.builtFrom?.map((b) => b.sourceEntityId)).toContain(
               up!.sourceEntityId,
            );
         }
      });

      for (const c of CASES) {
         it(`${c.name}: answers from the ${c.leg === "live" ? "source" : c.leg}, equal to live`, () => {
            expect(JSON.stringify(served[c.name].rows)).toBe(
               JSON.stringify(live[c.name]),
            );
            expect(served[c.name].kind).toBe(c.leg);
         });
      }
   },
);

const DRIFT_MODEL = `##! experimental { persistence }
source: raw is warehouse.table('public.src')

#(materialize) name="qd_up"
source: up is raw extend { primary_key: id }

source: base is up -> { group_by: category, id }
source: r_base is base extend {
  #(rollup) grain=["category"]
  measure: rc is count()
}

source: live_base is warehouse.table('public.src') -> { group_by: category, id }
`;

describe.skipIf(!POSTGRES_URL)(
   "the same rollup once the upstream's source column is re-collated (Postgres)",
   () => {
      const Q =
         "run: r_base -> { group_by: category; aggregate: rc; order_by: rc desc, category }";
      const LIVE =
         "run: live_base -> { group_by: category; aggregate: rc is count(); order_by: rc desc, category }";
      let f: Fixture | undefined;
      let admin: PostgresConnection | undefined;
      let warehouse: PostgresConnection | undefined;
      let database: string | undefined;
      let before: { rows: unknown; kind?: string } | undefined;
      let after: { rows: unknown; kind?: string } | undefined;
      let live: unknown;

      beforeAll(async () => {
         await freshLoadPool();
         database = `qd_${process.pid}_${Date.now()}`;
         admin = new PostgresConnection({
            name: "admin",
            connectionString: POSTGRES_URL,
         });
         await admin.runSQL(
            `CREATE DATABASE ${database} LOCALE 'en_US.utf8' ENCODING 'UTF8' TEMPLATE template0`,
         );
         const parsed = new URL(POSTGRES_URL!);
         parsed.pathname = `/${database}`;
         warehouse = new PostgresConnection({
            name: "w",
            connectionString: parsed.toString(),
         });
         await warehouse.runSQL(`CREATE TABLE src (id int, category text)`);
         await warehouse.runSQL(
            `INSERT INTO src VALUES (1,'electronics'),(2,'books'),(3,'books'),(4,'Books'),(5,'toys'),(6,'apple')`,
         );
         f = await fixture(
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
            },
            DRIFT_MODEL,
         );
         await build(f);
         before = await ask(f, Q);
         // Out of band, after the builds: live now orders `category` byte-wise.
         await warehouse.runSQL(
            `ALTER TABLE src ALTER COLUMN category TYPE text COLLATE "C"`,
         );
         // The next run binds again, reading the source's fields afresh.
         await build(f);
         after = await ask(f, Q);
         live = (await ask(f, LIVE)).rows;
      }, 300_000);
      afterAll(async () => {
         await f?.env.closeAllConnections().catch(() => undefined);
         await f?.db.close();
         if (f) fs.rmSync(f.root, { recursive: true, force: true });
         await warehouse?.close();
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`)
            .catch(() => undefined);
         await admin?.close();
         await freshLoadPool();
      });

      it("answers from the rollup before the change", () => {
         expect(before?.kind).toBe("rollup");
      });

      it("answers live after it, equal to live", () => {
         expect(after?.kind).toBe("live");
         expect(JSON.stringify(after?.rows)).toBe(JSON.stringify(live));
      });
   },
);
