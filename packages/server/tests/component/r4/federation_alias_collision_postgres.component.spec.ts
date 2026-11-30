// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A Postgres connection and a DuckLake storage destination that share a name,
 * through the production path (Environment, Package, MaterializationService's
 * build and bind).
 *
 * Connection and destination names are separate namespaces, so `lake` may
 * name both. A `storage=` build holds the destination and the federated
 * source in one DuckDB session: the destination under its own name, the
 * source under a fresh internal alias. Before that alias, the source was
 * attached under its connection's name, and the build failed on the two
 * attaches contending for one database name. Here it builds, a stored source
 * and one stacked on it serve equal to live, and live queries on the
 * connection still read the connection's warehouse, not the lake.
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
import * as fs from "fs";
import * as path from "path";
import { unrecordedAudit } from "../../../src/service/access_record";
import { Environment } from "../../../src/service/environment";
import { parsePackageName } from "../../../src/service/identity";
import type { MaterializationService } from "../../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../../src/service/model_query_request";
import type {
   Materialization,
   ResourceRepository,
} from "../../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../../src/storage/duckdb/DuckDBConnection";
import { freshLoadPool } from "../../../src/test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../src/test_helpers/temp_storage";

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
/** The one name the connection and the destination share. */
const SHARED = "lake";

setDefaultTimeout(600_000);

const SEED = `CREATE TABLE public.orders AS SELECT * FROM (VALUES
   ('a', 'east', 10), ('a', 'west', 5), ('b', 'east', 7), ('c', 'west', 2)
 ) AS t(category, region, amount)`;

const MODEL = `source: orders_raw is ${SHARED}.table('public.orders')

#@ persist storage="${SHARED}" name="fedalias_by_category"
source: by_category is orders_raw -> {
  group_by: category
  aggregate: amt is amount.sum(), n is count()
}

#@ persist storage="${SHARED}" name="fedalias_top"
source: top is by_category -> {
  group_by: category
  aggregate: amt is amt.sum()
}
`;

/** Unordered rows as strings, each row's values in column order. */
function asStrings(rows: unknown): string[] {
   return (rows as Record<string, unknown>[])
      .map((r) => JSON.stringify(Object.values(r).map((v) => String(v))))
      .sort();
}

interface Answer {
   rows: unknown;
   servedFrom: string | null;
}

describe.skipIf(!POSTGRES_URL)(
   "a connection and a storage destination that share a name",
   () => {
      const token = Math.random().toString(36).slice(2, 8);
      const warehouse = `fedalias_wh_${token}`;
      const catalog = `fedalias_lake_${token}`;
      let admin: PostgresConnection;
      let root: string;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let env: Environment | undefined;
      let service: MaterializationService;
      let restore = () => {};
      let run: Materialization | undefined;
      const live = new Map<string, Answer>();

      async function ask(malloy: string): Promise<Answer> {
         const pkg = await env!.getPackage(parsePackageName(PKG), false);
         const m = pkg.getModel("orders.malloy");
         if (!m) throw new Error("orders.malloy did not load");
         const result = await m.runQuery(
            unrecordedAudit(),
            { query: malloy } as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         );
         return {
            rows: result.compactResult,
            servedFrom: result.servedFrom ?? null,
         };
      }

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

      const STORED = [
         [
            "a stored source over the connection",
            "run: by_category -> { group_by: category; aggregate: a is amt.sum(), c is n.sum() }",
         ],
         [
            "a stored source stacked on it",
            "run: top -> { group_by: category; aggregate: a is amt.sum() }",
         ],
      ] as const;
      const RAW =
         "run: orders_raw -> { group_by: category, region; aggregate: a is amount.sum() }";

      beforeAll(async () => {
         restore = installSettings({ env: {} }).restore;
         await freshLoadPool();
         ({ root, db, repo } = await openTempStorage("fedalias-pg-", {
            id: ENV_ID,
            name: ENV,
         }));
         admin = new PostgresConnection({
            name: "admin",
            connectionString: POSTGRES_URL!,
         });
         await admin.runSQL(`CREATE DATABASE ${warehouse}`);
         await admin.runSQL(`CREATE DATABASE ${catalog}`);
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
         await seed.runSQL(SEED);
         await seed.close();
         const envPath = path.join(root, "env");
         writePackageFiles(
            path.join(envPath, PKG),
            { "orders.malloy": MODEL },
            { manifest: { name: PKG, description: "shared-name federation" } },
         );
         const bucket = path.join(root, "bucket");
         fs.mkdirSync(bucket);
         env = await Environment.create(
            ENV,
            envPath,
            [
               {
                  name: SHARED,
                  type: "postgres",
                  postgresConnection: { ...pg, databaseName: warehouse },
               } as never,
            ],
            [
               {
                  name: SHARED,
                  type: "ducklake",
                  ducklakeConnection: {
                     catalog: {
                        postgresConnection: { ...pg, databaseName: catalog },
                     },
                     storage: { bucketUrl: bucket },
                  },
               } as never,
            ],
         );
         await env.addPackage(PKG);
         service = serviceOverEnvironment(
            () => repo,
            () => env!,
         );
         for (const q of [...STORED.map(([, q]) => q), RAW]) {
            live.set(q, await ask(q));
         }
         run = await build();
      });

      afterAll(async () => {
         await env?.closeAllConnections().catch(() => undefined);
         if (db) await disposeTempStorage({ db, root });
         for (const name of [warehouse, catalog]) {
            await admin
               ?.runSQL(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`)
               .catch(() => undefined);
         }
         await admin?.close().catch(() => undefined);
         restore();
         await freshLoadPool();
      });

      it("builds every stored source", () => {
         expect([run?.status, run?.error ?? null]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         const entries = Object.values(
            (
               run!.manifest as {
                  entries: Record<
                     string,
                     { sourceName?: string; error?: string }
                  >;
               }
            ).entries,
         );
         expect(
            entries
               .map((e) => [e.sourceName, e.error ?? null])
               .sort((a, b) => String(a[0]).localeCompare(String(b[0]))),
         ).toEqual([
            ["by_category", null],
            ["top", null],
         ]);
      });

      for (const [name, q] of STORED) {
         it(`serves ${name} from storage, equal to live`, async () => {
            const l = live.get(q)!;
            expect(l.servedFrom).toBeNull();
            const s = await ask(q);
            expect(asStrings(s.rows)).toEqual(asStrings(l.rows));
            expect(s.servedFrom).toBe("storage");
         });
      }

      it("still answers the connection's own rows live, from its warehouse", async () => {
         const l = live.get(RAW)!;
         const s = await ask(RAW);
         expect(s.servedFrom).toBeNull();
         expect(asStrings(s.rows)).toEqual(asStrings(l.rows));
         expect(asStrings(s.rows)).toEqual(
            asStrings([
               { category: "a", region: "east", a: 10 },
               { category: "a", region: "west", a: 5 },
               { category: "b", region: "east", a: 7 },
               { category: "c", region: "west", a: 2 },
            ]),
         );
      });
   },
);
