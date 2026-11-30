// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A carried `storage=` table follows its content address to the source the
 * plan now holds there, through the real build, load and rebind path.
 *
 * A content address does not include the source's name. So renaming a
 * `storage=` `#@ persist` source with its SQL unchanged, or deleting one of
 * two sources that share an address, leaves the table at the same address
 * under a name the plan no longer has. The bind reads an entry only under the
 * name it records, so the next ordinary run, which carries the table rather
 * than rebuild it, records it under the current holder: the same table, the
 * same physical name, not rebuilt, now served under the new name.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL, for the warehouse and the DuckLake
 * destination's catalog.
 */

import { PostgresConnection } from "@malloydata/db-postgres";
import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/access_record";
import { Environment } from "../../src/service/environment";
import { parsePackageName } from "../../src/service/identity";
import { QueryPrivileges } from "../../src/service/model_query_request";
import { storageBindingResolverFor } from "../../src/service/versions/materialization_scope";
import type { Materialization } from "../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "restamp";

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;

interface Entry {
   sourceName?: string;
   sourceEntityId: string;
   physicalTableName?: string;
   builtAt?: string;
   storageDestinationName?: string;
}

interface Fixture {
   build(): Promise<Materialization>;
   /** Write `model` over the package's model and reload the package. */
   editModel(model: string): Promise<void>;
   /** How a query was answered: `materialized` from a table, else live. */
   servedBy(malloy: string): Promise<string | undefined>;
   storageBound(): Promise<string[]>;
   dispose(): Promise<void>;
}

async function fixture(model: string): Promise<Fixture> {
   const restore = installSettings({ env: {} }).restore;
   const token = Math.random().toString(36).slice(2, 8);
   const catalog = `restamp_lake_${token}`;
   const root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "carried-restamp-")),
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
   const admin = new PostgresConnection({
      name: "admin",
      connectionString: url!,
   });
   await admin.runSQL(`CREATE DATABASE ${catalog}`);
   const parsed = new URL(url!);
   const pg = {
      host: parsed.hostname,
      port: Number(parsed.port || 5432),
      userName: decodeURIComponent(parsed.username),
      password: decodeURIComponent(parsed.password),
   };
   const bucket = path.join(root, "bucket");
   fs.mkdirSync(bucket);
   const env = await Environment.create(
      ENV,
      envPath,
      [
         {
            name: "warehouse",
            type: "postgres",
            postgresConnection: {
               ...pg,
               databaseName: parsed.pathname.slice(1) || "postgres",
            },
         } as never,
      ],
      [
         {
            name: "lake",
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
   await repo.createPackage({
      environmentId: ENV_ID,
      name: PKG,
      description: "fixture",
      manifestPath: "",
   });
   env.setStorageBindingResolver(storageBindingResolverFor(repo, ENV_ID));
   const service = serviceOverEnvironment(
      () => repo,
      () => env,
   );
   const pkg = () => env.getPackage(parsePackageName(PKG), false, {});
   await pkg();

   return {
      build: async () => {
         const created = await service.createMaterialization(ENV, PKG, {});
         const deadline = Date.now() + 90_000;
         for (;;) {
            const m = await repo.getMaterializationById(created.id);
            if (
               m &&
               ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
            ) {
               // A run rebinds after its final status; done once the service
               // stops tracking it.
               const running = (
                  service as unknown as {
                     runningAbortControllers: Map<string, unknown>;
                  }
               ).runningAbortControllers;
               while (running.has(created.id)) {
                  await new Promise((resolve) => setTimeout(resolve, 10));
               }
               return (await repo.getMaterializationById(created.id)) ?? m;
            }
            if (Date.now() > deadline) throw new Error("run never settled");
            await new Promise((resolve) => setTimeout(resolve, 20));
         }
      },
      editModel: async (edited) => {
         const loaded = await pkg();
         fs.writeFileSync(
            path.join(loaded.getPackagePath(), "m.malloy"),
            edited,
         );
         // As `?reload=true` does: the package, and its build plan, again.
         await env.getPackage(parsePackageName(PKG), true, {});
      },
      servedBy: async (malloy) => {
         const model = (await pkg()).getModel("m.malloy");
         expect(model).toBeDefined();
         const result = await model!.runQuery(
            unrecordedAudit(),
            { query: malloy } as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         );
         return result.path?.servedBy?.kind;
      },
      storageBound: async () =>
         (await pkg())
            .materialization()
            .bindingState()
            .storageServeBindings.map((b) => b.sourceName ?? "")
            .sort(),
      dispose: async () => {
         await env.closeAllConnections().catch(() => undefined);
         await db.close();
         await admin
            .runSQL(`DROP DATABASE IF EXISTS ${catalog} WITH (FORCE)`)
            .catch(() => undefined);
         await admin.close().catch(() => undefined);
         fs.rmSync(root, { recursive: true, force: true });
         restore();
      },
   };
}

const RAW = `source: raw is warehouse.sql("""
  SELECT * FROM (VALUES ('a', 1.0), ('a', 2.0), ('b', 4.0)) AS t(cat, amt)
""")
`;

/** A `storage=` `#@ persist` source over `raw`, named `name`. */
const persisted = (name: string) => `
#@ persist storage="lake"
source: ${name} is raw -> { group_by: cat; aggregate: total is amt.sum() }
`;

const byCat = (source: string) =>
   `run: ${source} -> { group_by: cat; aggregate: t is total.sum() }`;

function entriesOf(m: Materialization): Entry[] {
   expect(m.status).toBe("MANIFEST_FILE_READY");
   return Object.values(
      (m.manifest as { entries: Record<string, Entry> }).entries,
   ).filter((e) => e.storageDestinationName === "lake");
}

describe.skipIf(!url)(
   "a carried storage= table is recorded under the source the plan holds at its address",
   () => {
      let fx: Fixture | undefined;
      afterEach(async () => {
         await fx?.dispose();
         fx = undefined;
      });

      it("a source renamed with its SQL unchanged: the next ordinary run carries its table under the new name, and the bind serves it", async () => {
         fx = await fixture(RAW + persisted("daily"));
         const [first] = entriesOf(await fx.build());
         expect(first.sourceName).toBe("daily");
         expect(await fx.servedBy(byCat("daily"))).toBe("materialized");

         await fx.editModel(RAW + persisted("daily_v2"));
         // Not served before a run: the entry still names `daily`.
         expect(await fx.servedBy(byCat("daily_v2"))).not.toBe("materialized");

         const [carried] = entriesOf(await fx.build());
         // The same table at the same address, carried, not rebuilt.
         expect(carried.sourceEntityId).toBe(first.sourceEntityId);
         expect(carried.physicalTableName).toBe(first.physicalTableName);
         expect(carried.builtAt).toBe(first.builtAt);
         expect(carried.sourceName).toBe("daily_v2");
         expect(await fx.storageBound()).toEqual(["daily_v2"]);
         expect(await fx.servedBy(byCat("daily_v2"))).toBe("materialized");
      });

      it("one of two sources sharing an address deleted: the next ordinary run carries the table under the other, and the bind serves it", async () => {
         fx = await fixture(RAW + persisted("daily_a") + persisted("daily_b"));
         const [first] = entriesOf(await fx.build());
         // One table for both; the entry names one, and the bind serves both.
         expect(await fx.storageBound()).toEqual(["daily_a", "daily_b"]);
         const named = first.sourceName!;
         const other = named === "daily_a" ? "daily_b" : "daily_a";

         await fx.editModel(RAW + persisted(other));

         const [carried] = entriesOf(await fx.build());
         expect(carried.sourceEntityId).toBe(first.sourceEntityId);
         expect(carried.physicalTableName).toBe(first.physicalTableName);
         expect(carried.builtAt).toBe(first.builtAt);
         expect(carried.sourceName).toBe(other);
         expect(await fx.storageBound()).toEqual([other]);
         expect(await fx.servedBy(byCat(other))).toBe("materialized");
      });
   },
);
