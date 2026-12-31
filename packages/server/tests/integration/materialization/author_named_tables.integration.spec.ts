// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the deletes do with the table at an author's `name=`, on a real
 * server, for a table in Postgres and one in a managed DuckLake catalog:
 * the delete of a package, of its last version and of an environment drop it
 * only while it carries the package's own mark for that very place. A table
 * without one stays, is logged, and holds no delete; and on a managed
 * connection no name outside the schemas a build writes is reached.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres server the test may
 * create and drop databases on.
 */

import { DuckDBInstance } from "@duckdb/node-api";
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
import {
   pollUntil,
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";

setDefaultTimeout(300_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e";

/** Where the tables are: the connection, and its source table's name there. */
const STORES = {
   lake: { connection: "credible", source: "amounts" },
   pg: { connection: "pg", source: "public.amounts" },
} as const;
type Store = keyof typeof STORES;
const EACH_STORE = Object.keys(STORES) as Store[];

/** The packages of each store: each builds one source at the `name=` it is named for. */
const HELD = ["held", "held_version", "held_env"] as const;
const BUILT = [
   "own",
   "replaced",
   "replaced_version",
   "replaced_env",
   "unmarked",
] as const;
const nameOf = (kind: string, store: Store) => `${kind}_${store}`;
const environmentOf = (kind: string, store: Store) =>
   kind.endsWith("_env") ? `gone_${store}` : ENV;

/** A table of the lake's own metadata, spelled each way a name can reach it. */
const METADATA_TABLE = "ducklake_sort_info";
const METADATA_NAMES = {
   meta3: `__ducklake_metadata_credible.public.${METADATA_TABLE}`,
   meta3_upper: `__DUCKLAKE_METADATA_CREDIBLE.PUBLIC.${METADATA_TABLE.toUpperCase()}`,
   meta2: `__ducklake_metadata_credible.${METADATA_TABLE}`,
};

interface Run {
   id: string;
   status: string;
   error?: string | null;
   manifest?: { entries?: Record<string, { physicalTableName: string }> };
}

describe.skipIf(!url)("the table at an author's name=, when deleted", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `author_named_catalog_${token}`;
   const warehouseDb = `author_named_warehouse_${token}`;
   let admin: PostgresConnection;
   let catalog: PostgresConnection;
   let warehouse: PostgresConnection;
   let pg: { host: string; port: number; userName: string; password: string };
   const cleanups: (() => void)[] = [];
   let dataPath: string;
   let server: SpawnedServer;

   /** A Postgres statement's rows, which the connection reads from a `row` column. */
   async function pgRows(connection: PostgresConnection, sql: string) {
      const read = /^select /i.test(sql)
         ? `SELECT to_json(t) AS "row" FROM (${sql}) t`
         : sql;
      return (await connection.runSQL(read)).rows as Record<string, unknown>[];
   }

   /** Run `sql` in a store as someone other than Publisher; the last one's rows. */
   async function outside(
      store: Store,
      ...sql: string[]
   ): Promise<Record<string, unknown>[]> {
      let rows: Record<string, unknown>[] = [];
      if (store === "pg") {
         for (const one of sql) rows = await pgRows(warehouse, one);
         return rows;
      }
      const instance = await DuckDBInstance.create(":memory:");
      const w = await instance.connect();
      try {
         await w.run(
            "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
         );
         await w.run(
            `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS lake (DATA_PATH '${dataPath}')`,
         );
         await w.run("USE lake");
         for (const one of sql) {
            rows = (await w.runAndReadAll(one)).getRowObjects();
         }
         return rows;
      } finally {
         w.closeSync();
         instance.closeSync();
      }
   }

   /** The one column of the table `name`, or undefined when there is no table. */
   async function columnOf(store: Store, name: string) {
      const rows = await outside(
         store,
         store === "pg"
            ? `SELECT column_name AS c FROM information_schema.columns WHERE table_name = '${name}'`
            : `SELECT column_name AS c FROM duckdb_columns() WHERE database_name = 'lake' AND table_name = '${name}'`,
      );
      return rows.length === 0 ? undefined : String(rows[0].c);
   }

   async function call(method: string, target: string, body?: unknown) {
      const res = await fetch(`${server.baseUrl}/api/v0${target}`, {
         method,
         ...(body !== undefined
            ? {
                 headers: { "content-type": "application/json" },
                 body: JSON.stringify(body),
              }
            : {}),
      });
      const text = await res.text();
      return {
         status: res.status,
         body: (text ? JSON.parse(text) : {}) as Record<string, unknown>,
      };
   }

   async function run(environment: string, pkg: string): Promise<Run> {
      const at = `/environments/${environment}/packages/${pkg}/materializations`;
      const created = await call("POST", at, {});
      expect([created.status, created.body.message ?? null]).toEqual([
         201,
         null,
      ]);
      let settled: Run | undefined;
      await pollUntil(async () => {
         settled = (await call("GET", `${at}/${String(created.body.id)}`))
            .body as unknown as Run;
         return ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(
            settled.status,
         );
      }, 120_000);
      return settled!;
   }

   /** The delete's status, with its message when it is not a success. */
   async function deleted(target: string) {
      const res = await call("DELETE", target);
      return res.status < 300 ? "deleted" : `${res.status} ${res.body.message}`;
   }

   function writePackage(name: string, store: Store, table: string): string {
      const { dir, cleanup } = tempDir(`author-named-${name}-`);
      cleanups.push(cleanup);
      const { connection, source } = STORES[store];
      fs.writeFileSync(
         path.join(dir, "m.malloy"),
         `#(materialize) name="${table}"\nsource: x is ${connection}.table('${source}') -> { select: id }\n`,
      );
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({ name, version: "0.0.1" }),
      );
      return dir;
   }

   beforeAll(async () => {
      const parsed = new URL(url!);
      pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      admin = new PostgresConnection({ name: "admin", connectionString: url! });
      await admin.runSQL(`CREATE DATABASE ${catalogDb}`);
      await admin.runSQL(`CREATE DATABASE ${warehouseDb}`);
      const at = (database: string) =>
         new PostgresConnection({
            name: database,
            connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${database}`,
         });
      catalog = at(catalogDb);
      warehouse = at(warehouseDb);
      const data = tempDir("author-named-data-");
      cleanups.push(data.cleanup);
      dataPath = data.dir + "/";
      const packages: Record<string, { name: string; location: string }[]> = {};
      const add = (environment: string, name: string, location: string) =>
         (packages[environment] ??= []).push({ name, location });
      for (const store of EACH_STORE) {
         await outside(
            store,
            "CREATE TABLE amounts (id INTEGER)",
            "INSERT INTO amounts VALUES (1), (2)",
            ...HELD.map(
               (kind) => `CREATE TABLE ${nameOf(kind, store)} (salary INTEGER)`,
            ),
         );
         for (const kind of [...HELD, ...BUILT]) {
            const name = nameOf(kind, store);
            add(
               environmentOf(kind, store),
               name,
               writePackage(name, store, name),
            );
         }
      }
      for (const [name, table] of Object.entries(METADATA_NAMES)) {
         add(ENV, name, writePackage(name, "lake", table));
      }
      const connections = [
         {
            name: "credible",
            type: "ducklake",
            managed: true,
            ducklakeConnection: {
               catalog: {
                  postgresConnection: { ...pg, databaseName: catalogDb },
               },
               storage: { bucketUrl: dataPath },
            },
         },
         {
            name: "pg",
            type: "postgres",
            postgresConnection: { ...pg, databaseName: warehouseDb },
         },
      ];
      const root = tempDir("author-named-root-");
      cleanups.push(root.cleanup);
      server = await spawnServer({
         serverRoot: root.dir,
         config: {
            frozenConfig: false,
            environments: Object.entries(packages).map(([name, listed]) => ({
               name,
               connections,
               packages: listed,
            })),
         },
      });
      await server.waitUntilServing(150_000);
   });

   afterAll(async () => {
      await server?.stop();
      await catalog?.close();
      await warehouse?.close();
      for (const db of [catalogDb, warehouseDb]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin?.close();
      for (const cleanup of cleanups) cleanup();
   });

   /** Run `kind`'s package against the table that holds its name: refused. */
   async function refusedRun(kind: string, store: Store) {
      const name = nameOf(kind, store);
      const refused = await run(environmentOf(kind, store), name);
      expect([refused.status, refused.error]).toEqual([
         "FAILED",
         expect.stringContaining("table_owned_elsewhere"),
      ]);
   }

   /** Build `kind`'s package at its name. */
   async function builtRun(kind: string, store: Store) {
      const name = nameOf(kind, store);
      const built = await run(environmentOf(kind, store), name);
      expect(built.status).toBe("MANIFEST_FILE_READY");
      expect(
         Object.values(built.manifest?.entries ?? {}).map(
            (e) => e.physicalTableName,
         ),
      ).toEqual([name]);
      expect(await columnOf(store, name)).toBe("id");
   }

   /** Someone drops the table and makes their own at its name. */
   async function replace(kind: string, store: Store) {
      const name = nameOf(kind, store);
      await outside(
         store,
         `DROP TABLE ${name}`,
         `CREATE TABLE ${name} (salary INTEGER)`,
      );
   }

   const packageAt = (kind: string, store: Store) =>
      `/environments/${environmentOf(kind, store)}/packages/${nameOf(kind, store)}`;

   describe.each(EACH_STORE)("in %s", (store) => {
      it("a package's delete drops its own table", async () => {
         await builtRun("own", store);
         expect(await deleted(packageAt("own", store))).toBe("deleted");
         expect(await columnOf(store, nameOf("own", store))).toBeUndefined();
      });

      it("a package's delete keeps the table its failed run was refused over", async () => {
         await refusedRun("held", store);
         expect(await deleted(packageAt("held", store))).toBe("deleted");
         expect(await columnOf(store, nameOf("held", store))).toBe("salary");
      });

      it("a package's delete keeps the table that replaced the one it built", async () => {
         await builtRun("replaced", store);
         await replace("replaced", store);
         expect(await deleted(packageAt("replaced", store))).toBe("deleted");
         expect(await columnOf(store, nameOf("replaced", store))).toBe(
            "salary",
         );
      });

      it("the last version's delete keeps both", async () => {
         await refusedRun("held_version", store);
         await builtRun("replaced_version", store);
         await replace("replaced_version", store);
         for (const kind of ["held_version", "replaced_version"]) {
            expect([
               kind,
               await deleted(`${packageAt(kind, store)}/versions/0.0.1`),
            ]).toEqual([kind, "deleted"]);
            // And the package itself, should the version's delete leave it.
            await call("DELETE", packageAt(kind, store));
            expect([kind, await columnOf(store, nameOf(kind, store))]).toEqual([
               kind,
               "salary",
            ]);
         }
      });

      it("the environment's delete keeps both", async () => {
         await refusedRun("held_env", store);
         await builtRun("replaced_env", store);
         await replace("replaced_env", store);
         expect(await deleted(`/environments/gone_${store}`)).toBe("deleted");
         for (const kind of ["held_env", "replaced_env"]) {
            expect([kind, await columnOf(store, nameOf(kind, store))]).toEqual([
               kind,
               "salary",
            ]);
         }
      });

      it("a package's own table whose mark is gone is kept and logged, and the delete succeeds", async () => {
         const name = nameOf("unmarked", store);
         await builtRun("unmarked", store);
         await outside(store, `COMMENT ON TABLE ${name} IS NULL`);
         expect(await deleted(packageAt("unmarked", store))).toBe("deleted");
         expect(await columnOf(store, name)).toBe("id");
         const line = server
            .output()
            .split("\n")
            .find(
               (l) =>
                  l.includes("Keeping the table at a name an author chose") &&
                  l.includes(name),
            );
         expect(line).toBeDefined();
      });
   });

   it("a name in the lake's own metadata is never reached, and holds no delete", async () => {
      const metadataTables = async () =>
         Number(
            (
               await pgRows(
                  catalog,
                  `SELECT count(*) AS n FROM information_schema.tables WHERE table_name = '${METADATA_TABLE}'`,
               )
            )[0].n,
         );
      expect(await metadataTables()).toBe(1);
      for (const [name, table] of Object.entries(METADATA_NAMES)) {
         const failed = await run(ENV, name);
         expect(failed.status).toBe("FAILED");
         // Nor by a caller's drop that names the run.
         const asked = await call(
            "DELETE",
            `/environments/${ENV}/packages/${name}/connections/credible/materializedTables/${table}?materializationId=${failed.id}`,
         );
         expect([name, asked.status, asked.body.reason]).toEqual([
            name,
            409,
            "TABLE_OWNERSHIP_UNVERIFIED",
         ]);
         expect(await metadataTables()).toBe(1);
         expect([
            name,
            await deleted(`/environments/${ENV}/packages/${name}`),
         ]).toEqual([name, "deleted"]);
      }
      expect(await metadataTables()).toBe(1);
   });
});
