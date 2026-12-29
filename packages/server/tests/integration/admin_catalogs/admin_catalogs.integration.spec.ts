// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The admin API's catalog domain against a real Postgres catalog database and
 * the pinned DuckDB + DuckLake. Needs a Postgres superuser to set the database
 * up the way an orchestrator provisions one (an admin role that may act as each
 * catalog's owner role, a schema created empty and owned by that role):
 *
 *   PUBLISHER_TEST_ADMIN_SUPERUSER="host=127.0.0.1 port=5432 user=postgres password=…"
 *
 * Skipped without it.
 */
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import {
   CatalogAdmin,
   CatalogAdminError,
} from "../../../src/service/admin/catalog_admin";
import type { Environment } from "../../../src/service/environment/environment";
import type { LoadedEnvironmentsReader } from "../../../src/service/server_root/environment_ports";
import { fakeOf } from "../../../src/test_helpers/store_fakes";
import {
   attachDuckLakeReadOnly,
   attachDuckLakeReadWrite,
} from "../../../src/service/connections/connection";
import {
   recordedCatalogSettings,
   recordedSchemaPaths,
} from "../../../src/service/connections/types/ducklake_catalog";
import { IsolatedSessionConnection } from "../../../src/service/materialization/run/materialization_build_session";
import { listStorageTables } from "../../../src/service/materialization/run/storage_admin";
import { headTableName } from "../../../src/service/materialization/run/extract_catalog";
import {
   ownedTableComment,
   ownedTableMarkStatement,
} from "../../../src/service/materialization/run/table_ownership";
import type { components } from "../../../src/api";
import { liveInlinedRows } from "./superuser";

const SUPERUSER = process.env.PUBLISHER_TEST_ADMIN_SUPERUSER;
const DB = `admin_it_${process.pid}`;
const PASSWORD = "admin-it-secret";

async function superuserSql(sql: string, database = "postgres"): Promise<void> {
   const c = new DuckDBConnection(
      "su",
      ":memory:",
      mkdtempSync(join(tmpdir(), "su-")),
   );
   await c.runSQL("INSTALL postgres; LOAD postgres;");
   await c.runSQL(
      `ATTACH '${SUPERUSER} dbname=${database}' AS su (TYPE postgres)`,
   );
   await c.runSQL(
      `CALL postgres_execute('su', '${sql.replace(/'/g, "''")}', use_transaction => false)`,
   );
   await c.close();
}

async function superuserQuery(
   sql: string,
   database = DB,
): Promise<Record<string, unknown>[]> {
   const c = new DuckDBConnection(
      "su",
      ":memory:",
      mkdtempSync(join(tmpdir(), "su-")),
   );
   await c.runSQL("INSTALL postgres; LOAD postgres;");
   await c.runSQL(
      `ATTACH '${SUPERUSER} dbname=${database}' AS su (TYPE postgres, READ_ONLY)`,
   );
   const r = (await c.runSQL(
      `SELECT * FROM postgres_query('su', '${sql.replace(/'/g, "''")}')`,
   )) as unknown as { rows: Record<string, unknown>[] };
   await c.close();
   return r.rows;
}

/**
 * Where a table's live rows are: in its live data files (and whether every one
 * is encrypted), and in the catalog database as inlined rows.
 */
async function writtenEncrypted(
   catalog: string,
   table: string,
): Promise<{ rows: number; encrypted: boolean; inlined: number }> {
   const tableId = `(select table_id from ${catalog}.ducklake_table where table_name = '${table}' and end_snapshot is null)`;
   const files = (
      await superuserQuery(
         "select coalesce(sum(record_count), 0)::int as n, " +
            "coalesce(bool_and(encryption_key is not null), false) as encrypted " +
            `from ${catalog}.ducklake_data_file where end_snapshot is null and table_id = ${tableId}`,
      )
   )[0] as { n: number; encrypted: boolean };
   let inlined = 0;
   for (const row of await superuserQuery(
      `select table_name from ${catalog}.ducklake_inlined_data_tables where table_id = ${tableId}`,
   )) {
      inlined += await liveInlinedRows(catalog, String(row.table_name), DB);
   }
   return {
      rows: Number(files.n),
      encrypted: files.encrypted === true,
      inlined,
   };
}

/** Runs SQL on a catalog as the configured role, to set up what the admin API refuses to write: a table in `main`. */
async function rawSql(catalog: string, statements: string[]): Promise<void> {
   const host = SUPERUSER!
      .split(/\s+/)
      .filter((kv) => /^(host|port)=/.test(kv))
      .join(" ");
   const session = new DuckDBConnection(
      "raw",
      ":memory:",
      mkdtempSync(join(tmpdir(), "raw-")),
   );
   try {
      await attachDuckLakeReadWrite(session, catalog, {
         catalog: {
            postgresConnection: {
               connectionString: `${host} dbname=${DB} user=${DB}_admin password=${PASSWORD}`,
            },
            metadataSchema: catalog,
         },
      });
      await session.runSQL("SET ducklake_default_data_inlining_row_limit = 0");
      for (const statement of statements) await session.runSQL(statement);
   } finally {
      await session.close();
   }
}

/**
 * Put back a method a spec replaced on a prototype. One the prototype only
 * inherited is deleted, not assigned: an own copy would shadow a later
 * spec's spy on the class that defines it (DuckDBConnection's runSQL).
 */
function restoreOn<T extends object>(
   proto: T,
   method: keyof T,
   original: unknown,
): void {
   const owned = Object.getPrototypeOf(proto) as T | null;
   if (
      owned &&
      (owned as Record<PropertyKey, unknown>)[method as PropertyKey] ===
         original
   ) {
      delete (proto as Record<PropertyKey, unknown>)[method as PropertyKey];
   } else {
      (proto as Record<PropertyKey, unknown>)[method as PropertyKey] = original;
   }
}

async function refusal(p: Promise<unknown>): Promise<CatalogAdminError> {
   const error = await p.then(
      () => undefined,
      (e) => e,
   );
   expect(error).toBeInstanceOf(CatalogAdminError);
   return error as CatalogAdminError;
}

describe.skipIf(!SUPERUSER)(
   "admin catalogs against a real catalog database",
   () => {
      const root = mkdtempSync(join(tmpdir(), "admin-catalogs-"));
      let admin: CatalogAdmin;
      let catalogDatabase: string;
      const responses: unknown[] = [];
      const keep = <T>(v: T): T => {
         responses.push(v);
         return v;
      };

      beforeAll(async () => {
         // Postgres 16 split membership into SET and INHERIT; before it, a plain
         // grant already lets the member act as the role.
         const version = Number(
            (
               await superuserQuery(
                  "SELECT current_setting('server_version_num')::int AS server_version_num",
                  "postgres",
               )
            )[0]?.server_version_num,
         );
         const membership =
            version >= 160000 ? " WITH SET TRUE, INHERIT TRUE" : "";
         await superuserSql(`DROP DATABASE IF EXISTS ${DB}`);
         await superuserSql(`CREATE DATABASE ${DB}`);
         for (const stmt of [
            `DROP ROLE IF EXISTS ${DB}_admin`,
            `DROP ROLE IF EXISTS ${DB}_owner`,
            `CREATE ROLE ${DB}_admin LOGIN PASSWORD '${PASSWORD}'`,
            `CREATE ROLE ${DB}_owner NOLOGIN`,
            `GRANT ${DB}_owner TO ${DB}_admin${membership}`,
            `GRANT CREATE, CONNECT ON DATABASE ${DB} TO ${DB}_admin`,
         ]) {
            await superuserSql(stmt);
         }
         // As an orchestrator provisions one: the schema exists, empty, owned by the
         // catalog's own role.
         await superuserSql(
            `CREATE SCHEMA ds_owned AUTHORIZATION ${DB}_owner`,
            DB,
         );
         const host = SUPERUSER!
            .split(/\s+/)
            .filter((kv) => /^(host|port)=/.test(kv))
            .join(" ");
         catalogDatabase = `${host} dbname=${DB} user=${DB}_admin password=${PASSWORD}`;
         admin = new CatalogAdmin({ catalogDatabase });
         mkdirSync(join(root, "ds_owned"), { recursive: true });
         writeFileSync(
            join(root, "ds_owned", "orders.csv"),
            "id,amount\n1,10\n2,20\n3,30\n",
         );
         mkdirSync(join(root, "ds_owned2"), { recursive: true });
         writeFileSync(join(root, "ds_owned2", "x.csv"), "id\n1\n");
      });

      afterAll(async () => {
         rmSync(root, { recursive: true, force: true });
         if (!SUPERUSER) return;
         await superuserSql(`DROP DATABASE IF EXISTS ${DB} WITH (FORCE)`);
         await superuserSql(`DROP ROLE IF EXISTS ${DB}_admin`);
         await superuserSql(`DROP ROLE IF EXISTS ${DB}_owner`);
      });

      it("finds no catalog in an empty database", async () => {
         expect(keep(await admin.listCatalogs())).toEqual([]);
      });

      it("creates a catalog in a provisioned schema, owned by that schema's role", async () => {
         const created = keep(
            await admin.createCatalog({
               name: "ds_owned",
               dataPath: join(root, "ds_owned"),
               schemas: ["materialized", "sales"],
               dataInliningRowLimit: 0,
               fileDeletionGrace: "1 hour",
            }),
         );
         expect(created).toMatchObject({
            name: "ds_owned",
            encrypted: true,
            dataInliningRowLimit: 0,
            fileDeletionGrace: "1 hour",
         });
         expect(created.dataPath.replace(/\/+$/, "")).toBe(
            join(root, "ds_owned"),
         );
         expect(created.schemas).toEqual(
            expect.arrayContaining(["main", "materialized"]),
         );
         const owners = await superuserQuery(
            "select distinct tableowner from pg_tables where schemaname = 'ds_owned'",
         );
         expect(owners).toEqual([{ tableowner: `${DB}_owner` }]);
      });

      it("creates a catalog where no schema exists yet, owned by the configured role", async () => {
         keep(
            await admin.createCatalog({
               name: "ds_standalone",
               dataPath: join(root, "ds_standalone"),
               encrypted: false,
               schemas: ["stage"],
            }),
         );
         const owners = await superuserQuery(
            "select distinct tableowner from pg_tables where schemaname = 'ds_standalone'",
         );
         expect(owners).toEqual([{ tableowner: `${DB}_admin` }]);
         expect((await admin.getCatalog("ds_standalone")).encrypted).toBe(
            false,
         );
      });

      it("refuses a second create of the same catalog", async () => {
         const error = await refusal(
            admin.createCatalog({
               name: "ds_owned",
               dataPath: join(root, "x"),
            }),
         );
         expect([error.status, error.reason]).toEqual([409, "CATALOG_EXISTS"]);
      });

      it("lists both catalogs with what they record", async () => {
         const names = keep(await admin.listCatalogs()).map((c) => c.name);
         expect(names).toEqual(["ds_owned", "ds_standalone"]);
      });

      it("records the data path and the main schema's path a storage secret is scoped to", async () => {
         // What `attachDuckLakeWithMode` reads from the attached catalog to scope
         // a storage secret when the config states no data path: the unit suite
         // stubs these reads, so this is where their SQL meets a real catalog.
         const host = SUPERUSER!
            .split(/\s+/)
            .filter((kv) => /^(host|port)=/.test(kv))
            .join(" ");
         const session = new DuckDBConnection(
            "scope",
            ":memory:",
            mkdtempSync(join(tmpdir(), "scope-")),
         );
         try {
            await attachDuckLakeReadOnly(session, "ds_owned", {
               catalog: {
                  postgresConnection: {
                     connectionString: `${host} dbname=${DB} user=${DB}_admin password=${PASSWORD} options=-crole=${DB}_owner`,
                  },
                  metadataSchema: "ds_owned",
               },
            });
            const settings = await recordedCatalogSettings(
               session,
               "ds_owned",
               "ds_owned",
            );
            expect(settings.data_path.replace(/\/+$/, "")).toBe(
               join(root, "ds_owned"),
            );
            const schemaPaths = await recordedSchemaPaths(
               session,
               "ds_owned",
               "ds_owned",
            );
            expect(schemaPaths.get("main")).toEqual({
               path: "main/",
               relative: true,
            });
            expect(schemaPaths.has("nowhere")).toBe(false);
         } finally {
            await session.close();
         }
      });

      it("creates, refuses to recreate, and replaces a table from a file under the data path", async () => {
         const source = {
            uri: join(root, "ds_owned", "orders.csv"),
            format: "csv",
         };
         const first = keep(
            await admin.putTable(
               "ds_owned",
               "sales",
               "orders",
               { source },
               true,
            ),
         );
         expect(first.created).toBe(true);
         expect(first.table.columns.map((c) => c.name)).toEqual([
            "id",
            "amount",
         ]);
         const again = await refusal(
            admin.putTable("ds_owned", "sales", "orders", { source }, true),
         );
         expect([again.status, again.reason]).toEqual([412, "TABLE_EXISTS"]);
         const replaced = keep(
            await admin.putTable(
               "ds_owned",
               "sales",
               "orders",
               { source },
               false,
            ),
         );
         expect(replaced.created).toBe(false);
         // The engine resolves `Orders` to `orders`, so a replace spelled
         // another way would rename the table: refused, the table kept as stored.
         const renamed = await refusal(
            admin.putTable("ds_owned", "sales", "Orders", { source }, false),
         );
         expect([renamed.status, renamed.reason, renamed.detail]).toEqual([
            409,
            "TABLE_NAME_CASE_CONFLICT",
            { storedName: "orders" },
         ]);
         expect(
            (await admin.listTables("ds_owned", "sales")).map((t) => t.name),
         ).toEqual(["orders"]);
      });

      it("refuses an object outside the data path, a look-alike sibling prefix included", async () => {
         const error = await refusal(
            admin.putTable(
               "ds_owned",
               "sales",
               "x",
               {
                  source: {
                     uri: join(root, "ds_owned2", "x.csv"),
                     format: "csv",
                  },
               },
               false,
            ),
         );
         expect([error.status, error.reason]).toEqual([
            400,
            "OBJECT_OUTSIDE_DATA_PATH",
         ]);
      });

      it("refuses a missing object and a file that is not Parquet as 422 OBJECT_UNREADABLE, writing nothing", async () => {
         writeFileSync(
            join(root, "ds_owned", "broken.parquet"),
            "this is not parquet",
         );
         for (const file of ["broken.parquet", "absent.parquet"]) {
            const error = await refusal(
               admin.putTable(
                  "ds_owned",
                  "sales",
                  "unreadable",
                  {
                     source: {
                        uri: join(root, "ds_owned", file),
                        format: "parquet",
                     },
                  },
                  false,
               ),
            );
            expect([file, error.status, error.reason]).toEqual([
               file,
               422,
               "OBJECT_UNREADABLE",
            ]);
            expect(error.message).toContain(file);
            expect(error.message).not.toContain(root);
            expect(error.detail).toBeUndefined();
         }
         expect(
            (await admin.listTables("ds_owned", "sales")).map((t) => t.name),
         ).toEqual(["orders"]);
      });

      it("lists and describes the table, and counts its bytes in the catalog", async () => {
         const tables = keep(await admin.listTables("ds_owned", "sales"));
         expect(tables.map((t) => t.name)).toEqual(["orders"]);
         expect(tables[0].sizeBytes).toBeGreaterThan(0);
         expect(tables[0]).toMatchObject({ fileCount: 1, deleteFileCount: 0 });
         const table = keep(
            await admin.getTable("ds_owned", "sales", "orders"),
         );
         expect(table.columns.map((c) => c.name)).toEqual(["id", "amount"]);
         expect((await admin.getCatalog("ds_owned")).sizeBytes).toBeGreaterThan(
            0,
         );
      });

      it("refuses a table as a source: a table PUT reads one object", async () => {
         // Kept as a later case's unencrypted stand-in, owned by another role
         // than ds_owned.
         mkdirSync(join(root, "ds_standalone"), { recursive: true });
         writeFileSync(
            join(root, "ds_standalone", "legacy.csv"),
            "id,amount\n1,5\n2,6\n",
         );
         await admin.putTable(
            "ds_standalone",
            "stage",
            "legacy",
            {
               source: {
                  uri: join(root, "ds_standalone", "legacy.csv"),
                  format: "csv",
               },
            },
            true,
         );
         for (const source of [
            { catalog: "ds_standalone", schema: "stage", table: "legacy" },
            {
               catalog: "ds_standalone",
               schema: "stage",
               table: "legacy",
               uri: join(root, "ds_owned", "orders.csv"),
               format: "csv",
            },
         ]) {
            const error = await refusal(
               admin.putTable(
                  "ds_owned",
                  "materialized",
                  "legacy",
                  { source },
                  false,
               ),
            );
            expect([error.status, error.reason]).toEqual([
               400,
               "INVALID_REQUEST",
            ]);
            expect(error.message).toContain("Unknown key 'source.catalog'");
         }
         expect(await admin.listTables("ds_owned", "materialized")).toEqual([]);
      });

      it("writes every row to encrypted Parquet in a catalog that records an inlining limit", async () => {
         // The session sets inlining off, but a limit the catalog records wins over
         // that default, so without the flush these would stay as rows in the
         // catalog database.
         keep(
            await admin.createCatalog({
               name: "ds_inline",
               dataPath: join(root, "ds_inline"),
               dataInliningRowLimit: 10,
               schemas: ["lake"],
            }),
         );
         mkdirSync(join(root, "ds_inline"), { recursive: true });
         writeFileSync(join(root, "ds_inline", "small.csv"), "id\n1\n2\n3\n");
         await admin.putTable(
            "ds_inline",
            "lake",
            "loaded",
            {
               source: {
                  uri: join(root, "ds_inline", "small.csv"),
                  format: "csv",
               },
            },
            true,
         );
         expect(await writtenEncrypted("ds_inline", "loaded")).toEqual({
            rows: 3,
            encrypted: true,
            inlined: 0,
         });
      });

      it("refuses a table PUT, a load and a table DELETE in the schema a storage destination builds into (the DELETE from 0.26.0), and allows every other schema", async () => {
         // The same database as another role, as a destination's own credentials would be.
         const asOwner = catalogDatabase.replace(
            `user=${DB}_admin password=${PASSWORD}`,
            `user=${DB}_owner password=not-the-admins`,
         );
         expect(asOwner).not.toBe(catalogDatabase);
         const lake = (name: string) => ({
            name,
            type: "ducklake",
            ducklakeConnection: {
               catalog: {
                  postgresConnection: { connectionString: asOwner },
                  metadataSchema: "ds_owned",
               },
               destinationSchema: "materialized",
            },
         });
         const over = (destinations: unknown[], connections: unknown[] = []) =>
            new CatalogAdmin(
               { catalogDatabase },
               fakeOf<LoadedEnvironmentsReader>({
                  getLoadedEnvironments: () => [
                     fakeOf<Environment>({
                        getEnvironmentName: () => "prod",
                        listStorageDestinations: () => destinations,
                        syncSchemasIn: () => [],
                        listApiConnections: () => connections,
                     }),
                  ],
               }),
            );
         const guarded = over([lake("dest")]);
         const source = {
            uri: join(root, "ds_owned", "orders.csv"),
            format: "csv",
         };
         // What a build wrote, put there without the guard.
         await admin.putTable(
            "ds_owned",
            "materialized",
            "built",
            { source },
            true,
         );
         const names = async (schema: string) =>
            (await admin.listTables("ds_owned", schema)).map((t) => t.name);
         try {
            for (const attempt of [
               () =>
                  guarded.putTable(
                     "ds_owned",
                     "materialized",
                     "mine",
                     { source },
                     true,
                  ),
               () =>
                  guarded.loadTable("ds_owned", "materialized", "mine", {
                     mode: "merge",
                     key: ["id"],
                     objects: [join(root, "ds_owned", "mine.parquet")],
                  }),
            ]) {
               const error = await refusal(attempt());
               expect([error.status, error.reason]).toEqual([
                  409,
                  "SCHEMA_IS_DESTINATION",
               ]);
               expect(error.message).toContain("'dest' of environment 'prod'");
            }
            expect(await names("materialized")).toEqual(["built"]);

            // Another schema of the catalog, `main` included, is not the destination's.
            expect(
               (
                  await guarded.putTable(
                     "ds_owned",
                     "main",
                     "upload",
                     { source },
                     true,
                  )
               ).created,
            ).toBe(true);
            await guarded.deleteTable("ds_owned", "main", "upload");
            expect(await names("main")).toEqual([]);

            // A connection's `destinationSchema` is not a destination's.
            const plain = over([], [lake("db_x")]);
            expect(
               (
                  await plain.putTable(
                     "ds_owned",
                     "materialized",
                     "plain",
                     { source },
                     true,
                  )
               ).created,
            ).toBe(true);

            // Dropping a build's table goes through its package's drop route,
            // which checks whether it is still served: refused here (0.26.0).
            const drop = await refusal(
               guarded.deleteTable("ds_owned", "materialized", "built"),
            );
            expect([drop.status, drop.reason]).toEqual([
               409,
               "SCHEMA_IS_DESTINATION",
            ]);
            // `ownedBy` lifts the refusal of a marked table, never this one.
            const mark = ownedTableComment("env/pkg");
            await rawSql("ds_owned", [
               `COMMENT ON TABLE ds_owned.materialized.built IS '${mark}'`,
            ]);
            const named = await refusal(
               guarded.deleteTable("ds_owned", "materialized", "built", mark),
            );
            expect(named.reason).toBe("SCHEMA_IS_DESTINATION");
            await rawSql("ds_owned", [
               "COMMENT ON TABLE ds_owned.materialized.built IS NULL",
            ]);
            expect(await names("materialized")).toEqual(["built", "plain"]);
         } finally {
            await admin.deleteTable("ds_owned", "materialized", "built");
            await admin.deleteTable("ds_owned", "materialized", "plain");
            await admin.deleteTable("ds_owned", "materialized", "mine");
         }
      });

      it("reports a partitioned table's partition spec", async () => {
         // A table an earlier release's `partition=` build wrote, or any
         // `SET PARTITIONED BY`.
         await rawSql("ds_standalone", [
            "CREATE TABLE ds_standalone.stage.events (id INTEGER, day DATE, category VARCHAR)",
            "ALTER TABLE ds_standalone.stage.events SET PARTITIONED BY (year(day), category)",
            "INSERT INTO ds_standalone.stage.events VALUES (1, DATE '2025-03-01', 'a')",
         ]);
         // Later cases list the legacy stand-in's tables, so it is left as found.
         try {
            expect(
               (await admin.getTable("ds_standalone", "stage", "events"))
                  .partitionedBy,
            ).toEqual([
               { column: "day", transform: "year" },
               { column: "category", transform: "identity" },
            ]);
         } finally {
            await admin.deleteTable("ds_standalone", "stage", "events");
         }
      });

      it("writes a table to main and drops it, and a load refuses main", async () => {
         const source = {
            uri: join(root, "ds_standalone", "legacy.csv"),
            format: "csv",
         };
         const written = keep(
            await admin.putTable(
               "ds_standalone",
               "main",
               "early",
               { source },
               true,
            ),
         );
         expect(written.created).toBe(true);
         expect(written.table).toMatchObject({ schema: "main", name: "early" });
         try {
            const error = await refusal(
               admin.loadTable("ds_standalone", "main", "late", {
                  mode: "merge",
                  key: ["id"],
                  objects: [join(root, "ds_standalone", "late.parquet")],
               }),
            );
            expect([error.status, error.reason]).toEqual([
               400,
               "SCHEMA_RESERVED",
            ]);
            expect(
               (await admin.listTables("ds_standalone", "main")).map(
                  (t) => t.name,
               ),
            ).toEqual(["early"]);
         } finally {
            await admin.deleteTable("ds_standalone", "main", "early");
         }
         expect(await admin.listTables("ds_standalone", "main")).toEqual([]);
      });

      describe("a table a build marked as its own", () => {
         const rows = async (table: string) => {
            const w = await writtenEncrypted("ds_standalone", table);
            return w.rows + w.inlined;
         };
         const csv = (name: string, body: string) => {
            const uri = join(root, "ds_standalone", `${name}.csv`);
            writeFileSync(uri, body);
            return { uri, format: "csv" };
         };
         /** A table of two rows, as a build leaves it: written, then commented. */
         const marked = async (table: string, comment: string) => {
            await admin.putTable(
               "ds_standalone",
               "stage",
               table,
               { source: csv(`${table}_seed`, "id,amount\n1,10\n2,20\n") },
               true,
            );
            await rawSql("ds_standalone", [
               `COMMENT ON TABLE ds_standalone.stage.${table} IS '${comment.replace(/'/g, "''")}'`,
            ]);
         };
         /** Drops a case's table whatever it is marked, as the admin route does not. */
         const cleanUp = (table: string) =>
            rawSql("ds_standalone", [
               `DROP TABLE IF EXISTS ds_standalone.stage.${table}`,
            ]);
         const drop = (table: string, ownedBy?: string) =>
            admin.deleteTable("ds_standalone", "stage", table, ownedBy);
         const refusedDrop = async (p: Promise<unknown>) => {
            const error = await refusal(p);
            expect([error.status, error.reason, error.detail]).toEqual([
               409,
               "TABLE_OWNED_ELSEWHERE",
               undefined,
            ]);
            return error.message;
         };
         const parquet = async (name: string) => {
            const file = join(
               root,
               "ds_standalone",
               "staging",
               `${name}.parquet`,
            );
            mkdirSync(join(root, "ds_standalone", "staging"), {
               recursive: true,
            });
            const c = new DuckDBConnection(
               "pq",
               ":memory:",
               mkdtempSync(join(tmpdir(), "pq-")),
            );
            try {
               await c.runSQL(
                  `COPY (SELECT 3 AS id, 30 AS amount) TO '${file}' (FORMAT parquet)`,
               );
            } finally {
               await c.close();
            }
            return file;
         };
         const writes = (table: string, body: string, objects: string[]) => [
            () =>
               admin.putTable(
                  "ds_standalone",
                  "stage",
                  table,
                  { source: csv(`${table}_copy`, body) },
                  false,
               ),
            () =>
               admin.loadTable("ds_standalone", "stage", table, {
                  mode: "merge",
                  key: ["id"],
                  objects,
               }),
         ];

         it("refuses a copy and a load into it, and leaves its rows", async () => {
            await marked(
               "owned",
               ownedTableComment("env/pkg", "db.stage.owned"),
            );
            try {
               for (const attempt of writes("owned", "id,amount\n9,90\n", [
                  await parquet("owned"),
               ])) {
                  const error = await refusal(attempt());
                  expect([error.status, error.reason]).toEqual([
                     409,
                     "TABLE_OWNED_ELSEWHERE",
                  ]);
                  expect(error.detail).toBeUndefined();
                  expect(error.message).toContain("env/pkg");
               }
               expect(await rows("owned")).toBe(2);
            } finally {
               await cleanUp("owned");
            }
         });

         it("refuses a folded-case name too, as a copy and as a load", async () => {
            await marked("owned_case", ownedTableComment("env/pkg"));
            try {
               const error = await refusal(
                  admin.putTable(
                     "ds_standalone",
                     "stage",
                     "OWNED_Case",
                     { source: csv("owned_case_copy", "id,amount\n9,90\n") },
                     false,
                  ),
               );
               expect([error.status, error.reason]).toEqual([
                  409,
                  "TABLE_OWNED_ELSEWHERE",
               ]);
               const load = await refusal(
                  admin.loadTable("ds_standalone", "stage", "OWNED_Case", {
                     mode: "merge",
                     key: ["id"],
                     objects: [await parquet("owned_case")],
                  }),
               );
               expect([load.status, load.reason]).toEqual([
                  409,
                  "TABLE_OWNED_ELSEWHERE",
               ]);
               expect(await rows("owned_case")).toBe(2);
            } finally {
               await cleanUp("owned_case");
            }
         });

         it("never writes through a schema spelled in another case, as a copy or a load", async () => {
            await marked("owned_schema", ownedTableComment("env/pkg"));
            try {
               for (const schema of ["STAGE", "Stage"]) {
                  const put = await refusal(
                     admin.putTable(
                        "ds_standalone",
                        schema,
                        "owned_schema",
                        {
                           source: csv(
                              "owned_schema_copy",
                              "id,amount\n9,90\n",
                           ),
                        },
                        false,
                     ),
                  );
                  // The recorded-schema gate answers before the owner mark is read.
                  expect([put.status, put.reason]).toEqual([
                     404,
                     "SCHEMA_NOT_FOUND",
                  ]);
                  const load = await refusal(
                     admin.loadTable("ds_standalone", schema, "owned_schema", {
                        mode: "merge",
                        key: ["id"],
                        objects: [await parquet("owned_schema")],
                     }),
                  );
                  expect([load.status, load.reason]).toEqual([
                     404,
                     "SCHEMA_NOT_FOUND",
                  ]);
               }
               expect(await rows("owned_schema")).toBe(2);
            } finally {
               await cleanUp("owned_schema");
            }
         });

         it("writes the table again once it is dropped", async () => {
            await marked("owned_drop", ownedTableComment("env/pkg"));
            try {
               await cleanUp("owned_drop");
               const put = await admin.putTable(
                  "ds_standalone",
                  "stage",
                  "owned_drop",
                  { source: csv("owned_drop_copy", "id,amount\n9,90\n") },
                  true,
               );
               expect(put.created).toBe(true);
               expect(await rows("owned_drop")).toBe(1);
            } finally {
               await cleanUp("owned_drop");
            }
         });

         it("writes a table whose mark another comment replaced, and a generation table an earlier release built (`extract <address> g<n>`)", async () => {
            for (const [table, comment] of [
               ["owned_replaced", "just a note"],
               ["owned_extract", "extract a1b2c3 g4"],
            ]) {
               await marked(table, ownedTableComment("env/pkg"));
               await rawSql("ds_standalone", [
                  `COMMENT ON TABLE ds_standalone.stage.${table} IS '${comment}'`,
               ]);
               try {
                  for (const attempt of writes(table, "id,amount\n9,90\n", [
                     await parquet(table),
                  ])) {
                     // The copy replaces the table and its comment, so each write meets the comment again.
                     await rawSql("ds_standalone", [
                        `COMMENT ON TABLE ds_standalone.stage.${table} IS '${comment}'`,
                     ]);
                     await attempt();
                  }
                  expect(await rows(table)).toBeGreaterThan(0);
               } finally {
                  await cleanUp(table);
               }
            }
         });

         it("refuses a write into an extract's generation table and its head table, marked as a build marks them", async () => {
            const site = { destinationName: "ds_standalone", schema: "stage" };
            for (const table of [
               "events__x0123456789abcdef__g1",
               headTableName("events__x0123456789abcdef"),
            ]) {
               await rawSql("ds_standalone", [
                  `CREATE TABLE ds_standalone.stage.${table} AS SELECT 1 AS id, 10 AS amount UNION ALL SELECT 2, 20`,
                  ownedTableMarkStatement(site, table, "env/pkg"),
               ]);
               try {
                  for (const attempt of writes(table, "id,amount\n9,90\n", [
                     await parquet(table),
                  ])) {
                     const error = await refusal(attempt());
                     expect([error.status, error.reason]).toEqual([
                        409,
                        "TABLE_OWNED_ELSEWHERE",
                     ]);
                     expect(error.detail).toBeUndefined();
                     expect(error.message).toContain("env/pkg");
                  }
                  expect(await rows(table)).toBe(2);
               } finally {
                  await cleanUp(table);
               }
            }
         });

         it("still creates a table that is absent", async () => {
            const put = await admin.putTable(
               "ds_standalone",
               "stage",
               "owned_absent",
               { source: csv("owned_absent_copy", "id,amount\n9,90\n") },
               true,
            );
            try {
               expect(put.created).toBe(true);
            } finally {
               await cleanUp("owned_absent");
            }
         });

         it("is dropped only with `ownedBy` equal to its mark", async () => {
            const mark = ownedTableComment("env/pkg", "db.stage.owned_by");
            await marked("owned_by", mark);
            try {
               for (const [table, ownedBy] of [
                  ["owned_by", undefined],
                  ["OWNED_By", undefined],
                  ["owned_by", ""],
                  ["owned_by", "env/pkg"],
                  ["owned_by", ownedTableComment("env/other")],
               ] as [string, string | undefined][]) {
                  const message = await refusedDrop(drop(table, ownedBy));
                  expect(message).toContain(mark);
                  expect(message).toContain(
                     "DELETE /api/v0/environments/env/packages/pkg/connections/{connectionName}/materializedTables/{tableName}",
                  );
               }
               expect(await rows("owned_by")).toBe(2);
               await drop("owned_by", mark);
               expect(await rows("owned_by")).toBe(0);
               // Gone, so the same call again is free.
               await drop("owned_by", mark);
            } finally {
               await cleanUp("owned_by");
            }
         });

         it("is refused by a mark it no longer carries, with the one it does", async () => {
            const build = (generation: number) =>
               ownedTableComment("env/pkg", "db.stage.owned_moved", {
                  address: "a1b2c3a1b2c3",
                  generation,
                  reseed: false,
               });
            await marked("owned_moved", build(1));
            try {
               expect(await refusedDrop(drop("owned_moved"))).toContain(
                  build(1),
               );
               await rawSql("ds_standalone", [
                  `COMMENT ON TABLE ds_standalone.stage.owned_moved IS '${build(2)}'`,
               ]);
               expect(
                  await refusedDrop(drop("owned_moved", build(1))),
               ).toContain(build(2));
               expect(await rows("owned_moved")).toBe(2);
            } finally {
               await cleanUp("owned_moved");
            }
         });

         it("a table with no mark, or another comment, is dropped as before, with or without `ownedBy`", async () => {
            for (const [table, comment, ownedBy] of [
               ["plain_one", undefined, undefined],
               ["plain_two", "just a note", undefined],
               ["plain_three", undefined, ownedTableComment("env/pkg")],
            ] as [string, string | undefined, string | undefined][]) {
               await marked(table, comment ?? "");
               if (comment === undefined) {
                  await rawSql("ds_standalone", [
                     `COMMENT ON TABLE ds_standalone.stage.${table} IS NULL`,
                  ]);
               }
               await drop(table, ownedBy);
               expect(await rows(table)).toBe(0);
            }
         });

         it("two drops at once: both are refused, or the table goes once", async () => {
            const mark = ownedTableComment("env/pkg");
            await marked("owned_twice", mark);
            try {
               await Promise.all([
                  refusedDrop(drop("owned_twice")),
                  refusedDrop(drop("owned_twice")),
               ]);
               expect(await rows("owned_twice")).toBe(2);
               await Promise.all([
                  drop("owned_twice", mark),
                  drop("owned_twice", mark),
               ]);
               expect(await rows("owned_twice")).toBe(0);
            } finally {
               await cleanUp("owned_twice");
            }
         });

         /** Runs `write` on another connection after each of the first `times` checks of `table`'s drop, before its commit. */
         const during = async (
            table: string,
            write: (time: number) => Promise<unknown>,
            act: () => Promise<void>,
            times = 1,
         ) => {
            const proto = IsolatedSessionConnection.prototype;
            const original = proto.runSQL;
            let ran = 0;
            proto.runSQL = async function (
               this: IsolatedSessionConnection,
               ...args: Parameters<typeof original>
            ) {
               if (
                  new RegExp(`^DROP TABLE .*${table}`).test(args[0]) &&
                  ran < times
               ) {
                  await write(++ran);
               }
               return original.apply(this, args);
            } as typeof original;
            try {
               await act();
               expect(ran).toBe(times);
            } finally {
               restoreOn(proto, "runSQL", original);
               await cleanUp(table);
            }
         };

         it("a build that swaps the table during the drop keeps its table, and the answer names its mark", async () => {
            const old = ownedTableComment("env/pkg", "old");
            const built = ownedTableComment("env/pkg", "new");
            await marked("owned_raced", old);
            await during(
               "owned_raced",
               () =>
                  rawSql("ds_standalone", [
                     "CREATE TABLE ds_standalone.stage.owned_raced_new AS SELECT 7 AS id, 70 AS amount",
                     `COMMENT ON TABLE ds_standalone.stage.owned_raced_new IS '${built}'`,
                     "BEGIN; DROP TABLE ds_standalone.stage.owned_raced; ALTER TABLE ds_standalone.stage.owned_raced_new RENAME TO owned_raced; COMMIT",
                  ]),
               async () => {
                  expect(await refusedDrop(drop("owned_raced", old))).toContain(
                     built,
                  );
                  expect(await rows("owned_raced")).toBe(1);
               },
            );
         });

         const mark = ownedTableComment("env/pkg", "db.stage.t");
         const later = ownedTableComment("env/pkg", "db.stage.later");
         const comment = (table: string, text: string) =>
            `COMMENT ON TABLE ds_standalone.stage.${table} IS '${text}'`;
         for (const [what, before, ownedBy, write, after, left] of [
            [
               "rows",
               mark,
               mark,
               (t) => [`INSERT INTO ds_standalone.stage.${t} VALUES (3, 30)`],
               mark,
               3,
            ],
            [
               "an added column",
               mark,
               mark,
               (t) => [
                  `ALTER TABLE ds_standalone.stage.${t} ADD COLUMN x INTEGER`,
               ],
               mark,
               2,
            ],
            [
               "a merge of its files",
               mark,
               mark,
               () => ["CALL ducklake_merge_adjacent_files('ds_standalone')"],
               mark,
               3,
            ],
            ["a first mark", "", undefined, (t) => [comment(t, mark)], mark, 2],
            [
               "a changed mark",
               mark,
               mark,
               (t) => [comment(t, later)],
               later,
               2,
            ],
         ] as [
            string,
            string,
            string | undefined,
            (table: string) => string[],
            string,
            number,
         ][]) {
            it(`${what} committed during the drop: the table is kept`, async () => {
               const table = `owned_${what.replace(/ /g, "_")}`;
               await marked(table, before);
               if (what.startsWith("a merge")) {
                  await rawSql("ds_standalone", [
                     `INSERT INTO ds_standalone.stage.${table} VALUES (3, 30)`,
                  ]);
               }
               await during(
                  table,
                  () => rawSql("ds_standalone", write(table)),
                  async () => {
                     const message = await refusedDrop(drop(table, ownedBy));
                     expect(message).toContain(
                        "a write of it committed during this drop",
                     );
                     expect(message).toEndWith(after);
                     expect(await rows(table)).toBe(left);
                  },
               );
            });
         }

         it("a table with no mark whose writes keep committing answers 409 LOAD_CONFLICT, and one write does not stop its drop", async () => {
            const insert = (time: number) =>
               rawSql("ds_standalone", [
                  `INSERT INTO ds_standalone.stage.plain_busy VALUES (${time}, 1)`,
               ]);
            await marked("plain_busy", "");
            await during(
               "plain_busy",
               insert,
               async () => {
                  const error = await refusal(drop("plain_busy"));
                  expect([error.status, error.reason]).toEqual([
                     409,
                     "LOAD_CONFLICT",
                  ]);
                  expect(error.message).toContain("retry the delete");
                  expect(await rows("plain_busy")).toBe(5);
               },
               3,
            );
            await marked("plain_busy", "");
            await during("plain_busy", insert, async () => {
               await drop("plain_busy");
               expect(await rows("plain_busy")).toBe(0);
            });
         });

         it("a table whose data file is gone or is no Parquet can still be dropped, and a mark on it still has to be named", async () => {
            const breakFiles = (table: string, how: "gone" | "garbage") => {
               const dir = join(root, "ds_standalone", "stage", table);
               const files = readdirSync(dir).filter((f) =>
                  f.endsWith(".parquet"),
               );
               expect(files.length).toBeGreaterThan(0);
               for (const f of files) {
                  if (how === "gone") rmSync(join(dir, f));
                  else writeFileSync(join(dir, f), "x".repeat(5000));
               }
            };
            const listed = async (table: string) =>
               (await admin.listTables("ds_standalone", "stage")).some(
                  (t) => t.name === table,
               );
            for (const how of ["gone", "garbage"] as const) {
               for (const [table, comment] of [
                  [`lost_plain_${how}`, ""],
                  [`lost_marked_${how}`, mark],
               ]) {
                  await marked(table, comment);
                  breakFiles(table, how);
                  try {
                     if (comment) {
                        for (const ownedBy of [undefined, later]) {
                           const said = await refusedDrop(drop(table, ownedBy));
                           expect(said).toEndWith(mark);
                        }
                        expect(await listed(table)).toBe(true);
                     }
                     await drop(table, comment || undefined);
                     expect(await listed(table)).toBe(false);
                  } finally {
                     await cleanUp(table);
                  }
               }
            }
         });

         /** Loses `table`'s files, and runs `write` after its drop's first statement that starts with `after`: the delete that finds that, unless said. */
         const lostThen = async (
            table: string,
            write: string[],
            act: () => Promise<void>,
            after = "DELETE FROM",
         ) => {
            rmSync(join(root, "ds_standalone", "stage", table), {
               recursive: true,
            });
            const proto = IsolatedSessionConnection.prototype;
            const original = proto.runSQL;
            let ran = false;
            proto.runSQL = async function (
               this: IsolatedSessionConnection,
               ...args: Parameters<typeof original>
            ) {
               const run = original.apply(this, args);
               if (!ran && args[0].startsWith(after)) {
                  ran = true;
                  await run.catch(() => undefined);
                  await rawSql("ds_standalone", write);
               }
               return run;
            } as typeof original;
            try {
               await act();
               expect(ran).toBe(true);
            } finally {
               restoreOn(proto, "runSQL", original);
               await cleanUp(table);
            }
         };

         it("a mark committed while a table with lost files is dropped again without its rows is not named by the call, so the table is kept", async () => {
            const table = "lost_then_marked";
            await marked(table, "");
            await lostThen(table, [comment(table, mark)], async () => {
               expect(await refusedDrop(drop(table))).toEndWith(mark);
            });
         });

         for (const [when, table, after] of [
            ["once its files are found lost", "lost_then_rebuilt", undefined],
            [
               "once its mark is read",
               "lost_read_rebuilt",
               "SELECT schema_name, table_name, comment FROM duckdb_tables()",
            ],
         ] as const) {
            it(`a build that swaps a table with lost files for one with the same mark, ${when}, keeps its table`, async () => {
               const q = `ds_standalone.stage.${table}`;
               await marked(table, mark);
               await lostThen(
                  table,
                  [
                     `CREATE TABLE ${q}_new AS SELECT 7 AS id, 70 AS amount`,
                     comment(`${table}_new`, mark),
                     `BEGIN; DROP TABLE ${q}; ALTER TABLE ${q}_new RENAME TO ${table}; COMMIT`,
                  ],
                  async () => {
                     const message = await refusedDrop(drop(table, mark));
                     expect(message).toContain(
                        "a write of it committed during this drop",
                     );
                     expect(message).toEndWith(mark);
                     expect(await rows(table)).toBe(1);
                  },
                  after,
               );
            });
         }

         it("an empty table: rows committed during the drop are seen, a column or a mark is not", async () => {
            const q = "ds_standalone.stage.owned_empty";
            for (const [write, kept] of [
               [`INSERT INTO ${q} VALUES (1)`, true],
               [`ALTER TABLE ${q} ADD COLUMN x INTEGER`, false],
               [comment("owned_empty", later), false],
            ] as const) {
               await rawSql("ds_standalone", [
                  `CREATE TABLE ${q} (id INTEGER)`,
                  comment("owned_empty", mark),
               ]);
               await during(
                  "owned_empty",
                  () => rawSql("ds_standalone", [write]),
                  async () => {
                     if (kept) await refusedDrop(drop("owned_empty", mark));
                     else await drop("owned_empty", mark);
                  },
               );
            }
         });

         it("a mark this release cannot read is refused, and says so, until `ownedBy` is the whole of it", async () => {
            for (const [i, unread] of [
               `${mark} later=1`,
               `${mark} build=v9.x`,
               "malloy-publisher:table owner=%",
            ].entries()) {
               const table = `owned_unread_${i}`;
               await marked(table, unread);
               try {
                  const message = await refusedDrop(drop(table));
                  expect(message).toContain(
                     "mark that this release cannot read, so it is not dropped",
                  );
                  expect(message).toEndWith(unread);
                  await drop(table, unread);
                  expect(await rows(table)).toBe(0);
               } finally {
                  await cleanUp(table);
               }
            }
         });
      });

      it("refuses a key the source's shape does not have", async () => {
         const error = await refusal(
            admin.putTable(
               "ds_owned",
               "materialized",
               "x",
               {
                  source: {
                     uri: join(root, "ds_owned", "orders.csv"),
                     format: "csv",
                     snapshot: 5,
                  },
               },
               false,
            ),
         );
         expect([error.status, error.reason]).toEqual([400, "INVALID_REQUEST"]);
      });

      it("serves the catalog to the main API from a config with no data path, and refuses to create a missing one", async () => {
         const host = SUPERUSER!
            .split(/\s+/)
            .filter((kv) => /^(host|port)=/.test(kv))
            .join(" ");
         const destination = (schema: string) =>
            ({
               name: "lake",
               type: "ducklake",
               ducklakeConnection: {
                  catalog: {
                     postgresConnection: {
                        connectionString: `${host} dbname=${DB} user=${DB}_admin password=${PASSWORD} options=-crole=${DB}_owner`,
                     },
                     metadataSchema: schema,
                  },
               },
            }) as components["schemas"]["Connection"];
         expect(
            await listStorageTables({
               destinationName: "lake",
               destinationConnection: destination("ds_owned"),
               schemaName: "sales",
               environmentPath: "",
            }),
         ).toEqual(["orders"]);
         // A reserved schema is refused before any catalog I/O; otherwise the catalog is looked up before the schema.
         const missing = await admin
            .putTable(
               "ds_nowhere",
               "sales",
               "t",
               { source: { uri: "/x", format: "csv" } },
               false,
            )
            .then(
               () => undefined,
               (e) => e,
            );
         expect((missing as CatalogAdminError).reason).toBe(
            "CATALOG_NOT_FOUND",
         );
      });

      it("changes a setting, drops a table idempotently, and reclaims history", async () => {
         expect(
            keep(
               await admin.updateCatalog("ds_owned", {
                  fileDeletionGrace: "2 hours",
               }),
            ).fileDeletionGrace,
         ).toBe("2 hours");
         await admin.deleteTable("ds_owned", "sales", "orders");
         await admin.deleteTable("ds_owned", "sales", "orders");
         expect(await admin.listTables("ds_owned", "sales")).toEqual([]);
         const snapshots = keep(await admin.listSnapshots("ds_owned", 100));
         expect(snapshots.length).toBeGreaterThan(1);
         const reclaimed = keep(
            await admin.deleteSnapshots("ds_owned", new Date()),
         );
         expect(reclaimed.snapshotsExpired).toBeGreaterThan(0);
         expect((await admin.listSnapshots("ds_owned", 100)).length).toBe(1);
      });

      it("answers a missing catalog, schema or table with its own reason", async () => {
         expect((await refusal(admin.getCatalog("ds_nowhere"))).reason).toBe(
            "CATALOG_NOT_FOUND",
         );
         expect(
            (await refusal(admin.listTables("ds_owned", "nope"))).reason,
         ).toBe("SCHEMA_NOT_FOUND");
         expect(
            (await refusal(admin.getTable("ds_owned", "main", "nope"))).reason,
         ).toBe("TABLE_NOT_FOUND");
      });

      it("refuses the slower of two concurrent creates of one catalog, rather than reporting the other's catalog as its own", async () => {
         // DuckDB 2.0's DuckLake lets the slower create open the faster one's
         // catalog (duckdb/ducklake#1595), so the admin create serializes
         // creates of one name: the one that loses must not attach the
         // winner's catalog and answer as if it had made it with its settings.
         const results = await Promise.allSettled(
            [true, false].map((encrypted) =>
               admin.createCatalog({
                  name: "ds_race",
                  dataPath: join(root, `ds_race_${encrypted}`),
                  encrypted,
               }),
            ),
         );
         const created = results.filter((r) => r.status === "fulfilled");
         const refused = results.flatMap((r) =>
            r.status === "rejected" ? [r.reason] : [],
         );
         expect(created.length).toBe(1);
         expect(refused.length).toBe(1);
         expect(refused[0]).toBeInstanceOf(CatalogAdminError);
         expect([refused[0].status, refused[0].reason]).toEqual([
            409,
            "CATALOG_EXISTS",
         ]);
      });

      /** Replaces the existence check every create makes, for one test. */
      const withExistsCheck = async <T>(
         check: (
            real: () => Promise<boolean>,
            call: number,
         ) => Promise<boolean>,
         run: () => Promise<T>,
      ): Promise<T> => {
         const proto = CatalogAdmin.prototype as unknown as {
            catalogExists: (...args: unknown[]) => Promise<boolean>;
         };
         const real = proto.catalogExists;
         let calls = 0;
         proto.catalogExists = function (this: unknown, ...args: unknown[]) {
            return check(() => real.apply(this, args), ++calls);
         };
         try {
            return await run();
         } finally {
            proto.catalogExists = real;
         }
      };

      // The winner's create commits while the slower one is past its own
      // check: the attach that follows meets a real catalog, which DuckLake
      // opens without a word when the settings allow it.
      for (const [first, second] of [
         [false, true],
         [true, false],
         [true, true],
      ] as const) {
         it(`refuses a create that loses the race for a catalog, encrypted ${first} then ${second}, rather than opening the winner's`, async () => {
            const name = `ds_race_${first}_${second}`;
            const create = (encrypted: boolean, which: string) =>
               admin.createCatalog({
                  name,
                  dataPath: join(root, `${name}_${which}`),
                  encrypted,
               });
            let firstChecked!: () => void;
            const checked = new Promise<void>((r) => (firstChecked = r));
            let secondEntered!: () => void;
            const entered = new Promise<void>((r) => (secondEntered = r));
            let winner!: Promise<unknown>;
            let loser!: Promise<unknown>;
            const results = await withExistsCheck(
               async (real, call) => {
                  if (call === 1) {
                     // The first create's check: it waits for the second to
                     // check too, which a create that holds the catalog's
                     // lock never lets happen, so the wait is bounded.
                     const found = await real();
                     firstChecked();
                     await Promise.race([
                        entered,
                        new Promise((r) => setTimeout(r, 1_000)),
                     ]);
                     return found;
                  }
                  if (call === 2) {
                     // The second check reads now and answers once the first
                     // create has finished.
                     secondEntered();
                     const found = await real();
                     await Promise.race([winner, loser]).catch(() => undefined);
                     return found;
                  }
                  return real();
               },
               async () => {
                  winner = create(first, "a");
                  await checked;
                  loser = create(second, "b");
                  return Promise.allSettled([winner, loser]);
               },
            );
            expect(results[0].status).toBe("fulfilled");
            expect(results[1].status).toBe("rejected");
            const refused = (results[1] as PromiseRejectedResult).reason;
            expect(refused).toBeInstanceOf(CatalogAdminError);
            expect([refused.status, refused.reason]).toEqual([
               409,
               "CATALOG_EXISTS",
            ]);
            expect((await admin.getCatalog(name)).encrypted).toBe(first);
         });
      }

      // A catalog made by something other than a create of this API, after
      // the check: the attach either fails on it or opens it.
      for (const [first, second] of [
         [false, true],
         [true, false],
      ] as const) {
         it(`refuses a create whose catalog appeared after its check, encrypted ${first} then ${second}`, async () => {
            const name = `ds_stale_${first}_${second}`;
            await admin.createCatalog({
               name,
               dataPath: join(root, `${name}_a`),
               encrypted: first,
            });
            const error = await withExistsCheck(
               async (real, call) => (call === 1 ? false : real()),
               () =>
                  refusal(
                     admin.createCatalog({
                        name,
                        dataPath: join(root, `${name}_b`),
                        encrypted: second,
                     }),
                  ),
            );
            expect([error.status, error.reason]).toEqual([
               409,
               "CATALOG_EXISTS",
            ]);
            expect((await admin.getCatalog(name)).encrypted).toBe(first);
         });
      }

      for (const provisioned of [false, true]) {
         it(`surfaces a storage failure after its own ATTACH as that failure, not as the catalog existing, and removes the catalog it made${provisioned ? ", keeping the schema provisioned for it" : ""}`, async () => {
            // The ATTACH creates the catalog; the storage secret after it
            // fails. The catalog then exists, but it is this create's own.
            const name = provisioned
               ? "ds_storage_fails_owned"
               : "ds_storage_fails";
            if (provisioned) {
               await superuserSql(
                  `CREATE SCHEMA ${name} AUTHORIZATION ${DB}_owner`,
                  DB,
               );
            }
            const s3Admin = new CatalogAdmin({
               catalogDatabase,
               storage: {
                  s3Connection: {
                     provider: "config",
                     accessKeyId: "AKID",
                     secretAccessKey: "SECRET",
                  },
               },
            });
            const proto = IsolatedSessionConnection.prototype as unknown as {
               runSQL: (sql: string, ...rest: unknown[]) => Promise<unknown>;
            };
            const real = proto.runSQL;
            // The storage secret only, not the catalog database's, made
            // before the ATTACH.
            proto.runSQL = function (this: unknown, sql: string, ...rest) {
               if (/CREATE OR REPLACE SECRET\s+\S*_storage\b/i.test(sql)) {
                  return Promise.reject(
                     new Error("injected: storage secret failed"),
                  );
               }
               return real.call(this, sql, ...rest);
            };
            const errors: unknown[] = [];
            try {
               // A retry of the failed create meets the same failure, not a
               // catalog left behind by the first.
               for (let i = 0; i < 2; i++) {
                  await s3Admin
                     .createCatalog({
                        name,
                        dataPath: `s3://no-such-bucket/${name}/`,
                        encrypted: false,
                     })
                     .catch((e) => errors.push(e));
               }
            } finally {
               restoreOn(proto, "runSQL", real);
            }
            expect(errors).toHaveLength(2);
            for (const error of errors) {
               expect(String(error)).toContain(
                  "injected: storage secret failed",
               );
               expect(error).not.toBeInstanceOf(CatalogAdminError);
            }
            // Each create removed the catalog its ATTACH made: DuckLake's
            // tables, and the schema unless it was provisioned.
            const tables = await superuserQuery(
               `select 1 from information_schema.tables where table_schema = '${name}'`,
            );
            expect(tables.length).toBe(0);
            const schema = await superuserQuery(
               `select 1 from information_schema.schemata where schema_name = '${name}'`,
            );
            expect(schema.length).toBe(provisioned ? 1 : 0);
         });
      }

      const catalogLeft = async (name: string) =>
         (
            await superuserQuery(
               `select 1 from information_schema.tables where table_schema = '${name}' and table_name = 'ducklake_metadata'`,
            )
         ).length === 1;

      it("leaves a catalog whose recorded settings it cannot read after a failed create, and surfaces the create's error", async () => {
         // Ownership cannot be shown, so nothing is removed.
         const name = "ds_metadata_unread";
         mkdirSync(join(root, name), { recursive: true });
         const proto = CatalogAdmin.prototype as unknown as {
            metadata: (...args: unknown[]) => Promise<unknown>;
         };
         const real = proto.metadata;
         proto.metadata = () =>
            Promise.reject(new Error("injected: metadata read failed"));
         let error: unknown;
         try {
            await admin
               .createCatalog({ name, dataPath: join(root, name) })
               .catch((e) => (error = e));
         } finally {
            restoreOn(proto, "metadata", real);
         }
         expect(String(error)).toContain("injected: metadata read failed");
         expect(await catalogLeft(name)).toBe(true);
      });

      it("leaves a catalog that holds a table after a failed create", async () => {
         // A table appears in the catalog before the create's setup fails, as
         // it would in a catalog another creator made in the window.
         const name = "ds_holds_table";
         mkdirSync(join(root, name), { recursive: true });
         const proto = IsolatedSessionConnection.prototype as unknown as {
            runSQL: (sql: string, ...rest: unknown[]) => Promise<unknown>;
         };
         const real = proto.runSQL;
         proto.runSQL = async function (this: unknown, sql: string, ...rest) {
            if (/^CREATE SCHEMA IF NOT EXISTS/i.test(sql)) {
               await real.call(
                  this,
                  `CREATE TABLE ${name}.main.t AS SELECT 1 AS id`,
               );
               throw new Error("injected: schema create failed");
            }
            return real.call(this, sql, ...rest);
         };
         let error: unknown;
         try {
            await admin
               .createCatalog({
                  name,
                  dataPath: join(root, name),
                  schemas: ["sales"],
               })
               .catch((e) => (error = e));
         } finally {
            restoreOn(proto, "runSQL", real);
         }
         expect(String(error)).toContain("injected: schema create failed");
         expect(await catalogLeft(name)).toBe(true);
         const tables = await superuserQuery(
            `select count(*)::int as n from ${name}.ducklake_table`,
         );
         expect(Number(tables[0]?.n)).toBe(1);
      });

      describe("schemas", () => {
         const catalog = "ds_schemas";
         const csv = (dir: string, file: string, rowCount: number) => {
            mkdirSync(join(root, dir), { recursive: true });
            const body = Array.from({ length: rowCount }, (_, i) => i + 1)
               .map((i) => `${i},${"x".repeat(50)}`)
               .join("\n");
            writeFileSync(join(root, dir, file), `id,note\n${body}\n`);
            return { uri: join(root, dir, file), format: "csv" };
         };

         beforeAll(async () => {
            await admin.createCatalog({
               name: catalog,
               dataPath: join(root, catalog),
            });
         });

         it("lists no tables across the schemas of an empty catalog", async () => {
            expect(await admin.listTables(catalog)).toEqual([]);
         });

         it("creates a schema with 201 and answers 200 for one that exists", async () => {
            const first = keep(
               await admin.createSchema(catalog, "s_one", {}, false),
            );
            expect(first).toEqual({ schema: { name: "s_one" }, created: true });
            const again = await admin.createSchema(catalog, "s_one", {}, false);
            expect(again.created).toBe(false);
            expect((await admin.getCatalog(catalog)).schemas).toEqual(
               expect.arrayContaining(["main", "s_one"]),
            );
         });

         it("refuses a create-only PUT of a schema that exists with SCHEMA_EXISTS", async () => {
            const error = await refusal(
               admin.createSchema(catalog, "s_one", {}, true),
            );
            expect([error.status, error.reason]).toEqual([
               412,
               "SCHEMA_EXISTS",
            ]);
         });

         it("refuses a body, an uppercase name, a reserved name and an unknown catalog", async () => {
            const body = await refusal(
               admin.createSchema(catalog, "s_body", { x: 1 }, false),
            );
            expect([body.status, body.reason]).toEqual([
               400,
               "INVALID_REQUEST",
            ]);
            for (const bad of ["S_Upper", "9lives", "a-b"]) {
               const error = await refusal(
                  admin.createSchema(catalog, bad, {}, false),
               );
               expect([bad, error.status, error.reason]).toEqual([
                  bad,
                  400,
                  "INVALID_REQUEST",
               ]);
            }
            for (const reserved of [
               "main",
               "memory",
               "information_schema",
               "pg_catalog",
               "temp",
               "system",
               "__ducklake_metadata_x",
            ]) {
               const put = await refusal(
                  admin.createSchema(catalog, reserved, {}, false),
               );
               const del = await refusal(admin.deleteSchema(catalog, reserved));
               expect([reserved, put.status, put.reason]).toEqual([
                  reserved,
                  400,
                  "SCHEMA_RESERVED",
               ]);
               expect([reserved, del.status, del.reason]).toEqual([
                  reserved,
                  400,
                  "SCHEMA_RESERVED",
               ]);
               const create = await refusal(
                  admin.createCatalog({
                     name: "ds_reserved_schema",
                     dataPath: join(root, "ds_reserved_schema"),
                     schemas: [reserved],
                  }),
               );
               expect([reserved, create.status, create.reason]).toEqual([
                  reserved,
                  400,
                  "SCHEMA_RESERVED",
               ]);
            }
            expect(
               (await refusal(admin.getCatalog("ds_reserved_schema"))).reason,
            ).toBe("CATALOG_NOT_FOUND");
            expect(
               (
                  await refusal(
                     admin.createSchema("ds_nowhere", "s_x", {}, false),
                  )
               ).reason,
            ).toBe("CATALOG_NOT_FOUND");
            expect(
               (await refusal(admin.deleteSchema("ds_nowhere", "s_x"))).reason,
            ).toBe("CATALOG_NOT_FOUND");
            expect((await admin.getCatalog(catalog)).schemas).not.toContain(
               "s_body",
            );
         });

         it("lets exactly one of two concurrent create-only PUTs create the schema", async () => {
            const results = await Promise.allSettled(
               [0, 1].map(() =>
                  admin.createSchema(catalog, "s_race", {}, true),
               ),
            );
            const made = results.filter((r) => r.status === "fulfilled");
            const refused = results.flatMap((r) =>
               r.status === "rejected" ? [r.reason] : [],
            );
            expect(made.length).toBe(1);
            expect(refused.length).toBe(1);
            expect(refused[0]).toBeInstanceOf(CatalogAdminError);
            expect([refused[0].status, refused[0].reason]).toEqual([
               412,
               "SCHEMA_EXISTS",
            ]);
         });

         it("answers 200 to the loser of two concurrent PUTs without If-None-Match", async () => {
            const results = await Promise.all(
               [0, 1].map(() =>
                  admin.createSchema(catalog, "s_race2", {}, false),
               ),
            );
            expect(results.map((r) => r.created).sort()).toEqual([false, true]);
         });

         it("lists the same table name in two schemas as two rows with their own sizes", async () => {
            await admin.createSchema(catalog, "s_two", {}, false);
            await admin.putTable(
               catalog,
               "s_one",
               "t",
               { source: csv("ds_schemas", "small.csv", 3) },
               true,
            );
            await admin.putTable(
               catalog,
               "s_two",
               "t",
               { source: csv("ds_schemas", "big.csv", 3000) },
               true,
            );
            const all = keep(await admin.listTables(catalog));
            expect(all.map((t) => [t.schema, t.name])).toEqual([
               ["s_one", "t"],
               ["s_two", "t"],
            ]);
            const [small, big] = all;
            expect(small.sizeBytes).toBeGreaterThan(0);
            expect(big.sizeBytes).toBeGreaterThan(small.sizeBytes);
            expect(
               (await admin.listTables(catalog, "s_one")).map(
                  (t) => t.sizeBytes,
               ),
            ).toEqual([small.sizeBytes]);
            expect(
               all.filter((t) =>
                  ["information_schema", "pg_catalog"].includes(t.schema),
               ),
            ).toEqual([]);
         });

         it("drops a schema with its tables, idempotently, and lets it be created again", async () => {
            await admin.deleteSchema(catalog, "s_two");
            expect(
               (await admin.listTables(catalog)).map((t) => t.schema),
            ).toEqual(["s_one"]);
            expect((await admin.getCatalog(catalog)).schemas).not.toContain(
               "s_two",
            );
            await admin.deleteSchema(catalog, "s_two");
            const again = await admin.createSchema(catalog, "s_two", {}, true);
            expect(again.created).toBe(true);
            expect(await admin.listTables(catalog, "s_two")).toEqual([]);
         });
      });

      it("never returns a credential", () => {
         const all = JSON.stringify(responses);
         expect(all).not.toContain(PASSWORD);
         expect(all).not.toContain("password");
      });
   },
);
