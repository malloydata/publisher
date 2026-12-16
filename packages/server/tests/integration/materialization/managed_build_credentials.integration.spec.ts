// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which credentials a stored build on a managed DuckLake connection writes
 * with, on a real server over a throwaway Postgres-backed catalog. The
 * managed connection carries a READER role that may only read the catalog,
 * as a host gives it for serving; the storage destination over the same
 * catalog carries a WRITER role. A build, its ownership mark and a caller's
 * drop write with the destination's credentials into the connection's own
 * `main`, and the table is served through the reader. Two destinations over
 * the catalog refuse the managed source alone; with none, the connection's
 * own credentials are used, as before. An instruction naming a destination
 * is accepted and ignored, with a warning, for one release. A connection
 * that states no data path writes where the catalog recorded it, never under
 * the destination's, and stays bound across a restart.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres server the test may
 * create and drop databases and roles on.
 */

import { DuckDBInstance, type DuckDBConnection } from "@duckdb/node-api";
import { PostgresConnection } from "@malloydata/db-postgres";
import { randomBytes } from "crypto";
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
const PKG = "lakecreds";

const MODEL = `#(materialize)
source: amounts is credible.table('amounts') -> { select: id, amount } extend {
  measure: n is count()
}

source: live_amounts is credible.table('amounts') extend { measure: n is count() }

#(materialize)
source: local_rows is duckdb.sql("SELECT 1 AS id") -> { select: id } extend {
  measure: n is count()
}
`;

interface Run {
   id: string;
   status: string;
   error?: string | null;
   manifest?: {
      entries?: Record<string, Record<string, unknown>>;
      failures?: Record<string, Record<string, unknown>>;
   };
}

interface Role {
   userName: string;
   password: string;
}

describe.skipIf(!url)(
   "managed DuckLake builds write with the storage destination's credentials",
   () => {
      const token = randomBytes(4).toString("hex");
      const catalogDb = `managed_creds_catalog_${token}`;
      const reader: Role = {
         userName: `managed_creds_reader_${token}`,
         password: randomBytes(18).toString("hex"),
      };
      const writer: Role = {
         userName: `managed_creds_writer_${token}`,
         password: randomBytes(18).toString("hex"),
      };
      let admin: PostgresConnection;
      let pg: { host: string; port: number };
      const cleanups: (() => void)[] = [];
      let dataPath: string;
      let server: SpawnedServer;
      let spawnOptions: Parameters<typeof spawnServer>[0];
      /** A data path only the `nopath` environment's destination states. */
      let otherPath: string;

      const api = (env: string) =>
         `${server.baseUrl}/api/v0/environments/${env}/packages/${PKG}`;

      /** A session of its own on the catalog as `role`. */
      async function withLake<T>(
         role: Role,
         fn: (w: DuckDBConnection) => Promise<T>,
      ): Promise<T> {
         const instance = await DuckDBInstance.create(":memory:");
         const w = await instance.connect();
         try {
            await w.run(
               "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
            );
            await w.run(
               `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${role.userName} password=${role.password}' AS lake (DATA_PATH '${dataPath}')`,
            );
            return await fn(w);
         } finally {
            w.closeSync();
            instance.closeSync();
         }
      }

      /** Each table of the catalog schema `schema` named in `names`, with its comment. */
      async function tablesIn(
         schema: string,
         names: string[],
      ): Promise<Record<string, string | null>> {
         return withLake(writer, async (w) => {
            const reader = await w.runAndReadAll(
               "SELECT table_name, comment FROM duckdb_tables() " +
                  `WHERE database_name = 'lake' AND schema_name = '${schema}'`,
            );
            const found: Record<string, string | null> = {};
            for (const row of reader.getRowObjects()) {
               const name = String(row.table_name);
               if (names.includes(name)) {
                  found[name] =
                     row.comment === null ? null : String(row.comment);
               }
            }
            return found;
         });
      }

      async function call(method: string, target: string, body?: unknown) {
         const res = await fetch(target, {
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

      async function run(env: string, body: unknown): Promise<Run> {
         const created = await call(
            "POST",
            `${api(env)}/materializations`,
            body,
         );
         expect([created.status, created.body.message ?? null]).toEqual([
            201,
            null,
         ]);
         let settled: Run | undefined;
         const done = await pollUntil(async () => {
            settled = (
               await call(
                  "GET",
                  `${api(env)}/materializations/${String(created.body.id)}`,
               )
            ).body as unknown as Run;
            return [
               "MANIFEST_FILE_READY",
               "FAILED",
               "CANCELLED",
               "MANIFEST_FAILED",
            ].includes(settled.status);
         }, 120_000);
         if (!done) throw new Error("the run did not settle");
         return settled!;
      }

      async function planned(env: string) {
         const plan = (await call("GET", `${api(env)}/build-plan`))
            .body as unknown as {
            sources: Record<string, { name: string; sourceEntityId: string }>;
         };
         const byName: Record<string, string> = {};
         for (const s of Object.values(plan.sources)) {
            byName[s.name] = s.sourceEntityId;
         }
         return byName;
      }

      const instructed = (
         sources: { id: string; table: string; destination?: string }[],
      ) => ({
         buildInstructions: {
            sources: sources.map((s) => ({
               sourceEntityId: s.id,
               materializedTableId: s.table,
               physicalTableName: s.table,
               ...(s.destination ? { destination: s.destination } : {}),
            })),
         },
      });

      async function query(env: string, malloy: string) {
         const res = await fetch(`${api(env)}/models/${PKG}.malloy/query`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ query: malloy, compactJson: true }),
         });
         const body = (await res.json()) as Record<string, unknown> & {
            path?: { servedBy?: { kind?: string } };
         };
         return {
            status: res.status,
            message: body.message ?? null,
            servedBy: body.path?.servedBy?.kind ?? null,
            rows:
               res.status === 200
                  ? (JSON.parse(String(body.result)) as Record<
                       string,
                       unknown
                    >[])
                  : [],
         };
      }

      beforeAll(async () => {
         const parsed = new URL(url!);
         pg = { host: parsed.hostname, port: Number(parsed.port || 5432) };
         admin = new PostgresConnection({
            name: "admin",
            connectionString: url!,
         });
         for (const role of [reader, writer]) {
            await admin.runSQL(
               `CREATE ROLE ${role.userName} LOGIN PASSWORD '${role.password}'`,
            );
         }
         await admin.runSQL(
            `CREATE DATABASE ${catalogDb} OWNER ${writer.userName}`,
         );
         const data = tempDir("managed-creds-data-");
         cleanups.push(data.cleanup);
         dataPath = data.dir + "/";
         const other = tempDir("managed-creds-other-");
         cleanups.push(other.cleanup);
         otherPath = other.dir + "/";
         // The writer creates the catalog, its origin table and the schema
         // the destination builds extracts into.
         await withLake(writer, async (w) => {
            await w.run(
               "CREATE TABLE lake.main.amounts (id BIGINT, amount DECIMAL(12,2))",
            );
            await w.run(
               "INSERT INTO lake.main.amounts VALUES (1, 1.10), (2, 2.20)",
            );
            await w.run("CREATE SCHEMA lake.extracts");
         });
         // The reader may read the catalog's metadata and nothing more.
         const asWriter = new PostgresConnection({
            name: "writer",
            host: pg.host,
            port: pg.port,
            username: writer.userName,
            password: writer.password,
            databaseName: catalogDb,
         });
         try {
            await asWriter.runSQL(
               `GRANT USAGE ON SCHEMA public TO ${reader.userName}`,
            );
            await asWriter.runSQL(
               `GRANT SELECT ON ALL TABLES IN SCHEMA public TO ${reader.userName}`,
            );
            await asWriter.runSQL(
               `ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO ${reader.userName}`,
            );
         } finally {
            await asWriter.close();
         }

         const dir = tempDir("managed-creds-pkg-");
         cleanups.push(dir.cleanup);
         fs.writeFileSync(path.join(dir.dir, `${PKG}.malloy`), MODEL);
         fs.writeFileSync(
            path.join(dir.dir, "publisher.json"),
            JSON.stringify({ name: PKG, version: "0.0.1" }),
         );
         const ducklake = (
            role: Role,
            extra: Record<string, unknown> = {},
         ) => ({
            catalog: {
               postgresConnection: { ...pg, ...role, databaseName: catalogDb },
            },
            storage: { bucketUrl: dataPath },
            ...extra,
         });
         const environment = (
            name: string,
            destinations: string[],
            paths: { connection?: string; destination?: string } = {
               connection: dataPath,
               destination: dataPath,
            },
         ) => ({
            name,
            packages: [{ name: PKG, location: dir.dir }],
            connections: [
               {
                  name: "credible",
                  type: "ducklake",
                  managed: true,
                  ducklakeConnection: ducklake(reader, {
                     storage: paths.connection
                        ? { bucketUrl: paths.connection }
                        : {},
                  }),
               },
            ],
            storageDestinations: destinations.map((d) => ({
               name: d,
               type: "ducklake",
               ducklakeConnection: ducklake(writer, {
                  destinationSchema: "extracts",
                  storage: { bucketUrl: paths.destination },
               }),
            })),
         });
         const root = tempDir("managed-creds-root-");
         cleanups.push(root.cleanup);
         spawnOptions = {
            serverRoot: root.dir,
            config: {
               frozenConfig: false,
               environments: [
                  environment("one", ["lake"]),
                  environment("two", ["lake_a", "lake_b"]),
                  environment("none", []),
                  environment("nopath", ["lake"], {
                     destination: otherPath,
                  }),
               ],
            },
         };
         server = await spawnServer(spawnOptions);
         await server.waitUntilServing(150_000);
      });

      afterAll(async () => {
         await server?.stop();
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${catalogDb} WITH (FORCE)`)
            .catch(() => undefined);
         for (const role of [reader, writer]) {
            await admin
               ?.runSQL(`DROP ROLE IF EXISTS ${role.userName}`)
               .catch(() => undefined);
         }
         await admin?.close();
         for (const cleanup of cleanups) cleanup();
      });

      it("the reader cannot write the catalog", async () => {
         await expect(
            withLake(reader, (w) =>
               w.run("CREATE TABLE lake.main.probe AS SELECT 1 AS x"),
            ),
         ).rejects.toThrow(/permission denied/);
      });

      let builtTable: string;

      it("builds into main with the destination's credentials and serves through the reader", async () => {
         const ids = await planned("one");
         builtTable = `amounts_one_${token}`;
         const built = await run(
            "one",
            instructed([{ id: ids.amounts, table: builtTable }]),
         );
         expect([built.status, built.error ?? null]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         const entry = built.manifest!.entries![ids.amounts];
         expect(entry).toMatchObject({ physicalTableName: builtTable });
         expect(entry.storageDestinationName).toBeUndefined();
         // In the connection's main, never the destination's schema, and
         // marked as the package's: the mark is a write too.
         const found = await tablesIn("main", [builtTable]);
         expect(Object.keys(found)).toEqual([builtTable]);
         expect(found[builtTable]).toContain("malloy-publisher:table owner=");
         expect(await tablesIn("extracts", [builtTable])).toEqual({});

         const manifestDir = tempDir("managed-creds-manifest-");
         cleanups.push(manifestDir.cleanup);
         const file = path.join(manifestDir.dir, "m.json");
         fs.writeFileSync(
            file,
            JSON.stringify({
               builtAt: new Date().toISOString(),
               strict: false,
               entries: built.manifest!.entries,
            }),
         );
         const bound = await call("PATCH", api("one"), {
            name: PKG,
            manifestLocation: file,
         });
         expect(bound.status).toBe(200);
         await withLake(writer, (w) =>
            w.run("INSERT INTO lake.main.amounts VALUES (3, 3.30)"),
         );
         expect(await query("one", "run: amounts -> { aggregate: n }")).toEqual(
            {
               status: 200,
               message: null,
               servedBy: "materialized",
               rows: [{ n: 2 }],
            },
         );
         expect(
            await query("one", "run: live_amounts -> { aggregate: n }"),
         ).toMatchObject({ status: 200, servedBy: "live", rows: [{ n: 3 }] });
      });

      let destTable: string;
      let destRun: Run;

      it("accepts and ignores, with a warning, an instruction that names a destination", async () => {
         const ids = await planned("one");
         const table = `amounts_dest_${token}`;
         destTable = table;
         const built = await run(
            "one",
            instructed([{ id: ids.amounts, table, destination: "lake" }]),
         );
         expect([built.status, built.error ?? null]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         destRun = built;
         // The entry names no destination, so it binds as a database
         // table: neither the ignored destination nor any other is echoed.
         const entry = built.manifest!.entries![ids.amounts];
         expect(entry).not.toHaveProperty("storageDestinationName");
         expect(entry).not.toHaveProperty("destination");
         expect(entry).not.toHaveProperty("extract");
         expect(entry).toMatchObject({
            physicalTableName: table,
            connectionName: "credible",
         });
         expect(Object.keys(await tablesIn("main", [table]))).toEqual([table]);
         expect(await tablesIn("extracts", [table])).toEqual({});
         expect(server.output()).toContain(
            "BuildInstruction.destination 'lake' on a stored table of managed connection 'credible' is ignored",
         );
         expect(
            (
               built.metadata as
                  | { deprecations?: { code: string }[] }
                  | undefined
            )?.deprecations?.map((d) => d.code),
         ).toEqual(["deprecated-build-instruction-destination"]);
      });

      it("keeps the 400 for a destination on any other stored table", async () => {
         const ids = await planned("one");
         const refused = await call(
            "POST",
            `${api("one")}/materializations`,
            instructed([
               {
                  id: ids.local_rows,
                  table: `local_rows_${token}`,
                  destination: "lake",
               },
            ]),
         );
         expect([refused.status, refused.body.reason]).toEqual([
            400,
            "BUILD_INSTRUCTIONS_INVALID",
         ]);
      });

      it("drops a table a newer run replaced with the destination's credentials", async () => {
         const ids = await planned("one");
         const next = await run(
            "one",
            instructed([{ id: ids.amounts, table: `amounts_next_${token}` }]),
         );
         expect(next.status).toBe("MANIFEST_FILE_READY");
         const dropped = await call(
            "DELETE",
            `${api("one")}/connections/credible/materializedTables/${destTable}` +
               `?materializationId=${destRun.id}`,
         );
         expect([dropped.status, dropped.body.message ?? null]).toEqual([
            204,
            null,
         ]);
         expect(await tablesIn("main", [destTable])).toEqual({});
         // The bound table stays.
         expect(Object.keys(await tablesIn("main", [builtTable]))).toEqual([
            builtTable,
         ]);
      });

      it("refuses the managed source alone when two destinations are over its catalog", async () => {
         const ids = await planned("two");
         const table = `amounts_two_${token}`;
         const local = `local_rows_two_${token}`;
         const built = await run(
            "two",
            instructed([
               { id: ids.amounts, table },
               { id: ids.local_rows, table: local },
            ]),
         );
         expect(built.status).toBe("MANIFEST_FILE_READY");
         expect(built.manifest!.entries![ids.local_rows]).toMatchObject({
            physicalTableName: local,
         });
         const failure = built.manifest!.failures![ids.amounts];
         expect(failure).toMatchObject({
            refused: true,
            refusalReason: "managed_build_destination_ambiguous",
            retryable: false,
         });
         expect(String(failure.reason)).toContain("'lake_a', 'lake_b'");
         expect(await tablesIn("main", [table])).toEqual({});
      });

      it("writes with the connection's own credentials when no destination is over its catalog", async () => {
         const ids = await planned("none");
         const table = `amounts_none_${token}`;
         const built = await run(
            "none",
            instructed([{ id: ids.amounts, table }]),
         );
         expect(built.status).toBe("FAILED");
         const failure = built.manifest!.failures![ids.amounts];
         expect(String(failure.reason)).toMatch(/permission denied/);
         expect(failure.refused).toBeUndefined();
         expect(await tablesIn("main", [table])).toEqual({});
      });

      it("writes where the catalog records its data path when the connection states none, and stays bound across a restart", async () => {
         const ids = await planned("nopath");
         const table = `amounts_nopath_${token}`;
         const built = await run(
            "nopath",
            instructed([{ id: ids.amounts, table }]),
         );
         expect([built.status, built.error ?? null]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         const filesUnder = (root: string): string[] =>
            fs
               .readdirSync(root, { recursive: true })
               .map(String)
               .filter((f) => f.endsWith(".parquet") && f.includes(table));
         expect(filesUnder(dataPath).length).toBeGreaterThan(0);
         expect(filesUnder(otherPath)).toEqual([]);

         const manifestDir = tempDir("managed-creds-nopath-manifest-");
         cleanups.push(manifestDir.cleanup);
         const file = path.join(manifestDir.dir, "m.json");
         fs.writeFileSync(
            file,
            JSON.stringify({
               builtAt: new Date().toISOString(),
               strict: false,
               entries: built.manifest!.entries,
            }),
         );
         const bind = () =>
            call("PATCH", api("nopath"), {
               name: PKG,
               manifestLocation: file,
            });
         expect((await bind()).status).toBe(200);
         const served = async () =>
            (await query("nopath", "run: amounts -> { aggregate: n }"))
               .servedBy;
         expect(await served()).toBe("materialized");

         // Bound again after a restart, as a host re-binds.
         await server.stop();
         server = await spawnServer(spawnOptions);
         await server.waitUntilServing(150_000);
         const rebound = await bind();
         expect([rebound.status, rebound.body.message ?? null]).toEqual([
            200,
            null,
         ]);
         expect(await served()).toBe("materialized");
      });
   },
);
