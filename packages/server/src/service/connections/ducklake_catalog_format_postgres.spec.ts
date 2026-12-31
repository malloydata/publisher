// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The format of a DuckLake catalog Publisher creates
// (`ducklake.newCatalogFormat`), on a real Postgres catalog: a new catalog has
// the format the setting names, on every attach that can create one, and a
// catalog that exists keeps its own whatever the setting says.
//
// Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres the test may create
// schemas and databases in.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { Client } from "pg";
import type { components } from "../../api";
import { installSettings } from "../../test_helpers/settings_env";
import { attachDuckLakeForCreate, attachDuckLakeReadWrite } from "./connection";

type DucklakeConnection = components["schemas"]["DucklakeConnection"];
type Format = "1.0" | "1.1";

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!PG_URL)("the format of a DuckLake catalog", () => {
   let pg: Client;
   let dataRoot: string;
   const schemas: string[] = [];
   const databases: string[] = [];
   const sessions: DuckDBConnection[] = [];
   let round = 0;
   let restore: (() => void) | undefined;

   beforeAll(async () => {
      pg = new Client({ connectionString: PG_URL });
      await pg.connect();
      dataRoot = mkdtempSync(join(tmpdir(), "ducklake-format-"));
   });

   afterAll(async () => {
      restore?.();
      for (const session of sessions) await session.close().catch(() => {});
      for (const schema of schemas) {
         await pg.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
      }
      for (const db of databases) {
         await pg.query(`DROP DATABASE IF EXISTS "${db}" WITH (FORCE)`);
      }
      await pg.end();
      rmSync(dataRoot, { recursive: true, force: true });
   });

   const setting = (format?: Format) => {
      restore?.();
      restore = installSettings({
         env: format ? { PUBLISHER_DUCKLAKE_NEW_CATALOG_FORMAT: format } : {},
      }).restore;
   };

   function session(): DuckDBConnection {
      const dir = mkdtempSync(join(dataRoot, "session-"));
      const s = new DuckDBConnection("format", ":memory:", dir);
      sessions.push(s);
      return s;
   }

   /**
    * A place for a catalog that does not exist: a schema of its own, or a
    * database of its own, where the preflight cannot tell a missing catalog
    * from an unreadable one.
    */
   async function place(
      own: "schema" | "database",
   ): Promise<DucklakeConnection> {
      const name = `fmt_${process.pid}_${round++}`;
      const u = new URL(PG_URL!);
      if (own === "database") {
         await pg.query(`CREATE DATABASE "${name}"`);
         databases.push(name);
      } else {
         await pg.query(`CREATE SCHEMA "${name}"`);
         schemas.push(name);
      }
      return {
         catalog: {
            postgresConnection: {
               host: u.hostname,
               port: Number(u.port || 5432),
               databaseName: own === "database" ? name : u.pathname.slice(1),
               userName: decodeURIComponent(u.username),
               password: decodeURIComponent(u.password),
            },
            ...(own === "schema" ? { metadataSchema: name } : {}),
         },
         storage: { bucketUrl: join(dataRoot, name) + "/" },
      } as DucklakeConnection;
   }

   /** The format the catalog records, read from Postgres itself. */
   async function formatOf(cfg: DucklakeConnection): Promise<string> {
      const p = cfg.catalog!.postgresConnection!;
      const client = new Client({
         host: p.host,
         port: p.port,
         database: p.databaseName,
         user: p.userName,
         password: p.password,
      });
      await client.connect();
      try {
         const { rows } = await client.query(
            `SELECT value FROM "${cfg.catalog!.metadataSchema ?? "public"}".ducklake_metadata WHERE key = 'version'`,
         );
         return rows[0].value;
      } finally {
         await client.end();
      }
   }

   /** Attach, write a table, and read it back. */
   async function writeThrough(
      cfg: DucklakeConnection,
      table: string,
   ): Promise<void> {
      const s = session();
      await attachDuckLakeReadWrite(s, "lake", cfg);
      await s.runSQL(`CREATE TABLE lake.main.${table} AS SELECT 1 AS x`);
      expect((await s.runSQL(`SELECT x FROM lake.main.${table}`)).rows).toEqual(
         [{ x: 1 }],
      );
      await s.runSQL("DETACH lake");
   }

   for (const own of ["schema", "database"] as const) {
      describe(`in a ${own} of its own`, () => {
         it("is 1.1 by default, on a first build's attach and on the admin create", async () => {
            setting();
            const built = await place(own);
            await writeThrough(built, "t");
            expect(await formatOf(built)).toBe("1.1");

            const created = await place(own);
            await attachDuckLakeForCreate(session(), "lake", created, {
               encrypted: false,
            });
            expect(await formatOf(created)).toBe("1.1");
         }, 120_000);

         for (const [made, now] of [
            ["1.1", "1.0"],
            ["1.0", "1.1"],
         ] as [Format, Format][]) {
            it(`is ${made} when set so, and stays ${made} under ${now}`, async () => {
               setting(made);
               const cfg = await place(own);
               await writeThrough(cfg, "before");
               expect(await formatOf(cfg)).toBe(made);

               setting(now);
               await writeThrough(cfg, "after");
               expect(await formatOf(cfg)).toBe(made);
            }, 120_000);

            it(`stays ${made} with the setting absent`, async () => {
               setting(made);
               const cfg = await place(own);
               await writeThrough(cfg, "before");
               setting();
               await writeThrough(cfg, "after");
               expect(await formatOf(cfg)).toBe(made);
            }, 120_000);

            it(`attaches a ${made} catalog another server made since the preflight, under ${now}`, async () => {
               const cfg = await place(own);
               setting(now);
               const s = session();
               const run = s.runSQL.bind(s);
               let raced = false;
               s.runSQL = async (sql, ...rest) => {
                  if (
                     !raced &&
                     sql.startsWith("ATTACH OR REPLACE 'ducklake:")
                  ) {
                     raced = true;
                     setting(made);
                     await writeThrough(cfg, "theirs");
                     setting(now);
                  }
                  return run(sql, ...rest);
               };
               await attachDuckLakeReadWrite(s, "lake", cfg);
               expect(raced).toBe(true);
               await s.runSQL("CREATE TABLE lake.main.ours AS SELECT 2 AS x");
               expect(
                  (await s.runSQL("SELECT x FROM lake.main.theirs")).rows,
               ).toEqual([{ x: 1 }]);
               expect(await formatOf(cfg)).toBe(made);
            }, 120_000);
         }
      });
   }

   it("leaves an ATTACH in a person's own SQL on the same session to DuckLake's default", async () => {
      setting("1.0");
      const s = session();
      await attachDuckLakeReadWrite(s, "lake", await place("schema"));
      const own = join(dataRoot, "own.ducklake");
      await s.runSQL(
         `ATTACH 'ducklake:${own}' AS own (DATA_PATH '${join(dataRoot, "own")}/')`,
      );
      expect(
         (
            await s.runSQL(
               "SELECT value FROM __ducklake_metadata_own.ducklake_metadata WHERE key = 'version'",
            )
         ).rows,
      ).toEqual([{ value: "1.1" }]);
   }, 60_000);
});
