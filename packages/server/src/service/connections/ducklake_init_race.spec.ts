// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Two builds attaching a DuckLake catalog that does not exist yet both create
// it. Before DuckDB 2.0, Postgres refused the slower create with a duplicate
// key "already exists" (duckdb/ducklake#1229), which Publisher retried; DuckDB
// 2.0's DuckLake (with ducklake#1595) opens the faster one's catalog instead,
// so the retry is gone, and the race on a real catalog below is its canary.
// An attach failing "already exists" is skipped only when the alias is
// attached: one that attached nothing would fail the build's next statement
// with "Schema with name lake does not exist".
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { Client } from "pg";
import type { components } from "../../api";
import { attachDuckLakeReadWrite } from "./connection";
import { createIsolatedBuildSession } from "../materialization/run/materialization_build_session";

type DucklakeConnection = components["schemas"]["DucklakeConnection"];

/**
 * A session whose DuckLake ATTACHes fail with `failures` in turn and then
 * succeed. `attached` lists the databases attached, by stored name.
 */
function stub(
   failures: string[],
   attached: string[] = [],
): { conn: DuckDBConnection; attaches: () => number } {
   let attaches = 0;
   const conn = {
      runSQL: async (q: string) => {
         if (q.includes("'ducklake:postgres:")) {
            attaches++;
            const failure = failures.shift();
            if (failure !== undefined) throw new Error(failure);
         }
         const lookup =
            /^SELECT 1 FROM duckdb_databases\(\) WHERE lower\(database_name\) = lower\('((?:[^']|'')*)'\)$/.exec(
               q,
            );
         if (lookup) {
            // As DuckDB resolves it: case-insensitively.
            const alias = lookup[1].replaceAll("''", "'").toLowerCase();
            const rows = attached
               .filter((name) => name.toLowerCase() === alias)
               .map(() => ({ "1": 1 }));
            return { rows, totalRows: rows.length };
         }
         return { rows: [], totalRows: 0 };
      },
   } as unknown as DuckDBConnection;
   return { conn, attaches: () => attaches };
}

const config = (): DucklakeConnection =>
   ({
      catalog: {
         postgresConnection: {
            host: "catalog",
            port: 5432,
            databaseName: "ducklake",
            userName: "u",
            password: "p",
         },
      },
      storage: { bucketUrl: "/tmp/lake" },
   }) as DucklakeConnection;

describe("an attach failing 'already exists'", () => {
   it("is skipped when the alias is attached", async () => {
      const s = stub(['Catalog "lake" already exists'], ["lake"]);
      await attachDuckLakeReadWrite(s.conn, "lake", config());
      expect(s.attaches()).toBe(1);
   });

   it("is skipped when the alias is attached under another case", async () => {
      // DuckDB names are case-insensitive, and a replace keeps the stored name.
      const s = stub(['Catalog "lake" already exists'], ["Lake"]);
      await attachDuckLakeReadWrite(s.conn, "lake", config());
      expect(s.attaches()).toBe(1);
   });

   it("looks the alias up as a quoted literal", async () => {
      const s = stub(["it already exists"], ["o'lake"]);
      await attachDuckLakeReadWrite(s.conn, "o'lake", config());
      expect(s.attaches()).toBe(1);
   });

   it("fails when nothing is attached under the alias", async () => {
      const s = stub(['Catalog "lake" already exists'], ["memory"]);
      await expect(
         attachDuckLakeReadWrite(s.conn, "lake", config()),
      ).rejects.toThrow("already exists");
   });
});

/**
 * The race itself, on a real Postgres catalog. Opt-in: set
 * PUBLISHER_TEST_POSTGRES_URL to a database the test may create schemas in,
 * e.g. `postgresql://postgres:pw@127.0.0.1:5432/postgres`.
 */
const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const BUILDS = 4;
const ROUNDS = 8;

describe.skipIf(!url)(
   "builds attaching one new DuckLake catalog at once",
   () => {
      let pg: Client;
      let dataRoot: string;
      const schemas: string[] = [];

      beforeAll(async () => {
         pg = new Client({ connectionString: url });
         await pg.connect();
         dataRoot = mkdtempSync(join(tmpdir(), "ducklake-race-"));
      });

      afterAll(async () => {
         for (const schema of schemas) {
            await pg.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
         }
         await pg.end();
         rmSync(dataRoot, { recursive: true, force: true });
      });

      it(`every one writes into it, with no retry (${ROUNDS} rounds of ${BUILDS})`, async () => {
         const parsed = new URL(url!);
         const failures: string[] = [];
         for (let round = 0; round < ROUNDS; round++) {
            // A fresh catalog each round: only its creation races.
            const schema = `race_${process.pid}_${Date.now()}_${round}`;
            schemas.push(schema);
            await pg.query(`CREATE SCHEMA "${schema}"`);
            const cfg = {
               catalog: {
                  postgresConnection: {
                     host: parsed.hostname,
                     port: Number(parsed.port || 5432),
                     databaseName: parsed.pathname.slice(1),
                     userName: decodeURIComponent(parsed.username),
                     password: decodeURIComponent(parsed.password),
                  },
                  metadataSchema: schema,
               },
               storage: { bucketUrl: join(dataRoot, schema) + "/" },
            } as DucklakeConnection;
            const outcomes = await Promise.all(
               Array.from({ length: BUILDS }, async (_, i) => {
                  const { session, dispose } = createIsolatedBuildSession(
                     `race_${i}`,
                  );
                  try {
                     await attachDuckLakeReadWrite(session, "lake", cfg);
                     await session.runSQL(
                        `CREATE TABLE "lake"."main"."t${i}" AS SELECT ${i} AS x`,
                     );
                     return undefined;
                  } catch (err) {
                     return err instanceof Error ? err.message : String(err);
                  } finally {
                     await dispose();
                  }
               }),
            );
            failures.push(
               ...outcomes.filter((o): o is string => o !== undefined),
            );
         }
         expect(failures).toEqual([]);
      }, 120_000);
   },
);
