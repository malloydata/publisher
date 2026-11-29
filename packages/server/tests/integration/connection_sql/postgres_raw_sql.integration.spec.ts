// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import fs from "fs";
import path from "path";
import {
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";

/**
 * Raw SQL against a Postgres connection (`POST .../connections/{name}/sqlQuery`)
 * returns the rows the database returned. Malloy's Postgres driver reads each
 * row's `row` column, so the route wraps the caller's statement in
 * `row_to_json`; without that every row came back `undefined` and the route
 * answered 502.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL, e.g.
 * `postgresql://postgres:pw@127.0.0.1:5432/postgres`.
 */

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
setDefaultTimeout(120_000);

describe.skipIf(!url)("raw SQL on a Postgres connection", () => {
   let server: SpawnedServer;
   const dirs: { cleanup(): void }[] = [];

   const run = async (sqlStatement: string) => {
      const res = await fetch(
         `${server.baseUrl}/api/v0/environments/e1/connections/pg/sqlQuery`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ sqlStatement }),
         },
      );
      const body = (await res.json()) as { data?: string };
      return {
         status: res.status,
         rows: body.data
            ? (JSON.parse(body.data) as { rows: unknown[] }).rows
            : undefined,
         body,
      };
   };

   beforeAll(async () => {
      const parsed = new URL(url!);
      // An environment exists only while it has a package.
      const pkg = tempDir("raw-sql-pkg-");
      dirs.push(pkg);
      fs.writeFileSync(
         path.join(pkg.dir, "publisher.json"),
         JSON.stringify({ name: "p", version: "1.0.0", description: "x" }),
      );
      server = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: "e1",
                  packages: [{ name: "p", location: pkg.dir }],
                  connections: [
                     {
                        name: "pg",
                        type: "postgres",
                        postgresConnection: {
                           host: parsed.hostname,
                           port: Number(parsed.port || 5432),
                           userName: decodeURIComponent(parsed.username),
                           password: decodeURIComponent(parsed.password),
                           databaseName: parsed.pathname.slice(1) || "postgres",
                        },
                     },
                  ],
               },
            ],
         },
      });
      await server.waitUntilServing(120_000);
   });

   afterAll(async () => {
      await server?.stop();
      for (const d of dirs) d.cleanup();
   });

   it("returns the rows of a plain SELECT", async () => {
      const out = await run(
         `SELECT 1 AS x, 'é' AS s UNION ALL SELECT 2, 'b' ORDER BY x`,
      );
      expect(out.status).toBe(200);
      expect(out.rows).toEqual([
         { x: 1, s: "é" },
         { x: 2, s: "b" },
      ]);
   });

   it("returns the rows of a CTE that ends in a line comment", async () => {
      const out = await run(
         `WITH a AS (SELECT 3 AS y) SELECT y FROM a -- trailing note`,
      );
      expect(out.status).toBe(200);
      expect(out.rows).toEqual([{ y: 3 }]);
   });

   it("drops a trailing semicolon", async () => {
      const out = await run(`SELECT 4 AS z;  `);
      expect(out.status).toBe(200);
      expect(out.rows).toEqual([{ z: 4 }]);
   });

   it("returns the rows of a SELECT after a leading comment", async () => {
      const out = await run(`-- a note\n/* another */ SELECT 5 AS w`);
      expect(out.status).toBe(200);
      expect(out.rows).toEqual([{ w: 5 }]);
   });

   it("runs a statement that returns no rows as sent", async () => {
      // A subquery cannot hold these, so they are not wrapped.
      const table = `raw_sql_${Math.random().toString(36).slice(2, 8)}`;
      for (const sql of [
         `CREATE TABLE ${table} (id int)`,
         `INSERT INTO ${table} VALUES (6)`,
         `DROP TABLE ${table}`,
      ]) {
         const out = await run(sql);
         expect({ sql, status: out.status, rows: out.rows }).toEqual({
            sql,
            status: 200,
            rows: [],
         });
      }
   });
   it("runs a WITH whose main statement writes, as sent", async () => {
      const table = `raw_sql_${Math.random().toString(36).slice(2, 8)}`;
      expect((await run(`CREATE TABLE ${table} (id int)`)).status).toBe(200);
      const out = await run(
         `WITH v AS (SELECT 7 AS id) INSERT INTO ${table} SELECT id FROM v`,
      );
      expect({ status: out.status, rows: out.rows }).toEqual({
         status: 200,
         rows: [],
      });
      const read = await run(`SELECT id FROM ${table}`);
      expect(read.rows).toEqual([{ id: 7 }]);
      expect((await run(`DROP TABLE ${table}`)).status).toBe(200);
   });

   it("returns the RETURNING rows of a write, and writes once", async () => {
      // A subquery cannot hold a write; a top-level CTE can.
      const table = `raw_sql_${Math.random().toString(36).slice(2, 8)}`;
      expect((await run(`CREATE TABLE ${table} (id int)`)).status).toBe(200);
      const inserted = await run(
         `INSERT INTO ${table} VALUES (10) RETURNING id;`,
      );
      expect({ status: inserted.status, rows: inserted.rows }).toEqual({
         status: 200,
         rows: [{ id: 10 }],
      });
      const withInserted = await run(
         `WITH v AS (SELECT 11 AS id) INSERT INTO ${table} SELECT id FROM v RETURNING id -- note`,
      );
      expect({ status: withInserted.status, rows: withInserted.rows }).toEqual({
         status: 200,
         rows: [{ id: 11 }],
      });
      const updated = await run(
         `UPDATE ${table} SET id = id + 100 WHERE id = 10 RETURNING id`,
      );
      expect(updated.rows).toEqual([{ id: 110 }]);
      const read = await run(`SELECT count(*)::int AS n FROM ${table}`);
      expect(read.rows).toEqual([{ n: 2 }]);
      expect((await run(`DROP TABLE ${table}`)).status).toBe(200);
   });

   it("runs a write whose RETURNING is only in a string once, with no rows", async () => {
      // The CTE wrapper is tried, Postgres refuses it before running it
      // (0A000, no RETURNING clause), and the statement runs as sent.
      const table = `raw_sql_${Math.random().toString(36).slice(2, 8)}`;
      expect((await run(`CREATE TABLE ${table} (note text)`)).status).toBe(200);
      const out = await run(`INSERT INTO ${table} VALUES ('returning')`);
      expect({ status: out.status, rows: out.rows }).toEqual({
         status: 200,
         rows: [],
      });
      const read = await run(`SELECT count(*)::int AS n FROM ${table}`);
      expect(read.rows).toEqual([{ n: 1 }]);
      expect((await run(`DROP TABLE ${table}`)).status).toBe(200);
   });

   it("runs a WITH whose CTE writes once, and answers 400 rather than 502", async () => {
      // Postgres refuses the wrapped form with 0A000 before anything runs, so
      // the statement runs as sent. Its rows have no `row` column to read.
      const table = `raw_sql_${Math.random().toString(36).slice(2, 8)}`;
      expect((await run(`CREATE TABLE ${table} (id int)`)).status).toBe(200);
      const out = await run(
         `WITH d AS (INSERT INTO ${table} VALUES (9) RETURNING id) SELECT * FROM d`,
      );
      expect(out.status).toBe(400);
      // The 400 must not read as "nothing happened".
      expect(JSON.stringify(out.body)).toContain("has taken effect");
      const read = await run(`SELECT id FROM ${table}`);
      expect(read.rows).toEqual([{ id: 9 }]);
      expect((await run(`DROP TABLE ${table}`)).status).toBe(200);
   });

   it("refuses SHOW and EXPLAIN with a 400 that says what to run instead", async () => {
      for (const sql of ["SHOW search_path", "EXPLAIN SELECT 1"]) {
         const out = await run(sql);
         expect({ sql, status: out.status }).toEqual({ sql, status: 400 });
         expect(JSON.stringify(out.body)).toContain("current_setting");
      }
   });

   it("runs a statement once when dynamic SQL inside it is a syntax error", async () => {
      // The function bumps the sequence, then its EXECUTE raises 42601 while
      // the statement runs. That is not a rejection of the statement's text,
      // so it must not be run again as sent.
      const suffix = Math.random().toString(36).slice(2, 8);
      const seq = `raw_sql_seq_${suffix}`;
      const fn = `raw_sql_fn_${suffix}`;
      expect((await run(`CREATE SEQUENCE ${seq}`)).status).toBe(200);
      expect(
         (
            await run(
               `CREATE FUNCTION ${fn}() RETURNS int LANGUAGE plpgsql AS $$ BEGIN PERFORM nextval('${seq}'); EXECUTE 'SELEC 1'; RETURN 1; END $$`,
            )
         ).status,
      ).toBe(200);
      const out = await run(`SELECT ${fn}() AS v`);
      expect(out.status).toBeGreaterThanOrEqual(400);
      const read = await run(`SELECT last_value FROM ${seq}`);
      expect(read.rows).toEqual([{ last_value: 1 }]);
      expect((await run(`DROP FUNCTION ${fn}()`)).status).toBe(200);
      expect((await run(`DROP SEQUENCE ${seq}`)).status).toBe(200);
   });

   it("answers a caller's own syntax error as a 4xx naming their text", async () => {
      const out = await run(`SELEC 8 AS v`);
      expect(out.status).toBeGreaterThanOrEqual(400);
      expect(out.status).toBeLessThan(500);
      expect(JSON.stringify(out.body)).toContain("SELEC");
   });
});
