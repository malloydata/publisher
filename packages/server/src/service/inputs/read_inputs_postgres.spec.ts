// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A login that may select from a table and may not read the catalog that types
// it, over a real Postgres. Postgres lists in `information_schema` every table
// a role may read, so the state is made in `pg_attribute`, which Publisher
// asks for the native types: its right, which everybody has, is revoked.
// Malloy's own read goes through `information_schema`, whose views read the
// catalog with their owner's rights, and still answers.
//
// Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres whose login may
// create databases and roles.
import { Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { Client } from "pg";
import { EnvironmentPooledPostgresConnection } from "../connections/connection";
import { describeOutputTypes } from "../extracts/describe_extract";
import { Capture } from "./capture";
import type { InputContract } from "./contract";
import { judge as judgeBy } from "./judge";
import { foundBy } from "./observations";
import { nativeTypes, readInputs } from "./read_inputs";

/** Over a contract that this release captured. */
const judge = (
   ...args: [
      Parameters<typeof judgeBy>[0],
      Parameters<typeof judgeBy>[1],
      Parameters<typeof judgeBy>[2],
   ]
) => judgeBy(...args, { publisher: "0.31.0" });

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!PG_URL)("a login that may not read Postgres's catalog", () => {
   const name = `refused_catalog_${process.pid}`;
   let server: Client;
   let admin: Client;
   let login: EnvironmentPooledPostgresConnection;

   beforeAll(async () => {
      server = new Client({ connectionString: PG_URL });
      await server.connect();
      await server.query(`CREATE DATABASE ${name}`);
      await server.query(`CREATE ROLE ${name} LOGIN PASSWORD '${name}'`);
      const url = new URL(PG_URL!);
      url.pathname = `/${name}`;
      admin = new Client({ connectionString: url.href });
      await admin.connect();
      await admin.query(`
         CREATE TYPE mood AS ENUM ('good', 'bad');
         CREATE TABLE orders (id INTEGER, paid NUMERIC(9,2), mood mood);
         CREATE TABLE hidden (id INTEGER);
         INSERT INTO orders VALUES (1, 2.5, 'good');
         GRANT SELECT ON orders TO ${name};
         REVOKE SELECT ON pg_attribute FROM PUBLIC;`);
      login = new EnvironmentPooledPostgresConnection({
         name: "pg",
         host: url.hostname,
         port: Number(url.port || 5432),
         databaseName: name,
         username: name,
         password: name,
      });
   });
   afterAll(async () => {
      await login?.close();
      await admin?.end();
      await server?.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
      await server?.query(`DROP ROLE IF EXISTS ${name}`);
      await server?.end();
   });

   const types = nativeTypes(async () => login, describeOutputTypes);
   const readingOf = async (table: string) =>
      (
         await readInputs(
            types,
            [{ connectionName: "pg", kind: "table", asked: table }],
            0,
         )
      )[0];

   async function capture(table: string) {
      const captured = new Capture(async () => login);
      const model = await new Runtime({
         urlReader: { readURL: async () => "" },
         connections: captured.source.connections,
      })
         .loadModel(`source: t is pg.table('${table}')`)
         .getModel()
         .catch(() => undefined);
      return captured.finish(model ? [model._modelDef] : [], types);
   }

   /** How `input` stands after a check now, as the first under its login. */
   async function verdictOf(input: InputContract) {
      const reading = await readingOf("public.orders");
      if (!("columns" in reading)) throw new Error(JSON.stringify(reading));
      const seen = {
         connectionIdentity: "a",
         readerVersion: 1,
         checkedAt: new Date(0),
         ...foundBy(reading),
      };
      const now = { identity: "a", dialect: "postgres", readerVersion: 1 };
      return judge(input, seen, now);
   }
   const BY_MALLOY = { state: "bound", widened: [] };
   let byMalloy: InputContract;

   it("captures and checks the table by Malloy's types", async () => {
      expect(
         (
            await login.runSQL(
               "SELECT json_build_object('id', id) AS row FROM orders",
            )
         ).rows,
      ).toEqual([{ id: 1 }]);
      const table = { connectionName: "pg", table: "public.orders" };
      expect(Object.values(await types.tables([table]))).toMatchObject([
         { unread: "catalog_query_failed", refused: true },
      ]);

      const { inputs, missing } = await capture("public.orders");
      expect(missing).toEqual([]);
      expect(inputs[0].columns).toEqual([
         { name: "id", type: "number", numberKind: "integer" },
         { name: "paid", type: "number", numberKind: "float" },
         { name: "mood", type: "sql native" },
      ]);
      byMalloy = inputs[0];

      expect(await readingOf("public.orders")).toHaveProperty(
         "unread",
         expect.stringContaining("permission denied"),
      );
      expect(await verdictOf(byMalloy)).toEqual(BY_MALLOY as never);
      await admin.query("ALTER TABLE orders ALTER id TYPE TEXT");
      expect((await verdictOf(byMalloy)).state).toBe("broken");
      await admin.query(
         "ALTER TABLE orders ALTER id TYPE INTEGER USING id::int",
      );
   });

   it("names the table and the grant when Malloy's read fails too", async () => {
      expect((await capture("public.hidden")).missing).toEqual([
         {
            connectionName: "pg",
            kind: "table",
            asked: "public.hidden",
            lacks: "schema",
            reason: "table_unreadable",
            detail: expect.stringMatching(
               /Unable to read schema.* grant the connection's login SELECT on public\.hidden\.$/,
            ),
         },
      ]);
   });

   it("reads the database's own types once the login may", async () => {
      await admin.query(`GRANT SELECT ON pg_attribute TO ${name}`);
      expect(await readingOf("public.orders")).toEqual({
         columns: [
            { name: "id", nativeType: "integer" },
            { name: "paid", nativeType: "numeric(9,2)" },
            { name: "mood", nativeType: "mood" },
         ],
      });
      // Nor is what was captured without them broken by them.
      expect(await verdictOf(byMalloy)).toEqual({
         state: "bound",
         widened: [],
      });
   });

   it("serves a contract with the database's types after its login lost the catalog", async () => {
      const [native] = (await capture("public.orders")).inputs;
      expect(native.columns.map((c) => c.nativeType)).toEqual([
         "integer",
         "numeric(9,2)",
         "mood",
      ]);
      await admin.query(`REVOKE SELECT ON pg_attribute FROM ${name}`);
      expect(await verdictOf(native)).toEqual(BY_MALLOY as never);
      await admin.query("ALTER TABLE orders ALTER id TYPE TEXT");
      expect(await verdictOf(native)).toMatchObject({
         finding: {
            columns: [{ name: "id", expected: "integer", found: "string" }],
         },
      });
      await admin.query("ALTER TABLE orders DROP id");
      expect(await verdictOf(native)).toMatchObject({
         finding: { columns: [{ name: "id", expected: "integer" }] },
      });
   });
});
