// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Which change of a Postgres column's type an input refuses, over captures and
// checks of a real Postgres: as a table, as a `.sql()` text, behind a proxy,
// and for a login that may no longer read the catalog. The last keeps how a
// table stood before.
//
// Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres whose login may
// create databases and roles.

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { Client } from "pg";
import { EnvironmentPooledPostgresConnection } from "../connections/connection";
import { recordConnectionType } from "../connections/connection_type";
import { Change, type Stand } from "../../test_helpers/type_changes";

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

/**
 * A type before and now, how a table stands then, and a `.sql()` text by
 * Malloy's words alone, where that is not the same.
 */
const PAIRS: {
   before: string;
   value: string;
   now: string;
   using?: string;
   table: Stand;
   inText?: Stand;
}[] = [
   {
      before: "timestamp",
      value: "2024-01-01 10:00",
      now: "timestamptz",
      table: "refused",
   },
   {
      before: "timestamptz",
      value: "2024-01-01 10:00+00",
      now: "timestamp",
      table: "refused",
   },
   { before: "time", value: "10:00", now: "timetz", table: "refused" },
   { before: "json", value: "{}", now: "jsonb", table: "refused" },
   {
      before: "uuid",
      value: "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
      now: "bytea",
      using: "'x'::bytea",
      table: "refused",
   },
   {
      before: "interval",
      value: "1 day",
      now: "time",
      using: "'10:00'::time",
      table: "refused",
   },
   { before: "text", value: "a", now: "citext", table: "refused" },
   { before: "integer", value: "1", now: "numeric(12,2)", table: "refused" },
   { before: "integer", value: "1", now: "double precision", table: "refused" },
   { before: "integer", value: "1", now: "bigint", table: "warns" },
   { before: "bigint", value: "1", now: "integer", table: "refused" },
   {
      before: "numeric(10,2)",
      value: "1.5",
      now: "numeric(12,4)",
      table: "warns",
      inText: "silent",
   },
   {
      before: "numeric(10,2)",
      value: "1.5",
      now: "numeric(10,0)",
      table: "refused",
      inText: "silent",
   },
   {
      before: "numeric(18,2)",
      value: "0.1",
      now: "double precision",
      table: "refused",
      inText: "silent",
   },
   {
      before: "real",
      value: "0.1",
      now: "double precision",
      table: "warns",
      inText: "silent",
   },
   { before: "integer[]", value: "{1}", now: "bigint[]", table: "refused" },
   { before: "bit(4)", value: "1010", now: "bit varying", table: "refused" },
   {
      before: "mood",
      value: "good",
      now: "mood2",
      using: "c::text::mood2",
      table: "refused",
      inText: "silent",
   },
   {
      before: "varchar(10)",
      value: "a",
      now: "char(10)",
      table: "refused",
      inText: "silent",
   },
   {
      before: "tstzrange",
      value: "empty",
      now: "tsrange",
      using: "'empty'::tsrange",
      table: "refused",
      inText: "silent",
   },
   { before: "date", value: "2024-01-01", now: "timestamp", table: "refused" },
];

describe.skipIf(!PG_URL)("a Postgres column of another type", () => {
   const name = `type_changes_${process.pid}`;
   let server: Client;
   let admin: Client;
   let login: EnvironmentPooledPostgresConnection;
   let proxy: EnvironmentPooledPostgresConnection;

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
         SET TIME ZONE 'UTC';
         CREATE EXTENSION IF NOT EXISTS citext;
         CREATE TYPE mood AS ENUM ('good');
         CREATE TYPE mood2 AS ENUM ('good');`);
      const open = () =>
         new EnvironmentPooledPostgresConnection({
            name: "pg",
            host: url.hostname,
            port: Number(url.port || 5432),
            databaseName: name,
            username: name,
            password: name,
         });
      login = open();
      proxy = open();
      recordConnectionType(proxy, "publisher", {
         config: { name: "pg", type: "publisher" },
      });
   });
   afterAll(async () => {
      await login?.close();
      await proxy?.close();
      await admin?.end();
      await server?.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
      await server?.query(`DROP ROLE IF EXISTS ${name}`);
      await server?.end();
   });

   for (const [i, pair] of PAIRS.entries()) {
      const { before, value, now, using, table, inText = table } = pair;
      it(`${before} -> ${now}: ${table}`, async () => {
         const path = `public.t${i}`;
         await admin.query(`
            CREATE TABLE ${path} (c ${before});
            INSERT INTO ${path} VALUES ('${value}');
            GRANT SELECT ON ${path} TO ${name};`);
         const change = await Change.of(login, path);
         const revoked = await Change.of(login, path);
         const proxied = await Change.of(proxy, path);
         await admin.query(
            `ALTER TABLE ${path} ALTER c TYPE ${now} USING ${using ?? `c::${now}`}`,
         );
         await change.check();
         const direct = { table, oldTable: table, sql: table, oldSql: inText };
         expect(await change.stands()).toEqual(direct);
         await proxied.check();
         expect(await proxied.stands()).toEqual({ ...direct, sql: inText });

         await admin.query("REVOKE SELECT ON pg_attribute FROM PUBLIC");
         try {
            await revoked.check();
            expect(await revoked.stands()).toEqual({
               ...direct,
               sql: inText,
               table: "silent",
               oldTable: "silent",
            });
            await change.check();
            expect(await change.stands()).toEqual({
               ...direct,
               sql: inText,
            });
         } finally {
            await admin.query("GRANT SELECT ON pg_attribute TO PUBLIC");
         }
      });
   }
});
