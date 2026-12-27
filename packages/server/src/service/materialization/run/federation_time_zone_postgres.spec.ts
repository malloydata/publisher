// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Against a real Postgres whose sessions are in a zone other than UTC, by the
// database's setting or the role's: what a build reads through its attach is
// what the live query answers, for each kind of time and with a `timezone:` or
// without one.
//
// Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a server the test may create and
// drop databases and roles on.
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { PostgresConnection } from "@malloydata/db-postgres";
import * as net from "net";
import { Client } from "pg";
import { ConnectionError } from "../../../errors";
import { federateSourceForPassthrough } from "../../connections/types";
import { runInternalSQL } from "../../duckdb/duckdb_lockdown";
import { classifyBuildError } from "./build_failure_class";
import {
   createIsolatedBuildSession,
   wrapPassthrough,
} from "./materialization_build_session";

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

const UNITS = ["hour", "day", "week", "month", "quarter", "year"];
const ZONES = ["", "UTC", "Europe/Paris", "Asia/Kolkata"];

/** Queries whose rows a session's zone could change. */
function queries(): string[] {
   const found: string[] = [];
   for (const column of ["ts", "tz"]) {
      for (const zone of ZONES) {
         const set = zone && `timezone: '${zone}'; `;
         const fields = [
            column,
            `${column}::date`,
            `hour(${column})`,
            ...UNITS.map((unit) => `${column}.${unit}`),
         ];
         found.push(
            ...fields.map((f) => `{ ${set}group_by: id, v is ${f} }`),
            `{ ${set}group_by: v is ${column}.day; aggregate: n is count() }`,
            `{ ${set}where: ${column} >= @2026-01-01 and ${column} < @2026-02-01; group_by: id }`,
            `{ ${set}where: ${column} >= @2026-01-01 22:30:00; group_by: id }`,
         );
      }
      found.push(`{ group_by: id, v is ${column}::string }`);
   }
   for (const unit of ["day", "week", "month", "quarter", "year"]) {
      found.push(`{ group_by: id, v is dt.${unit} }`);
   }
   // The last rows are a minute old, a minute ahead, and in the hour before.
   for (const column of ["ts", "tz"]) {
      found.push(
         `{ where: ${column} > now - 1 hour; group_by: id }`,
         `{ where: ${column} > now; group_by: id }`,
         `{ where: ${column} ~ f'last 2 hours'; group_by: id }`,
      );
   }
   found.push(
      "{ where: dt >= now::date; group_by: id }",
      "{ group_by: id, v is now.day }",
      "{ where: ts = tz; group_by: id }",
   );
   return found.map((body) => `run: pg.table('public.t') -> ${body}`);
}

/** An author's own SQL, whose casts read the session's zone. */
const AUTHORS_SQL =
   "SELECT id, tz::date AS d, tz::text AS s, now()::date AS today FROM public.t";

/** A zone where it is another day than in UTC now. */
const ANOTHER_DAY =
   new Date().getUTCHours() >= 10 ? "Pacific/Kiritimati" : "Pacific/Pago_Pago";

describe.skipIf(!PG_URL)("a build's read of a Postgres not in UTC", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const database = `fedzone_${token}`;
   const role = `fedzone_role_${token}`;
   let admin: Client;
   let live: PostgresConnection;

   const urlOf = (user?: string) => {
      const url = new URL(PG_URL!);
      url.pathname = `/${database}`;
      if (user) {
         url.username = user;
         url.password = "zone";
      }
      return url.toString();
   };

   beforeAll(async () => {
      admin = new Client({ connectionString: PG_URL });
      await admin.connect();
      await admin.query(`CREATE DATABASE ${database}`);
      await admin.query(
         `ALTER DATABASE ${database} SET timezone = 'America/Denver'`,
      );
      await admin.query(`CREATE ROLE ${role} LOGIN PASSWORD 'zone'`);
      await admin.query(`ALTER ROLE ${role} SET timezone = '${ANOTHER_DAY}'`);
      const seed = new Client({ connectionString: urlOf() });
      await seed.connect();
      await seed.query(
         `CREATE TABLE public.t AS SELECT id, at AS ts, at AT TIME ZONE 'UTC' AS tz, at::date AS dt
          FROM (VALUES (1, timestamp '2026-01-01 00:00:00'), (2, '2026-01-01 22:30:00'), (3, '2026-01-31 23:30:00'), (4, '2026-07-01 03:15:00'),
             (5, now() AT TIME ZONE 'UTC' - interval '1 minute'), (6, now() AT TIME ZONE 'UTC' + interval '1 minute'), (7, now() AT TIME ZONE 'UTC' - interval '1 hour')) v(id, at)`,
      );
      await seed.query(`GRANT SELECT ON public.t TO ${role}`);
      await seed.end();
      live = new PostgresConnection({ name: "pg", connectionString: urlOf() });
   });

   afterAll(async () => {
      await live?.close();
      await admin?.query(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`);
      await admin?.query(`DROP ROLE IF EXISTS ${role}`);
      await admin?.end();
   });

   /** `sql`, a SELECT, as a read of one row: a text of every row and value it has. */
   const asText = (sql: string) =>
      `SELECT array_agg(j ORDER BY j)::text AS rows FROM (SELECT (SELECT string_agg(e.key || '=' || coalesce(e.value, 'null'), ',') FROM jsonb_each_text(to_jsonb(r)) e) AS j FROM (${sql}) r) x`;

   for (const [by, user] of [
      ["database", undefined],
      ["role", role],
   ] as const) {
      it(`holds the live query's rows, the zone set by the ${by}`, async () => {
         const runtime = new SingleConnectionRuntime({ connection: live });
         const { session, dispose } = createIsolatedBuildSession(`zone_${by}`);
         let close: (() => Promise<void>) | undefined;
         try {
            const federated = await federateSourceForPassthrough(
               session,
               "postgres",
               {
                  name: "src",
                  postgresConnection: { connectionString: urlOf(user) },
               },
            );
            close = federated.close;
            const differ: string[] = [];
            const compare = async (name: string, sql: string) => {
               const read = asText(sql);
               const wanted = await live.runSQL(
                  `SELECT row_to_json(w) AS row FROM (${read}) w`,
               );
               const got = await runInternalSQL(
                  session,
                  wrapPassthrough("postgres", federated.handle, read),
               );
               const [want] = wanted.rows as { rows: string }[];
               const [have] = got.rows as { rows: string }[];
               expect(want.rows).toContain("=");
               if (have.rows !== want.rows) differ.push(name);
            };
            await compare("the author's SQL", AUTHORS_SQL);
            for (const query of queries()) {
               const sql = (await runtime.loadQuery(query).getSQL()).replace(
                  /SELECT row_to_json\(finalStage\) as row FROM (\w+) AS finalStage/,
                  "SELECT * FROM $1",
               );
               expect(sql).not.toContain("row_to_json");
               await compare(query, sql);
            }
            expect(differ).toEqual([]);
         } finally {
            await close?.();
            await dispose();
         }
      }, 60_000);
   }

   it("keeps the options that a connection string inside dbname sets", async () => {
      const { session, dispose } = createIsolatedBuildSession("zone_nested");
      const nested = `${urlOf()}?options=${encodeURIComponent("-c work_mem=7MB")}`;
      const federated = await federateSourceForPassthrough(
         session,
         "postgres",
         {
            name: "src",
            postgresConnection: { connectionString: `dbname='${nested}'` },
         },
      );
      try {
         const { rows } = await runInternalSQL(
            session,
            wrapPassthrough(
               "postgres",
               federated.handle,
               "SELECT current_setting('work_mem') AS mem, current_setting('TimeZone') AS zone",
            ),
         );
         expect(rows).toEqual([{ mem: "7MB", zone: "UTC" }]);
      } finally {
         await federated.close?.();
         await dispose();
      }
   });

   it("fails, to be tried again, where the connection is lost as the zone is read", async () => {
      const url = new URL(urlOf());
      const upstream = { host: url.hostname, port: Number(url.port || 5432) };
      const proxy = net.createServer((client) => {
         const server = net.connect(upstream.port, upstream.host);
         client.on("error", () => server.destroy());
         server.on("error", () => client.destroy());
         client.on("close", () => server.destroy());
         server.on("close", () => client.destroy());
         server.on("data", (data) => client.write(data));
         client.on("data", (data) => {
            if (data.includes("current_setting")) client.destroy();
            else server.write(data);
         });
      });
      await new Promise<void>((resolve) =>
         proxy.listen(0, "127.0.0.1", resolve),
      );
      url.hostname = "127.0.0.1";
      url.port = String((proxy.address() as net.AddressInfo).port);
      url.searchParams.set("sslmode", "disable");
      const { session, dispose } = createIsolatedBuildSession("zone_lost");
      try {
         const error = await federateSourceForPassthrough(
            session,
            "postgres",
            {
               name: "src",
               postgresConnection: { connectionString: url.toString() },
            },
            { classifyBuildError },
         ).catch((e: unknown) => e);
         expect(error).toBeInstanceOf(ConnectionError);
         expect(classifyBuildError(error)).toBe(true);
      } finally {
         await dispose();
         await new Promise((resolve) => proxy.close(resolve));
      }
   });

   it("goes on where the server refuses the read of the zone", async () => {
      const seed = new Client({ connectionString: urlOf() });
      await seed.connect();
      await seed.query(
         "REVOKE EXECUTE ON FUNCTION current_setting(text) FROM PUBLIC",
      );
      await seed.end();
      const { session, dispose } = createIsolatedBuildSession("zone_unread");
      const federated = await federateSourceForPassthrough(
         session,
         "postgres",
         {
            name: "src",
            postgresConnection: { connectionString: urlOf(role) },
         },
         { classifyBuildError },
      );
      try {
         const { rows } = await runInternalSQL(
            session,
            wrapPassthrough(
               "postgres",
               federated.handle,
               "SELECT count(*)::int AS n FROM public.t",
            ),
         );
         expect(rows).toEqual([{ n: 7 }]);
      } finally {
         await federated.close?.();
         await dispose();
      }
   });
});
