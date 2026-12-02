// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's columns described on a real Postgres: types from the
 * prepared statement's row description and the catalog, collation from the
 * catalog or `pg_collation_for`, as a role that holds no `TEMP` privilege (so
 * the temporary-view read is impossible), and on a hot standby when one is
 * given. Each predicted type is then created in DuckDB, which must describe
 * it back as written and hold the origin's values exactly.
 *
 * Runs against `PUBLISHER_TEST_POSTGRES_URL` (a superuser: it creates and
 * drops its own database and role), and the hot-standby case against
 * `PUBLISHER_TEST_POSTGRES_STANDBY_URL` too, a streaming replica of it.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as crypto from "crypto";
import { Client } from "pg";
import {
   describeExtractColumns,
   type ExtractDescription,
   extractQueryOf,
} from "./describe_extract";

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const STANDBY_URL = process.env.PUBLISHER_TEST_POSTGRES_STANDBY_URL;

const suffix = crypto.randomBytes(4).toString("hex");
const DB = `extract_describe_${suffix}`;
const ROLE = `extract_reader_${suffix}`;
const PASSWORD = `pw_${suffix}`;

/** `url` with its database and, optionally, its user replaced. */
function urlFor(
   url: string,
   database: string,
   user?: [string, string],
): string {
   const u = new URL(url);
   u.pathname = `/${database}`;
   if (user) {
      u.username = user[0];
      u.password = user[1];
   }
   return u.toString();
}

async function admin<T>(
   url: string,
   run: (c: Client) => Promise<T>,
): Promise<T> {
   const c = new Client({ connectionString: url });
   await c.connect();
   try {
      return await run(c);
   } finally {
      await c.end();
   }
}

const SCHEMA = `
CREATE EXTENSION IF NOT EXISTS citext;
CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
CREATE DOMAIN cidom AS citext;
CREATE DOMAIN cidom2 AS cidom;
CREATE DOMAIN money2 AS numeric(12,2);
CREATE TYPE addr AS (street text COLLATE "C", zip citext, lines int[]);
CREATE TABLE places (a addr);
CREATE TABLE orders (
  id bigint, account_id bigint, amount numeric(12,2), bare numeric, big numeric(50,2),
  dnum money2, ts timestamptz, tsn timestamp, d date, ints int[], f float8, i4 int, b boolean,
  plain text, cname text COLLATE "C", name citext, dname cidom2, tags citext[],
  ciname text COLLATE ci, code char(3), iv interval, j jsonb
);
INSERT INTO orders VALUES
  (9007199254740993, 1, 10.25, 1.5, 3.00, 7.10, '2026-01-02 03:04:05.123456+00', '2026-01-02 03:04:05', '2026-01-02',
   '{1,2}', 1.5, 3, true, 'x', 'x', 'Acme', 'Acme', '{a,B}', 'Acme', 'ab', '1 day', '{}'),
  (2, 2, 20.10, 2.5, 4.00, 8.20, '2026-01-03 00:00:00+00', '2026-01-03 00:00:00', '2026-01-03',
   '{3}', 2.5, 4, false, 'y', 'y', 'ACME', 'ACME', '{c}', 'ACME', 'cd', '2 days', '{}');
`;

const MODEL = `
source: orders is pg.table('public.orders')
query: projection is orders -> {
  select: id, amount, bare, big, dnum, ts, tsn, d, ints, f, i4, b,
    plain, cname, name, dname, tags, ciname, code, iv, j,
    x is amount * 2, cplain is concat(plain, 'x'), ciexpr is concat(ciname, '')
}
query: places is pg.table('public.places') -> { select: a }
query: aggregates is orders -> {
  group_by: account_id
  aggregate: s is amount.sum(), mn is amount.min(), mx is amount.max(),
    av is amount.avg(), sb is bare.sum(), si is id.sum(), sd is dnum.sum(), n is count()
}
`;

/** A Malloy Postgres connection to `url`. */
function pgConnection(url: string): PostgresConnection {
   return new PostgresConnection({ name: "pg", connectionString: url });
}

async function describeQuery(
   connection: PostgresConnection,
   model: string,
   query: string,
   bytewise: string[] = [],
): Promise<ExtractDescription> {
   const runtime = new SingleConnectionRuntime({ connection } as never);
   const prepared = await runtime
      .loadModel(model)
      .loadQueryByName(query)
      .getPreparedQuery();
   return describeExtractColumns(connection, extractQueryOf(prepared), {
      file: "orders.malloy",
      query,
      bytewise,
   });
}

function typesOf(d: ExtractDescription): Record<string, string | undefined> {
   return Object.fromEntries(d.columns.map((c) => [c.name, c.duckdbType]));
}

function findingsAt(d: ExtractDescription, column: string) {
   return d.findings.filter((f) => f.location.column === column);
}

describe.skipIf(!POSTGRES_URL)(
   "describeExtractColumns on Postgres (PUBLISHER_TEST_POSTGRES_URL)",
   () => {
      let readerUrl: string;
      let reader: PostgresConnection;

      beforeAll(async () => {
         const url = POSTGRES_URL as string;
         await admin(url, async (c) => {
            await c.query(`CREATE DATABASE ${DB}`);
            await c.query(`CREATE ROLE ${ROLE} LOGIN PASSWORD '${PASSWORD}'`);
         });
         await admin(urlFor(url, DB), async (c) => {
            await c.query(SCHEMA);
            // The reader may read, and may not create a temporary object.
            await c.query(`REVOKE TEMPORARY ON DATABASE ${DB} FROM PUBLIC`);
            await c.query(`GRANT CONNECT ON DATABASE ${DB} TO ${ROLE}`);
            await c.query(`GRANT USAGE ON SCHEMA public TO ${ROLE}`);
            await c.query(
               `GRANT SELECT ON ALL TABLES IN SCHEMA public TO ${ROLE}`,
            );
         });
         readerUrl = urlFor(url, DB, [ROLE, PASSWORD]);
         reader = pgConnection(readerUrl);
      });

      afterAll(async () => {
         await reader?.close();
         await admin(POSTGRES_URL as string, async (c) => {
            await c.query(`DROP DATABASE IF EXISTS ${DB} WITH (FORCE)`);
            await c.query(`DROP ROLE IF EXISTS ${ROLE}`);
         });
      });

      it("the reader cannot create the temporary view a collation read once needed", async () => {
         await admin(readerUrl, async (c) => {
            await expect(
               c.query("CREATE TEMP VIEW v AS SELECT 1 AS x"),
            ).rejects.toThrow(/permission denied/);
         });
      });

      it("maps each column of a projection to the DuckDB type that holds it exactly", async () => {
         const d = await describeQuery(reader, MODEL, "projection", [
            "name",
            "dname",
            "tags[]",
            "ciname",
            "code",
            "ciexpr",
         ]);
         expect(typesOf(d)).toEqual({
            id: "BIGINT",
            amount: "DECIMAL(12,2)",
            bare: undefined,
            big: undefined,
            dnum: "DECIMAL(12,2)",
            ts: "TIMESTAMP WITH TIME ZONE",
            tsn: "TIMESTAMP",
            d: "DATE",
            ints: "BIGINT[]",
            f: "DOUBLE",
            i4: "BIGINT",
            b: "BOOLEAN",
            plain: "VARCHAR",
            cname: "VARCHAR",
            name: "VARCHAR",
            dname: "VARCHAR",
            tags: "VARCHAR[]",
            ciname: "VARCHAR",
            code: "VARCHAR",
            iv: undefined,
            j: undefined,
            x: undefined,
            cplain: "VARCHAR",
            ciexpr: "VARCHAR",
         });
         const origin = Object.fromEntries(
            d.columns.map((c) => [c.name, c.originType]),
         );
         expect(origin.amount).toBe("numeric(12,2)");
         expect(origin.dnum).toBe("money2");
         expect(origin.dname).toBe("cidom2");
         expect(origin.tags).toBe("citext[]");
      });

      it("refuses a bare numeric, one past DECIMAL(38) and a computed one, each with a cast", async () => {
         const d = await describeQuery(reader, MODEL, "projection");
         const [bare] = findingsAt(d, "bare");
         expect(bare.code).toBe("extract-numeric-unconstrained");
         expect(bare.message).toContain("a bare numeric column");
         expect(bare.fix[0]).toEqual({
            requires_confirmation: true,
            note: expect.any(String),
            edits: [
               {
                  kind: "set_query_column",
                  query: "projection",
                  column: "bare",
                  expression: 'bare::"numeric(38,9)"',
               },
            ],
         });
         expect(findingsAt(d, "big")[0].message).toContain(
            "numeric(50,2), past what DuckDB's DECIMAL(38) holds",
         );
         const [x] = findingsAt(d, "x");
         expect(x.message).toContain("a numeric computed by an expression");
         expect(x.fix[0].edits[0]).toMatchObject({
            expression: '(amt * 2)::"numeric(38,9)"'.replace("amt", "amount"),
         });
      });

      it("refuses an unmapped type with a cast to text", async () => {
         const d = await describeQuery(reader, MODEL, "projection");
         const [iv] = findingsAt(d, "iv");
         expect(iv.code).toBe("extract-type-unmapped");
         expect(iv.message).toBe(
            "projection.iv is interval on pg; no DuckDB type holds it exactly",
         );
         expect(iv.fix[0].edits[0]).toMatchObject({ expression: 'iv::"text"' });
         expect(findingsAt(d, "j")[0].code).toBe("extract-type-unmapped");
      });

      it("keeps the scale of sum, min and max over numeric(p,s), and refuses avg and a sum of a bare numeric", async () => {
         const d = await describeQuery(reader, MODEL, "aggregates");
         expect(typesOf(d)).toEqual({
            account_id: "BIGINT",
            s: "DECIMAL(38,2)",
            mn: "DECIMAL(38,2)",
            mx: "DECIMAL(38,2)",
            av: undefined,
            sb: undefined,
            si: "DECIMAL(38,0)",
            sd: "DECIMAL(38,2)",
            n: "BIGINT",
         });
         expect(findingsAt(d, "av")[0].message).toContain("avg() of a numeric");
         expect(findingsAt(d, "av")[0].fix[0].edits[0]).toMatchObject({
            column: "av",
            expression: 'amount.avg()::"numeric(38,9)"',
         });
         expect(findingsAt(d, "sb")[0].message).toContain(
            "sum() of a bare numeric column",
         );
      });

      it("maps a composite type to a STRUCT, judging each member's text by its own type and collation", async () => {
         const d = await describeQuery(reader, MODEL, "places");
         expect(d.columns).toEqual([
            {
               name: "a",
               originType: "addr",
               strings: [
                  {
                     path: "a.street",
                     comparison: { kind: "bytewise" },
                     acknowledged: false,
                  },
                  {
                     path: "a.zip",
                     comparison: {
                        kind: "equality",
                        reason: "is citext, which compares case-insensitively",
                     },
                     acknowledged: false,
                  },
               ],
            },
         ]);
         expect(d.findings.map((f) => f.location.column)).toEqual(["a.zip"]);
         const ok = await describeQuery(reader, MODEL, "places", ["a.zip"]);
         expect(ok.columns[0].duckdbType).toBe(
            "STRUCT(street VARCHAR, zip VARCHAR, lines BIGINT[])",
         );
      });

      it("catches citext by type, through domains and in arrays, a nondeterministic collation, and char(n)", async () => {
         const d = await describeQuery(reader, MODEL, "projection");
         const refused = d.findings
            .filter((f) => f.code === "extract-collation-unacknowledged")
            .map((f) => [f.location.column, f.message]);
         expect(refused).toEqual([
            [
               "name",
               "projection.name is citext, which compares case-insensitively on pg, so 'Acme' = 'ACME' may hold there; extracted, it compares bytes, and 'Acme' != 'ACME'",
            ],
            [
               "dname",
               expect.stringContaining(
                  "is cidom2, over citext, which compares case-insensitively",
               ),
            ],
            [
               "tags[]",
               expect.stringContaining(
                  "is citext, which compares case-insensitively",
               ),
            ],
            [
               "ciname",
               expect.stringContaining(
                  "compares under ci, a nondeterministic collation",
               ),
            ],
            [
               "code",
               expect.stringContaining(
                  "is character(3), which ignores trailing spaces",
               ),
            ],
            [
               "ciexpr",
               expect.stringContaining(
                  "compares under ci, a nondeterministic collation",
               ),
            ],
         ]);
         const tags = d.findings.find((f) => f.location.column === "tags[]");
         expect(tags?.fix).toEqual([
            {
               requires_confirmation: true,
               note: expect.any(String),
               edits: [
                  {
                     kind: "set_key",
                     query: "projection",
                     key: "bytewise",
                     mode: "append",
                     value: ["tags[]"],
                  },
               ],
            },
         ]);
      });

      it("reads a plain projection's collation from its table and a computed one's from the result", async () => {
         const d = await describeQuery(reader, MODEL, "projection");
         const strings = Object.fromEntries(
            d.columns.flatMap((c) =>
               c.strings.map((s) => [s.path, s.comparison]),
            ),
         );
         expect(strings.cname).toEqual({ kind: "bytewise" });
         expect(strings.plain.kind).toBe("order");
         expect(strings.cplain.kind).toBe("order");
         expect(strings.ciexpr.kind).toBe("equality");
         expect(
            d.findings
               .filter((f) => f.code === "extract-collation-order")
               .map((f) => f.location.column),
         ).toEqual(["plain", "cplain"]);
      });

      it("takes bytewise= as the acknowledgement, path by path", async () => {
         const d = await describeQuery(reader, MODEL, "projection", [
            "name",
            "dname",
            "tags[]",
            "ciname",
            "code",
            "ciexpr",
         ]);
         expect(
            d.findings.filter(
               (f) => f.code === "extract-collation-unacknowledged",
            ),
         ).toEqual([]);
         const tags = d.columns.find((c) => c.name === "tags");
         expect(tags?.strings).toEqual([
            {
               path: "tags[]",
               comparison: {
                  kind: "equality",
                  reason: "is citext, which compares case-insensitively",
               },
               acknowledged: true,
            },
         ]);
         // `tags` alone does not acknowledge its elements.
         const partial = await describeQuery(reader, MODEL, "projection", [
            "tags",
         ]);
         expect(findingsAt(partial, "tags[]")).toHaveLength(1);
      });

      it("each cast fix, applied, clears its finding", async () => {
         const d = await describeQuery(reader, MODEL, "aggregates");
         const edits = d.findings.flatMap((f) => f.fix.flatMap((x) => x.edits));
         const fixed = edits.map((e) =>
            e.kind === "set_query_column"
               ? `${e.column} is ${e.expression}`
               : "",
         );
         const model = `${MODEL}
query: fixed is orders -> { group_by: account_id; aggregate: ${fixed.join(", ")} }`;
         const after = await describeQuery(reader, model, "fixed");
         expect(after.findings).toEqual([]);
         expect(typesOf(after)).toEqual({
            account_id: "BIGINT",
            av: "DECIMAL(38,9)",
            sb: "DECIMAL(38,9)",
         });
      });

      it("DuckDB describes every predicted type as written, and holds the origin's values exactly", async () => {
         const d = await describeQuery(reader, MODEL, "projection");
         const typed = d.columns.filter((c) => c.duckdbType !== undefined);
         const duck = new DuckDBConnection("duck", ":memory:");
         try {
            await duck.runSQL(
               `CREATE TABLE t (${typed.map((c) => `"${c.name}" ${c.duckdbType}`).join(", ")})`,
            );
            const described = await duck.runSQL("DESCRIBE t", {
               rowLimit: 1000,
            });
            expect(
               Object.fromEntries(
                  described.rows.map((r) => [r.column_name, r.column_type]),
               ),
            ).toEqual(
               Object.fromEntries(typed.map((c) => [c.name, c.duckdbType])),
            );
            // The values that lose precision anywhere else: a bigint past
            // 2^53, an exact decimal, a microsecond timestamp.
            const [row] = (
               await admin(readerUrl, (c) =>
                  c.query(
                     "SELECT id::text AS id, amount::text AS amount, to_char(ts AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') AS ts FROM orders WHERE account_id = 1",
                  ),
               )
            ).rows;
            await duck.runSQL(
               `CREATE TABLE v (id ${typesOf(d).id}, amount ${typesOf(d).amount}, ts ${typesOf(d).ts})`,
            );
            await duck.runSQL(
               `INSERT INTO v VALUES ('${row.id}'::BIGINT, '${row.amount}', '${row.ts}+00')`,
            );
            const [back] = (
               await duck.runSQL(
                  "SELECT id::VARCHAR AS id, amount::VARCHAR AS amount, strftime(timezone('UTC', ts), '%Y-%m-%d %H:%M:%S.%f') AS ts FROM v",
               )
            ).rows;
            expect(back).toEqual({
               id: "9007199254740993",
               amount: "10.25",
               ts: "2026-01-02 03:04:05.123456",
            });
         } finally {
            await duck.close();
         }
      });

      it("an origin it cannot reach is a finding, never Malloy's types", async () => {
         const runtime = new SingleConnectionRuntime({
            connection: reader,
         } as never);
         const prepared = await runtime
            .loadModel(MODEL)
            .loadQueryByName("aggregates")
            .getPreparedQuery();
         const unreachable = pgConnection(
            urlFor(POSTGRES_URL as string, DB, [ROLE, "wrong-password"]),
         );
         try {
            const d = await describeExtractColumns(
               unreachable,
               extractQueryOf(prepared),
               { query: "aggregates" },
            );
            expect(d.columns).toEqual([]);
            expect(d.findings.map((f) => f.code)).toEqual([
               "extract-origin-unreachable",
            ]);
         } finally {
            await unreachable.close();
         }
      });
   },
);

describe.skipIf(!POSTGRES_URL || !STANDBY_URL)(
   "describeExtractColumns on a hot standby (PUBLISHER_TEST_POSTGRES_STANDBY_URL)",
   () => {
      const db = `extract_standby_${suffix}`;
      let standby: PostgresConnection;

      beforeAll(async () => {
         await admin(POSTGRES_URL as string, (c) =>
            c.query(`CREATE DATABASE ${db}`),
         );
         await admin(urlFor(POSTGRES_URL as string, db), (c) =>
            c.query(SCHEMA),
         );
         // Wait for the replica to replay the table.
         const deadline = Date.now() + 30_000;
         for (;;) {
            try {
               const n = await admin(urlFor(STANDBY_URL as string, db), (c) =>
                  c.query("SELECT count(*)::int AS n FROM orders"),
               );
               if (n.rows[0].n === 2) break;
            } catch {
               // not replayed yet
            }
            if (Date.now() > deadline)
               throw new Error("standby never caught up");
            await new Promise((r) => setTimeout(r, 200));
         }
         standby = pgConnection(urlFor(STANDBY_URL as string, db));
      });

      afterAll(async () => {
         await standby?.close();
         await admin(POSTGRES_URL as string, (c) =>
            c.query(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`),
         );
      });

      it("is a standby, where a temporary view cannot be created", async () => {
         await admin(urlFor(STANDBY_URL as string, db), async (c) => {
            expect(
               (await c.query("SELECT pg_is_in_recovery() AS r")).rows[0].r,
            ).toBe(true);
            await expect(
               c.query("CREATE TEMP VIEW v AS SELECT 1 AS x"),
            ).rejects.toThrow(/read-only|recovery/);
         });
      });

      it("describes types and collations there all the same", async () => {
         const d = await describeQuery(standby, MODEL, "projection");
         expect(typesOf(d).amount).toBe("DECIMAL(12,2)");
         expect(
            d.findings
               .filter((f) => f.code === "extract-collation-unacknowledged")
               .map((f) => f.location.column),
         ).toEqual(["name", "dname", "tags[]", "ciname", "code", "ciexpr"]);
         const strings = Object.fromEntries(
            d.columns.flatMap((c) =>
               c.strings.map((s) => [s.path, s.comparison.kind]),
            ),
         );
         expect(strings.cname).toBe("bytewise");
         expect(strings.cplain).toBe("order");
         const agg = await describeQuery(standby, MODEL, "aggregates");
         expect(typesOf(agg).s).toBe("DECIMAL(38,2)");
      });
   },
);
