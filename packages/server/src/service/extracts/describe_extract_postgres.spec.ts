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
} from "./describe_extract";
import { extractQueryOf } from "../../test_helpers/extract_query";
import { unfinalizedPostgresSQL } from "../materialization";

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
  dnum money2, ts timestamptz, tsn timestamp, d date, ints int[], f float8, f4 float4, i4 int, b boolean,
  plain text, cname text COLLATE "C", txts text[], name citext, dname cidom2, tags citext[],
  ciname text COLLATE ci, code char(3), iv interval, j jsonb
);
INSERT INTO orders VALUES
  (9007199254740993, 1, 10.25, 1.5, 3.00, 7.10, '2026-01-02 03:04:05.123456+00', '2026-01-02 03:04:05.654321', '2026-01-02',
   '{1,2}', 1.5, 0.1, 3, true, 'x', 'x', '{"a b",c}', 'Acme', 'Acme', '{a,B}', 'Acme', 'ab', '1 day', '{}'),
  (2, 1, 20.10, 2.5, 4.00, 8.20, '2026-01-03 00:00:00+00', '2026-01-03 00:00:00', '2026-01-03',
   '{3}', 2.5, 0.2, 4, false, 'y', 'y', '{}', 'ACME', 'ACME', '{c}', 'ACME', 'cd', '2 days', '{}');
CREATE TABLE wide (k int, w38 numeric(38,2), w28 numeric(28,2), w30 numeric(38,30));
INSERT INTO wide VALUES
  (1, 999999999999999999999999999999999999.99, 99999999999999999999999999.99, 1.5),
  (1, 999999999999999999999999999999999999.99, 99999999999999999999999999.99, 2.5);
CREATE VIEW orders_v AS SELECT ciname, plain, name FROM orders;
ALTER TABLE orders ADD COLUMN cicode char(3) COLLATE ci;
`;

const MODEL = `
source: orders is pg.table('public.orders')
query: projection is orders -> {
  select: id, amount, bare, big, dnum, ts, tsn, d, ints, f, f4, i4, b,
    plain, cname, txts, name, dname, tags, ciname, code, iv, j,
    x is amount * 2, cplain is concat(plain, 'x'), ciexpr is concat(ciname, '')
}
query: places is pg.table('public.places') -> { select: a }
query: aggregates is orders -> {
  group_by: account_id
  aggregate: s is amount.sum(), mn is amount.min(), mx is amount.max(),
    av is amount.avg(), sb is bare.sum(), si is id.sum(), sd is dnum.sum(), n is count()
}
query: wide_sums is pg.table('public.wide') -> {
  group_by: k
  aggregate: s38 is w38.sum(), s28 is w28.sum(), s30 is w30.sum(), m38 is w38.max(), m30 is w30.min()
}
query: through_view is pg.table('public.orders_v') -> { select: ciname, plain, name }
query: through_union is pg.sql("""SELECT ciname AS u FROM orders UNION ALL SELECT ciname FROM orders""") -> { select: u }
query: padded_ci is orders -> { select: cicode }
query: windowed is orders -> {
  group_by: account_id, id, amt is amount::"numeric(20,6)"
  calculate: next_amt is lead(amt) { partition_by: account_id; order_by: id asc }
}
query: stays is orders -> {
  group_by:
    #(column) compare="exact"
    item_id is plain
    entered_epoch is date_part!number('epoch', ts)::"numeric(20,6)"
  calculate: left_epoch is lead(entered_epoch) { partition_by: item_id order_by: entered_epoch asc }
}
query: rounded is orders -> {
  group_by: account_id, id, amt is amount::"numeric(20,6)"
  calculate: next_amt is round(lead(amt) { partition_by: account_id; order_by: id asc }, 2)
}
query: spread is orders -> {
  group_by: account_id, id, amt is amount::"numeric(20,6)"
  calculate: change is lead(amt) { order_by: id asc } - lag(amt) { order_by: id asc }
}
query: through_sql is pg.sql("""SELECT name AS n, cname AS c, ciname || '' AS e FROM orders""") -> { select: n, c, e }
`;

/** A Malloy Postgres connection to `url`. */
function pgConnection(url: string): PostgresConnection {
   return new PostgresConnection({ name: "pg", connectionString: url });
}

async function describeQuery(
   connection: PostgresConnection,
   model: string,
   query: string,
   exactCompare: string[] = [],
   timeoutMs?: number,
): Promise<Described> {
   const runtime = new SingleConnectionRuntime({ connection } as never);
   const prepared = await runtime
      .loadModel(model)
      .loadQueryByName(query)
      .getPreparedQuery();
   const extract = extractQueryOf(prepared);
   const d = await describeExtractColumns(connection, extract, {
      file: "orders.malloy",
      target: { queryName: query },
      exactCompare,
      ...(timeoutMs !== undefined ? { timeoutMs } : {}),
   });
   return { ...d, sql: extract.sql };
}

/** A description with the SQL it describes. */
type Described = ExtractDescription & { sql: string };

/**
 * Every mapped column of `d`'s query, read from Postgres as text and
 * written into DuckDB (table `rt`) as its predicted type: DuckDB must read
 * back the same text (an array as JSON), so the type holds each value
 * exactly.
 */
async function roundTrip(
   duck: DuckDBConnection,
   url: string,
   d: Described,
): Promise<void> {
   const typed = d.columns.filter((c) => c.duckdbType !== undefined);
   const isList = (t: string | undefined) => (t ?? "").endsWith("[]");
   const read = typed
      .map((c) =>
         isList(c.duckdbType)
            ? `array_to_json(q."${c.name}")::text AS "${c.name}"`
            : `q."${c.name}"::text AS "${c.name}"`,
      )
      .join(", ");
   const { rows } = await admin(url, async (c) => {
      await c.query("SET TimeZone = 'UTC'");
      return c.query(
         `SELECT ${read} FROM (${unfinalizedPostgresSQL(d.sql)}) q`,
      );
   });
   expect(rows.length).toBeGreaterThan(0);
   await duck.runSQL("SET TimeZone = 'UTC'");
   await duck.runSQL("DROP TABLE IF EXISTS rt");
   await duck.runSQL(
      `CREATE TABLE rt (${typed.map((c) => `"${c.name}" ${c.duckdbType}`).join(", ")})`,
   );
   const literal = (v: unknown, t: string) => {
      if (v === null) return "NULL";
      const text = `'${String(v).replace(/'/g, "''")}'`;
      return isList(t)
         ? `CAST(CAST(${text} AS JSON) AS ${t})`
         : `CAST(${text} AS ${t})`;
   };
   for (const r of rows) {
      await duck.runSQL(
         `INSERT INTO rt VALUES (${typed.map((c) => literal(r[c.name], c.duckdbType as string)).join(", ")})`,
      );
   }
   const back = await duck.runSQL(
      `SELECT ${typed
         .map((c) =>
            isList(c.duckdbType)
               ? `to_json("${c.name}")::VARCHAR AS "${c.name}"`
               : `"${c.name}"::VARCHAR AS "${c.name}"`,
         )
         .join(", ")} FROM rt`,
      { rowLimit: 1000 },
   );
   // Postgres spells a boolean `true`/`false` as DuckDB does once cast to
   // text; every other value must match character for character.
   const cells = (r: Record<string, unknown>) =>
      typed.map((c) => (r[c.name] === null ? null : String(r[c.name])));
   expect(back.rows.map(cells)).toEqual(rows.map(cells));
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
            "tags",
            "ciname",
            "code",
            "cplain",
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
            f4: undefined,
            i4: "BIGINT",
            b: "BOOLEAN",
            plain: "VARCHAR",
            cname: "VARCHAR",
            txts: "VARCHAR[]",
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
            requiresConfirmation: true,
            note: expect.any(String),
            edits: [
               {
                  kind: "set_query_column",
                  queryName: "projection",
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

      /** `query` in MODEL with its `column` set to `expression`: it must compile. */
      async function compilesWith(
         query: string,
         column: string,
         expression: string,
      ) {
         const head = new RegExp(`(calculate: ${column} is )[^\\n]*`);
         const fixed = MODEL.replace(
            new RegExp(`(query: ${query} is [\\s\\S]*?)${head.source}`),
            (_m, before: string, lead: string) =>
               `${before}${lead}${expression}`,
         );
         expect(fixed).not.toBe(MODEL);
         const runtime = new SingleConnectionRuntime({
            connection: reader,
         } as never);
         await runtime
            .loadModel(fixed)
            .loadQueryByName(query)
            .getPreparedQuery();
      }

      it("refuses a window function's numeric, naming the calculation and casting its result", async () => {
         const d = await describeQuery(reader, MODEL, "windowed");
         expect(typesOf(d).amt).toBe("DECIMAL(20,6)");
         const [next] = findingsAt(d, "next_amt");
         expect(next.code).toBe("extract-numeric-unconstrained");
         expect(next.message).toBe(
            "windowed.next_amt is the window function lead()'s result, which is a bare numeric whatever it reads, on pg; no DECIMAL of a fixed scale is sure to hold it",
         );
         expect(next.fix[0].note).toContain("the whole window expression");
         const expression =
            '(lead(amt) { partition_by: account_id; order_by: id asc })::"numeric(38,9)"';
         expect(next.fix[0].edits[0]).toMatchObject({
            column: "next_amt",
            expression,
         });
         await compilesWith("windowed", "next_amt", expression);
      });

      it("refuses a lead over a cast epoch as reported, with a cast of the calculation that compiles", async () => {
         const d = await describeQuery(reader, MODEL, "stays", ["item_id"]);
         expect(typesOf(d).entered_epoch).toBe("DECIMAL(20,6)");
         const [left] = findingsAt(d, "left_epoch");
         expect(left.message).toContain("the window function lead()'s result");
         const expression = (left.fix[0].edits[0] as { expression: string })
            .expression;
         expect(expression).toBe(
            '(lead(entered_epoch) { partition_by: item_id order_by: entered_epoch asc })::"numeric(38,9)"',
         );
         await compilesWith("stays", "left_epoch", expression);
      });

      it("names the window function inside a calculation, never the function around it", async () => {
         const d = await describeQuery(reader, MODEL, "rounded");
         const [next] = findingsAt(d, "next_amt");
         expect(next.message).toContain(
            "next_amt is a calculation containing the window function lead(),",
         );
         expect(next.message).not.toContain("round()");
         const expression = (next.fix[0].edits[0] as { expression: string })
            .expression;
         expect(expression).toBe(
            '(round(lead(amt) { partition_by: account_id; order_by: id asc }, 2))::"numeric(38,9)"',
         );
         await compilesWith("rounded", "next_amt", expression);
      });

      it("names every window function a calculation calls", async () => {
         const d = await describeQuery(reader, MODEL, "spread");
         const [change] = findingsAt(d, "change");
         expect(change.message).toContain(
            "change is a calculation containing the window functions lead() and lag(),",
         );
         const expression = (change.fix[0].edits[0] as { expression: string })
            .expression;
         await compilesWith("spread", "change", expression);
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

      it("keeps the scale of sum over numeric(p,s) and the type of min and max, and refuses avg and a sum of a bare numeric", async () => {
         const d = await describeQuery(reader, MODEL, "aggregates");
         expect(typesOf(d)).toEqual({
            account_id: "BIGINT",
            s: "DECIMAL(38,2)",
            mn: "DECIMAL(12,2)",
            mx: "DECIMAL(12,2)",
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

      it("refuses a composite type, with a cast to text and a note to select its members", async () => {
         const d = await describeQuery(reader, MODEL, "places");
         expect(d.columns).toEqual([
            { name: "a", originType: "addr", strings: [] },
         ]);
         expect(d.findings).toEqual([
            expect.objectContaining({
               code: "extract-type-unmapped",
               location: {
                  file: "orders.malloy",
                  queryName: "places",
                  column: "a",
               },
               fix: [
                  {
                     requiresConfirmation: true,
                     note: expect.stringMatching(
                        /a member's citext or nondeterministic collation no longer applies.*or select each member \(street, zip, lines\) as its own column/,
                     ),
                     edits: [
                        {
                           kind: "set_query_column",
                           queryName: "places",
                           column: "a",
                           expression: 'a::"text"',
                        },
                     ],
                  },
               ],
            }),
         ]);
      });

      it("refuses float4, with a cast to float8 the author confirms", async () => {
         const d = await describeQuery(reader, MODEL, "projection");
         const [f4] = findingsAt(d, "f4");
         expect(f4.code).toBe("extract-type-unmapped");
         expect(f4.fix).toEqual([
            {
               requiresConfirmation: true,
               note: expect.stringContaining("float8"),
               edits: [
                  {
                     kind: "set_query_column",
                     queryName: "projection",
                     column: "f4",
                     expression: 'f4::"float8"',
                  },
               ],
            },
         ]);
      });

      it("refuses char(n) under a nondeterministic collation with an acknowledgement alone, saying the matches are lost", async () => {
         const d = await describeQuery(reader, MODEL, "padded_ci");
         const [cicode] = findingsAt(d, "cicode");
         expect(cicode.message).toContain(
            "padded_ci.cicode is character(3), which ignores trailing spaces, and compares under ci, a nondeterministic collation",
         );
         // No cast makes the copy compare as the origin does: no fix claims
         // it, only the acknowledgement.
         expect(cicode.fix).toEqual([
            {
               requiresConfirmation: true,
               note: expect.stringContaining("are lost"),
               edits: [
                  {
                     kind: "set_column_compare",
                     queryName: "padded_ci",
                     column: "cicode",
                     value: "exact",
                  },
               ],
            },
         ]);
      });

      it('offers char(n) one fix: the cast to text and compare="exact" together', async () => {
         const d = await describeQuery(reader, MODEL, "projection");
         const [code] = findingsAt(d, "code");
         expect(code.message).toContain(
            "so 'AB' = 'AB  ' holds there; the stored copy compares exactly, where 'AB' != 'AB  '. Cast code to text and declare #(column) compare=\"exact\" on it, the one fix offered",
         );
         expect(code.fix[0].note).toContain(
            "equality between stored values then matches the origin's, but a literal with trailing spaces (= 'AB  ')",
         );
         // As the server's system spells it.
         expect(code.fix[0].note).toMatch(
            /orders by the database default \(en_US\.(utf8|UTF-8)\)/,
         );
         expect(code.fix).toHaveLength(1);
         expect(code.fix[0].requiresConfirmation).toBe(true);
         expect(code.fix[0].edits).toEqual([
            {
               kind: "set_query_column",
               queryName: "projection",
               column: "code",
               expression: 'code::"text"',
            },
            {
               kind: "set_column_compare",
               queryName: "projection",
               column: "code",
               value: "exact",
            },
         ]);
         const model = `${MODEL}
query: padded is orders -> { select: code is code::"text" }`;
         // The cast column is computed, so its collation reads unknown and
         // it is declared exact as well.
         const after = await describeQuery(reader, model, "padded");
         expect(after.findings.map((f) => f.code)).toEqual([
            "extract-collation-unacknowledged",
         ]);
         const declared = await describeQuery(reader, model, "padded", [
            "code",
         ]);
         expect(declared.findings).toEqual([]);
         expect(typesOf(declared)).toEqual({ code: "VARCHAR" });
      });

      it("keeps sum's scale only where numeric(p,s) leaves ten digits of headroom, and min and max as typed", async () => {
         const d = await describeQuery(reader, MODEL, "wide_sums");
         expect(typesOf(d)).toEqual({
            k: "BIGINT",
            s38: undefined,
            s28: "DECIMAL(38,2)",
            s30: undefined,
            m38: "DECIMAL(38,2)",
            m30: "DECIMAL(38,30)",
         });
         expect(findingsAt(d, "s38")[0]).toMatchObject({
            code: "extract-numeric-unconstrained",
            message: expect.stringContaining(
               "sum() of numeric(38,2), which may overflow DECIMAL(38,2)",
            ),
         });
         // The fix keeps the column's own scale, and says what it cannot do.
         for (const [column, expression] of [
            ["s38", 'w38.sum()::"numeric(38,2)"'],
            ["s30", 'w30.sum()::"numeric(38,30)"'],
         ]) {
            expect(findingsAt(d, column)[0].fix).toEqual([
               {
                  requiresConfirmation: true,
                  note: expect.stringContaining(
                     "a sum past 38 digits cannot be held",
                  ),
                  edits: [
                     {
                        kind: "set_query_column",
                        queryName: "wide_sums",
                        column,
                        expression,
                     },
                  ],
               },
            ]);
         }
         // What the refusal saves: the sum does not fit DECIMAL(38,2).
         const [row] = (
            await admin(readerUrl, (c) =>
               c.query("SELECT sum(w38)::text AS s FROM wide"),
            )
         ).rows;
         const duck = new DuckDBConnection("duck", ":memory:");
         try {
            await expect(
               duck.runSQL(`SELECT CAST('${row.s}' AS DECIMAL(38,2)) AS v`),
            ).rejects.toThrow(/Could not convert|out of range/i);
            await roundTrip(duck, readerUrl, d);
         } finally {
            await duck.close();
         }
      });

      it("holds the values of every mapped column exactly, through DuckDB", async () => {
         const duck = new DuckDBConnection("duck", ":memory:");
         try {
            const projection = await describeQuery(reader, MODEL, "projection");
            await roundTrip(duck, readerUrl, projection);
            // The values that lose precision anywhere else are among them:
            // a bigint past 2^53, a naive microsecond timestamp, arrays.
            const ids = await duck.runSQL(
               "SELECT id::VARCHAR AS id, tsn::VARCHAR AS tsn, to_json(txts)::VARCHAR AS txts FROM rt ORDER BY id DESC",
            );
            expect(ids.rows[0]).toEqual({
               id: "9007199254740993",
               tsn: "2026-01-02 03:04:05.654321",
               txts: '["a b","c"]',
            });
            const aggregates = await describeQuery(reader, MODEL, "aggregates");
            await roundTrip(duck, readerUrl, aggregates);
            const sums = await duck.runSQL(
               "SELECT s::VARCHAR AS s, mn::VARCHAR AS mn, si::VARCHAR AS si FROM rt",
            );
            expect(sums.rows).toEqual([
               { s: "30.35", mn: "10.25", si: "9007199254740995" },
            ]);
         } finally {
            await duck.close();
         }
      });

      it("reads collation through a view, a UNION and a SQL source", async () => {
         const kinds = async (query: string) =>
            Object.fromEntries(
               (await describeQuery(reader, MODEL, query)).columns.flatMap(
                  (c) => c.strings.map((s) => [s.path, s.comparison.kind]),
               ),
            );
         expect(await kinds("through_view")).toEqual({
            ciname: "equality",
            plain: "order",
            name: "equality",
         });
         expect(await kinds("through_union")).toEqual({ u: "unknown" });
         expect(await kinds("through_sql")).toEqual({
            n: "equality",
            c: "bytewise",
            e: "unknown",
         });
      });

      it("gives up on a locked table within its timeout, as an unreachable origin", async () => {
         const holder = new Client({
            connectionString: urlFor(POSTGRES_URL as string, DB),
         });
         await holder.connect();
         try {
            await holder.query("BEGIN");
            await holder.query("LOCK TABLE orders IN ACCESS EXCLUSIVE MODE");
            const started = Date.now();
            const d = await describeQuery(
               reader,
               MODEL,
               "projection",
               [],
               1500,
            );
            expect(Date.now() - started).toBeLessThan(10_000);
            expect(d.findings).toEqual([
               expect.objectContaining({
                  code: "extract-origin-unreachable",
                  message: expect.stringMatching(/timeout/i),
               }),
            ]);
         } finally {
            await holder.query("ROLLBACK");
            await holder.end();
         }
      });

      it("catches citext by type, through domains and in arrays, a nondeterministic collation, and char(n)", async () => {
         const d = await describeQuery(reader, MODEL, "projection");
         const refused = d.findings
            .filter((f) => f.code === "extract-collation-unacknowledged")
            .map((f) => [f.location.column, f.message]);
         expect(refused).toEqual([
            [
               "name",
               `projection.name is citext, which compares case-insensitively on pg, so 'Acme' = 'ACME' may hold there; the stored copy compares exactly, where 'Acme' != 'ACME'. Declare #(column) compare="exact" on name to accept that`,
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
               "cplain",
               expect.stringContaining(
                  "could not determine how projection.cplain compares on pg (it is computed",
               ),
            ],
            [
               "ciexpr",
               expect.stringContaining(
                  "could not determine how projection.ciexpr compares",
               ),
            ],
         ]);
         const tags = d.findings.find((f) => f.location.column === "tags[]");
         expect(tags?.fix).toEqual([
            {
               requiresConfirmation: true,
               note: expect.any(String),
               edits: [
                  {
                     kind: "set_column_compare",
                     queryName: "projection",
                     column: "tags",
                     value: "exact",
                  },
               ],
            },
         ]);
      });

      it("reads a plain projection's collation from its table, and a computed column's as unknown", async () => {
         const d = await describeQuery(reader, MODEL, "projection");
         const strings = Object.fromEntries(
            d.columns.flatMap((c) =>
               c.strings.map((s) => [s.path, s.comparison]),
            ),
         );
         expect(strings.cname).toEqual({ kind: "bytewise" });
         expect(strings.plain.kind).toBe("order");
         expect(strings.cplain.kind).toBe("unknown");
         expect(strings.ciexpr.kind).toBe("unknown");
         expect(d.notices.map((n) => [n.code, n.queryName, n.path])).toEqual([
            ["extract-collation-order", "projection", "plain"],
            ["extract-collation-order", "projection", "txts[]"],
         ]);
         expect(
            d.findings.map((f) => f.severity).filter((s) => s !== "error"),
         ).toEqual([]);
      });

      it('takes #(column) compare="exact" as the acknowledgement, column by column', async () => {
         const d = await describeQuery(reader, MODEL, "projection", [
            "name",
            "dname",
            "tags",
            "ciname",
            "code",
            "cplain",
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
         // The column's declaration covers its elements; another column's
         // does not.
         const partial = await describeQuery(reader, MODEL, "projection", [
            "tags",
         ]);
         expect(findingsAt(partial, "tags[]")).toHaveLength(0);
         expect(findingsAt(partial, "name")).toHaveLength(1);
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

      it("DuckDB describes every predicted type as written", async () => {
         const d = await describeQuery(reader, MODEL, "projection");
         const typed = d.columns.filter((c) => c.duckdbType !== undefined);
         const duck = new DuckDBConnection("duck", ":memory:");
         try {
            await duck.runSQL(
               `CREATE OR REPLACE TABLE describe_pg_t (${typed.map((c) => `"${c.name}" ${c.duckdbType}`).join(", ")})`,
            );
            const described = await duck.runSQL("DESCRIBE describe_pg_t", {
               rowLimit: 1000,
            });
            expect(
               Object.fromEntries(
                  described.rows.map((r) => [r.column_name, r.column_type]),
               ),
            ).toEqual(
               Object.fromEntries(typed.map((c) => [c.name, c.duckdbType])),
            );
         } finally {
            await duck.close();
         }
      });

      it("gives up on a host that never answers within its timeout", async () => {
         const runtime = new SingleConnectionRuntime({
            connection: reader,
         } as never);
         const prepared = await runtime
            .loadModel(MODEL)
            .loadQueryByName("aggregates")
            .getPreparedQuery();
         // A non-routable address: the connect is never answered.
         const blackholed = pgConnection(
            "postgresql://u:p@10.255.255.1:5432/x",
         );
         const started = Date.now();
         const d = await describeExtractColumns(
            blackholed,
            extractQueryOf(prepared),
            { target: { queryName: "aggregates" }, timeoutMs: 1500 },
         );
         expect(Date.now() - started).toBeLessThan(10_000);
         expect(d.findings.map((f) => f.code)).toEqual([
            "extract-origin-unreachable",
         ]);
      });

      it("describes the query without ever executing it", async () => {
         // A function that fails if it is ever run: the describe, the
         // collation read and the check must only plan the query.
         await admin(urlFor(POSTGRES_URL as string, DB), (c) =>
            c.query(
               "CREATE OR REPLACE FUNCTION boom() RETURNS SETOF int LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'executed'; END $$",
            ),
         );
         const d = await describeExtractColumns(
            reader,
            {
               sql: "SELECT x AS n, x::text AS t FROM boom() AS x",
               columns: [],
            },
            { target: { queryName: "q" } },
         );
         // `t` is computed: its collation reads unknown, never by running it.
         expect(d.findings.map((f) => [f.code, f.location.column])).toEqual([
            ["extract-collation-unacknowledged", "t"],
         ]);
         expect(d.columns.map((c) => [c.name, c.originType])).toEqual([
            ["n", "integer"],
            ["t", "text"],
         ]);
      });

      it("runs nothing but one SELECT, whatever the SQL tries", async () => {
         // As the database's owner, so a statement that got through could
         // drop, delete or insert.
         const owner = pgConnection(urlFor(POSTGRES_URL as string, DB));
         await admin(urlFor(POSTGRES_URL as string, DB), (c) =>
            c.query(
               "CREATE TABLE IF NOT EXISTS victim (v int); TRUNCATE victim; INSERT INTO victim VALUES (1); " +
                  "CREATE OR REPLACE FUNCTION boom_i() RETURNS int IMMUTABLE LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'immutable ran'; END $$; " +
                  "CREATE OR REPLACE FUNCTION boom_s() RETURNS int STABLE LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'stable ran'; END $$",
            ),
         );
         const attempts: [string, string, boolean][] = [
            // [what it is, the SQL, whether it is one harmless SELECT]
            [
               "balanced parentheses and a COMMIT",
               "SELECT 1 AS a) t; COMMIT; DROP TABLE victim; SELECT * FROM (SELECT 1 AS a",
               false,
            ],
            [
               "a ; inside a block comment",
               "SELECT 1 AS a /* ) t; DROP TABLE victim; SELECT (1 */",
               true,
            ],
            [
               "a ; after a line comment",
               "SELECT 1 AS a -- ) t; DROP TABLE victim; SELECT (1",
               false,
            ],
            [
               "dollar quoting",
               "SELECT $q$) t; DROP TABLE victim; SELECT ($q$ AS a",
               true,
            ],
            [
               "an E'' string",
               "SELECT E'\\') t; DROP TABLE victim; --' AS a",
               true,
            ],
            [
               "a data-modifying CTE",
               "WITH d AS (DELETE FROM victim RETURNING *) SELECT * FROM d",
               false,
            ],
            ["an INSERT", "INSERT INTO victim VALUES (2) RETURNING v", false],
            // Described, never run: the lock, and the read-only transaction
            // the build reads in, are for execution.
            ["a locking SELECT", "SELECT * FROM victim FOR UPDATE", true],
            // Planning would fold an IMMUTABLE call and evaluate a STABLE one;
            // Parse and Describe do neither.
            ["an IMMUTABLE function that raises", "SELECT boom_i() AS a", true],
            [
               "a STABLE function that raises, in WHERE",
               "SELECT v AS a FROM victim WHERE v = boom_s()",
               true,
            ],
            [
               "a STABLE function that raises, in LIMIT",
               "SELECT v AS a FROM victim LIMIT boom_s()",
               true,
            ],
            [
               "a cast error that would carry a table's rows",
               "SELECT table_to_xml('victim', true, false, '')::text::int AS a",
               true,
            ],
         ];
         try {
            for (const [what, sql, harmless] of attempts) {
               const d = await describeExtractColumns(
                  owner,
                  { sql, columns: [] },
                  { target: { queryName: "q" } },
               );
               if (harmless) {
                  expect(
                     d.findings.map((f) => f.code),
                     what,
                  ).not.toContain("extract-origin-unreachable");
               } else {
                  expect(
                     d.findings.map((f) => f.code),
                     what,
                  ).toEqual(["extract-origin-unreachable"]);
               }
               const { rows } = await admin(
                  urlFor(POSTGRES_URL as string, DB),
                  (c) => c.query("SELECT v FROM victim ORDER BY v"),
               );
               expect(rows, what).toEqual([{ v: 1 }]);
            }
            const refused = await describeExtractColumns(
               owner,
               {
                  sql: "INSERT INTO victim VALUES (2) RETURNING v",
                  columns: [],
               },
               { target: { queryName: "q" } },
            );
            expect(refused.findings[0].message).toContain("is not one SELECT");
         } finally {
            await owner.close();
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
               { target: { queryName: "aggregates" } },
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
         ).toEqual([
            "name",
            "dname",
            "tags[]",
            "ciname",
            "code",
            "cplain",
            "ciexpr",
         ]);
         const strings = Object.fromEntries(
            d.columns.flatMap((c) =>
               c.strings.map((s) => [s.path, s.comparison.kind]),
            ),
         );
         expect(strings.cname).toBe("bytewise");
         expect(strings.cplain).toBe("unknown");
         const agg = await describeQuery(standby, MODEL, "aggregates");
         expect(typesOf(agg).s).toBe("DECIMAL(38,2)");
      });
   },
);
