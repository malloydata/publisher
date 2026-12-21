// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The delta SELECT composer and its literal rendering. The compiler behaviors
// these rest on (getSQL() returns the source's unfinalized SQL; a rename diverges
// the table's columns from the source's schema) are pinned in
// incremental_compiler_contract.spec.ts; here we check the SQL we compose, and
// that it really runs.
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type { FixedConnectionMap } from "@malloydata/malloy";
import { beforeAll, describe, expect, it } from "bun:test";
import {
   compilePersistSources,
   duckdbTestConnections,
} from "../../../test_helpers/incremental_test_harness";
import { TablePath } from "../../core/quoting";
import { probeSelect, snowflakeScriptingBlock } from "./warehouse_sql";
import {
   canonicalBoundValue,
   compareBounds,
   decodeTablePathSegments,
   deltaScript,
   deltaStatements,
   isMergeKeyGuardFailure,
   isMergeKeyNullFailure,
   mergeGuardedInStatement,
   mergeKeyNullProbeSql,
   ledgerLineageMismatch,
   deltaSelect,
   planIncrementalStep,
   probeMaxWatermark,
   probeTargetColumns,
   renderSqlBound,
   seedCoveredThrough,
   shapeMismatch,
   type SqlRunner,
   warehouseDeltaTarget,
} from "./incremental_apply";

let connections: FixedConnectionMap;
let duckdb: DuckDBConnection;

beforeAll(() => {
   ({ duckdb, connections } = duckdbTestConnections());
});

const MODEL = `##! experimental.persistence
source: raw is duckdb.sql("""
  SELECT 1 AS amount, DATE '2024-01-01' AS order_date,
         TIMESTAMP '2024-01-01 00:00:00' AS ts, 'US' AS region
""")

#@ persist name="t" refresh="incremental" watermark="order_date"
source: daily is raw -> {
  group_by: order_date, ts, region
  aggregate: revenue is amount.sum()
}`;

describe("renderSqlBound", () => {
   it("spells each type as its own SQL literal", () => {
      expect(
         renderSqlBound(
            { malloyType: "date", value: "2024-06-01" },
            "postgres",
         ),
      ).toBe("DATE '2024-06-01'");
      expect(
         renderSqlBound(
            {
               malloyType: "timestamp",
               value: "2024-06-01T12:30:00.000Z",
            },
            "postgres",
         ),
      ).toBe("TIMESTAMP '2024-06-01 12:30:00'");
      expect(
         renderSqlBound({ malloyType: "number", value: "42" }, "postgres"),
      ).toBe("42");
   });

   it("renders a number bound from its exact text, never through a JS Number", () => {
      // Past 2^53 a Number rounds 9007199254740995 to …996, which would move
      // the range by a row: skipped or written twice.
      for (const value of [
         "9007199254740995",
         "-9007199254740995",
         "123456789012345678901234567890",
         "0.1",
         "12345.678901234567890123",
         "1.5e-7",
      ]) {
         for (const dialect of ["postgres", "duckdb", "snowflake"]) {
            expect(
               renderSqlBound({ malloyType: "number", value }, dialect),
            ).toBe(value);
         }
      }
   });

   it("spells a BigQuery number a bare literal cannot carry as NUMERIC or BIGNUMERIC", () => {
      const bq = (value: string) =>
         renderSqlBound({ malloyType: "number", value }, "standardsql");
      // Bare where it already read exactly: an INT64, a double's own text.
      expect(bq("9223372036854775807")).toBe("9223372036854775807");
      expect(bq("-9223372036854775808")).toBe("-9223372036854775808");
      expect(bq("12345.6789")).toBe("12345.6789");
      expect(bq("1.5e-7")).toBe("1.5e-7");
      // Past INT64 a bare integer literal is invalid.
      expect(bq("9223372036854775808")).toBe("NUMERIC '9223372036854775808'");
      expect(bq("123456789012345678901234567890123")).toBe(
         "BIGNUMERIC '123456789012345678901234567890123'",
      );
      // A bare decimal is a FLOAT64, which would round these.
      expect(bq("123456789012.123456789")).toBe(
         "NUMERIC '123456789012.123456789'",
      );
      expect(bq("12345.678901234567890123")).toBe(
         "BIGNUMERIC '12345.678901234567890123'",
      );
      // Every other dialect reads the bare text exactly.
      expect(
         renderSqlBound(
            { malloyType: "number", value: "9223372036854775808" },
            "postgres",
         ),
      ).toBe("9223372036854775808");
   });

   it("doubles a backslash only where it is an escape character", () => {
      // Snowflake and BigQuery read `\` in a single-quoted string as an escape,
      // so a value ending in one would swallow the closing quote. Postgres
      // reads it literally, so doubling there would change the value.
      const bound = { malloyType: "string", value: "acme\\" };
      expect(renderSqlBound(bound, "snowflake")).toBe(`'acme\\\\'`);
      expect(renderSqlBound(bound, "standardsql")).toBe(`'acme\\\\'`);
      expect(renderSqlBound(bound, "postgres")).toBe(`'acme\\'`);
   });

   it("doubles a quote in a string bound rather than letting it break out", () => {
      expect(
         renderSqlBound({ malloyType: "string", value: "o'brien" }, "postgres"),
      ).toBe("'o''brien'");
   });

   it("escapes a quote with a backslash on BigQuery, which rejects a doubled one", () => {
      // GoogleSQL has no '' escape: 'o''brien' is two adjacent literals, a
      // syntax error. The backslash is escaped first so it cannot pair with
      // the quote's own escape.
      expect(
         renderSqlBound(
            { malloyType: "string", value: "o'brien" },
            "standardsql",
         ),
      ).toBe("'o\\'brien'");
      expect(
         renderSqlBound(
            { malloyType: "string", value: "a\\'b" },
            "standardsql",
         ),
      ).toBe("'a\\\\\\'b'");
      expect(
         renderSqlBound(
            { malloyType: "string", value: "o'brien" },
            "snowflake",
         ),
      ).toBe("'o''brien'");
   });

   it("keeps a timestamp's fraction of a second, spelled as an extract's bound is", () => {
      expect(
         renderSqlBound(
            {
               malloyType: "timestamp",
               value: "2024-06-01T12:30:00.512Z",
            },
            "postgres",
         ),
      ).toBe("TIMESTAMP '2024-06-01 12:30:00.512'");
      const bound = { malloyType: "timestamp", value: "2024-06-01 12:30:00" };
      expect(renderSqlBound(bound, "standardsql")).toBe(
         "TIMESTAMP '2024-06-01 12:30:00+00'",
      );
      expect(renderSqlBound(bound, "snowflake")).toBe(
         "'2024-06-01 12:30:00'::TIMESTAMP_NTZ",
      );
   });

   it("refuses a type it cannot render, instead of guessing", () => {
      expect(() =>
         renderSqlBound({ malloyType: "boolean", value: "true" }, "postgres"),
      ).toThrow(/no literal rendering/);
   });

   it("refuses a malformed value rather than pasting it into a statement", () => {
      expect(() =>
         renderSqlBound({ malloyType: "date", value: "yesterday" }, "postgres"),
      ).toThrow(/ISO-8601/);
      expect(() =>
         renderSqlBound(
            { malloyType: "number", value: "1; DROP TABLE t" },
            "postgres",
         ),
      ).toThrow(/finite number/);
   });
});

describe("canonicalBoundValue", () => {
   it("refuses a timestamp carrying a zone offset", () => {
      // Every consumer of this value reads it as UTC text, and the offset says it
      // is not. Truncating past the offset would relabel the local reading as
      // UTC: east of UTC that puts covered_through AHEAD of the table, which
      // skips rows permanently and is the one direction a boundary must not move.
      // A rejection surfaces as a plan error and seeds instead, which is
      // expensive and correct.
      expect(() =>
         canonicalBoundValue("timestamp", "2024-06-01 07:00:00+05:30"),
      ).toThrow();
      expect(() =>
         canonicalBoundValue("timestamp", "2024-06-01 07:00:00-08:00"),
      ).toThrow();
      // A bare Z already says UTC, and the sub-second truncation is deliberate.
      expect(canonicalBoundValue("timestamp", "2024-06-01T07:00:00Z")).toEqual({
         malloyType: "timestamp",
         value: "2024-06-01 07:00:00",
      });
   });

   it("collapses the shapes a driver hands back", () => {
      const date = new Date("2024-06-01T12:30:00.512Z");
      expect(canonicalBoundValue("date", date)).toEqual({
         malloyType: "date",
         value: "2024-06-01",
      });
      expect(canonicalBoundValue("timestamp", date)).toEqual({
         malloyType: "timestamp",
         value: "2024-06-01 12:30:00.512",
      });
      // BigQuery wraps temporal values.
      expect(canonicalBoundValue("date", { value: "2024-06-01" })).toEqual({
         malloyType: "date",
         value: "2024-06-01",
      });
      expect(canonicalBoundValue("number", 17)).toEqual({
         malloyType: "number",
         value: "17",
      });
      expect(canonicalBoundValue("string", "us-east")).toEqual({
         malloyType: "string",
         value: "us-east",
      });
   });

   it("keeps a number's exact text, from a string, a bigint or a bignum", () => {
      expect(canonicalBoundValue("number", "9007199254740995")).toEqual({
         malloyType: "number",
         value: "9007199254740995",
      });
      expect(canonicalBoundValue("number", 9007199254740995n)).toEqual({
         malloyType: "number",
         value: "9007199254740995",
      });
      // A driver's decimal type (a bignum) stringifies to its exact text.
      const bignum = { toString: () => "12345.678901234567890123" };
      expect(canonicalBoundValue("number", bignum)).toEqual({
         malloyType: "number",
         value: "12345.678901234567890123",
      });
      expect(canonicalBoundValue("number", " +42 ")).toEqual({
         malloyType: "number",
         value: "42",
      });
      expect(() => canonicalBoundValue("number", "NaN")).toThrow(
         /finite number/,
      );
      expect(() => canonicalBoundValue("number", Infinity)).toThrow(
         /finite number/,
      );
   });

   it("refuses a null watermark instead of producing an unbounded range", () => {
      expect(() => canonicalBoundValue("date", null)).toThrow(/null/);
   });

   it("round-trips a Date through the literal renderer", () => {
      const bound = canonicalBoundValue(
         "timestamp",
         new Date("2024-06-01T12:30:00Z"),
      );
      expect(renderSqlBound(bound, "postgres")).toBe(
         "TIMESTAMP '2024-06-01 12:30:00'",
      );
   });
});

describe("deltaSelect", () => {
   it("wraps the source's own SQL in a half-open range plus NULL watermarks, quoted for the dialect", () => {
      expect(
         deltaSelect({
            dialect: "postgres",
            sourceSQL: "SELECT 1 AS amount, DATE '2024-01-01' AS order_date",
            watermarkName: "order_date",
            start: { malloyType: "date", value: "2024-06-01" },
            end: { malloyType: "date", value: "2024-07-01" },
         }),
      ).toBe(
         `SELECT * FROM (\nSELECT 1 AS amount, DATE '2024-01-01' AS order_date\n) ` +
            `AS __d WHERE ("order_date" IS NULL OR ("order_date" >= DATE '2024-06-01' ` +
            `AND "order_date" <= DATE '2024-07-01'))`,
      );
   });

   it("reads a source whose SQL ends in a -- comment, or a terminator", async () => {
      // Wrapped by hand as `FROM (<sql>) AS __d`, the comment swallowed the
      // closing paren. fromSubselect puts it on its own line.
      for (const sourceSQL of [
         "SELECT 1 AS id, 'a' AS v UNION ALL SELECT 2, 'b' -- trailing note",
         "SELECT 1 AS id, 'a' AS v UNION ALL SELECT 2, 'b';\n",
      ]) {
         const sql = deltaSelect({
            dialect: "duckdb",
            sourceSQL,
            watermarkName: "id",
            start: { malloyType: "number", value: "2" },
            end: { malloyType: "number", value: "3" },
         });
         const result = await duckdb.runSQL(sql);
         expect(result.rows).toEqual([{ id: 2, v: "b" }]);
      }
   });

   it("bounds a watermark past 2^53 to the exact row", async () => {
      const big = (n: string) => `CAST(${n} AS BIGINT)`;
      const result = await duckdb.runSQL(
         deltaSelect({
            dialect: "duckdb",
            sourceSQL:
               `SELECT ${big("9007199254740994")} AS id UNION ALL ` +
               `SELECT ${big("9007199254740995")} UNION ALL ` +
               `SELECT ${big("9007199254740996")}`,
            watermarkName: "id",
            start: canonicalBoundValue("number", "9007199254740995"),
            end: canonicalBoundValue("number", "9007199254740995"),
         }),
      );
      expect(result.rows.map((r) => String(r.id))).toEqual([
         "9007199254740995",
      ]);
   });

   it("bounds a decimal watermark exactly", async () => {
      const result = await duckdb.runSQL(
         deltaSelect({
            dialect: "duckdb",
            sourceSQL:
               "SELECT CAST(x AS DECIMAL(38, 20)) AS k FROM (VALUES " +
               "('12345.67890123456789012'), ('12345.67890123456789013'), " +
               "('12345.67890123456789014')) AS t(x)",
            watermarkName: "k",
            start: canonicalBoundValue("number", "12345.67890123456789013"),
            end: canonicalBoundValue("number", "12345.67890123456789013"),
         }),
      );
      expect(result.rows).toHaveLength(1);
   });

   it("filters the source's OUTPUT rows, and returns real columns", async () => {
      // The regression this composition exists for, end to end on a dialect that
      // can run it. The delta is built from PersistSource.getSQL(), so it selects
      // the seed's own columns; a delta built from a compiled QUERY's SQL would
      // return a single json `row` column on Postgres (Dialect.hasFinalStage) and
      // the INSERT would fail on the first column it named. Pinned in
      // incremental_compiler_contract.spec.ts.
      const { sources } = await compilePersistSources(connections, MODEL);
      const source = sources.daily;
      const sql = deltaSelect({
         dialect: "duckdb",
         sourceSQL: source!.getSQL({ buildManifest: { entries: {} } }),
         watermarkName: "order_date",
         start: { malloyType: "date", value: "2023-12-31" },
         end: { malloyType: "date", value: "2024-01-02" },
      });
      const result = await duckdb.runSQL(sql);
      expect(result.rows).toHaveLength(1);
      // The columns the seed's CTAS materializes, each on its own — the shape the
      // DML names. A finalized query's SQL would return one column here.
      expect(Object.keys(result.rows[0])).toEqual([
         "order_date",
         "ts",
         "region",
         "revenue",
      ]);
      expect(result.rows[0].region).toBe("US");
      // Not vacuous: the range is what excluded everything else, and it applied
      // ABOVE the source's GROUP BY, to its aggregated output rows.
      expect(sql.indexOf("WHERE")).toBeGreaterThan(sql.indexOf("GROUP BY"));
   });

   it("selects nothing for a range the source has no rows in", async () => {
      const { sources } = await compilePersistSources(connections, MODEL);
      const source = sources.daily;
      const result = await duckdb.runSQL(
         deltaSelect({
            dialect: "duckdb",
            sourceSQL: source!.getSQL({ buildManifest: { entries: {} } }),
            watermarkName: "order_date",
            start: { malloyType: "date", value: "2030-01-01" },
            end: { malloyType: "date", value: "2030-02-01" },
         }),
      );
      expect(result.rows).toEqual([]);
   });
});

// ── The probes ────────────────────────────────────────────────────────────

describe("probeSelect", () => {
   it("wraps a Postgres probe in row_to_json, and leaves BigQuery alone", () => {
      // Not cosmetic: PostgresConnection.runSQL rewrites every result row as
      // `row.row`, so an unwrapped `SELECT max(x) AS m` comes back as
      // [undefined]. See the comment on probeSelect.
      expect(probeSelect("postgres", "SELECT max(a) AS m FROM t")).toBe(
         `SELECT row_to_json(__p.*) AS "row" FROM (SELECT max(a) AS m FROM t) AS __p`,
      );
      expect(probeSelect("standardsql", "SELECT max(a) AS m FROM t")).toBe(
         "SELECT max(a) AS m FROM t",
      );
   });
});

describe("decodeTablePathSegments", () => {
   it("reads every path as the one parser does, folding bare ASCII letters only", () => {
      // A hyphen in a bare part, a whole BigQuery path in one pair of
      // backticks, a partly quoted path: each decodes, as the bind reads it.
      expect(decodeTablePathSegments("postgres", "proj-x.ds.tbl")).toEqual([
         "proj-x",
         "ds",
         "tbl",
      ]);
      expect(decodeTablePathSegments("standardsql", "`p-1.ds.t`")).toEqual([
         "p-1",
         "ds",
         "t",
      ]);
      expect(decodeTablePathSegments("standardsql", "`db`.t")).toEqual([
         "db",
         "t",
      ]);
      // Postgres folds A-Z only; Snowflake a-z only.
      expect(decodeTablePathSegments("postgres", '"s".Ä')).toEqual(["s", "Ä"]);
      expect(decodeTablePathSegments("postgres", '"s".ÄB')).toEqual([
         "s",
         "Äb",
      ]);
      expect(decodeTablePathSegments("snowflake", '"s".straße')).toEqual([
         "s",
         "STRAßE",
      ]);
   });

   it("reads a plain Postgres name case-exact, as the build created it, and folds a bare part of a name written as SQL", () => {
      expect(decodeTablePathSegments("postgres", "MySchema.MyTable")).toEqual([
         "MySchema",
         "MyTable",
      ]);
      expect(
         decodeTablePathSegments("postgres", '"MySchema"."MyTable"'),
      ).toEqual(["MySchema", "MyTable"]);
      expect(decodeTablePathSegments("postgres", 'MySchema."MyTable"')).toEqual(
         ["myschema", "MyTable"],
      );
   });

   it("leaves a BigQuery segment's case alone", () => {
      // BigQuery dataset and table names are case-sensitive, so folding here
      // would probe a table that does not exist.
      expect(
         decodeTablePathSegments("standardsql", "proj-x.MyDataset.MyTable"),
      ).toEqual(["proj-x", "MyDataset", "MyTable"]);
   });

   it("reads a plain Snowflake name case-exact, as the build created it, and folds a bare part of a name written as SQL to UPPER case", () => {
      // The build writes `analytics.orders` as "analytics"."orders", so the
      // probe must look for `analytics` and `orders`, not ANALYTICS.ORDERS.
      expect(decodeTablePathSegments("snowflake", "analytics.orders")).toEqual([
         "analytics",
         "orders",
      ]);
      expect(
         decodeTablePathSegments("snowflake", '"MySchema"."MyTable"'),
      ).toEqual(["MySchema", "MyTable"]);
      // Snowflake folds the opposite way from Postgres.
      expect(
         decodeTablePathSegments("snowflake", 'MySchema."MyTable"'),
      ).toEqual(["MYSCHEMA", "MyTable"]);
   });

   it("names the table the serve side and the DDL quote, for every name", () => {
      for (const dialect of ["snowflake", "postgres", "duckdb"]) {
         for (const name of [
            "analytics.orders",
            "Analytics.Orders",
            'analytics."orders"',
            '"Analytics".orders',
         ]) {
            expect([
               dialect,
               name,
               TablePath.render(
                  decodeTablePathSegments(dialect, name)!,
                  dialect,
               ),
            ]).toEqual([
               dialect,
               name,
               TablePath.renderManifest(name, dialect),
            ]);
         }
      }
   });

   it("returns undefined for a path it cannot decode, rather than guessing", () => {
      expect(decodeTablePathSegments("postgres", '"s.t')).toBeUndefined();
      expect(decodeTablePathSegments("postgres", "s..t")).toBeUndefined();
      // A dialect with no options at all, as opposed to one whose options reject
      // this particular path.
      expect(decodeTablePathSegments("mysql", "t")).toBeUndefined();
   });

   it("decodes a storage destination's own path, preserving case", () => {
      // DuckDB resolves identifiers case-insensitively but stores them as
      // written, and the metadata read compares against the stored text — so
      // unlike Snowflake, a bare segment must NOT be folded.
      expect(decodeTablePathSegments("duckdb", "lake.Orders_G000")).toEqual([
         "lake",
         "Orders_G000",
      ]);
      expect(
         decodeTablePathSegments("duckdb", 'lake."my schema"."My Table"'),
      ).toEqual(["lake", "my schema", "My Table"]);
   });
});

describe("probeTargetColumns", () => {
   it("qualifies a Postgres probe with the named schema", async () => {
      const seen: string[] = [];
      const result = await probeTargetColumns(
         async (sql) => {
            seen.push(sql);
            return { rows: [{ column_name: "a" }, { column_name: "b" }] };
         },
         "postgres",
         "analytics.daily",
      );
      expect(result.columns).toEqual(["a", "b"]);
      expect(seen[0]).toContain('data_type AS "column_type"');
      expect(seen[0]).toContain("information_schema.columns");
      expect(seen[0]).toContain("table_schema = 'analytics'");
      expect(seen[0]).toContain("table_name = 'daily'");
      expect(seen[0]).toContain("row_to_json");
   });

   it("falls back to current_schema() for an unqualified Postgres name", async () => {
      // An unqualified persist target is created in the session's default
      // schema, so that is the only schema whose table this build wrote.
      let sql = "";
      await probeTargetColumns(
         async (s) => {
            sql = s;
            return { rows: [] };
         },
         "postgres",
         "daily",
      );
      expect(sql).toContain("table_schema = current_schema()");
   });

   it("reads BigQuery's per-dataset INFORMATION_SCHEMA", async () => {
      let sql = "";
      await probeTargetColumns(
         async (s) => {
            sql = s;
            return { rows: [{ column_name: "a" }] };
         },
         "standardsql",
         "proj-x.ds.daily",
      );
      expect(sql).toContain("`proj-x`.`ds`.INFORMATION_SCHEMA.COLUMNS");
      expect(sql).toContain("table_name = 'daily'");
      expect(sql).not.toContain("row_to_json");
   });

   it("probes Snowflake with a quoted alias, in the named database", async () => {
      // The quoted alias is what keeps the read key exact: Snowflake folds a
      // bare `AS column_name` to COLUMN_NAME, and the probe would then read
      // undefined from every row. The database qualifier matters because
      // Snowflake's information_schema is per-database.
      const seen: string[] = [];
      const result = await probeTargetColumns(
         async (sql) => {
            seen.push(sql);
            return { rows: [{ column_name: "a" }] };
         },
         "snowflake",
         "analytics.reporting.daily",
      );
      expect(result.columns).toEqual(["a"]);
      // The target is a name Publisher wrote, case-exact.
      expect(seen[0]).toContain(`"analytics".information_schema.columns`);
      expect(seen[0]).toContain(`AS "column_name"`);
      expect(seen[0]).toContain("table_schema = 'reporting'");
      expect(seen[0]).toContain("table_name = 'daily'");
      expect(seen[0]).not.toContain("row_to_json");
   });

   it("falls back to current_schema() for an unqualified Snowflake name", async () => {
      let sql = "";
      await probeTargetColumns(
         async (s) => {
            sql = s;
            return { rows: [] };
         },
         "snowflake",
         "daily",
      );
      expect(sql).toContain("information_schema.columns");
      expect(sql).toContain("table_schema = current_schema()");
      expect(sql).toContain("table_name = 'daily'");
   });

   it("refuses an unqualified BigQuery name, which has no dataset to look in", async () => {
      const result = await probeTargetColumns(
         async () => ({ rows: [] }),
         "standardsql",
         "daily",
      );
      expect(result.columns).toEqual([]);
      expect(result.error).toContain("dataset-qualified");
   });

   it("reports an empty column list for an absent table, not a throw", async () => {
      // information_schema answers "no such table" with no rows, which is
      // exactly the seed signal.
      const result = await probeTargetColumns(
         async () => ({ rows: [] }),
         "postgres",
         "analytics.gone",
      );
      expect(result).toEqual({ columns: [], types: new Map() });
   });

   it("turns a failed probe into a reason, not an exception", async () => {
      const result = await probeTargetColumns(
         async () => {
            throw new Error("permission denied");
         },
         "postgres",
         "analytics.daily",
      );
      expect(result.columns).toEqual([]);
      expect(result.error).toContain("permission denied");
   });
});

describe("probeMaxWatermark", () => {
   it("reads the frontier over a SELECT and canonicalizes it", async () => {
      let sql = "";
      const result = await probeMaxWatermark(
         async (s) => {
            sql = s;
            return {
               rows: [{ watermark_max: new Date("2024-06-01T12:34:56Z") }],
            };
         },
         "postgres",
         "SELECT * FROM base",
         "order_date",
         "date",
      );
      expect(result.bound).toEqual({ malloyType: "date", value: "2024-06-01" });
      expect(sql).toContain(`MAX("order_date")`);
      expect(sql).toContain("FROM (\nSELECT * FROM base\n) AS __w");
      // Quoted so the read key stays exact on a case-folding dialect: Snowflake
      // returns a bare `AS watermark_max` as WATERMARK_MAX.
      expect(sql).toContain(`AS "watermark_max"`);
   });

   it("keeps a fixed-point frontier's exact text where the driver rounded it", async () => {
      let sql = "";
      const result = await probeMaxWatermark(
         async (s) => {
            sql = s;
            // node-postgres via Malloy: a BIGINT maximum as a rounded number.
            return {
               rows: [
                  {
                     watermark_max: 9007199254740992,
                     watermark_text: "9007199254740993",
                  },
               ],
            };
         },
         "snowflake",
         "SELECT * FROM base",
         "id",
         "number",
      );
      expect(result.bound).toEqual({
         malloyType: "number",
         value: "9007199254740993",
      });
      expect(sql).toContain(
         `SELECT MAX("id") AS "watermark_max", CAST(MAX("id") AS VARCHAR) AS "watermark_text"`,
      );
   });

   it("keeps every digit of a float frontier whose text the warehouse shortened", async () => {
      // Snowflake (and Postgres before 12) print a float to ~15 digits.
      const double = 0.12345678901234568;
      const result = await probeMaxWatermark(
         async () => ({
            rows: [
               { watermark_max: double, watermark_text: "0.123456789012346" },
            ],
         }),
         "snowflake",
         "SELECT * FROM base",
         "score",
         "number",
      );
      expect(result.bound).toEqual({
         malloyType: "number",
         value: String(double),
      });
      expect(Number(result.bound!.value)).toBe(double);
   });

   it("reads a float and a fixed-point frontier exactly on a real warehouse", async () => {
      const probe = (select: string, column: string) =>
         probeMaxWatermark(
            (s) => duckdb.runSQL(s) as Promise<{ rows: unknown[] }>,
            "duckdb",
            select,
            column,
            "number",
         );
      const float = await probe(
         "SELECT CAST(0.12345678901234568 AS DOUBLE) AS k " +
            "UNION ALL SELECT CAST(0.1 AS DOUBLE)",
         "k",
      );
      expect(Number(float.bound!.value)).toBe(0.12345678901234568);
      const fixed = await probe(
         "SELECT CAST('12345.67890123456789013' AS DECIMAL(38, 20)) AS k " +
            "UNION ALL SELECT CAST('1' AS DECIMAL(38, 20))",
         "k",
      );
      expect(fixed.bound!.value).toMatch(/^12345\.67890123456789013/);
      const big = await probe(
         "SELECT CAST(9007199254740993 AS BIGINT) AS k",
         "k",
      );
      expect(big.bound!.value).toBe("9007199254740993");
   });

   it("reports no bound for a NULL maximum, which is an empty input", async () => {
      const result = await probeMaxWatermark(
         async () => ({ rows: [{ watermark_max: null }] }),
         "standardsql",
         "SELECT * FROM base",
         "seq",
         "number",
      );
      expect(result).toEqual({});
   });
});

describe("compareBounds", () => {
   it("orders numbers numerically, not as text", () => {
      const a = { malloyType: "number", value: "9" };
      const b = { malloyType: "number", value: "10" };
      expect(compareBounds(a, b)).toBeLessThan(0);
   });

   it("orders numbers exactly past 2^53 and through decimals", () => {
      const n = (value: string) => ({ malloyType: "number", value });
      expect(compareBounds(n("9007199254740995"), n("9007199254740996"))).toBe(
         -1,
      );
      expect(compareBounds(n("9007199254740996"), n("9007199254740995"))).toBe(
         1,
      );
      expect(compareBounds(n("0.30000000000000001"), n("0.3"))).toBe(1);
      expect(compareBounds(n("1.50"), n("1.5"))).toBe(0);
      expect(compareBounds(n("1e3"), n("999.9"))).toBe(1);
      expect(compareBounds(n("-2"), n("-10"))).toBe(1);
   });

   it("orders fixed-width ISO text lexically", () => {
      const a = { malloyType: "timestamp", value: "2024-01-01 00:00:00" };
      const b = { malloyType: "timestamp", value: "2024-01-01 00:00:01" };
      expect(compareBounds(a, b)).toBeLessThan(0);
      expect(compareBounds(a, a)).toBe(0);
   });

   it("refuses to compare two different types", () => {
      expect(() =>
         compareBounds(
            { malloyType: "date", value: "2024-01-01" },
            { malloyType: "number", value: "1" },
         ),
      ).toThrow(/cannot compare/);
   });
});

describe("shapeMismatch", () => {
   it("ignores order but not membership", () => {
      expect(shapeMismatch(["a", "b"], ["b", "a"])).toBeUndefined();
      expect(shapeMismatch(["a", "order_date"], ["a", "ord_dt"])).toContain(
         `absent from the table: "order_date"`,
      );
      expect(shapeMismatch(["a", "order_date"], ["a", "ord_dt"])).toContain(
         `present only in the table: "ord_dt"`,
      );
   });
});

// ── The DML ───────────────────────────────────────────────────────────────

const RANGE = {
   start: { malloyType: "date", value: "2024-06-01" },
   end: { malloyType: "date", value: "2024-07-01" },
};

describe("deltaStatements: range replace", () => {
   const statements = (dialect: string) =>
      deltaStatements({
         dialect,
         quotedTablePath: `"analytics"."daily"`,
         deltaSQL: "SELECT 1",
         columns: ["order_date", "region", "revenue"],
         mergeKeys: [],
         watermarkName: "order_date",
         ...RANGE,
      });

   it("deletes exactly the half-open range and the NULL watermarks, then inserts the delta", () => {
      const [begin, del, ins, commit] = statements("postgres");
      expect(begin).toBe("BEGIN");
      expect(del).toBe(
         `DELETE FROM "analytics"."daily" WHERE ("order_date" IS NULL OR ("order_date" >= DATE '2024-06-01' AND "order_date" <= DATE '2024-07-01'))`,
      );
      expect(ins).toContain(
         `INSERT INTO "analytics"."daily" ("order_date", "region", "revenue")`,
      );
      // Named on both sides, so the table's column ORDER never has to match the
      // delta's projection order.
      expect(ins).toContain(
         `SELECT "order_date", "region", "revenue" FROM (SELECT 1) AS __s`,
      );
      expect(commit).toBe("COMMIT");
   });

   it("uses each dialect's own transaction syntax", () => {
      expect(statements("postgres")[0]).toBe("BEGIN");
      expect(statements("standardsql")[0]).toBe("BEGIN TRANSACTION");
      expect(statements("standardsql")[3]).toBe("COMMIT TRANSACTION");
   });

   it("is one script, because the two statements must commit together", () => {
      // A per-statement loop would put BEGIN and COMMIT in different sessions on
      // a pooled connection, leaving the DELETE autocommitted on its own — the
      // range emptied in a table that is already serving.
      const script = deltaScript(statements("postgres"));
      expect(script.split(";\n")).toHaveLength(4);
      expect(script.endsWith("COMMIT;")).toBe(true);
   });

   it("is ONE Snowflake Scripting block on Snowflake, not a script", () => {
      // The Snowflake driver executes exactly one statement per call, each on a
      // possibly different pooled session — a multi-statement script is refused
      // outright and a statement-per-call loop would autocommit the DELETE on
      // its own. The block is the one form that carries the transaction.
      const all = statements("snowflake");
      expect(all).toHaveLength(1);
      const [block] = all;
      expect(block.startsWith("EXECUTE IMMEDIATE $$")).toBe(true);
      expect(block).toContain("BEGIN TRANSACTION;");
      expect(block).toContain(
         `DELETE FROM "analytics"."daily" WHERE ("order_date" IS NULL OR ("order_date" >= DATE '2024-06-01' AND "order_date" <= DATE '2024-07-01'));`,
      );
      expect(block).toContain(
         `INSERT INTO "analytics"."daily" ("order_date", "region", "revenue") SELECT "order_date", "region", "revenue" FROM (SELECT 1) AS __s;`,
      );
      expect(block).toContain("COMMIT;");
      // The rollback lives INSIDE the statement: a separate ROLLBACK call would
      // go to whichever pooled session the driver picks next, not the one
      // holding the open transaction.
      expect(block).toContain("EXCEPTION");
      expect(block).toContain("ROLLBACK;");
      expect(block).toContain("RAISE;");
   });

   it("refuses delta SQL containing the block's own $$ delimiter", () => {
      // Loud, not escaped: the throw lands in planSourceRefresh's catch and the
      // source seeds. No Malloy-generated SQL contains $$ (string literals are
      // backslash-escaped on Snowflake), so this only fires on something that
      // is not the SQL we meant to run anyway.
      expect(() => snowflakeScriptingBlock(["SELECT '$$'"])).toThrow(
         "Snowflake Scripting block",
      );
   });
});

describe("deltaStatements: merge", () => {
   const merge = (
      columns: string[],
      mergeKeys: string[],
      scopeColumns: string[] = [],
      dialect = "postgres",
   ) =>
      deltaStatements({
         dialect,
         quotedTablePath: `"daily"`,
         deltaSQL: "SELECT 1",
         columns,
         mergeKeys,
         scopeColumns,
         watermarkName: "order_date",
         ...RANGE,
      });

   // The scope is the highest-severity behaviour here: without it the MERGE
   // matches a row belonging to another caller and UPDATES it. These assert the
   // emitted text, so they hold without a live warehouse.
   // DuckDB as well as Postgres: Postgres refuses the unscoped match ("MERGE
   // command cannot affect row a second time"), DuckDB applies it and silently
   // rewrites the other caller's row, so on DuckDB the scope is the only guard.
   describe.each(["postgres", "duckdb"])("caller scope (%s)", (dialect) => {
      it("carries the stripped terms' columns into the match", () => {
         const [sql] = merge(
            ["order_id", "org_id", "revenue"],
            ["order_id"],
            ["org_id"],
            dialect,
         );
         expect(sql).toContain(
            `ON (__t."order_id" = __s."order_id" OR (__t."order_id" IS NULL AND __s."order_id" IS NULL)) AND (__t."org_id" = __s."org_id" OR (__t."org_id" IS NULL AND __s."org_id" IS NULL))`,
         );
         // The guard's window counts an identity per caller, not per key.
         expect(sql).toContain(`PARTITION BY "order_id", "org_id"`);
      });

      it("leaves the match untouched when there is no scope", () => {
         // Every source that is not caller-scoped, which is most of them: the
         // emitted merge must be byte-identical to the one before scoping existed.
         const [scoped] = merge(
            ["order_id", "revenue"],
            ["order_id"],
            [],
            dialect,
         );
         const [plain] = merge(
            ["order_id", "revenue"],
            ["order_id"],
            undefined,
            dialect,
         );
         expect(scoped).toBe(plain);
         expect(scoped).not.toContain("AND (__t.");
      });

      it("does not repeat a scope column that is already a merge key", () => {
         const [sql] = merge(
            ["order_id", "org_id", "revenue"],
            ["order_id", "org_id"],
            ["org_id"],
            dialect,
         );
         expect(sql.match(/__t\."org_id" = __s\."org_id"/g)).toHaveLength(1);
      });
   });

   it("is a single statement: MERGE is atomic on its own", () => {
      expect(merge(["order_id", "revenue"], ["order_id"])).toHaveLength(1);
   });

   it("matches on the declared identity, NULL-safely", () => {
      // SQL equality is not NULL-safe, so a NULL identity value would fail to
      // match its own copy and the row would be INSERTED again on every run.
      const [sql] = merge(["order_id", "revenue"], ["order_id"]);
      expect(sql).toContain(
         `ON (__t."order_id" = __s."order_id" OR (__t."order_id" IS NULL AND __s."order_id" IS NULL))`,
      );
   });

   it("updates every non-key column and inserts the whole row", () => {
      const [sql] = merge(["order_id", "region", "revenue"], ["order_id"]);
      expect(sql).toContain(
         `WHEN MATCHED THEN UPDATE SET "region" = __s."region", "revenue" = __s."revenue"`,
      );
      expect(sql).toContain(
         `WHEN NOT MATCHED THEN INSERT ("order_id", "region", "revenue") VALUES (__s."order_id", __s."region", __s."revenue")`,
      );
      // The identity columns are never SET: the ON clause already proved them
      // equal, so writing them back is work with no effect.
      expect(sql).not.toContain(`SET "order_id"`);
   });

   it("omits WHEN MATCHED when every column is an identity column", () => {
      // An empty SET list is a syntax error, and a matched row is already
      // identical to its replacement — so there is nothing to update.
      const [sql] = merge(["a", "b"], ["a", "b"]);
      expect(sql).not.toContain("WHEN MATCHED");
      expect(sql).toContain("WHEN NOT MATCHED THEN INSERT");
   });

   it("does not delete the range: a merge is the strategy that need not", () => {
      const [sql] = merge(["order_id", "revenue"], ["order_id"]);
      expect(sql).not.toContain("DELETE");
   });

   it("stays a bare MERGE on Snowflake: one statement needs no block", () => {
      const [sql] = deltaStatements({
         dialect: "snowflake",
         quotedTablePath: `"daily"`,
         deltaSQL: "SELECT 1",
         columns: ["order_id", "revenue"],
         mergeKeys: ["order_id"],
         watermarkName: "order_date",
         ...RANGE,
      });
      expect(sql.startsWith("MERGE INTO")).toBe(true);
      expect(sql).not.toContain("EXECUTE IMMEDIATE");
   });
});

// ── The dispatch ──────────────────────────────────────────────────────────

const LINEAGE = {
   physicalTableName: "analytics.daily",
   connectionName: "wh",
   sourceEntityId: "sid",
   watermarkName: "order_date",
   watermarkType: "date",
   mergeKeys: [] as string[],
   scopeColumns: [],
   strategy: "range_replace" as const,
};

const LEDGER = {
   environmentId: "env",
   packageName: "pkg",
   sourceEntityId: "sid",
   coveredThroughValue: "2024-06-01",
   coveredThroughType: "date",
   watermarkDimension: "order_date",
   mergeKeyDimensions: [] as string[],
   derivedStrategy: "range_replace" as const,
   physicalTableName: "analytics.daily",
   connectionName: "wh",
   addressScheme: "publisher-stored/1",
   advancedByMaterializationId: "run-1",
   advancedAt: new Date("2024-06-01T00:00:00Z"),
   createdAt: new Date("2024-05-01T00:00:00Z"),
};

describe("ledgerLineageMismatch", () => {
   it("accepts a boundary that describes the same thing", () => {
      expect(ledgerLineageMismatch(LEDGER, LINEAGE)).toBeUndefined();
   });

   it("reports a renamed table under its OWN reason code", () => {
      // Distinct from lineage_changed because the cause and the remedy differ: a
      // host assigning a generational physical name per run re-seeds forever, and
      // that has to be tellable from an author changing the model.
      expect(
         ledgerLineageMismatch(
            { ...LEDGER, physicalTableName: "analytics.other" },
            LINEAGE,
         ),
      ).toEqual({
         reasonCode: "table_renamed",
         reason: expect.stringContaining(
            "analytics.other",
         ) as unknown as string,
      });
   });

   it("rejects a boundary measured over different build SQL", () => {
      // Load-bearing since the ledger stopped being keyed on the content address:
      // a standalone publisher's table names carry no content token, so an edited
      // model keeps its table name and the read HITS. Without this check the
      // delta would be applied to a table its own definition no longer describes.
      const mismatch = ledgerLineageMismatch(
         { ...LEDGER, sourceEntityId: "sid-before-the-edit" },
         LINEAGE,
      );
      expect(mismatch?.reasonCode).toBe("lineage_changed");
      expect(mismatch?.reason).toContain("content address");
   });

   it("names a boundary recorded before the text address address_scheme_changed", () => {
      const { addressScheme: _scheme, ...before } = LEDGER;
      const mismatch = ledgerLineageMismatch(
         { ...before, sourceEntityId: "sid-under-0.27" },
         LINEAGE,
      );
      expect(mismatch?.reasonCode).toBe("address_scheme_changed");
      expect(mismatch?.reason).toContain("publisher-stored/1");
      // At the source's own address it is no mismatch, whatever it carries.
      expect(ledgerLineageMismatch(before, LINEAGE)).toBeUndefined();
   });

   it("rejects a boundary advanced on another connection", () => {
      const mismatch = ledgerLineageMismatch(
         { ...LEDGER, connectionName: "other" },
         LINEAGE,
      );
      expect(mismatch?.reasonCode).toBe("lineage_changed");
      expect(mismatch?.reason).toContain("connection");
   });

   it("rejects a changed watermark, type or strategy", () => {
      expect(
         ledgerLineageMismatch({ ...LEDGER, watermarkDimension: "ts" }, LINEAGE)
            ?.reason,
      ).toContain("different column");
      expect(
         ledgerLineageMismatch(
            { ...LEDGER, coveredThroughType: "timestamp" },
            LINEAGE,
         )?.reason,
      ).toContain("type changed");
      expect(
         ledgerLineageMismatch({ ...LEDGER, derivedStrategy: "merge" }, LINEAGE)
            ?.reason,
      ).toContain("strategy changed");
   });

   it("rejects any change to merge_key=, including a reorder", () => {
      // Order-sensitive because a NARROWED identity has to force a rebuild: rows
      // the old key set kept apart would collide under the new one.
      expect(
         ledgerLineageMismatch(
            { ...LEDGER, mergeKeyDimensions: ["a"] },
            LINEAGE,
         )?.reason,
      ).toContain("merge_key=");
      expect(
         ledgerLineageMismatch(
            { ...LEDGER, mergeKeyDimensions: ["a", "b"] },
            { ...LINEAGE, mergeKeys: ["b", "a"] },
         )?.reason,
      ).toContain("merge_key=");
   });

   it("reports every non-rename mismatch as lineage_changed", () => {
      for (const entry of [
         { ...LEDGER, connectionName: "other" },
         { ...LEDGER, watermarkDimension: "ts" },
         { ...LEDGER, coveredThroughType: "timestamp" },
         { ...LEDGER, derivedStrategy: "merge" as const },
         { ...LEDGER, mergeKeyDimensions: ["a"] },
      ]) {
         expect(ledgerLineageMismatch(entry, LINEAGE)?.reasonCode).toBe(
            "lineage_changed",
         );
      }
   });
});

describe("planIncrementalStep", () => {
   // Its cap on a date mark (twelve hours back) is 2024-07-01.
   const NOW = new Date("2024-07-02T00:00:00Z");

   /** A runner that answers each probe by matching on the SQL it receives. */
   function fakeRunner(
      answers: {
         columns?: string[];
         nonEmpty?: boolean;
         maxWatermark?: unknown;
         /** Each stored column's type, as the catalog spells it. */
         storedTypes?: string[];
         /** Each delta column's type (`pg_typeof`), or a failed read. */
         deltaTypes?: string[] | "fails";
      } = {},
   ): { runner: SqlRunner; seen: string[] } {
      const seen: string[] = [];
      const runner: SqlRunner = async (sql) => {
         seen.push(sql);
         if (
            sql.includes("INFORMATION_SCHEMA") ||
            sql.includes("information_schema")
         ) {
            return {
               rows: (
                  answers.columns ?? ["order_date", "region", "revenue"]
               ).map((c, i) => ({
                  column_name: c,
                  ...(answers.storedTypes
                     ? { column_type: answers.storedTypes[i] }
                     : {}),
               })),
            };
         }
         if (sql.includes("pg_typeof")) {
            if (answers.deltaTypes === "fails") {
               throw new Error("permission denied for table base");
            }
            return {
               rows: [
                  Object.fromEntries(
                     (answers.deltaTypes ?? []).map((t, i) => [`t${i}`, t]),
                  ),
               ],
            };
         }
         if (sql.includes("LIMIT 1")) {
            return { rows: answers.nonEmpty === false ? [] : [{ present: 1 }] };
         }
         if (sql.includes("watermark_max")) {
            // The table's newest value at or below the boundary (none), or
            // the source's newest value, the new mark.
            const value = / <= /.test(sql)
               ? null
               : "maxWatermark" in answers
                 ? answers.maxWatermark
                 : "2024-07-01";
            return { rows: [{ watermark_max: value }] };
         }
         throw new Error(`unexpected probe: ${sql}`);
      };
      return { runner, seen };
   }

   const plan = (
      overrides: Partial<Parameters<typeof planIncrementalStep>[0]> = {},
      answers?: Parameters<typeof fakeRunner>[0],
   ) => {
      const { runner } = fakeRunner(answers);
      return planIncrementalStep({
         target: warehouseDeltaTarget({
            dialect: "postgres",
            runner,
            quotedTablePath: `"analytics"."daily"`,
            lineage: LINEAGE,
            sourceSQL: "SELECT * FROM base",
         }),
         lineage: LINEAGE,
         ledgerEntry: LEDGER,
         forceRefresh: false,
         now: NOW,
         columns: ["order_date", "region", "revenue"],
         ...overrides,
      });
   };

   describe("a source column widened after the build", () => {
      const STORED = ["date", "text", "integer"];
      it("rebuilds when the delta's type is wider than the stored column's", async () => {
         const step = await plan(
            {},
            { storedTypes: STORED, deltaTypes: ["date", "text", "bigint"] },
         );
         expect(step).toMatchObject({
            mode: "seed",
            reasonCode: "shape_mismatch",
         });
         if (step.mode !== "seed") return;
         expect(step.reason).toContain('"revenue" (integer → bigint)');
      });

      it("deltas when the types are unchanged, however the catalog spells them", async () => {
         for (const types of [
            ["date", "text", "integer"],
            ["DATE", "Text", "INTEGER"],
         ]) {
            const step = await plan(
               {},
               { storedTypes: STORED, deltaTypes: types },
            );
            expect(step.mode).toBe("delta");
         }
      });

      it("rebuilds when a type is narrower or another type altogether, as an extract's delta does", async () => {
         for (const [types, changed] of [
            [["date", "text", "smallint"], '"revenue" (integer → smallint)'],
            [["date", "date", "integer"], '"region" (text → date)'],
         ] as const) {
            const step = await plan(
               {},
               { storedTypes: STORED, deltaTypes: [...types] },
            );
            expect(step).toMatchObject({
               mode: "seed",
               reasonCode: "shape_mismatch",
            });
            if (step.mode !== "seed") return;
            expect(step.reason).toBe(
               `the delta's column types differ from the table's: ${changed} (stored → source). A delta would change its values to fit, so the table is rebuilt at the source's types`,
            );
         }
      });

      it("leaves a catalog spelling that names no one type to the delta", async () => {
         const step = await plan(
            {},
            {
               storedTypes: ["date", "USER-DEFINED", "ARRAY"],
               deltaTypes: ["date", "mood", "integer[]"],
            },
         );
         expect(step.mode).toBe("delta");
      });

      it("rebuilds when the delta's types cannot be read", async () => {
         const step = await plan(
            {},
            { storedTypes: STORED, deltaTypes: "fails" },
         );
         expect(step).toMatchObject({
            mode: "seed",
            reasonCode: "shape_mismatch",
         });
      });

      it("reads the delta's types with no row: pg_typeof over an empty read", async () => {
         const { runner, seen } = fakeRunner({
            storedTypes: STORED,
            deltaTypes: STORED,
         });
         await planIncrementalStep({
            target: warehouseDeltaTarget({
               dialect: "postgres",
               runner,
               quotedTablePath: `"analytics"."daily"`,
               lineage: LINEAGE,
               sourceSQL: "SELECT * FROM base",
            }),
            lineage: LINEAGE,
            ledgerEntry: LEDGER,
            forceRefresh: false,
            now: NOW,
            columns: ["order_date", "region", "revenue"],
         });
         const read = seen.find((q) => q.includes("pg_typeof"));
         expect(read).toContain("LIMIT 0");
         expect(read).toContain('pg_typeof(__q."revenue")) AS t2');
      });
   });

   it("applies a delta from covered_through through the source's newest value, for a date watermark", async () => {
      const step = await plan();
      expect(step.mode).toBe("delta");
      if (step.mode !== "delta") return;
      expect(step.start.value).toBe("2024-06-01");
      // The run's own snapshot, so a time watermark needs no warehouse probe for
      // its frontier.
      expect(step.end.value).toBe("2024-07-01");
      expect(step.coveredThrough).toEqual(step.end);
      const script = step.statements.join(";\n");
      expect(script).toContain("DELETE FROM");
      expect(script).toContain("INSERT INTO");
      // The delta filters the source's OWN build SQL at the planned range.
      expect(script).toContain("FROM (\nSELECT * FROM base\n)");
      expect(script).toContain("2024-06-01");
      expect(script).toContain("2024-07-01");
   });

   describe("for an extension over its parent's table (upstream)", () => {
      it("starts no later than the parent's delta start", async () => {
         const step = await plan({
            upstream: {
               startAtMost: { malloyType: "date", value: "2024-05-20" },
            },
         });
         expect(step.mode).toBe("delta");
         if (step.mode !== "delta") return;
         expect(step.start.value).toBe("2024-05-20");
         expect(step.end.value).toBe("2024-07-01");
         // A later parent start leaves its own lower bound.
         const later = await plan({
            upstream: {
               startAtMost: { malloyType: "date", value: "2024-06-15" },
            },
         });
         expect(later.mode === "delta" && later.start.value).toBe("2024-06-01");
      });

      it("reads through its own frontier, and records no more than the parent's coverage", async () => {
         const step = await plan({
            upstream: {
               endAtMost: { malloyType: "date", value: "2024-06-20" },
            },
         });
         expect(step.mode).toBe("delta");
         if (step.mode !== "delta") return;
         expect(step.end.value).toBe("2024-07-01");
         expect(step.coveredThrough.value).toBe("2024-06-20");
      });

      it("seeds with the run's reason, before any probe", async () => {
         const { runner, seen } = fakeRunner();
         const step = await planIncrementalStep({
            target: warehouseDeltaTarget({
               dialect: "postgres",
               runner,
               quotedTablePath: `"analytics"."daily"`,
               lineage: LINEAGE,
               sourceSQL: "SELECT * FROM base",
            }),
            lineage: LINEAGE,
            ledgerEntry: LEDGER,
            forceRefresh: false,
            now: NOW,
            columns: ["order_date", "region", "revenue"],
            upstream: {
               reseed: {
                  reasonCode: "upstream_generation_skipped",
                  reason: "missed one",
               },
            },
         });
         expect(step).toEqual({
            mode: "seed",
            reasonCode: "upstream_generation_skipped",
            reason: "missed one",
         });
         expect(seen).toEqual([]);
      });
   });

   it("seeds on forceRefresh, before touching the warehouse", async () => {
      const { runner, seen } = fakeRunner();
      const step = await planIncrementalStep({
         target: warehouseDeltaTarget({
            dialect: "postgres",
            runner,
            quotedTablePath: `"analytics"."daily"`,
            lineage: LINEAGE,
            sourceSQL: "SELECT * FROM base",
         }),
         lineage: LINEAGE,
         ledgerEntry: LEDGER,
         forceRefresh: true,
         now: NOW,
         columns: ["order_date", "region", "revenue"],
      });
      expect(step.mode).toBe("seed");
      expect(seen).toEqual([]);
   });

   it("seeds when no boundary is recorded", async () => {
      const step = await plan({ ledgerEntry: null });
      expect(step.mode).toBe("seed");
      if (step.mode !== "seed") return;
      expect(step.reasonCode).toBe("no_boundary");
      expect(step.reason).toContain("no covered_through boundary");
   });

   it("seeds when the recorded boundary describes another table", async () => {
      const step = await plan({
         ledgerEntry: { ...LEDGER, physicalTableName: "analytics.older" },
      });
      expect(step.mode).toBe("seed");
   });

   it("seeds when the target cannot be described", async () => {
      const step = await plan({}, { columns: [] });
      expect(step.mode).toBe("seed");
      if (step.mode !== "seed") return;
      expect(step.reason).toContain("could not be described");
   });

   it("seeds when the target is empty but a boundary claims coverage", async () => {
      // Someone truncated the table; a delta would rebuild only the tail and the
      // history would be silently gone.
      const step = await plan({}, { nonEmpty: false });
      expect(step.mode).toBe("seed");
      if (step.mode !== "seed") return;
      expect(step.reason).toContain("removed outside this ledger");
   });

   it("seeds when the delta's shape does not match the table's", async () => {
      const step = await plan({
         // What a `rename:` on a table-backed source produces: the source's
         // schema names the logical column, the table holds the physical one.
         columns: ["order_date", "region", "revenue_total"],
      });
      expect(step.mode).toBe("seed");
      if (step.mode !== "seed") return;
      expect(step.reasonCode).toBe("shape_mismatch");
      expect(step.reason).toContain(`absent from the table: "revenue_total"`);
   });

   it("seeds rather than silently downgrading a merge on Postgres 14", async () => {
      // merge_key= asks for the stronger guarantee; range replace is not a
      // substitute for it.
      const step = await plan({
         lineage: { ...LINEAGE, strategy: "merge", mergeKeys: ["order_id"] },
         ledgerEntry: {
            ...LEDGER,
            derivedStrategy: "merge",
            mergeKeyDimensions: ["order_id"],
         },
         postgresVersionNum: 140009,
      });
      expect(step.mode).toBe("seed");
      if (step.mode !== "seed") return;
      expect(step.reason).toContain("Postgres 15");
   });

   it("skips when the source's newest watermark is below where the range starts", async () => {
      const step = await plan(
         { ledgerEntry: { ...LEDGER, coveredThroughValue: "2024-07-01" } },
         { maxWatermark: "2024-06-30" },
      );
      expect(step.mode).toBe("skip");
      if (step.mode !== "skip") return;
      expect(step.reasonCode).toBe("not_advanced");
      expect(step.reason).toContain("has not reached");
   });

   it("reads the frontier from the SOURCE for a number watermark", async () => {
      const numeric = {
         ...LINEAGE,
         watermarkName: "seq",
         watermarkType: "number",
      };
      const { runner, seen } = fakeRunner({
         columns: ["seq", "region"],
         maxWatermark: 500,
      });
      const step = await planIncrementalStep({
         target: warehouseDeltaTarget({
            dialect: "postgres",
            runner,
            quotedTablePath: `"analytics"."daily"`,
            lineage: numeric,
            sourceSQL: "SELECT * FROM base",
         }),
         lineage: numeric,
         ledgerEntry: {
            ...LEDGER,
            coveredThroughValue: "100",
            coveredThroughType: "number",
            watermarkDimension: "seq",
         },
         forceRefresh: false,
         now: NOW,
         columns: ["seq", "region"],
      });
      expect(step.mode).toBe("delta");
      if (step.mode !== "delta") return;
      expect(step.end).toEqual({ malloyType: "number", value: "500" });
      // The frontier probe runs over the SOURCE query, not the target: the
      // target by definition stops at the last boundary.
      expect(
         seen.some((s) => s.includes("FROM (\nSELECT * FROM base\n) AS __w")),
      ).toBe(true);
   });

   it("skips a number watermark whose frontier is unreadable, rather than guessing", async () => {
      const step = await plan(
         {
            lineage: {
               ...LINEAGE,
               watermarkName: "seq",
               watermarkType: "number",
            },
            ledgerEntry: {
               ...LEDGER,
               coveredThroughValue: "100",
               coveredThroughType: "number",
               watermarkDimension: "seq",
            },
         },
         { columns: ["seq", "region"], maxWatermark: null },
      );
      expect(step.mode).toBe("skip");
   });
});

describe("seedCoveredThrough", () => {
   const runner =
      (max: unknown): SqlRunner =>
      async (sql) => {
         if (!sql.includes("watermark_max"))
            throw new Error(`unexpected: ${sql}`);
         return { rows: [{ watermark_max: max }] };
      };

   // Its cap on a date mark (twelve hours back) is 2024-07-01.
   const NOW = new Date("2024-07-02T00:00:00Z");

   it("records the table's max for a time watermark, no later than its cap", async () => {
      // The table's newest value is the mark its seed read through; the next
      // delta reads from it. A future-dated row moves no mark.
      const seed = (max: string) =>
         seedCoveredThrough(
            runner(max),
            "postgres",
            LINEAGE,
            `"analytics"."daily"`,
            NOW,
         );
      expect((await seed("2024-06-20")).bound).toEqual({
         malloyType: "date",
         value: "2024-06-20",
      });
      expect((await seed("2025-01-01")).bound).toEqual({
         malloyType: "date",
         value: "2024-07-01",
      });
   });

   it("records the table's max for a number watermark", async () => {
      const result = await seedCoveredThrough(
         runner(42),
         "postgres",
         { ...LINEAGE, watermarkName: "seq", watermarkType: "number" },
         `"analytics"."daily"`,
         NOW,
      );
      expect(result.bound).toEqual({ malloyType: "number", value: "42" });
   });

   it("records nothing after seeding an empty source", async () => {
      // A boundary set from an empty seed would exclude every historical row
      // that arrives afterwards, since they would all land below it. Recording
      // nothing leaves the next run to seed again, which is cheap for a table
      // that has no rows.
      const result = await seedCoveredThrough(
         runner(null),
         "postgres",
         LINEAGE,
         `"analytics"."daily"`,
         NOW,
      );
      expect(result.bound).toBeUndefined();
   });
});

describe("a merge whose source repeats a key", () => {
   const merge = (dialect: string) =>
      deltaStatements({
         dialect,
         quotedTablePath: "tgt",
         deltaSQL: "SELECT * FROM src",
         columns: ["id", "amount"],
         mergeKeys: ["id"],
         watermarkName: "updated_at",
         start: { malloyType: "date", value: "2024-06-01" },
         end: { malloyType: "date", value: "2024-07-01" },
      })[0];

   it("is guarded on Postgres and DuckDB, where the guard's failure is executed", () => {
      for (const dialect of ["postgres", "duckdb"]) {
         expect(merge(dialect)).toContain("__merge_key_rows > 1");
      }
   });

   it("is guarded on BigQuery with ERROR() in the CASE branch, its runtime error", () => {
      expect(merge("standardsql")).toContain(
         "USING (SELECT * FROM (SELECT __g.*, COUNT(*) OVER (PARTITION BY `id`) " +
            "AS __merge_key_rows FROM (SELECT * FROM src) AS __g) AS __k " +
            "WHERE (CASE WHEN `id` IS NULL THEN " +
            "ERROR('__merge_key_null') END) IS NULL AND " +
            "(CASE WHEN __merge_key_rows > 1 AND NOT (`id` IS NULL) THEN " +
            "ERROR('__merge_key_guard') END) IS NULL) AS __s",
      );
   });

   it("is merged unguarded on Snowflake, which has no runtime error function, and probed after", () => {
      expect(merge("snowflake")).toContain("USING (SELECT * FROM src) AS __s");
      expect(mergeGuardedInStatement("snowflake")).toBe(false);
      for (const dialect of ["postgres", "duckdb", "standardsql"]) {
         expect(mergeGuardedInStatement(dialect)).toBe(true);
      }
   });

   // Verified by message match only: neither engine runs in these tests. The
   // messages are as each engine documents and raises them.
   it.each([
      [
         "BigQuery",
         "UPDATE/MERGE must match at most one source row for each target row",
      ],
      [
         "Snowflake (ERROR_ON_NONDETERMINISTIC_MERGE)",
         "100090 (42P18): Duplicate row detected during DML action\nRow Values: [1, 10]",
      ],
      [
         "BigQuery's ERROR() in the guard",
         "Error: __merge_key_guard; reason: invalidQuery, message: __merge_key_guard",
      ],
      [
         "Postgres, past the guard",
         "MERGE command cannot affect row a second time",
      ],
      [
         "the guard",
         'invalid input syntax for type integer: "__merge_key_guard"',
      ],
   ])("reads %s's refusal as a repeated key", (_engine, message) => {
      expect(isMergeKeyGuardFailure(new Error(message))).toBe(true);
   });

   it("reads any other failure as itself", () => {
      for (const message of [
         "permission denied for table tgt",
         "Duplicate column name",
         "Query exceeded resource limits",
      ]) {
         expect(isMergeKeyGuardFailure(new Error(message))).toBe(false);
      }
   });
});

describe("a merge whose delta holds a NULL merge key", () => {
   const merge = (dialect: string, deltaSQL: string, table = "tgt") =>
      deltaStatements({
         dialect,
         quotedTablePath: table,
         deltaSQL,
         columns: ["id", "amount"],
         mergeKeys: ["id"],
         watermarkName: "updated_at",
         start: { malloyType: "date", value: "2024-06-01" },
         end: { malloyType: "date", value: "2024-07-01" },
      });

   it("fails and writes nothing on DuckDB, where a NULL key would otherwise merge null-safely", async () => {
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE null_key_tgt AS SELECT * FROM (VALUES (NULL::INTEGER, 1), (1, 1)) t(id, amount)",
      );
      const delta =
         "SELECT * FROM (VALUES (NULL::INTEGER, 5), (2, 2)) t(id, amount)";
      const failed = await duckdb
         .runSQL(deltaScript(merge("duckdb", delta, "null_key_tgt")))
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      await duckdb.runSQL("ROLLBACK").catch(() => undefined);
      expect(isMergeKeyNullFailure(failed)).toBe(true);
      // Not read as a repeated key, which would rebuild the table in full.
      expect(isMergeKeyGuardFailure(failed)).toBe(false);
      const rows = await duckdb.runSQL(
         "SELECT id, amount FROM null_key_tgt ORDER BY id NULLS FIRST",
      );
      expect(rows.rows).toEqual([
         { id: null, amount: 1 },
         { id: 1, amount: 1 },
      ]);
   });

   it("reads the delta for a NULL key before merging on Snowflake, which has no guard, and nowhere else", () => {
      expect(
         mergeKeyNullProbeSql("snowflake", "SELECT * FROM src", ["id"]),
      ).toContain('FROM (SELECT * FROM src) AS __n WHERE "id" IS NULL LIMIT 1');
      for (const dialect of ["postgres", "duckdb", "standardsql"]) {
         expect(
            mergeKeyNullProbeSql(dialect, "SELECT * FROM src", ["id"]),
         ).toBe(undefined);
      }
      expect(mergeKeyNullProbeSql("snowflake", "SELECT * FROM src", [])).toBe(
         undefined,
      );
   });
});
