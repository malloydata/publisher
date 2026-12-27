// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// DuckDB 2.0 gives an untyped NULL and a Parquet file's UTC nanoseconds types
// of their own, which a DuckLake catalog of format 1.0 (every one a DuckDB 1.x
// server made) refuses. Each way Publisher writes a table stores the type
// DuckDB 1.5.5 wrote, on real catalogs of both formats.
import type { PersistSource } from "@malloydata/malloy";
import { afterEach, describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import {
   catalogFormatRefusal,
   UnsupportedCatalogFormatError,
} from "../../errors";
import {
   createEmptyTable,
   mergeIntoTable,
   writeTableAs,
} from "../admin/storage_table_load";
import { changedColumns, widenedColumns } from "./domain/lossless_widening";
import { ducklakeColumnType, selectAsStored } from "./ducklake_column_types";
import { untypedAs } from "./domain/ducklake_type";
import { DatabaseTier } from "./run/database_build_strategy";
import { warehouseDeltaTarget } from "./run/incremental_apply";
import {
   ducklakeSelect,
   inTransaction,
   IsolatedSessionConnection,
} from "./run/materialization_build_session";
import type { DatabaseBuildRequest } from "./run/tier";

/** What DuckDB 1.5.5 named the type of each input. */
const INPUTS: [name: string, sql: string, type: string][] = [
   ["n", "NULL", "INTEGER"],
   ["l", "[]", "INTEGER[]"],
   ["ln", "[NULL]", "INTEGER[]"],
   ["ll", "[[]]", "INTEGER[][]"],
   ["s", "{'x': NULL, 'y': 1}", "STRUCT(x INTEGER, y INTEGER)"],
   ["sl", "{'x': []}", "STRUCT(x INTEGER[])"],
   ["ls", "[{'NULL': NULL}]", 'STRUCT("NULL" INTEGER)[]'],
   ["m", "MAP {'k': NULL}", "MAP(VARCHAR, INTEGER)"],
   ["em", "MAP {}", "MAP(INTEGER, INTEGER)"],
   ["v", "NULL::VARCHAR", "VARCHAR"],
];

/** A nanosecond past the microsecond, before and after 1970. */
const NS = "'2023-11-14 22:13:20.123456999+00'::TIMESTAMPTZ_NS";
const OLD_NS = "'1969-12-31 23:59:59.999998999+00'::TIMESTAMPTZ_NS";
const ZONED = "TIMESTAMP WITH TIME ZONE";

type Rows = { rows: Record<string, unknown>[] };

let open: { conn: IsolatedSessionConnection; dir: string } | undefined;

afterEach(async () => {
   if (!open) return;
   await open.conn.close();
   rmSync(open.dir, { recursive: true, force: true });
   open = undefined;
});

async function lake(format: string) {
   const dir = mkdtempSync(join(tmpdir(), "ducklake-column-types-"));
   const conn = new IsolatedSessionConnection(
      "ducklake_column_types",
      join(dir, "host.duckdb"),
   );
   open = { conn, dir };
   await conn.runSQL("INSTALL ducklake");
   await conn.runSQL("LOAD ducklake");
   await conn.runSQL("SET TimeZone = 'UTC'");
   await conn.runSQL(
      `ATTACH 'ducklake:${join(dir, "catalog.ducklake")}' AS lake ` +
         `(DATA_PATH '${join(dir, "data")}/', DATA_INLINING_ROW_LIMIT 0, DUCKLAKE_VERSION '${format}')`,
   );
   const rows = async (sql: string) =>
      ((await conn.runSQL(sql, { rowLimit: 100 })) as unknown as Rows).rows;
   const types = async (relation: string) =>
      Object.fromEntries(
         (await rows(`DESCRIBE ${relation}`)).map((r) => [
            String(r.column_name),
            String(r.column_type),
         ]),
      );
   return { conn, dir, rows, types };
}

function request(
   connection: IsolatedSessionConnection,
   buildSQL: string,
): DatabaseBuildRequest {
   return {
      persistSource: {
         name: "t",
         connectionName: "duckdb",
         dialectName: "duckdb",
      } as unknown as PersistSource,
      instruction: {
         sourceEntityId: "00000000-0000-0000-0000-000000000001",
         physicalTableName: "lake.main.t",
      },
      connection,
      manifest: { update: () => {} },
      buildSQL,
      runOptions: {},
      upstreamReuse: {},
   } as unknown as DatabaseBuildRequest;
}

const load = (objects: string[]) => ({
   destinationName: "lake",
   destinationConnection: { name: "lake", type: "ducklake" as const },
   schemaName: "main",
   tableName: "t",
   mode: "merge" as const,
   key: ["id"],
   objects,
   record: { id: "1", table: "main.t", requestDigest: "d" },
   assertLockHeld: async () => undefined,
});

const put = {
   destinationName: "lake",
   schemaName: "main",
   tableName: "t",
   mode: "create" as const,
   record: {
      publisherTable: 1 as const,
      kind: "copy" as const,
      requestDigest: "d",
      created: true,
   },
   assertLockHeld: async () => undefined,
};

describe("the type names", () => {
   it("changes a type, never a field that is named like one", () => {
      expect(
         ducklakeColumnType(
            'STRUCT("NULL" VARCHAR, "TIMESTAMPTZ_NS" INTEGER)',
            "INTEGER",
         ),
      ).toBe('STRUCT("NULL" VARCHAR, "TIMESTAMPTZ_NS" INTEGER)');
      expect(
         ducklakeColumnType(
            'STRUCT("NULL" "NULL", t TIMESTAMPTZ_NS)[]',
            "JSON",
         ),
      ).toBe(`STRUCT("NULL" JSON, "t" ${ZONED})[]`);
   });

   it("leaves a type it does not parse, and a SELECT with nothing to change, as they are", () => {
      expect(ducklakeColumnType('TUPLE("NULL", INTEGER)', "INTEGER")).toBe(
         'TUPLE("NULL", INTEGER)',
      );
      expect(
         selectAsStored("SELECT 1 AS a", [{ name: "a", type: "INTEGER" }]),
      ).toBe("SELECT 1 AS a");
   });

   it("stores an untyped column as JSON when the query reads a JSON file", () => {
      for (const sql of [
         "SELECT * FROM 'a.json'",
         'SELECT * FROM "data/a.ndjson.gz"',
         "SELECT * FROM 'https://h/a.json?sig=1&e=2'",
         "SELECT * FROM read_json_auto(['a'])",
         "SELECT * FROM read_ndjson('x')",
      ]) {
         expect(untypedAs(sql)).toBe("JSON");
      }
      for (const sql of [
         "SELECT NULL",
         "SELECT * FROM 'a.parquet'",
         "SELECT json",
      ]) {
         expect(untypedAs(sql)).toBe("INTEGER");
      }
   });

   it("words DuckLake's refusal without its advice to migrate", () => {
      const refusal = catalogFormatRefusal(
         new Error(
            "Invalid Input Error: DuckLake 1.0 does not support the TIMESTAMPTZ_NS type - attach with AUTOMATIC_MIGRATION set to TRUE to migrate the catalog to a newer version",
         ),
      );
      expect(refusal).toBeInstanceOf(UnsupportedCatalogFormatError);
      expect(refusal!.message).toBe(
         "The DuckLake catalog is format 1.0, which does not support the TIMESTAMPTZ_NS type, so nothing was written. Cast the TIMESTAMPTZ_NS column to a type the catalog holds. An existing catalog keeps its format: `ducklake.newCatalogFormat` sets that of a new one only.",
      );
      expect(catalogFormatRefusal(new Error("IO Error: x"))).toBeUndefined();
   });

   it("are read from a long text in time in proportion to it", () => {
      // Quadratic, each of these takes tens of seconds.
      const started = performance.now();
      expect(
         catalogFormatRefusal(
            new Error("DuckLake 1.0 does not support x ".repeat(65_536)),
         ),
      ).toBeUndefined();
      expect(untypedAs(".json?x=1".repeat(200_000))).toBe("INTEGER");
      expect(performance.now() - started).toBeLessThan(5_000);
   });
});

describe.each(["1.0", "1.1"])("a DuckLake catalog of format %s", (format) => {
   it("a materialized source stores each untyped NULL as DuckDB 1.5.5 did", async () => {
      const { conn, types, rows } = await lake(format);
      await new DatabaseTier().build(
         request(
            conn,
            `SELECT ${INPUTS.map(([name, sql]) => `${sql} AS ${name}`).join(", ")}`,
         ),
      );
      expect(await types("lake.main.t")).toEqual(
         Object.fromEntries(INPUTS.map(([name, , type]) => [name, type])),
      );
      expect(
         await rows(
            "SELECT ln::VARCHAR AS ln, s::VARCHAR AS s FROM lake.main.t",
         ),
      ).toEqual([{ ln: "[NULL]", s: "{'x': NULL, 'y': 1}" }]);
   }, 120000);

   it("a materialized source cuts UTC nanoseconds as DuckDB 1.5.5 did, nested too", async () => {
      const { conn, types, rows } = await lake(format);
      await new DatabaseTier().build(
         request(
            conn,
            `SELECT ${NS} AS t, [${OLD_NS}, NULL] AS l, {'t': ${NS}, 'n': NULL} AS s,
               MAP {'k': ${NS}} AS m, 'infinity'::TIMESTAMPTZ_NS AS i,
               NULL::STRUCT(t TIMESTAMPTZ_NS) AS e`,
         ),
      );
      expect(await types("lake.main.t")).toEqual({
         t: ZONED,
         l: `${ZONED}[]`,
         s: `STRUCT(t ${ZONED}, n INTEGER)`,
         m: `MAP(VARCHAR, ${ZONED})`,
         i: ZONED,
         e: `STRUCT(t ${ZONED})`,
      });
      expect(
         await rows(
            "SELECT epoch_us(t)::VARCHAR AS t, epoch_us(l[1])::VARCHAR AS l, l[2] IS NULL AS ln, " +
               "epoch_us(s.t)::VARCHAR AS s, epoch_us(m['k'])::VARCHAR AS m, isinf(i) AS i, e IS NULL AS e FROM lake.main.t",
         ),
      ).toEqual([
         {
            t: "1700000000123456",
            l: "-1",
            ln: true,
            s: "1700000000123456",
            m: "1700000000123456",
            i: true,
            e: true,
         },
      ]);
   }, 120000);

   it("a delta of the same query fits the table, so it is not rebuilt", async () => {
      const { conn, types } = await lake(format);
      const sql = `SELECT 1 AS id, NULL AS n, [] AS l, ${NS} AS t`;
      await new DatabaseTier().build(request(conn, sql));
      const stored = new Map(Object.entries(await types("lake.main.t")));
      const delta = await warehouseDeltaTarget({
         dialect: "duckdb",
         runner: (s, o) => conn.runSQL(s, o),
         quotedTablePath: "lake.main.t",
         lineage: { physicalTableName: "lake.main.t" } as never,
         sourceSQL: sql,
      }).deltaColumnTypes!(await ducklakeSelect(conn, sql), [...stored.keys()]);
      expect(widenedColumns(stored, delta.types!)).toEqual([]);
      expect(changedColumns(stored, delta.types!)).toEqual([]);
   }, 120000);

   it("a JSON file's all-null fields are JSON, and a later file's values fit", async () => {
      const { conn, dir, types, rows } = await lake(format);
      const empty = join(dir, "empty.json");
      writeFileSync(
         empty,
         '{"id":1,"b":null,"c":{"x":null,"y":1},"e":[null]}\n{"id":2,"b":null,"c":{"x":null,"y":1},"e":[null]}\n',
      );
      await writeTableAs(
         conn,
         put,
         `read_json_auto('${empty}')`,
         undefined,
         "JSON",
      );
      expect(await types("lake.main.t")).toEqual({
         id: "BIGINT",
         b: "JSON",
         c: "STRUCT(x JSON, y BIGINT)",
         e: "JSON[]",
      });
      const full = join(dir, "full.json");
      writeFileSync(
         full,
         '{"id":3,"b":{"k":"v"},"c":{"x":[1],"y":2},"e":["z"]}\n',
      );
      await conn.runSQL(
         `INSERT INTO lake.main.t SELECT id, b::JSON, {'x': c.x::JSON, 'y': c.y}, [to_json(e[1])] FROM read_json_auto('${full}')`,
      );
      expect(
         await rows(
            "SELECT b->>'k' AS b, c.x::VARCHAR AS x FROM lake.main.t WHERE id = 3",
         ),
      ).toEqual([{ b: "v", x: "[1]" }]);
      await new DatabaseTier().build({
         ...request(conn, `SELECT id, b FROM '${empty}'`),
         instruction: {
            sourceEntityId: "00000000-0000-0000-0000-000000000002",
            physicalTableName: "lake.main.built",
         } as never,
      });
      expect(await types("lake.main.built")).toEqual({
         id: "BIGINT",
         b: "JSON",
      });
   }, 120000);

   it("a Parquet file makes, defines and loads a table with DuckDB 1.5.5's types", async () => {
      const { conn, dir, types, rows } = await lake(format);
      const file = join(dir, "o.parquet");
      await conn.runSQL(
         `COPY (SELECT 1 AS id, ${NS} AS t, {'x': NULL, 'y': 1} AS s, NULL AS n) TO '${file}' (FORMAT parquet)`,
      );
      await writeTableAs(conn, put, `read_parquet('${file}')`);
      const s = "STRUCT(x INTEGER, y INTEGER)";
      expect(await types("lake.main.t")).toEqual({
         id: "INTEGER",
         t: ZONED,
         s,
         n: "INTEGER",
      });
      await conn.runSQL("DROP TABLE lake.main.t");
      await createEmptyTable(conn, load([file]));
      // A top-level column of no type is left out of a define and a load.
      expect(await types("lake.main.t")).toEqual({
         id: "INTEGER",
         t: ZONED,
         s,
      });
      const loaded = await mergeIntoTable(conn, load([file]));
      expect(loaded.result.rowsInserted).toBe(1);
      expect(
         await rows("SELECT epoch_us(t)::VARCHAR AS t FROM lake.main.t"),
      ).toEqual([{ t: "1700000000123456" }]);
   }, 120000);

   it("a load into a table DuckDB 1.5.5 wrote keeps its types and sees the same rows as unchanged", async () => {
      const { conn, dir, types } = await lake(format);
      const before = {
         id: "INTEGER",
         t: ZONED,
         s: "STRUCT(x INTEGER, y INTEGER)",
         n: "INTEGER",
      };
      await conn.runSQL(
         `CREATE TABLE lake.main.t (id INTEGER, t ${ZONED}, s STRUCT(x INTEGER, y INTEGER), n INTEGER)`,
      );
      await conn.runSQL(
         "INSERT INTO lake.main.t VALUES (1, make_timestamptz(1700000000123456), {'x': NULL, 'y': 1}, NULL)",
      );
      const file = join(dir, "o.parquet");
      await conn.runSQL(
         `COPY (SELECT i AS id, ${NS} AS t, {'x': NULL, 'y': 1} AS s, NULL AS n FROM range(1, 3) r(i)) TO '${file}' (FORMAT parquet)`,
      );
      const { result } = await mergeIntoTable(conn, {
         ...load([file]),
         cursor: "t",
      });
      expect(result).toMatchObject({
         rowsInserted: 1,
         rowsReplaced: 0,
         rowsUnchanged: 1,
         cursorMax: "2023-11-14T22:13:20.123456Z",
      });
      expect(await types("lake.main.t")).toEqual({ ...before, id: "BIGINT" });
   }, 120000);

   it("a chained extract's SELECT is read with the types it is stored as", async () => {
      const { conn, types } = await lake(format);
      const sql = await ducklakeSelect(
         conn,
         "SELECT NULL AS n, 1 AS id -- end",
      );
      await conn.runSQL(`CREATE TABLE lake.main.t AS (${sql}\n)`);
      expect(await types("lake.main.t")).toEqual({
         n: "INTEGER",
         id: "INTEGER",
      });
   }, 120000);
});

describe("a write a 1.0 catalog still refuses", () => {
   it("fails in Publisher's words, as a 422, and writes nothing", async () => {
      const { conn, rows } = await lake("1.0");
      const failure = await inTransaction(conn, "lake.main.t", () =>
         conn.runSQL(`CREATE TABLE lake.main.t AS SELECT ${NS} AS t`),
      ).catch((e: unknown) => e);
      expect(failure).toBeInstanceOf(UnsupportedCatalogFormatError);
      expect(String(failure)).not.toContain("AUTOMATIC_MIGRATION");
      expect(
         await rows(
            "SELECT 1 FROM duckdb_tables() WHERE database_name = 'lake'",
         ),
      ).toEqual([]);
   }, 120000);
});
