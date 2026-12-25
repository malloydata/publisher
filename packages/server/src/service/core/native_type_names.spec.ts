// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   type Connection,
   FixedConnectionMap,
   getDialect,
   Runtime,
} from "@malloydata/malloy";
import * as fs from "fs";
import * as path from "path";
import { authorSqlRefusals } from "../duckdb/duckdb_lockdown";
import { authorSqlInventory } from "../model/author_sql_inventory";
import { acceptBundledExperimentalDialects } from "../model/experimental_dialects";
import { isOneNativeType, NATIVE_TYPE_DIALECTS } from "./native_type_names";

acceptBundledExperimentalDialects();

/** Type names each database's documentation gives, in the characters Malloy allows. */
/** `a | b` as a list. */
const names = (text: string) => text.split("|").map((name) => name.trim());

const INTERVALS = names(
   `year | month | day | hour | minute | second | year to month | day to hour | day to minute | day to second | hour to minute | hour to second | minute to second`,
).map((fields) => `interval ${fields}`);

/** Every PostGIS shape, with Z, M and ZM, with and without an SRID. */
const POSTGIS = names(
   `Geometry | Point | LineString | Polygon | MultiPoint | MultiLineString | MultiPolygon | GeometryCollection | CircularString | CompoundCurve | CurvePolygon | MultiCurve | MultiSurface | PolyhedralSurface | Triangle | Tin | NurbsCurve`,
).flatMap((shape) =>
   ["", "Z", "M", "ZM"].flatMap((dimensions) => [
      `geometry(${shape}${dimensions})`,
      `geometry(${shape}${dimensions},4326)`,
      `geography(${shape}${dimensions}, 4326)`,
   ]),
);

/**
 * Each database's own list of types, from its documentation, in the forms a
 * cast can hold.
 */
const REAL: Record<(typeof NATIVE_TYPE_DIALECTS)[number], string[]> = {
   duckdb: [
      ...names(`integer | int | int1 | int2 | int4 | int8 | int16 | int32 | int64 |
         int128 | signed | integral | short | long | tinyint | smallint |
         bigint | hugeint | utinyint | usmallint | uinteger | ubigint |
         uhugeint | uint8 | uint16 | uint32 | uint64 | uint128 | oid |
         bignum | varint | decimal | decimal() | decimal(10) | decimal(10,) |
         decimal(38,9) | DECIMAL(18, 3) | dec(4,2) | numeric(10,2) | float |
         float4 | real | double | DOUBLE precision | float8 | boolean |
         bool | logical | varchar | varchar(20) | char | char(3) |
         char varying(3) | character varying(3) |
         national character varying(3) | nchar varying(10) | nvarchar |
         bpchar | text | string | blob | bytea | binary | varbinary | bit |
         bitstring | date | time | timetz | time with time zone |
         time without time zone | timestamp | timestamp(3) | datetime |
         timestamptz | TIMESTAMP WITH TIME ZONE |
         timestamp without time zone | interval | interval year to month |
         uuid | guid | json | variant | geometry | int[] | varchar[][] |
         int[3] | int array | int array[3] | double precision[] |
         struct(a int, b varchar) | row(a int) |
         STRUCT(a INTEGER, b STRUCT(c DOUBLE, d DECIMAL(9,2)[]))[] |
         map(varchar, int) | union(num int, str varchar) |
         TUPLE(INTEGER, VARCHAR)`),
   ],
   postgres: [
      ...names(`bigint | int8 | bit | bit(3) | bit varying | bit varying(8) |
         varbit | varbit(8) | boolean | bool | box | bytea | character |
         character(3) | char(3) | character varying | character varying(20) |
         varchar(20) | bpchar | bpchar(3) | national character varying(3) |
         nchar varying(3) | text | name | cidr | circle | date |
         double precision | float | float(24) | float4 | float8 | inet |
         integer | int | int4 | json | jsonb | jsonpath | line | lseg |
         macaddr | macaddr8 | money | numeric | numeric(38,9) |
         decimal(10,2) | path | point | polygon | real | smallint | int2 |
         time | time(6) | time without time zone | time(6) with time zone |
         timetz | timestamp | timestamp(3) without time zone |
         timestamp with time zone | timestamptz | timestamptz(3) | interval |
         interval(3) | interval day to second(3) | interval second(3) |
         tsquery | tsvector | uuid | xml | oid | regclass | int4range |
         int4multirange | int8range | int8multirange | numrange |
         nummultirange | tsrange | tsmultirange | tstzrange |
         tstzmultirange | daterange | datemultirange | text[] | text[][] |
         integer[3][3] | integer array | integer array[4] |
         double precision[] | hstore | vector(3) | halfvec(3) |
         sparsevec(5) | geometry | geography | geometry(Point,4326)[] |
         raster | box2d | box3d`),
      ...INTERVALS,
      ...POSTGIS,
   ],
   standardsql: [
      ...names(`INT64 | INT | SMALLINT | INTEGER | BIGINT | TINYINT | BYTEINT |
         FLOAT64 | NUMERIC | NUMERIC(10) | NUMERIC(38, 9) | DECIMAL |
         DECIMAL(10,2) | BIGNUMERIC | BIGNUMERIC(76,38) | BIGDECIMAL |
         BIGDECIMAL(76,38) | BOOL | BOOLEAN | STRING | STRING(20) | BYTES |
         BYTES(16) | DATE | TIME | DATETIME | TIMESTAMP | INTERVAL | JSON |
         GEOGRAPHY | ARRAY<INT64> | ARRAY<STRUCT<a INT64, b STRING>> |
         STRUCT<INT64, STRING> | STRUCT<a INT64, b ARRAY<STRING>> |
         RANGE<DATE> | RANGE<DATETIME> | RANGE<TIMESTAMP>`),
   ],
   snowflake: [
      ...names(`NUMBER | NUMBER(38,0) | DECIMAL | DECIMAL(10,2) | DEC |
         NUMERIC(10,2) | INT | INTEGER | BIGINT | SMALLINT | TINYINT |
         BYTEINT | FLOAT | FLOAT4 | FLOAT8 | DOUBLE | DOUBLE PRECISION |
         REAL | DECFLOAT | DECFLOAT(38) | VARCHAR | VARCHAR(20) | CHAR |
         CHAR(3) | CHARACTER | NCHAR | STRING | STRING(20) | TEXT |
         TEXT(20) | VARCHAR2 | NVARCHAR | NVARCHAR2 | CHAR VARYING |
         CHAR VARYING(20) | NCHAR VARYING | NCHAR VARYING(20) | BINARY |
         BINARY(16) | VARBINARY | BOOLEAN | DATE | DATETIME | TIME |
         TIME(3) | TIMESTAMP | TIMESTAMP(3) | TIMESTAMPLTZ | TIMESTAMPNTZ |
         TIMESTAMPTZ(9) | TIMESTAMP WITH LOCAL TIME ZONE |
         TIMESTAMP WITHOUT TIME ZONE | TIMESTAMP WITH TIME ZONE |
         INTERVAL YEAR(4) TO MONTH | INTERVAL SECOND(5, 3) |
         INTERVAL DAY(3) TO SECOND(6) | VARIANT | OBJECT | OBJECT() |
         OBJECT(a NUMBER, b VARCHAR NOT NULL) | ARRAY | ARRAY(NUMBER) |
         ARRAY(NUMBER NOT NULL) | MAP(VARCHAR, NUMBER(10,2)) |
         MAP(VARCHAR, NUMBER NOT NULL) | VECTOR(FLOAT, 256) | FILE |
         GEOGRAPHY | GEOMETRY | IPADDRESS | UUID | PERIOD(DATE) |
         PERIOD(TIME(3))`),
      ...INTERVALS,
   ],
   trino: [
      ...names(`boolean | tinyint | smallint | integer | int | bigint | real |
         double | decimal | decimal(38) | decimal(38,9) | number | varchar |
         varchar(20) | char | char(3) | varbinary | varbinary(3) | json |
         variant | date | time | time(3) | time with time zone |
         time(3) with time zone | timestamp | timestamp(6) |
         timestamp(6) without time zone | timestamp with time zone |
         timestamp(6) with time zone | interval second(5, 3) |
         interval day(3) to second(3) | interval year(4) to month |
         array(varchar) | array<varchar> | map(varchar, bigint) |
         map<varchar, bigint> | row(x bigint, y double) |
         row(bigint, double) | array(row(a int, b array(varchar(5)))) |
         array(Point) | ipaddress | uuid | HyperLogLog | P4HyperLogLog |
         SetDigest | qdigest(double) | qdigest(bigint) | tdigest | Geometry |
         SphericalGeography | BingTile`),
      ...INTERVALS,
   ],
   presto: [
      ...names(`boolean | tinyint | smallint | integer | int | bigint | real |
         double | decimal(38,9) | decimal(38) | varchar | varchar(20) |
         char(3) | varbinary | json | date | time | time with time zone |
         timestamp | timestamp with time zone | interval year to month |
         interval day to second | array(row(a int)) | map(varchar, int) |
         row(x bigint, y double) | ipaddress | ipprefix | uuid |
         HyperLogLog | P4HyperLogLog | KHyperLogLog | SetDigest | SfmSketch |
         qdigest(bigint) | tdigest(double) | kllsketch(double) | Geometry |
         Point`),
   ],
   mysql: [
      ...names(`SIGNED | UNSIGNED | SIGNED INTEGER | UNSIGNED INTEGER | DECIMAL |
         DECIMAL(38,9) | CHAR | CHAR(20) | CHAR(20) CHARACTER SET utf8mb4 |
         CHAR(20) CHARSET utf8mb4 | CHAR CHARACTER SET binary |
         CHAR(3) ASCII | CHAR UNICODE | CHAR(3) BINARY | CHAR BYTE |
         CHAR(3) CHARACTER SET latin1 BINARY | CHARACTER(3) | NCHAR(5) |
         NATIONAL CHAR(5) | NATIONAL CHARACTER(5) | NATIONAL VARCHAR(5) |
         NCHAR VARCHAR(5) | NATIONAL CHARACTER VARYING(5) |
         NATIONAL CHAR VARYING(5) | BINARY | BINARY(16) | DATE | DATETIME |
         DATETIME(6) | TIME | TIME(3) | YEAR | DOUBLE | DOUBLE PRECISION |
         REAL | FLOAT | FLOAT(24) | JSON | Point | LineString | Polygon |
         MultiPoint | MultiLineString | MultiPolygon | GeometryCollection |
         UNSIGNED ARRAY | CHAR(20) ARRAY`),
   ],
   databricks: [
      ...names(`BIGINT | LONG | INT | INTEGER | SMALLINT | SHORT | TINYINT | BYTE |
         DOUBLE | FLOAT | REAL | BOOLEAN | BINARY | DATE | TIME | TIME(6) |
         TIMESTAMP | TIMESTAMP_NTZ | TIMESTAMP_LTZ | DECIMAL |
         DECIMAL(38,9) | DEC(10,2) | NUMERIC(10,2) | DECFLOAT(34) | STRING |
         STRING COLLATE UTF8_BINARY | STRING COLLATE DE | CHAR(3) |
         VARCHAR(20) | VOID | VARIANT | OBJECT | FILE | GEOGRAPHY(4326) |
         GEOGRAPHY(ANY) | GEOMETRY(4326) | GEOMETRY(ANY)`),
      ...INTERVALS,
   ],
   sqlserver: [
      ...names(`int | integer | bigint | smallint | tinyint | bit | decimal |
         decimal(38,9) | dec(10,2) | numeric(10,2) | money | smallmoney |
         float | float(53) | real | double precision | date | time |
         time(7) | datetime | datetime2(7) | datetimeoffset(3) |
         smalldatetime | char(3) | character(3) | char varying(3) |
         character varying(3) | varchar(20) | varchar(max) | text |
         nchar(3) | nvarchar(20) | nvarchar(max) | ntext | national char(3) |
         national character(3) | national char varying(20) |
         national character varying(20) | national text | binary(8) |
         binary varying(8) | varbinary(max) | image | geography | geometry |
         hierarchyid | json | vector(3) | vector(3, float16) | rowversion |
         timestamp | uniqueidentifier | xml | xml(schemas) |
         xml(document schemas) | xml(content schemas)`),
   ],
};

/**
 * Documented names this check refuses and Malloy's own would not: a database
 * takes none of them in a cast.
 */
const REFUSED_HERE = {
   mysql: ["INT UNSIGNED", "BIGINT UNSIGNED ZEROFILL", "LONG VARCHAR"],
   databricks: ["FILE EXTERNAL"],
   trino: ["function(bigint, double)", "Classifier(bigint)"],
};

/** Documented names Malloy's own check has always refused, by a character. */
const REFUSED_BY_MALLOY: Partial<typeof REAL> = {
   duckdb: names(
      "timestamp_s | timestamp_ms | timestamp_ns | time_ns | enum('a')",
   ),
   postgres: names(`"char" | pg_lsn | numeric(3,-2) | public.geometry`),
   standardsql: names("GRAPH_ELEMENT | STRING(20) COLLATE 'und:ci'"),
   snowflake: names("TIMESTAMP_NTZ | TIMESTAMP_TZ(9) | VARCHAR COLLATE 'de'"),
   trino: names("row(a_b int)"),
   mysql: names("ENUM('a')"),
   databricks: names("ARRAY<INT> | MAP<STRING, INT> | STRUCT<a: INT>"),
   sqlserver: names("sql_variant | varchar(3) COLLATE Latin1_General_CI_AS"),
};

const NOT_ONE = [
   "",
   "()",
   "int)",
   "int(",
   "int),(int",
   "int, int",
   "int as g",
   "int)as g, (int",
   "int from other",
   "string format (select 1)",
   "int) is null or (true",
   "int) from other where (true",
   "decimal(select 1)",
   "decimal(int)",
   "decimal(,)",
   "decimal(38,,9)",
   "geometry(Point Z, 4326)",
   "geometry(Point,int)",
   "geometry(select)",
   "geometry(Point,4326,1)",
   "geometry(Point,4326",
   "geography()",
   "varchar collate",
   "int collate nocase",
   "string collate a b",
   "string collate a from b",
   "char ascii unicode",
   "xml(a b)",
   "xml(content a b)",
   "xml(select a from b)",
   "qdigest(select)x",
   "period(date) from a",
   "tuple(int, (int))",
   "national text text",
   "array(select a from b)",
   "array(int",
   "array(int) as (int)",
   "struct(a int) from (b int)",
   "struct(a b int)",
   "map(varchar, (select max(v)))",
   "timestamp with time zone as g",
   "interval day to",
   "int[3",
   "int[a]",
   "int[] int",
   "3int",
   "3",
];

describe("a native type name", () => {
   it.each(NATIVE_TYPE_DIALECTS)("%s: its real types are allowed", (name) => {
      const dialect = getDialect(name);
      expect(
         REAL[name].filter((type) => !dialect.validateTypeName(type)),
      ).toEqual([]);
   });

   it.each(NATIVE_TYPE_DIALECTS)("%s: more than one type is not", (name) => {
      const dialect = getDialect(name);
      expect(NOT_ONE.filter((text) => dialect.validateTypeName(text))).toEqual(
         [],
      );
   });

   it("the documented names a cast cannot hold are the listed ones", () => {
      for (const [name, types] of Object.entries(REFUSED_HERE)) {
         const dialect = getDialect(name);
         const own = Object.getPrototypeOf(dialect).validateTypeName;
         for (const type of types) {
            expect([type, own.call(dialect, type)]).toEqual([type, true]);
            expect([type, dialect.validateTypeName(type)]).toEqual([
               type,
               false,
            ]);
         }
      }
      for (const [name, types] of Object.entries(REFUSED_BY_MALLOY)) {
         const own = Object.getPrototypeOf(getDialect(name)).validateTypeName;
         expect(types.filter((type) => own(type))).toEqual([]);
      }
   });

   it("nested without end is refused, not overflowed", () => {
      expect(isOneNativeType("array(".repeat(50_000))).toBe(false);
      expect(
         isOneNativeType(`${"array(".repeat(20)}int${")".repeat(20)}`),
      ).toBe(true);
   });

   it("is exactly one cast to DuckDB's parser whenever it is allowed", async () => {
      // Every type above, and texts put together from the same pieces.
      const pieces =
         "int decimal varchar array struct map row union vector interval day to second timestamp with time zone double precision character set national signed not null max collate binary ascii nchar varying geometry point any xml content qdigest tuple as from select insert into a b 1 38 ( ( ( ) ) ) , , [ ] < >".split(
            " ",
         );
      // mulberry32, so every run tries the same texts.
      let seed = 7;
      const next = (below: number) => {
         seed = (seed + 0x6d2b79f5) | 0;
         let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
         t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
         return ((t ^ (t >>> 14)) >>> 0) % below;
      };
      const allowed = new Set(Object.values(REAL).flat());
      for (let i = 0; i < 1_000_000; i++) {
         const text = Array.from(
            { length: 1 + next(9) },
            () => pieces[next(pieces.length)],
         ).join(" ");
         if (isOneNativeType(text)) allowed.add(text);
      }
      expect(allowed.size).toBeGreaterThan(300);
      const texts = [...allowed];
      const connection = new DuckDBConnection("duckdb", ":memory:");
      try {
         const { rows } = await connection.runSQL(
            `SELECT t, json_serialize_sql('SELECT CAST(NULL AS ' || t || ') AS g')::VARCHAR AS parsed FROM (SELECT unnest([${texts
               .map((text) => `'${text}'`)
               .join(", ")}]) AS t)`,
            { rowLimit: texts.length },
         );
         expect(rows.length).toBe(texts.length);
         let read = 0;
         for (const { t, parsed } of rows as { t: string; parsed: string }[]) {
            const { error, statements } = JSON.parse(parsed);
            // A type of another database, which DuckDB refuses to run.
            if (error) continue;
            read++;
            const [{ node }] = statements;
            expect([
               t,
               statements.length,
               node.type,
               node.select_list.map((c: { class: string; alias: string }) => [
                  c.class,
                  c.alias,
               ]),
               node.from_table.type,
            ]).toEqual([t, 1, "SELECT_NODE", [["CAST", "g"]], "EMPTY"]);
         }
         expect(read).toBeGreaterThan(100);
      } finally {
         await connection.close();
      }
   }, 120_000);
});

describe("the check is in force", () => {
   /** A connection that answers a schema and runs nothing. */
   const stub = (dialectName: string): Connection =>
      ({
         name: "c",
         dialectName,
         getDigest: () => dialectName,
         fetchSchemaForTables: async (tables: Record<string, string>) => ({
            schemas: Object.fromEntries(
               Object.entries(tables).map(([key, tablePath]) => [
                  key,
                  {
                     type: "table",
                     name: key,
                     dialect: dialectName,
                     tablePath,
                     connection: "c",
                     fields: [
                        { type: "number", numberType: "integer", name: "n" },
                        {
                           type: "record",
                           name: "r",
                           join: "one",
                           fields: [{ type: "string", name: "x" }],
                        },
                     ],
                  },
               ]),
            ),
            errors: {},
         }),
      }) as unknown as Connection;

   const sqlOf = (dialect: string, type: string) =>
      sqlOfCast(dialect, `n::'${type}'`);
   const runtimeOf = (dialect: string) =>
      new Runtime({
         urlReader: { readURL: async () => "" },
         connections: new FixedConnectionMap(
            new Map([["c", stub(dialect)]]),
            "c",
         ),
      });
   const sqlOfCast = (dialect: string, cast: string) =>
      runtimeOf(dialect)
         .loadModel(
            `source: s is c.table('t')\nquery: q is s -> { group_by: g is ${cast} }`,
         )
         .loadQueryByName("q")
         .getSQL();

   it.each(NATIVE_TYPE_DIALECTS)(
      "when Malloy compiles a cast on %s",
      async (name) => {
         expect(await sqlOf(name, REAL[name][1])).toContain(REAL[name][1]);
         await expect(sqlOf(name, "int), (int")).rejects.toThrow(
            "Cast type `int), (int` is invalid",
         );
      },
   );

   it.each(NATIVE_TYPE_DIALECTS)("when %s writes a cast", (name) => {
      const dialect = getDialect(name);
      const write = (dstSQLType: string) =>
         dialect.sqlCast(
            {} as never,
            {
               node: "cast",
               safe: false,
               srcType: { type: "number" },
               e: { node: "numberLiteral", literal: "1", sql: "1" },
               dstSQLType,
            } as never,
         );
      expect(write(REAL[name][1])).toContain(REAL[name][1]);
      expect(() => write("int), (int")).toThrow("is invalid");
   });

   /** Field names that close a type, a bracket or a quoted name. */
   const HOSTILE = [
      "y string> any text",
      "y int) any text",
      'y" int) any text',
      "y' any text",
      "y] any text",
      "y -- any text",
   ];
   const recordTypes = (name: string) => [
      `{ \`${name}\` :: string }`,
      `{ \`${name}\` :: string }[]`,
      `{ a :: { \`${name}\` :: string } }`,
   ];

   it("when BigQuery writes the field names of a record type", async () => {
      expect(await sqlOfCast("standardsql", "r::{ y :: string }")).toContain(
         "STRUCT<y string>",
      );
      for (const type of HOSTILE.flatMap(recordTypes)) {
         for (const cast of ["::", ":::"]) {
            await expect(
               sqlOfCast("standardsql", `r${cast}${type}`),
            ).rejects.toThrow("is invalid in a cast to a record");
         }
      }
   });

   it("when a BigQuery model that holds such a name loads", async () => {
      const refused = async (dialect: string) => {
         const model = await runtimeOf(dialect)
            .loadModel(
               `source: s is c.table('t') extend { dimension: g is r::${recordTypes(HOSTILE[0])[2]} }`,
            )
            .getModel();
         return authorSqlRefusals(
            "m.malloy",
            authorSqlInventory(model._modelDef),
         );
      };
      expect((await refused("standardsql")).join()).toContain(
         "m.malloy: Field name `y string> any text` is invalid",
      );
      expect(await refused("trino")).toEqual([]);
   });

   it.each(NATIVE_TYPE_DIALECTS.filter((name) => name !== "standardsql"))(
      "%s: the field names of a record type are quoted, or none is written",
      async (name) => {
         const dialect = getDialect(name);
         for (const field of HOSTILE) {
            for (const type of recordTypes(field)) {
               const sql = await sqlOfCast(name, `r::${type}`).catch(() => "");
               const unquoted = sql
                  .replaceAll(dialect.sqlQuoteIdentifier(field), "")
                  .replaceAll(dialect.sqlLiteralString(field), "");
               expect([type, unquoted]).toEqual([
                  type,
                  expect.not.stringContaining("any text"),
               ]);
            }
         }
      },
   );

   it("on every dialect Malloy registers", async () => {
      const registry = path.join(
         path.dirname(require.resolve("@malloydata/malloy")),
         "dialect/dialect_map.js",
      );
      const { getDialects } = (await import(registry)) as {
         getDialects: () => { name: string }[];
      };
      const registered = getDialects();
      // The registry Malloy's public getDialect reads, not a second copy.
      expect(registered).toContain(getDialect("duckdb") as never);
      expect(registered.map(({ name }) => name).sort()).toEqual(
         [...NATIVE_TYPE_DIALECTS].sort(),
      );
   });

   it("in every file that compiles Malloy, so in every thread that does", () => {
      const src = path.resolve(__dirname, "../..");
      const compiles =
         /new (Malloy\.)?(Single\w*)?Runtime\(|\bMalloy\.compile\(/;
      const files = fs
         .readdirSync(src, { recursive: true, encoding: "utf8" })
         .map((file) => file.replaceAll("\\", "/"))
         .filter(
            (file) =>
               file.endsWith(".ts") &&
               !file.endsWith(".spec.ts") &&
               !file.startsWith("test_helpers/") &&
               compiles.test(fs.readFileSync(path.join(src, file), "utf8")),
         );
      expect(files).toContain("service/package/load/package_load_worker.ts");
      expect(files).toContain("service/package/load/run_binding_check.ts");
      expect(
         files.filter(
            (file) =>
               !/^import "[./\w]+\/native_type_names";$/m.test(
                  fs.readFileSync(path.join(src, file), "utf8"),
               ),
         ),
      ).toEqual([]);
   });
});
