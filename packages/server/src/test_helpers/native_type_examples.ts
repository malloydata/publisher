// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The type names of each database Malloy has a dialect for, from its
 * documentation. A new type is added here once, and every check that has to
 * know a type name is held to it.
 */

import type { NATIVE_TYPE_DIALECTS } from "../service/core/native_type_names";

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
export const REAL: Record<(typeof NATIVE_TYPE_DIALECTS)[number], string[]> = {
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
export const REFUSED_HERE = {
   mysql: ["INT UNSIGNED", "BIGINT UNSIGNED ZEROFILL", "LONG VARCHAR"],
   databricks: ["FILE EXTERNAL"],
   trino: ["function(bigint, double)", "Classifier(bigint)"],
};

/** Documented names Malloy's own check has always refused, by a character. */
export const REFUSED_BY_MALLOY: Partial<typeof REAL> = {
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
