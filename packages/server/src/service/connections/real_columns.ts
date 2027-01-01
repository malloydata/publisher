// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Asks a database which columns of a table hold values as they were written
 * (`materialization/domain/real_tables.ts` says what that is for). An allow-list:
 * a kind of relation that it does not name, a name that no catalog has, and one
 * that could be of two relations have none.
 *
 * - Postgres: a table, a partitioned table or a materialized view, each of whose
 *   partitions and heirs is a table. Not a column of a type that an extension adds:
 *   `citext` is equal in any case, and beside a `text` it is compared as text.
 * - DuckDB: a table of a database that DuckDB keeps itself or in DuckLake, or a data
 *   file. Not one of an attached database of another kind, MotherDuck among them.
 * - BigQuery: a table, a clone or a snapshot.
 * - Snowflake: a table that is not dynamic, hybrid, Iceberg or temporary.
 *
 * On each, no generated column that is computed as it is read. On BigQuery and
 * Snowflake only whole numbers, booleans and text that has no collation. No other
 * dialect is read.
 */

import { bigqueryCollatedSql } from "../materialization/domain/collation";
import {
   type RealColumns,
   type RealTables,
   TEXT_IS_PROVED,
   tellsRealColumns,
} from "../materialization/domain/real_tables";
import {
   duckdbLiteral,
   postgresLiteral,
   snowflakeIdentifier,
   sqlString,
   TablePath,
} from "../core/quoting";
import { namesFile } from "../duckdb/duckdb_file_names";

type Rows = readonly Record<string, unknown>[];
type Ask = (sql: string) => Promise<Rows>;

interface RealColumnsRead {
   sql: string;
   /** Undefined: it is no real table. */
   columnsOf(rows: Rows): RealColumns | undefined;
}

interface TextRead {
   /** False: no text column is real, where a build may have changed how text compares. */
   text?: boolean;
   /** Whether a text column of Snowflake may be real. */
   snowflakeText?: boolean;
}

/**
 * The real columns of each of `tables`, named as a model names them, by that name.
 * One that is not in the answer has none, or could not be read. Never throws.
 */
export async function readRealColumns(
   dialect: string,
   tables: readonly string[],
   rows: Ask,
   { text = true, snowflakeText = TEXT_IS_PROVED }: TextRead = {},
): Promise<RealTables> {
   if (!tellsRealColumns(dialect)) return new Map();
   const asked = [...new Set(tables)];
   switch (dialect) {
      case "postgres":
         return oneByOne(asked, rows, onPostgres);
      case "duckdb":
         return oneByOne(asked, rows, onDuckDB);
      case "standardsql":
         return onBigQuery(asked, rows, text);
      case "snowflake":
         return onSnowflake(asked, rows, text && snowflakeText);
      default:
         return new Map();
   }
}

async function oneByOne(
   tables: readonly string[],
   rows: Ask,
   readOf: (table: string) => RealColumnsRead | undefined,
): Promise<RealTables> {
   const found = new Map<string, RealColumns>();
   for (const table of tables) {
      const read = readOf(table);
      if (!read) continue;
      const answer = await rows(read.sql).catch(() => []);
      const columns = read.columnsOf(answer);
      if (columns) found.set(table, columns);
   }
   return found;
}

/** `tables` by the dataset or schema that holds them. One whose name does not say is left out. */
function byHolder(
   tables: readonly string[],
   partsOf: (table: string) => readonly string[] | undefined,
): { holder: readonly string[]; names: Map<string, string[]> }[] {
   const found = new Map<
      string,
      { holder: readonly string[]; names: Map<string, string[]> }
   >();
   for (const table of tables) {
      const parts = partsOf(table);
      if (!parts) continue;
      const holder = parts.slice(0, -1);
      const name = parts.at(-1)!;
      const key = JSON.stringify(holder);
      const one = found.get(key) ?? { holder, names: new Map() };
      one.names.set(name, [...(one.names.get(name) ?? []), table]);
      found.set(key, one);
   }
   return [...found.values()];
}

/** Adds the columns in `rows` to `found`, for each way that a model names their table. */
function addNamed(
   found: Map<string, string[]>,
   names: ReadonlyMap<string, readonly string[]>,
   rows: Rows,
): void {
   for (const { tab, col } of rows) {
      if (typeof tab !== "string" || typeof col !== "string") continue;
      for (const table of names.get(tab) ?? []) {
         found.set(table, [...(found.get(table) ?? []), col]);
      }
   }
}

/** One statement for each dataset. A wildcard, a decorator and a view are in no answer. */
async function onBigQuery(
   tables: readonly string[],
   rows: Ask,
   text: boolean,
): Promise<RealTables> {
   const found = new Map<string, string[]>();
   const holders = byHolder(tables, (table) => {
      const parts = TablePath.parts(table, "standardsql");
      return parts?.length === 2 || parts?.length === 3 ? parts : undefined;
   });
   for (const { holder, names } of holders) {
      const catalog = `${TablePath.render(holder, "standardsql")}.INFORMATION_SCHEMA`;
      const wanted = [...names.keys()].map((n) => sqlString(n, "standardsql"));
      const types = ["c.data_type IN ('INT64', 'BOOL')"];
      if (text) {
         types.push("c.data_type = 'STRING'", "c.data_type LIKE 'STRING(%'");
      }
      const answer = await rows(
         `SELECT c.table_name AS tab, c.column_name AS col FROM ${catalog}.COLUMNS c ` +
            `JOIN ${catalog}.TABLES t ON t.table_name = c.table_name ` +
            `WHERE c.table_name IN (${wanted.join(", ")}) ` +
            "AND t.table_type IN ('BASE TABLE', 'CLONE', 'SNAPSHOT') " +
            `AND c.is_generated = 'NEVER' AND (${types.join(" OR ")}) ` +
            `AND NOT (${bigqueryCollatedSql("c.collation_name")})`,
      ).catch(() => []);
      addNamed(found, names, answer);
   }
   return found;
}

/** One statement for each schema, and, for text, more for each table. */
async function onSnowflake(
   tables: readonly string[],
   rows: Ask,
   text: boolean,
): Promise<RealTables> {
   const found = new Map<string, string[]>();
   const holders = byHolder(tables, (path) => {
      const { database, schema, table } =
         TablePath.named(path, "snowflake") ?? {};
      return database && schema && table
         ? [database.value, schema.value, table.value]
         : undefined;
   });
   for (const { holder, names } of holders) {
      const [database, schema] = holder as [string, string];
      const catalog = `${snowflakeIdentifier(database)}.INFORMATION_SCHEMA`;
      const lit = (value: string) => sqlString(value, "snowflake");
      const answer = await rows(
         'SELECT c.TABLE_NAME AS "tab", c.COLUMN_NAME AS "col", c.DATA_TYPE AS "type" ' +
            `FROM ${catalog}.COLUMNS c JOIN ${catalog}.TABLES t ` +
            "ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME " +
            `WHERE c.TABLE_SCHEMA = ${lit(schema)} ` +
            `AND c.TABLE_NAME IN (${[...names.keys()].map(lit).join(", ")}) ` +
            "AND t.TABLE_TYPE = 'BASE TABLE' AND t.IS_TEMPORARY = 'NO' " +
            "AND t.IS_DYNAMIC = 'NO' AND t.IS_ICEBERG = 'NO' AND t.IS_HYBRID = 'NO' " +
            "AND c.KIND = 'COLUMN' AND (c.DATA_TYPE IN ('BOOLEAN', 'TEXT') " +
            "OR (c.DATA_TYPE = 'NUMBER' AND c.NUMERIC_SCALE = 0)) " +
            // A temporary table hides one of the same name.
            `AND c.TABLE_NAME NOT IN (SELECT o.TABLE_NAME FROM ${catalog}.TABLES o ` +
            `WHERE o.TABLE_SCHEMA = ${lit(schema)} AND o.TABLE_TYPE <> 'BASE TABLE')`,
      ).catch(() => []);
      const isText = ({ type }: Rows[number]) => type === "TEXT";
      addNamed(
         found,
         names,
         answer.filter(({ type }) => type === "BOOLEAN" || type === "NUMBER"),
      );
      if (!text || !answer.some(isText)) continue;
      if (await hasDefaultCollation(database, schema, rows)) continue;
      for (const name of new Set(answer.filter(isText).map(({ tab }) => tab))) {
         const plain = await plainTextOf(
            [database, schema, String(name)],
            rows,
         );
         addNamed(
            found,
            names,
            answer.filter(
               (row) =>
                  isText(row) && row.tab === name && plain.has(String(row.col)),
            ),
         );
      }
   }
   return found;
}

/** Whether a column made in the schema may take a collation that it does not name. */
async function hasDefaultCollation(
   database: string,
   schema: string,
   rows: Ask,
): Promise<boolean> {
   for (const place of [
      `DATABASE ${TablePath.render([database], "snowflake")}`,
      `SCHEMA ${TablePath.render([database, schema], "snowflake")}`,
   ]) {
      const said = await rows(
         `SHOW PARAMETERS LIKE 'DEFAULT_DDL_COLLATION' IN ${place}`,
      ).catch(() => []);
      if (said.length !== 1 || said[0]!.value !== "") return true;
   }
   return false;
}

/** The text columns whose type, which names a collation where one is set, names none. */
async function plainTextOf(
   table: readonly string[],
   rows: Ask,
): Promise<Set<string>> {
   const described = await rows(
      `DESCRIBE TABLE ${TablePath.render(table, "snowflake")}`,
   ).catch(() => []);
   return new Set(
      described.flatMap(({ name, type, kind }) =>
         typeof name === "string" &&
         kind === "COLUMN" &&
         /^VARCHAR\(\d+\)$/.test(String(type))
            ? [name]
            : [],
      ),
   );
}

function namedColumns(rows: Rows): RealColumns | undefined {
   const names = rows.flatMap((row) => {
      // Postgres's connection returns each row as one JSON value.
      const { col } = (row.row ?? row) as { col?: unknown };
      return typeof col === "string" ? [col] : [];
   });
   return names.length > 0 ? names : undefined;
}

/** `to_regclass` finds a name as the author's SQL does. */
function onPostgres(table: string): RealColumnsRead {
   const kin =
      "WITH RECURSIVE kin(id) AS (SELECT inhrelid FROM pg_inherits WHERE inhparent = c.oid " +
      "UNION SELECT i.inhrelid FROM pg_inherits i JOIN kin ON i.inhparent = kin.id) " +
      "SELECT 1 FROM kin JOIN pg_class k ON k.oid = kin.id WHERE k.relkind NOT IN ('r', 'p')";
   // The type, and what a domain is made over.
   const added =
      "WITH RECURSIVE made(id) AS (SELECT a.atttypid " +
      "UNION SELECT y.typbasetype FROM pg_type y JOIN made ON y.oid = made.id WHERE y.typtype = 'd') " +
      "SELECT 1 FROM made JOIN pg_type y ON y.oid = made.id " +
      "WHERE y.typtype NOT IN ('d', 'e') AND y.typnamespace <> 'pg_catalog'::regnamespace";
   return {
      sql:
         "SELECT row_to_json(x) AS row FROM (SELECT a.attname AS col FROM pg_class c " +
         "JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped " +
         `WHERE c.oid = to_regclass(${postgresLiteral(table)}) ` +
         "AND c.relkind IN ('r', 'p', 'm') AND a.attgenerated IN ('', 's') " +
         `AND NOT EXISTS (${kin}) AND NOT EXISTS (${added})) x`,
      columnsOf: namedColumns,
   };
}

/** DuckDB looks in its catalogs before it reads a file, and among temporary relations too. */
function onDuckDB(table: string): RealColumnsRead | undefined {
   const parts = TablePath.parts(table, "duckdb");
   const last = `lower(${duckdbLiteral(parts?.at(-1) ?? table)})`;
   const relations = (match: string) =>
      "(SELECT count(*) FROM (" +
      "SELECT database_name AS d, schema_name AS s, table_name AS t FROM duckdb_tables() WHERE NOT internal " +
      "UNION ALL SELECT database_name, schema_name, view_name FROM duckdb_views() WHERE NOT internal" +
      `) WHERE ${match})`;
   if (namesFile(table)) {
      return {
         sql: `SELECT ${relations(`lower(t) IN (lower(${duckdbLiteral(table)}), ${last})`)} AS n`,
         columnsOf: ([row]) =>
            row && Number(row.n ?? 1) === 0 ? "every" : undefined,
      };
   }
   if (!parts || parts.length === 0 || parts.length > 3) return undefined;
   const [holder, inner] = parts.slice(0, -1).map(duckdbLiteral);
   const place =
      holder === undefined
         ? "d = current_database() AND s = current_schema()"
         : inner === undefined
           ? `((lower(d) = lower(${holder}) AND s = 'main') OR (d = current_database() AND lower(s) = lower(${holder})))`
           : `lower(d) = lower(${holder}) AND lower(s) = lower(${inner})`;
   const named = `lower(t) = ${last} AND ${place}`;
   return {
      sql:
         "SELECT c.col FROM (SELECT table_catalog AS d, table_schema AS s, table_name AS t, " +
         "column_name AS col, data_type AS type FROM information_schema.columns WHERE is_generated = 'NEVER') c " +
         "WHERE EXISTS (SELECT 1 FROM duckdb_tables() x JOIN duckdb_databases() b USING (database_name) " +
         "WHERE x.database_name = c.d AND x.schema_name = c.s AND x.table_name = c.t " +
         // DuckLake may keep a 128-bit integer as a DOUBLE.
         "AND (b.type = 'duckdb' OR (b.type = 'ducklake' AND c.type NOT IN ('HUGEINT', 'UHUGEINT'))) " +
         "AND NOT x.internal) " +
         `AND ${named} ` +
         `AND 1 = ${relations(`(${named}) OR (d = 'temp' AND lower(t) = ${last})`)}`,
      columnsOf: namedColumns,
   };
}
