// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Postgres's SQL text: its catalog (`pg_class`, `pg_attribute`,
 * `pg_collation`), and every result read through `row_to_json`, because
 * Malloy's Postgres connection returns each row's one `row` column.
 */

import {
   relationKindWords,
   type RelationKind,
} from "../../../connections/types/types";
import { quoteIdentifier, TablePath } from "../../../core/quoting";
import {
   PG_COLLATION_COLUMNS,
   PG_COLLATION_IDENTITY,
   PG_DEFAULT_COLLATION_FROM,
   postgresColumnCollation,
   postgresJudged,
} from "../../domain/collation";
import {
   catalogNumber,
   chunks,
   type DialectSql,
   field,
   informationSchemaColumnsProbe,
   type NativeColumn,
   type StatsNumbers,
   type StatsRead,
   swapStatements,
   type SwapNames,
   UNREGISTERED_SQL,
} from "./port";

/** Postgres's `pg_class.relkind`, named. */
const POSTGRES_RELKINDS: Readonly<Record<string, RelationKind>> = {
   r: "table",
   p: "partitioned_table",
   m: "materialized_view",
   v: "view",
   f: "foreign_table",
   i: "index",
   I: "partitioned_index",
   S: "sequence",
   t: "toast_table",
   c: "composite_type",
};

/** The first words of a Postgres statement that can sit in a subquery. */
const SUBQUERY_KEYWORDS = new Set(["SELECT", "WITH", "VALUES", "TABLE"]);

/** The first words of a Postgres statement whose RETURNING a CTE can hold. */
const RETURNING_KEYWORDS = new Set([
   "WITH",
   "INSERT",
   "UPDATE",
   "DELETE",
   "MERGE",
]);

/** The first keyword of `sql`, past leading whitespace, comments and `(`. */
// Known limit: Postgres block comments nest, but this skip ends a block
// comment at its first `*/`. So `/* a /* b */ c */ SELECT 1 AS x` reads as
// starting with `C`, runs only as sent, and answers the 400 for rows it cannot
// read. Rare enough to leave.
function firstKeyword(sql: string): string | undefined {
   const rest = sql.replace(
      /^(?:\s+|--[^\n]*(?:\n|$)|\/\*[\s\S]*?\*\/|\()*/,
      "",
   );
   return /^[A-Za-z]+/.exec(rest)?.[0].toUpperCase();
}

/**
 * Postgres, over a table's leaves (the table itself, or every leaf partition
 * of a partitioned table, summed): `reltuples` (the planner's estimate, -1
 * on a leaf never analyzed), that estimate scaled to the leaf's current
 * pages as the planner scales it (only where `relpages` is positive), the
 * statistics collector's live-row count, and the total relation size. The
 * scaled estimate leads; the band is the spread of the three. A sum counts
 * only when every leaf has its part; a table with pages and no estimate but
 * an empty live count has no row count. Only a table, a partitioned table or
 * a materialized view has stats.
 */
function postgresStatsRead(quotedLiteral: string): StatsRead {
   const pages =
      "(pg_relation_size(l.oid) / current_setting('block_size')::float8)";
   return {
      sql:
         "SELECT row_to_json(x) AS row FROM (" +
         "SELECT t.relkind::text AS kind, count(l.oid) AS leaves, " +
         "count(l.oid) FILTER (WHERE l.reltuples >= 0) AS analyzed, " +
         "sum(l.reltuples) FILTER (WHERE l.reltuples >= 0) AS reltuples, " +
         `sum(CASE WHEN l.reltuples >= 0 AND l.relpages > 0 THEN l.reltuples / l.relpages * ${pages} ` +
         "WHEN l.reltuples >= 0 THEN l.reltuples END) AS scaled, " +
         "count(s.n_live_tup) AS counted, sum(s.n_live_tup)::float8 AS live, " +
         "sum(pg_relation_size(l.oid))::float8 AS heap, " +
         "sum(pg_total_relation_size(l.oid))::float8 AS bytes " +
         "FROM pg_class t LEFT JOIN LATERAL (" +
         "SELECT c.oid, c.reltuples::float8 AS reltuples, c.relpages::float8 AS relpages FROM pg_class c " +
         "WHERE (t.relkind = 'p' AND c.oid IN (SELECT relid FROM pg_partition_tree(t.oid) WHERE isleaf)) " +
         "OR (t.relkind IN ('r', 'm') AND c.oid = t.oid)) l ON true " +
         "LEFT JOIN pg_stat_all_tables s ON s.relid = l.oid " +
         `WHERE t.oid = to_regclass(${quotedLiteral}) GROUP BY t.relkind) x`,
      method: "catalog",
      read: ([row]) => {
         if (!row) return "not_found";
         const kind = String(field(row, "kind") ?? "");
         if (!["r", "p", "m"].includes(kind)) {
            return {
               notATable: relationKindWords(
                  Object.hasOwn(POSTGRES_RELKINDS, kind)
                     ? POSTGRES_RELKINDS[kind]
                     : "relation",
               ),
            };
         }
         return postgresStatsNumbers(row);
      },
   };
}

/** {@link postgresStatsRead}'s numbers, from its one row. */
function postgresStatsNumbers(row: Record<string, unknown>): StatsNumbers {
   const n = (k: string) => catalogNumber(field(row, k));
   const leaves = n("leaves") ?? 0;
   const every = (k: string) => (n(k) ?? 0) === leaves;
   const tuples = every("analyzed") ? (n("reltuples") ?? 0) : undefined;
   const scaled = every("analyzed") ? (n("scaled") ?? 0) : undefined;
   const live = every("counted") ? (n("live") ?? 0) : undefined;
   // Pages but no estimate and no live rows counted: nothing to say.
   const silent =
      tuples === undefined && (n("heap") ?? 0) > 0 && !live ? true : false;
   const estimates = silent
      ? []
      : [tuples, scaled, live]
           .filter((v): v is number => v !== undefined)
           .map(Math.round);
   const value = silent ? undefined : (scaled ?? tuples ?? live);
   return {
      rowCount: value === undefined ? null : Math.round(value),
      ...(estimates.length > 0
         ? {
              rowCountBand: {
                 low: Math.min(...estimates),
                 high: Math.max(...estimates),
              },
           }
         : {}),
      bytes: n("bytes"),
      lastModified: null,
   };
}

/** A judged collation record from a `row_to_json` column, if it is one. */
function judgedOf(judged: unknown): Record<string, unknown> | undefined {
   return typeof judged === "object" && judged !== null
      ? (judged as Record<string, unknown>)
      : undefined;
}

export const POSTGRES_SQL: DialectSql = Object.freeze({
   ...UNREGISTERED_SQL,
   relationProbe(this: DialectSql, segments: string[], dialect: string) {
      // to_regclass resolves the quoted path as the DDL would, search path
      // included, and answers NULL (no row here) when nothing holds it.
      // Wrapped in row_to_json: Malloy's Postgres runSQL returns each row's
      // one `row` column, so a plain select would come back as nulls.
      return (
         `SELECT row_to_json(p) AS "row" FROM (` +
         `SELECT CASE c.relkind WHEN 'v' THEN 'VIEW' ELSE 'TABLE' END AS kind, ` +
         `obj_description(c.oid, 'pg_class') AS comment, ` +
         `current_database() AS location_database, n.nspname AS location_schema, c.relname AS location_name ` +
         `FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace ` +
         `WHERE c.oid = to_regclass(${this.literal(TablePath.render(segments, dialect), dialect)})) AS p`
      );
   },
   probeSelect: (innerSelect: string) =>
      `SELECT row_to_json(__p.*) AS "row" FROM (${innerSelect}) AS __p`,
   driverStatements(this: DialectSql, sql: string): string[] {
      const keyword = firstKeyword(sql) ?? "";
      const body = `\n${sql.replace(/[\s;]+$/, "")}\n`;
      const tries: string[] = [];
      if (SUBQUERY_KEYWORDS.has(keyword)) tries.push(this.probeSelect(body));
      if (RETURNING_KEYWORDS.has(keyword) && /\bRETURNING\b/i.test(sql))
         tries.push(
            `WITH __p AS (${body}) SELECT row_to_json(__p.*) AS "row" FROM __p`,
         );
      return [...tries, sql];
   },
   serverVersion(this: DialectSql) {
      return this.probeSelect(
         `SELECT current_setting('server_version_num') AS version_num`,
      );
   },
   withStatementTimeout: (sql: string, ms: number) =>
      // The smaller of this and the session's own timeout (a
      // connection's statementTimeoutMilliseconds, set when the session
      // opens): a stricter one the connection chose is kept.
      `SELECT set_config('statement_timeout', (SELECT CASE WHEN ` +
      `setting::bigint > 0 AND setting::bigint < ${ms} THEN setting ` +
      `ELSE '${ms}' END FROM pg_settings WHERE name = ` +
      `'statement_timeout'), true); ${sql}`,
   // `OF`: the session's offset, `+00` under UTC. Without it a session
   // set to a zone with daylight saving prints the fall-back hour's two
   // instants alike; with it, any zone but UTC is refused and the
   // source is rebuilt rather than started an hour late.
   watermarkText: (malloyType: "date" | "timestamp", expression: string) =>
      malloyType === "date"
         ? `to_char(${expression}, 'YYYY-MM-DD')`
         : `to_char(${expression}, 'YYYY-MM-DD HH24:MI:SS.USOF')`,
   numberText: (expression: string) => `CAST(${expression} AS TEXT)`,
   targetColumnsProbe(this: DialectSql, segments, dialect, alias, typeAlias) {
      return informationSchemaColumnsProbe(
         this,
         segments,
         dialect,
         alias,
         typeAlias,
         false,
      );
   },
   deltaColumnTypes(this: DialectSql, sql, columns, dialect) {
      const types = columns
         .map(
            (c, i) =>
               `(SELECT coalesce(nullif(typbasetype, 0), oid)::regtype::text ` +
               `FROM pg_type WHERE oid = pg_typeof(__q.${quoteIdentifier(c, dialect)})) AS t${i}`,
         )
         .join(", ");
      return {
         sql: this.probeSelect(
            `SELECT ${types} FROM (SELECT 1) AS __one LEFT JOIN ` +
               `(SELECT * FROM (${sql}) AS __b LIMIT 0) AS __q ON true`,
         ),
         typesOf: (rows: Record<string, unknown>[]) => {
            const row = rows[0] ?? {};
            return new Map(
               columns.flatMap((c, i) => {
                  const type = row[`t${i}`];
                  return typeof type === "string" ? [[c, type] as const] : [];
               }),
            );
         },
      };
   },
   passesUnless: (failing: string, text: string) =>
      `CAST(CASE WHEN ${failing} THEN ${text} END AS INTEGER) IS NULL`,
   transactionalSwap: (swap: SwapNames) =>
      swapStatements(swap, [], [], undefined),
   nativeTypeCatalogRead(this: DialectSql, _parts, dialect, quoted) {
      return {
         // Wrapped as Malloy's Postgres connection reads every result:
         // one JSON `row` per row.
         sql:
            "SELECT row_to_json(c) AS row FROM (" +
            "SELECT a.attname AS name, format_type(a.atttypid, a.atttypmod) AS type, a.attnum " +
            `FROM pg_attribute a WHERE a.attrelid = to_regclass(${this.literal(quoted, dialect)}) ` +
            "AND a.attnum > 0 AND NOT a.attisdropped) c ORDER BY c.attnum",
         read: (r: Record<string, unknown>) => ({
            name: String(field(r, "name")),
            type: String(field(r, "type")),
         }),
      };
   },
   nativeTypeCatalogBatches(this: DialectSql, tables, dialect, onlyReadable) {
      const lit = (v: string) => this.literal(v, dialect);
      return chunks(tables).map((batch) => ({
         sql:
            "SELECT row_to_json(c) AS row FROM (" +
            "SELECT r.k AS key, a.attname AS name, format_type(a.atttypid, a.atttypmod) AS type, a.attnum " +
            `FROM (VALUES ${batch
               .map(
                  (t) =>
                     `(${lit(t.key)}, to_regclass(${lit(TablePath.render(t.parts, dialect))}))`,
               )
               .join(", ")}) AS r(k, oid) ` +
            "JOIN pg_attribute a ON a.attrelid = r.oid " +
            "WHERE a.attnum > 0 AND NOT a.attisdropped" +
            // True for a right on the whole table too.
            (onlyReadable
               ? " AND has_column_privilege(r.oid, a.attnum, 'SELECT')"
               : "") +
            ") c ORDER BY c.key, c.attnum",
         keys: batch.map((t) => t.key),
         columnsOf: (rows: Record<string, unknown>[]) => {
            const out = new Map<string, NativeColumn[]>();
            for (const r of rows) {
               const key = String(field(r, "key"));
               const column: NativeColumn = {
                  name: String(field(r, "name")),
                  type: String(field(r, "type")),
               };
               const columns = out.get(key);
               if (columns) columns.push(column);
               else out.set(key, [column]);
            }
            return out;
         },
      }));
   },
   collationCatalogBatches(this: DialectSql, tables, dialect) {
      const lit = (v: string) => this.literal(v, dialect);
      const where =
         "FROM pg_collation c, pg_database d WHERE c.oid = a.attcollation AND d.datname = current_database()";
      return chunks(tables).map((batch) => ({
         sql:
            "SELECT row_to_json(x) AS row FROM (" +
            "SELECT r.k AS key, a.attname AS name, " +
            `CASE WHEN a.attcollation = 0 THEN NULL ELSE (SELECT ${PG_COLLATION_IDENTITY} ${where}) END AS id, ` +
            `CASE WHEN a.attcollation = 0 THEN NULL ELSE (SELECT row_to_json(j) FROM (SELECT ${PG_COLLATION_COLUMNS} ${where}) j) END AS judged ` +
            `FROM (VALUES ${batch
               .map(
                  (t) =>
                     `(${lit(t.key)}, to_regclass(${lit(TablePath.render(t.parts, dialect))}))`,
               )
               .join(", ")}) AS r(k, oid) ` +
            "JOIN pg_attribute a ON a.attrelid = r.oid " +
            "WHERE a.attnum > 0 AND NOT a.attisdropped) x",
         keys: batch.map((t) => t.key),
         collationsOf: (rows: Record<string, unknown>[]) => {
            const byKey = new Map<string, Map<string, string | null>>();
            for (const r of rows) {
               const key = String(field(r, "key"));
               const id = field(r, "id");
               const columns = byKey.get(key) ?? new Map();
               columns.set(
                  String(field(r, "name")),
                  typeof id === "string"
                     ? postgresColumnCollation(
                          id,
                          postgresJudged(judgedOf(field(r, "judged"))),
                       )
                     : null,
               );
               byKey.set(key, columns);
            }
            return new Map(
               [...byKey].map(([key, byColumn]) => [
                  key,
                  { byColumn, otherwise: null },
               ]),
            );
         },
      }));
   },
   liveCollationReads(sql, columns, dialect) {
      const select = columns
         .map(
            (c, i) =>
               `(SELECT row_to_json(j) FROM (SELECT ${PG_COLLATION_COLUMNS} FROM pg_collation c, pg_database d ` +
               `WHERE c.oid = (pg_collation_for((SELECT b.${quoteIdentifier(c, dialect)} FROM (${sql}) b WHERE false)))::regcollation ` +
               `AND d.datname = current_database()) j) AS c${i}`,
         )
         .join(", ");
      return {
         statements: [`SELECT row_to_json(x) AS row FROM (SELECT ${select}) x`],
         judge: ([rows]: Record<string, unknown>[][]) => {
            const row = rows?.[0];
            return new Map(
               columns.map((c, i) => [
                  c,
                  postgresJudged(
                     judgedOf(row ? field(row, `c${i}`) : undefined),
                  ),
               ]),
            );
         },
      };
   },
   readsTableMetadata: true,
   relationKindRead(this: DialectSql, parts, dialect) {
      return {
         sql:
            "SELECT row_to_json(x) AS row FROM (SELECT c.relkind::text AS kind " +
            `FROM pg_class c WHERE c.oid = to_regclass(${this.literal(TablePath.render(parts, dialect), dialect)})) x`,
         read: ([row]: Record<string, unknown>[]) => {
            const kind = row ? field(row, "kind") : undefined;
            if (typeof kind !== "string") return "not_found";
            return Object.hasOwn(POSTGRES_RELKINDS, kind)
               ? POSTGRES_RELKINDS[kind]
               : "relation";
         },
      };
   },
   defaultCollationRead: () => ({
      sql:
         "SELECT row_to_json(x) AS row FROM (" +
         `SELECT ${PG_COLLATION_IDENTITY} AS id, ${PG_COLLATION_COLUMNS} ${PG_DEFAULT_COLLATION_FROM}) x`,
      judge: ([row]: Record<string, unknown>[]) => {
         const id = row ? field(row, "id") : undefined;
         return typeof id === "string"
            ? postgresColumnCollation(id, postgresJudged(row))
            : null;
      },
   }),
   tableStatsRead(this: DialectSql, _parts, dialect, quoted) {
      return postgresStatsRead(this.literal(quoted, dialect));
   },
   timestampLiteral: (text: string, zoned: boolean) =>
      zoned ? `TIMESTAMPTZ '${text}+00:00'` : `TIMESTAMP '${text}'`,
   // numeric and float8 both spell NaN and ±Infinity so (numeric's
   // infinities since 14); isfinite() reads only dates and timestamps.
   nonFiniteWatermark: (column: string, numeric: boolean) =>
      numeric
         ? `${column}::text IN ('NaN', 'Infinity', '-Infinity')`
         : `NOT isfinite(${column})`,
   bytewiseWatermark: (column: string) => `${column} COLLATE "C"`,
} satisfies DialectSql);
