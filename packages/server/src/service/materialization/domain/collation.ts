// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How a string column compares, as data and pure rules: the three-way
 * judgement every collation read answers (`Collation`), the Postgres
 * catalog's collation rows judged and identified (shared by the serve
 * side's per-query reads and a build's contract capture), and a DuckDB
 * table's column collations read from its definition, where its catalog
 * does not list them.
 *
 * Pure: the SQL here is text a caller runs.
 */

/**
 * How a string column compares: byte-exact under every operator (`binary`),
 * byte-exact for equality only (`deterministic`), or not known to be either
 * (`unknown`, which fails closed).
 */
export type Collation = "binary" | "deterministic" | "unknown";

/** The normalised identity of a byte-wise collation, on any engine. */
export const BINARY_COLLATION = "binary";

/**
 * A Postgres collation row, judged: the database default by the database's
 * own collation and locale provider (an ICU default is deterministic, never
 * binary, whatever `datcollate` says), any other by its own row. Binary under
 * a libc `C`, `POSIX` or `C.UTF-8`, and under the builtin provider (Postgres 17+:
 * `pg_c_utf8`, `ucs_basic`, `pg_unicode_fast`, or a database created with
 * it), which orders and compares by code point, as UTF-8 bytes do.
 */
export function postgresJudged(
   row: Record<string, unknown> | undefined,
): Collation {
   if (!row) return "unknown";
   // libc `C`, `POSIX`, and `C.UTF-8` (its codeset spelled any way; the
   // locale name itself compares exactly),
   // which glibc orders by code point, as UTF-8 bytes do.
   const binaryName = (c: unknown) =>
      typeof c === "string" &&
      (c === "C" || c === "POSIX" || /^C\.[Uu][Tt][Ff]-?8$/.test(c));
   if (row.name === "default") {
      if (row.dbp === "b") return "binary";
      return row.dbp !== "i" && binaryName(row.dbc)
         ? "binary"
         : "deterministic";
   }
   if (row.det !== true) return "unknown";
   if (row.prov === "b") return "binary";
   return row.prov === "c" && binaryName(row.cc) ? "binary" : "deterministic";
}

/** The columns {@link postgresJudged} reads, from `pg_collation c, pg_database d`. */
export const PG_COLLATION_COLUMNS =
   "c.collname AS name, c.collisdeterministic AS det, c.collcollate AS cc, c.collprovider AS prov, d.datcollate AS dbc, to_jsonb(d) ->> 'datlocprovider' AS dbp";

/**
 * The resolved identity of a Postgres collation, from `pg_collation c` and
 * `pg_database d`: the database default by the database's own provider and
 * locale, any other by its provider, determinism and locale, each with the
 * library version it was recorded under (two clusters on different ICU or
 * libc versions do not match). Never by name, since `default` and a
 * same-named collation mean other things in other databases. An explicit
 * column collation equal to the database default reads as another identity:
 * that over-blocks, never under-blocks.
 */
export const PG_COLLATION_IDENTITY = `CASE WHEN c.collname = 'default' AND c.collnamespace = 'pg_catalog'::regnamespace THEN concat_ws('|', 'db', coalesce(to_jsonb(d) ->> 'datlocprovider', ''), d.datcollate, d.datctype, coalesce(to_jsonb(d) ->> 'daticulocale', ''), coalesce(to_jsonb(d) ->> 'datlocale', ''), coalesce(to_jsonb(d) ->> 'daticurules', ''), coalesce(to_jsonb(d) ->> 'datcollversion', '')) ELSE concat_ws('|', 'coll', c.collprovider, c.collisdeterministic::text, coalesce(c.collcollate, ''), coalesce(c.collctype, ''), coalesce(to_jsonb(c) ->> 'colliculocale', ''), coalesce(to_jsonb(c) ->> 'colllocale', ''), coalesce(to_jsonb(c) ->> 'collicurules', ''), coalesce(to_jsonb(c) ->> 'collversion', '')) END`;

/**
 * The FROM of a read of the database's default collation: `pg_collation c`
 * at its `default` row (in `pg_catalog`, so a user collation named
 * `default` is not read) and `pg_database d` at the current database, which
 * {@link PG_COLLATION_IDENTITY} and {@link PG_COLLATION_COLUMNS} read.
 */
export const PG_DEFAULT_COLLATION_FROM =
   "FROM pg_collation c, pg_database d WHERE c.collname = 'default' AND c.collnamespace = 'pg_catalog'::regnamespace AND d.datname = current_database()";

/**
 * One table's column collations as a catalog read finds them: each named
 * column's identity (null: it has none, not a string), and what a column
 * the read did not name holds (`otherwise`; null: unknown).
 */
export interface TableCollations {
   byColumn: ReadonlyMap<string, string | null>;
   otherwise: string | null;
   /**
    * DuckDB: the reading session's `default_collation`, as an identity
    * ({@link duckdbDefaultCollation}), which every column declared with no
    * `COLLATE` compares under. Absent where it is not read.
    */
   defaultCollation?: string;
}

/**
 * A DuckDB session's `default_collation` setting as an identity: unset or
 * empty compares bytes (`binary`), any other reads `duckdb:<name>`
 * (lower-cased).
 */
export function duckdbDefaultCollation(setting: unknown): string {
   const name = typeof setting === "string" ? setting.trim().toLowerCase() : "";
   return name === "" || name === "binary"
      ? BINARY_COLLATION
      : `duckdb:${name}`;
}

/** The collation identity of `column` in `t`, matched exactly then case-blind. */
export function collationOf(t: TableCollations, column: string): string | null {
   if (t.byColumn.has(column)) return t.byColumn.get(column) ?? null;
   const folded = [...t.byColumn.keys()].filter(
      (k) => k.toLowerCase() === column.toLowerCase(),
   );
   if (folded.length === 1) return t.byColumn.get(folded[0]) ?? null;
   return t.otherwise;
}

/**
 * Each column's collation in a DuckDB table, from the table's definition
 * (`duckdb_tables().sql`): DuckDB's catalog lists no column collation, so
 * a column declared `COLLATE <name>` reads `duckdb:<name>` (lower-cased)
 * and every other column `binary`. A definition naming a `COLLATE` this
 * read cannot attribute to one column reads every column as
 * `duckdb:unplaced`, which matches no other. The instance's
 * `default_collation` is the reading session's, not the table's: the
 * catalog read records it beside these (`TableCollations.defaultCollation`).
 */
export function duckdbTableCollations(definition: string): TableCollations {
   const byColumn = new Map<string, string | null>();
   const declared =
      /("(?:[^"]|"")+"|[A-Za-z_][A-Za-z0-9_$]*)\s+[A-Za-z][A-Za-z0-9_]*(?:\s*\([^)]*\))?\s+COLLATE\s+("(?:[^"]|"")+"|[A-Za-z0-9_.]+)/gi;
   let match: RegExpExecArray | null;
   let count = 0;
   while ((match = declared.exec(definition)) !== null) {
      count++;
      byColumn.set(
         unquoted(match[1]),
         `duckdb:${unquoted(match[2]).toLowerCase()}`,
      );
   }
   const total = (definition.match(/\bCOLLATE\b/gi) ?? []).length;
   return total > count
      ? { byColumn: new Map(), otherwise: "duckdb:unplaced" }
      : { byColumn, otherwise: BINARY_COLLATION };
}

/** A name with its double quotes off. */
function unquoted(name: string): string {
   return /^".*"$/.test(name) ? name.slice(1, -1).replace(/""/g, '"') : name;
}

/**
 * The `collation_name` values BigQuery's `INFORMATION_SCHEMA` gives a column
 * with no collation, upper-cased and trimmed: the literal string `'NULL'`
 * (what it reports for an uncollated column), and the empty string. A real
 * NULL reads the same. One list, read by {@link bigqueryNamesNoCollation}
 * and {@link bigqueryCollatedSql}, so a build's contract capture and the
 * serve side's catalog reads agree on which columns are collated.
 */
const BQ_NO_COLLATION = ["", "NULL"] as const;

/** Whether a BigQuery `collation_name` names no collation ({@link BQ_NO_COLLATION}). */
export function bigqueryNamesNoCollation(name: unknown): boolean {
   return (
      typeof name !== "string" ||
      (BQ_NO_COLLATION as readonly string[]).includes(name.trim().toUpperCase())
   );
}

/**
 * {@link bigqueryNamesNoCollation}'s negation as a BigQuery SQL predicate over
 * `column`: true where it names a collation.
 */
export function bigqueryCollatedSql(column: string): string {
   return `UPPER(TRIM(COALESCE(${column}, ''))) NOT IN (${BQ_NO_COLLATION.map((v) => `'${v}'`).join(", ")})`;
}

/**
 * A BigQuery column's `collation_name` as an identity: one that names no
 * collation ({@link bigqueryNamesNoCollation}) compares bytes (`binary`),
 * any other reads `bigquery:<name>`.
 */
export function bigqueryColumnCollation(name: unknown): string {
   return bigqueryNamesNoCollation(name)
      ? BINARY_COLLATION
      : `bigquery:${(name as string).trim()}`;
}

/**
 * The collation identity a BigQuery dry run's result schema
 * (`statistics.query.schema`) gives the output field at `path`: each
 * segment matched by its exact name, else by the one name equal to it
 * case-blind (BigQuery's names are case-insensitive), through a record's
 * `fields`. A field naming no collation ({@link bigqueryNamesNoCollation})
 * is `binary`, any other `bigquery:<name>`. A record is judged by its
 * members, never by itself, since BigQuery reports a record's own
 * collation as none whatever its members hold: it is collated when any
 * member is, at any depth, and `binary` otherwise. Undefined when the path
 * is not in the schema, which reads unknown.
 */
export function bigqueryResultIdentity(
   schema: unknown,
   path: readonly string[],
): string | undefined {
   let fields: unknown = (schema as { fields?: unknown } | null)?.fields;
   let field: Record<string, unknown> | undefined;
   for (const segment of path) {
      if (!Array.isArray(fields)) return undefined;
      const named = (fields as unknown[]).filter(
         (f): f is Record<string, unknown> =>
            f !== null && typeof f === "object",
      );
      field =
         named.find((f) => f.name === segment) ??
         ((folded) => (folded.length === 1 ? folded[0] : undefined))(
            named.filter(
               (f) =>
                  typeof f.name === "string" &&
                  f.name.toLowerCase() === segment.toLowerCase(),
            ),
         );
      if (field === undefined) return undefined;
      fields = field.fields;
   }
   if (field === undefined) return undefined;
   return collatedMember(field, 0) ?? BINARY_COLLATION;
}

/** The first collation a result field or any member of it names, as an identity. */
function collatedMember(
   field: Record<string, unknown>,
   depth: number,
): string | undefined {
   if (depth > 100) return "bigquery:unreadable";
   if (!bigqueryNamesNoCollation(field.collation)) {
      return bigqueryColumnCollation(field.collation);
   }
   if (!Array.isArray(field.fields)) return undefined;
   for (const f of field.fields as unknown[]) {
      if (f === null || typeof f !== "object") continue;
      const found = collatedMember(f as Record<string, unknown>, depth + 1);
      if (found !== undefined) return found;
   }
   return undefined;
}

/**
 * Why a BigQuery dry run could not judge a query's string columns, so each
 * one it leaves unjudged reads unknown (fail closed). A bounded value for a
 * log line, never naming a project:
 *
 * - `no_dry_run`: the I/O runs none (a stand-in);
 * - `setup_sql`: the connection prepends setup SQL, which makes a script of
 *   every statement (no result schema, no table listed);
 * - `dry_run_failed`: the dry run failed (a rate limit, a missing
 *   `bigquery.jobs.create`, a table not found, a wildcard it cannot resolve);
 * - `canary_failed`: the connection's dry run did not report a known
 *   collation (`COLLATE('a', 'und:ci')`) as one, or reported a plain
 *   literal under one, so an absent collation proves nothing there;
 * - `no_statistics`, `not_select` (a script), `no_referenced_tables`,
 *   `too_many_tables` (BigQuery documents a list of more than 50 as
 *   incomplete), `routines` (a persistent function's body may read a table
 *   not listed), `table_without_name`: the job does not say every table;
 * - `referenced_table_unread`: a listed table's dataset could not be read,
 *   or did not list it;
 * - `referenced_table_unsupported`: a listed table is a wildcard table
 *   (`events_*`) or not a base table (an external table, a materialized
 *   view), whose catalog carries no collation to prove: settled, since a
 *   rebuild reads the same;
 * - `referenced_table_collated`: a listed table holds a collated column;
 * - `column_missing`: a column asked for is not in the result schema.
 */
export type DryRunGap =
   | "no_dry_run"
   | "setup_sql"
   | "dry_run_failed"
   | "canary_failed"
   | "no_statistics"
   | "not_select"
   | "no_referenced_tables"
   | "too_many_tables"
   | "routines"
   | "table_without_name"
   | "referenced_table_unread"
   | "referenced_table_unsupported"
   | "referenced_table_collated"
   | "column_missing";

/**
 * Why a stored table's strings compare unknown, in the closed list a
 * build's log carries: a
 * {@link DryRunGap} folded to what an author can act on.
 */
type StringsUnknownReason =
   | "dry_run_failed"
   | "dry_run_unverified"
   | "dry_run_incomplete"
   | "referenced_table_unread"
   | "referenced_table_unsupported"
   | "referenced_table_collated";

/** A field of a BigQuery `tables.get` schema, as far as its type is read. */
interface BigQueryTableGetField {
   name?: string;
   type?: string;
   mode?: string;
   collation?: string;
   maxLength?: string;
   precision?: string;
   scale?: string;
   rangeElementType?: { type?: string };
   fields?: BigQueryTableGetField[];
}

/** The `tables.get` legacy type names, in the names `INFORMATION_SCHEMA` reports. */
const BQ_STANDARD_TYPES: Readonly<Record<string, string>> = {
   INTEGER: "INT64",
   FLOAT: "FLOAT64",
   BOOLEAN: "BOOL",
   RECORD: "STRUCT",
};

/**
 * A `tables.get` field's type as `INFORMATION_SCHEMA.COLUMNS.data_type`
 * spells it: standard names (`INT64`, not `INTEGER`), a parameterized
 * `STRING(10)` or `NUMERIC(10, 2)`, a record as `STRUCT<name TYPE, ...>`,
 * a range as `RANGE<DATE>`, and a repeated field as `ARRAY<...>`.
 */
function bigqueryFieldType(field: BigQueryTableGetField): string {
   const raw = (field.type ?? "").toUpperCase();
   let type = BQ_STANDARD_TYPES[raw] ?? raw;
   if (type === "RANGE") {
      const element = (field.rangeElementType?.type ?? "").toUpperCase();
      type = `RANGE<${BQ_STANDARD_TYPES[element] ?? element}>`;
   } else if (type === "STRUCT") {
      type = `STRUCT<${(field.fields ?? [])
         .map((f) => `${f.name ?? ""} ${bigqueryFieldType(f)}`)
         .join(", ")}>`;
   } else if (field.precision !== undefined) {
      type +=
         field.scale !== undefined
            ? `(${field.precision}, ${field.scale})`
            : `(${field.precision})`;
   } else if (field.maxLength !== undefined) {
      type += `(${field.maxLength})`;
   }
   return field.mode?.toUpperCase() === "REPEATED" ? `ARRAY<${type}>` : type;
}

/**
 * A BigQuery `tables.get` answer read as a catalog read reads the table:
 * each top-level column with its type ({@link bigqueryFieldType}), its
 * collations as `INFORMATION_SCHEMA.COLUMNS.collation_name` gives them
 * ({@link bigqueryColumnCollation}), and the table's default collation.
 * The same identities, so a build may read either.
 */
export function bigqueryTableGetColumns(resource: {
   defaultCollation?: string;
   schema?: { fields?: BigQueryTableGetField[] };
}): {
   columns: { name: string; nativeType: string }[];
   collations: TableCollations;
   defaultCollation: string;
   members: BigQueryFieldPath[];
} {
   const fields = (resource.schema?.fields ?? []).filter(
      (f) => typeof f.name === "string" && f.name !== "",
   );
   return {
      members: fields.flatMap((f) => bigqueryNestedPaths(f, f.name as string)),
      columns: fields.map((f) => ({
         name: f.name as string,
         nativeType: bigqueryFieldType(f),
      })),
      collations: {
         byColumn: new Map(
            fields.map((f) => [
               f.name as string,
               bigqueryColumnCollation(f.collation),
            ]),
         ),
         otherwise: null,
      },
      defaultCollation: bigqueryColumnCollation(resource.defaultCollation),
   };
}

/**
 * One field of a BigQuery table below its top-level columns, as
 * `INFORMATION_SCHEMA.COLUMN_FIELD_PATHS` names it: its dotted path through
 * every `STRUCT` (an `ARRAY<STRUCT>` adds no segment), its type, and its
 * collation identity ({@link bigqueryColumnCollation}).
 */
export interface BigQueryFieldPath {
   readonly path: string;
   readonly nativeType: string;
   readonly collation: string;
}

/** The fields below `field`, a `tables.get` field at `path`, at any depth. */
function bigqueryNestedPaths(
   field: BigQueryTableGetField,
   path: string,
): BigQueryFieldPath[] {
   return (field.fields ?? [])
      .filter((f) => typeof f.name === "string" && f.name !== "")
      .flatMap((f) => {
         const at = `${path}.${f.name as string}`;
         return [
            {
               path: at,
               nativeType: bigqueryFieldType(f),
               collation: bigqueryColumnCollation(f.collation),
            },
            ...bigqueryNestedPaths(f, at),
         ];
      });
}

/**
 * Whether a BigQuery column or field of `nativeType` carries a collation of
 * its own: a `STRING` or an `ARRAY<STRING>`. A `STRUCT` never does, whatever
 * its fields hold; each field carries its own.
 */
export function bigqueryHoldsOwnCollation(nativeType: string): boolean {
   return /^\s*(ARRAY\s*<\s*)?STRING\b/i.test(nativeType);
}

/**
 * A collation identity as a contract records it, read back canonically: a
 * `bigquery:` identity that names no collation (`bigquery:NULL`, which builds
 * of 0.18.0 to 0.18.2 recorded for every uncollated BigQuery string column
 * from the catalog's literal `'NULL'`) is `binary`, which is what such a
 * column compares as and what a capture records for it now. Any other
 * identity is itself.
 */
export function canonicalCollation(identity: string): string {
   const prefix = "bigquery:";
   return identity.startsWith(prefix) &&
      bigqueryNamesNoCollation(identity.slice(prefix.length))
      ? BINARY_COLLATION
      : identity;
}

/**
 * A Postgres column's collation identity as a contract records it: the
 * catalog identity ({@link PG_COLLATION_IDENTITY}) prefixed `postgres:`,
 * or `binary` when the collation is judged binary.
 */
export function postgresColumnCollation(
   identity: string,
   judged: Collation,
): string {
   return judged === "binary" ? BINARY_COLLATION : `postgres:${identity}`;
}

/** One DuckDB identifier in SQL text made by SQL: the column `c`, its quotes doubled. */
const quotedByDuckDB = (c: string) => `replace(${c}, '"', '""')`;

/** How many tables {@link DUCKDB_COLLATIONS_HELD} names as `unplanned`. */
const MAX_UNPLANNED_NAMED = 10;

/**
 * `nested`: how many tables hold a string inside a record, a list or a map
 * under a collation. DuckDB leaves that collation out of the table's
 * definition and of its columns' types, so each such table is planned (no row
 * is read) and the plan's types say it. A table that cannot be planned counts
 * too, and is named in `unplanned`, with its database and schema. The plan is
 * made in a select list over the distinct tables: in a filter, DuckDB would
 * make it once for each column.
 */
const DUCKDB_NESTED_COLLATIONS =
   'SELECT count(*) FILTER (WHERE failed OR regexp_matches(plan, \'"collation":"[^"]\')) AS nested, ' +
   `array_to_string((array_agg(name ORDER BY name) FILTER (failed))[:${MAX_UNPLANNED_NAMED}], ', ') AS unplanned ` +
   "FROM (SELECT name, plan, starts_with(plan, '{\"error\":true') AS failed FROM (SELECT concat_ws('.', d, s, t) AS name, " +
   'json_serialize_plan(format(\'SELECT * FROM "{}"."{}"."{}" WHERE false\', ' +
   `${["d", "s", "t"].map(quotedByDuckDB).join(", ")}), optimize := true)::VARCHAR AS plan ` +
   "FROM (SELECT DISTINCT database_name AS d, schema_name AS s, table_name AS t FROM duckdb_columns() " +
   "WHERE NOT internal AND data_type <> 'VARCHAR' AND contains(data_type, 'VARCHAR') " +
   "AND (database_name, schema_name, table_name) IN (SELECT (database_name, schema_name, table_name) FROM duckdb_tables()))))";

/**
 * How many user definitions in the instance name a `COLLATE`: tables, views,
 * and macros (a macro can return a collated value to a view or a query).
 * Attached databases' definitions are listed too.
 */
const DUCKDB_COLLATE_DEFINITIONS =
   "SELECT (SELECT count(*) FROM duckdb_tables() WHERE NOT internal AND regexp_matches(sql, '\\bcollate\\b', 'i')) + (SELECT count(*) FROM duckdb_views() WHERE NOT internal AND regexp_matches(sql, '\\bcollate\\b', 'i')) + (SELECT count(*) FROM duckdb_functions() WHERE NOT internal AND function_type IN ('macro', 'table_macro') AND (macro_definition IS NULL OR regexp_matches(macro_definition, '\\bcollate\\b', 'i'))) AS n";

/**
 * `n`: {@link DUCKDB_COLLATE_DEFINITIONS}, and the tables that hold a collation
 * their definition does not name ({@link DUCKDB_NESTED_COLLATIONS}, which
 * `unplanned` is of too).
 */
export const DUCKDB_COLLATIONS_HELD = `SELECT named.n + nested AS n, unplanned FROM (${DUCKDB_COLLATE_DEFINITIONS}) named, (${DUCKDB_NESTED_COLLATIONS})`;

/** `t`: each table of a DuckDB instance that has a generated column, in lower case. */
export const DUCKDB_TABLES_THAT_COMPUTE =
   "SELECT DISTINCT lower(table_name) AS t FROM information_schema.columns WHERE is_generated <> 'NEVER'";

/**
 * Why a build's catalog read did not prove its strings byte-exact, when it
 * did not: a read that failed or saw too little. Bounded, so a log line
 * carries one of these and never a driver's text.
 */
type BigQueryBuildUnreadReason =
   /** The build's SQL names a COLLATE, which no catalog read accounts for. */
   | "collate_in_sql"
   /**
    * Author SQL, judged column by column from a dry run of the build's SQL
    * ({@link StringsUnknownReason}): its result schema, and the catalog of
    * each table it references, left a string column unproved.
    */
   | StringsUnknownReason
   /** The connection names no project to read the catalog of. */
   | "no_job_project"
   /** A table the source reads is on another connection. */
   | "table_on_other_connection"
   /** A table path that names no one table (a wildcard, too many segments). */
   | "table_unplaceable"
   /** The project-wide read of the tables' types failed or was denied. */
   | "table_types_unread"
   /** The project-wide read did not list a table the source reads. */
   | "table_not_listed"
   /** A project's regions or collated datasets could not be read. */
   | "project_unread"
   /** A project holds a collated dataset, so an unplaced read may be collated. */
   | "project_collated"
   /** A dataset's own catalog read failed or was denied. */
   | "dataset_unread"
   /** A dataset's own read did not list the table, or not as a table. */
   | "dataset_table_not_listed"
   /**
    * The host a `publisher` proxy forwards to answered for the table, but
    * not in a way that proves each string's collation: a view, a field it
    * did not list, a table with too many fields to read, a column list the
    * proxy cut, collations it read where a build does not, or a host on a
    * release that says neither. The same until the table or the host
    * changes.
    */
   | "host_table_unread"
   /**
    * The host a `publisher` proxy forwards to answered for the table that a
    * read of its own failed: its kind, its collations or its fields. A later
    * read may complete it. The host does not say why its kind did not read,
    * so an account refused `tables.get`, which no later read clears, is
    * labeled this way too.
    */
   | "host_read_failed"
   /** The host a `publisher` proxy forwards to did not answer for the table. */
   | "host_unreachable"
   /** A read threw where none of the above names it. */
   | "read_failed";

/**
 * Where a BigQuery build's failed catalog read was looking, never a
 * credential or a driver's text: the project (the connection's own when the
 * read failed before reaching one), the connection's location (absent: each
 * dataset's location was to be read), and the dataset and table it reached.
 */
export interface BigQueryBuildUnread {
   reason: BigQueryBuildUnreadReason;
   project?: string;
   location?: string;
   dataset?: string;
   table?: string;
   /** The catalog's type for a table read as other than a table. */
   tableType?: string;
   /**
    * This unread's project was refused the project-wide read for want of a
    * permission (a permission reason, not a bare 403 or a rate limit).
    */
   projectReadDenied?: true;
}

/**
 * A package's round of capability reads (`serve/source_capability.ts`'s
 * `CapabilityReadRound`), as a model hands it on to the reader it was given
 * without reading it.
 */
export interface CapabilityRound {
   readonly kind: "capability-read-round";
}

/**
 * Malloy's Postgres query SQL with its final stage taken off: a compiled
 * query ends `SELECT row_to_json(finalStage) as row FROM <stage> AS
 * finalStage`, one JSON column with no collation, so the probe reads the
 * stage it wraps instead, whose `probe_value` keeps its column's collation.
 * SQL with no such stage is returned as it is.
 */
export function unfinalizedPostgresSQL(sql: string): string {
   return sql.replace(
      /\bSELECT row_to_json\(finalStage\) as row FROM (__stage\d+) AS finalStage\s*$/,
      "SELECT * FROM $1",
   );
}

/**
 * Malloy's Postgres query SQL as it writes the same query for a source: its
 * final stage taken off, and the stage that one reads written last, no longer
 * a named one two spaces in. SQL with no such stage is returned as it is.
 */
export function postgresSQLAsSource(sql: string): string {
   const final =
      /\)\nSELECT row_to_json\(finalStage\) as row FROM (__stage\d+) AS finalStage\s*$/.exec(
         sql,
      );
   if (!final) return sql;
   const stage = `${final[1]} AS (\n`;
   const at = sql.lastIndexOf(stage, final.index);
   if (at < 0) return sql;
   const last = sql.slice(at + stage.length, final.index);
   return (
      sql.slice(0, at).replace(/(?:WITH |, )$/, "") +
      last.replace(/(^|\n) {2}/g, "$1")
   );
}
