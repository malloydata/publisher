// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What each warehouse dialect can do, as one table: the capability flags plan,
 * run and serve decide by, keyed by Malloy's `dialectName` (so BigQuery is
 * `standardsql`, as in `quoting.ts`; no source's `dialectName` is ever
 * "bigquery", so keying by the friendly name would reject every BigQuery
 * source).
 *
 * Capabilities only: whether a dialect can, and how much (its identifier
 * budget), not the SQL it is asked in. The text that differs by dialect is
 * the port's other half, each dialect's SQL row (`service/materialization/run/sql/`).
 *
 * An allowlist, not a probe: a dialect this table does not name has no
 * capability (and the least leaf budget), so whatever asks refuses it or
 * rebuilds in full. Adding a dialect
 * is a row here, and the record is total, so a missing flag does not compile.
 *
 * The one leaf both sides read: materialization's layers, and the
 * connection-type registry (`service/connections/types/`), whose `canPersist` is a
 * row's {@link DialectFacts.readOnly}, so neither keeps a copy.
 *
 * Every row is frozen: a dialect's capabilities change only here.
 */

/** Every dialect a decision branches on: Malloy's registered dialects. */
export type DialectName =
   | "duckdb"
   | "postgres"
   | "standardsql"
   | "snowflake"
   | "databricks"
   | "trino"
   | "presto"
   | "mysql"
   | "sqlserver";

/**
 * The dialect every storage destination speaks (DuckDB and DuckLake are both
 * DuckDB-family): the dialect of a stored table's DDL, DML and identifier
 * quoting, which is NOT its source's.
 */
export const STORAGE_DIALECT: DialectName = "duckdb";

/** One dialect's capability flags. */
export interface Capabilities {
   /**
    * A bounded watermark range can be rendered and probed FOR it, the source
    * side of an incremental refresh: it has literal spellings for every
    * watermark type and a decodable table path.
    */
   incrementalSourceRange: boolean;
   /**
    * Its transactional delta apply is proven, the target side, where the DML
    * lands.
    */
   incrementalTargetDml: boolean;
   /** It has a `MERGE INTO` statement, which `merge_key=` needs. */
   merge: boolean;
   /**
    * Its `MERGE` exists only from a server version on (Postgres 15), so a
    * merge refresh probes the server's version first.
    */
   mergeGatedByServerVersion: boolean;
   /**
    * DDL is transactional and a swap reaches one session, so a build's swap
    * is one transaction. Not
    * Snowflake, MySQL, Databricks or Trino, which commit DDL as it runs, nor
    * BigQuery, which refuses DROP and RENAME in a transaction, nor SQL
    * Server, whose transactional DDL does not cover this rename.
    */
   transactionalSwap: boolean;
   /**
    * Its relations' comments can be read back by the shared relation probe.
    * MySQL and Presto are probed by the ownership mark's own queries.
    */
   relationProbe: boolean;
   /** What holds a table's name can be read, and the table marked as owned. */
   tableOwnership: boolean;
   /**
    * A table needs a container its connection does not give it (BigQuery: a
    * dataset), which only a `name=` can supply.
    */
   needsQualifiedTable: boolean;
   /**
    * A database-tier table cannot hold two column names that differ only by
    * case: it refuses the second (BigQuery), or renames it (DuckDB stores
    * `name_1`, so reading `name` reads the other column). A `storage=`
    * destination cannot on any dialect. A Postgres or Snowflake table, whose
    * quoted names keep their case, holds both.
    */
   caseBlindColumnNames: boolean;
   /**
    * Of two column names that differ only by case, the table keeps the
    * second under another name (DuckDB: `name_1`) rather than refusing it,
    * so the build succeeds and reading `name` reads the first column. Only
    * meaningful with {@link caseBlindColumnNames}.
    */
   renamesCaseFoldedColumn: boolean;
   /**
    * A stored table can hold nested (array and record) columns that Malloy
    * reads back as it built them. Not Malloy's `supportsNesting`, which says
    * whether a query can nest (`dialect_malloy_limits.spec.ts`).
    */
   nestedColumns: boolean;
   /**
    * Its driver returns a 64-bit integer with every digit, whatever Malloy's
    * dialect says (DuckDB inherits `supportsBigIntPrecision: false` from its
    * Postgres base, yet keeps every digit).
    */
   driverKeepsBigIntegers: boolean;
   /**
    * Its live answer rounds a 64-bit integer past 2^53 through JSON in the
    * way measured (to the nearest double, a BigInt below 1e21 and a number
    * from it), so an extract's answer is read exactly and rounded the same
    * way after it runs (`live_big_integers.ts`). Postgres alone: the other
    * dialects whose live answer rounds are unmeasured.
    */
   liveRoundsBigIntegersMeasured: boolean;
   /**
    * Its live answer writes a float4 as the shortest text that reads back as
    * it (Postgres's `float4out`, through its JSON stage), so an extract's
    * answer's float4 values, which a DuckDB read widens to a double, are
    * written the same way after it runs (`live_float4.ts`).
    */
   liveWritesFloat4Shortest: boolean;
   /**
    * Its `CAST` takes an integer type by its catalog name. Not MySQL, whose
    * `CAST` names no integer type (`CAST(x AS bigint)` is a syntax error).
    */
   castsToIntegerType: boolean;
   /**
    * Its one type Malloy reads as a `bigint` number, when it has exactly one
    * (BigQuery's INT64): a column whose field is one is that type, captured
    * or not. Undefined: none is inferred.
    */
   onlyBigIntegerType: string | undefined;
   /**
    * The type its tables hold a sum of BIGINTs in, with every digit, where
    * Malloy reads that type as a float (Postgres's `numeric`; in DuckLake the
    * `DECIMAL(38,0)` a build writes for a `HUGEINT`): a column of it is read
    * as a big integer where live's field is one. Undefined: Malloy reads the
    * type of such a sum as a `bigint` number, or none is known.
    */
   bigIntegerSumType: string | undefined;
   /**
    * The type a {@link bigIntegerSumType} column is cast to, which holds
    * every value of it and which Malloy reads as a `bigint` number. Undefined
    * where no type is both (Postgres): a `bigint` zero is added instead.
    */
   bigIntegerSumCast: string | undefined;
   /**
    * Table names resolve case-insensitively, quoted or not (SQL Server under
    * its default collation). Not MySQL, where it depends on the server's
    * `lower_case_table_names`, which Publisher cannot see.
    */
   foldsTableNameCase: boolean;
   /**
    * The incremental refresh decodes a stored table's path into the raw
    * identifiers its catalog compares (`quoting.ts`'s `foldedTablePathParts`: a bare
    * segment folded as the engine folds it, a quoted one kept), so it probes
    * the target's columns (`run/incremental_apply.ts`,
    * decodeTablePathSegments): Postgres, Snowflake, BigQuery, and DuckDB (a
    * storage destination's `<destination>.[<schema>.]<name>`). Elsewhere a
    * refresh seeds.
    */
   decodedTablePath: boolean;
   /**
    * Publisher's sessions on it run in UTC, so a stored timestamp reads alike
    * with or without its zone: a column altered from one to the other after
    * its build is no drift (DuckDB). Elsewhere the session's zone is the
    * warehouse's, which Publisher cannot see.
    */
   utcSessions: boolean;
   /**
    * An incremental extract's naive `timestamp` watermark bound reads exactly
    * at an origin of this dialect: the naive literal is compared with a naive
    * column as written (Postgres, DuckDB, and SQL Server, which has no
    * session time zone), BigQuery's TIMESTAMP is UTC by
    * definition, or the passthrough session's zone is pinned to UTC
    * (Snowflake, MySQL). Elsewhere such an extract is refused at load
    * (`extract-watermark-unsupported`).
    */
   naiveWatermarkExact: boolean;
   /**
    * A string comparison can be forced bytewise at an origin of this
    * dialect, whatever the column's collation (Postgres `COLLATE "C"`,
    * BigQuery's and Snowflake's `COLLATE(col, '')`, DuckDB's default), so an
    * incremental extract's string watermark bounds the rows its bytewise copy
    * deletes. Elsewhere such an extract is refused at load
    * (`extract-watermark-unsupported`).
    */
   bytewiseStringCompare: boolean;
   /**
    * The longest leaf a table Publisher names itself may have
    * (`domain/table_name.ts`): its identifier limit less the 13 characters a
    * build appends for its staging and aside copies, capped at 120 for
    * readability. 50 for Postgres (and Redshift, which connects as
    * `postgres`), MySQL, Trino and Presto (whose limit is the catalog's behind
    * it, 63 or 64 over Postgres or MySQL), and for a dialect this table does
    * not name; 128 less 13 for SQL Server; 120 for the rest. Not Malloy's
    * `maxIdentifierLength`, which is Malloy's own limit, not the warehouse's
    * (`dialect_malloy_limits.spec.ts`).
    */
   leafBudget: number;
   /**
    * An extract build's DuckDB passthrough reads some of its exact decimals
    * as DOUBLE (Postgres: an unconstrained `numeric`, a `numeric(p,s)` with
    * p > 38, and every numeric expression), so the build reads those columns
    * as the warehouse's text and stores the DECIMAL that holds them
    * (`run/passthrough/postgres.ts`). BigQuery's NUMERIC and
    * Snowflake's NUMBER already arrive as DECIMAL.
    */
   passthroughNumericAsDouble: boolean;
   /**
    * A table the session's grants do not show is missing from its catalog
    * views (Snowflake, MySQL), so a probe that finds none cannot tell a
    * dropped table from a hidden one.
    */
   catalogHidesTables: boolean;
   /**
    * How a string column's comparison is read, for a gate or a `where:` an
    * extract's copy re-applies byte-exact (`serve/admission_lookup.ts`):
    * `binary` (always byte-exact), `instance` (byte-exact unless the DuckDB
    * instance sets a `default_collation` or a `COLLATE` is written), `column`
    * (the column's own collation, read with Postgres's `pg_collation_for`),
    * `dataset` (byte-exact unless a table the query reads holds a column or
    * field with a collation, read from its BigQuery dataset's
    * `INFORMATION_SCHEMA`, or a `COLLATE` is written); absent when it
    * cannot be read, which keeps no gate over a string column there. A fact
    * only: the code that reads it is the dialect's collation reader
    * (`serve/collation/`), whose scope a spec holds to this value.
    */
   stringCollation: "binary" | "instance" | "column" | "dataset" | undefined;
   /**
    * Whether its catalog is asked which columns a table holds as they were
    * written (`connections/real_columns.ts`). `text_unproved`: a text column
    * is one only once `TEXT_IS_PROVED` (`real_tables.ts`) says so.
    */
   realColumns: "read" | "text_unproved" | undefined;
   /**
    * Whether its connector describes a SELECT's output without running it
    * or creating anything (`fetchSchemaForSQLStruct`): DuckDB's `DESCRIBE`,
    * Postgres's `LIMIT 0` row descriptor, BigQuery's dry run. Elsewhere a
    * describe may run the statement (MySQL's `CREATE TEMPORARY TABLE … AS`)
    * or create an object (a Snowflake or Databricks temporary view), so
    * simulated materialization predicts from the declared output instead.
    */
   describesWithoutRunning: boolean;
   /**
    * The column types its `GROUP BY` refuses. `malloy`: Malloy types
    * (`json`, `array`, `record`). `native`: a `sql native` field's raw type
    * in lower case (BigQuery's `geography`, Postgres's `json`, which Malloy
    * reads as native beside `jsonb`, which groups), and an array of one. A
    * pair table's build groups by every stored column, so a pair table
    * holding one is refused at plan. Undefined: none is known.
    */
   ungroupableTypes:
      | { malloy: readonly string[]; native: readonly string[] }
      | undefined;
   /**
    * Whether two of its integer types that Malloy records alike, as a
    * `bigint` number with no native type, compare through a DOUBLE: DuckDB's
    * `HUGEINT` against `UHUGEINT` (each other integer pair it compares in an
    * integer type). An inlined join's bigint key is then proven only by
    * reading both sides' native types at build (`KeyTypeProbe`). No other
    * dialect has an unsigned 128-bit integer.
    */
   mixedBigintKeys: boolean;
   /**
    * The key types its `GROUP BY` is not yet proven to group as its `=`
    * compares them, so an inlined join_one keyed on one is refused: its
    * uniqueness check could be finer than the join and pass a fan-out. A
    * Malloy type, or a native type pattern. Undefined: none.
    */
   unprovenKeyGrouping:
      | { malloy: readonly string[]; native: RegExp; what: string }
      | undefined;
   /**
    * Its native type names (as its catalog spells them, compared whole,
    * trimmed and case-blind) that are an IEEE 754 binary64 whose comparisons are
    * DuckDB's: NaN equal to itself and above every other value. An
    * extract's copy holds such a column as a DuckDB DOUBLE bit for bit, so a
    * gate or a scope compares the copy as live compares the column
    * (`domain/gate_policy.ts`). Not BigQuery's FLOAT64, whose comparisons
    * with NaN are false, nor a 4-byte float (Postgres's and DuckDB's
    * `real`), whose comparison with a decimal literal rounds the literal to
    * a 4-byte float live and not on the copy. Undefined: none.
    */
   binary64Types: readonly string[] | undefined;
   /**
    * A query that reads a joined number which a stored table's record does not give
    * exactly is answered live, whatever it reads it for. Postgres alone: on Snowflake a
    * whole number is a `NUMBER(38,0)` unless its column says otherwise, so most inlined
    * joins would leave their tables, and MySQL's are not measured. A condition is judged
    * on no such number on any dialect (`reads/record_reads.ts`).
    */
   answersInexactLive: boolean;
   /**
    * Where a database table's container (the dataset or schema a `name=`
    * places it in) is read, to refuse a table whose container does not exist
    * (`container_not_found`, run/target_container_read.ts): `dataset`, a
    * BigQuery dataset's metadata, in a project and location; `pg_namespace`,
    * Postgres's schemas in the connection's database; `schemata`, an
    * `information_schema.schemata` a database qualifies (Snowflake);
    * `duckdb_schemas`, DuckDB's schemas and attached databases. Undefined:
    * not checked, and the build finds out.
    */
   containerCatalog:
      | "dataset"
      | "pg_namespace"
      | "schemata"
      | "duckdb_schemas"
      | undefined;
   /**
    * Its collation names are told apart by case (Postgres, where `"en_US"`
    * and `"en_us"` are two collations), so a column contract compares them
    * exactly; elsewhere but for case (`column_contract.ts`).
    */
   caseSensitiveCollationNames: boolean;
}

/**
 * What a dialect is, beside what it can do: facts its row carries that are
 * no engine behaviour to probe (`dialect_evidence.ts` asks evidence only of
 * {@link Capabilities}).
 */
export interface DialectFacts {
   /**
    * Its connections cannot hold a table: the connector creates none and has
    * no PersistSQLResults (SQL Server), so a database `#@ persist` is refused
    * at load (`connection_cannot_hold_table`), and the registry reports its
    * connection types' `canPersist` false. A deny flag, so a dialect this
    * table does not name stays writable.
    */
   readOnly: boolean;
   /**
    * Its connector carries a statement's query metadata beside the
    * statement (a BigQuery job label, a Snowflake `QUERY_TAG`), not as a
    * leading SQL comment in its text, so tagging a statement leaves its
    * text, and a result cache keyed by it, as they were.
    */
   nativeQueryTag: boolean;
   /**
    * How a build statement a dead process left running is found and
    * cancelled (run/orphan_statements.ts): `in_process` (it died with the
    * process: DuckDB), `backend` (a Postgres backend, by its pid, start and
    * `application_name`), `job_labels` (BigQuery jobs, by the run's label),
    * `query_tag` (Snowflake queries, by the run's `QUERY_TAG`). Undefined:
    * it cannot be, and a staging table it may write stays owed.
    */
   orphanStatements:
      | "in_process"
      | "backend"
      | "job_labels"
      | "query_tag"
      | undefined;
   /**
    * A staging table's CTAS and the comment that stamps its build run as one
    * statement string, committed together (Postgres's simple query protocol
    * runs a multi-statement string as one transaction): no crash leaves a
    * complete staging table without its stamp. Elsewhere the stamp is
    * written right after the CTAS (database_build_strategy.ts).
    */
   stampsWithCreate: boolean;
   /**
    * How an in-place write (a delta, a full refresh's swap) is fenced
    * against a stale worker (domain/fence.ts): `keyed`, a fence table with a
    * primary key whose row is seeded with `ON CONFLICT DO NOTHING`
    * (Postgres); `unkeyed`, one with no key, since a DuckLake table takes no
    * constraint, seeded only when missing (DuckDB). Undefined: its in-place
    * writes are not fenced, and rely on the fresh generation.
    */
   inPlaceFence: "keyed" | "unkeyed" | undefined;
   /**
    * The name an author would recognize in a message, where Malloy's is not
    * it (`standardsql (BigQuery)`). Undefined: Malloy's own.
    */
   displayName: string | undefined;
}

/** One dialect's row: its capabilities and its facts. */
export type DialectRow = Capabilities & DialectFacts;

const NONE: DialectRow = Object.freeze({
   incrementalSourceRange: false,
   incrementalTargetDml: false,
   merge: false,
   mergeGatedByServerVersion: false,
   transactionalSwap: false,
   relationProbe: false,
   tableOwnership: false,
   needsQualifiedTable: false,
   caseBlindColumnNames: false,
   renamesCaseFoldedColumn: false,
   nestedColumns: false,
   driverKeepsBigIntegers: false,
   liveRoundsBigIntegersMeasured: false,
   liveWritesFloat4Shortest: false,
   castsToIntegerType: false,
   onlyBigIntegerType: undefined,
   bigIntegerSumType: undefined,
   bigIntegerSumCast: undefined,
   foldsTableNameCase: false,
   decodedTablePath: false,
   utcSessions: false,
   naiveWatermarkExact: false,
   bytewiseStringCompare: false,
   leafBudget: 50,
   passthroughNumericAsDouble: false,
   catalogHidesTables: false,
   stringCollation: undefined,
   realColumns: undefined,
   describesWithoutRunning: false,
   ungroupableTypes: undefined,
   mixedBigintKeys: false,
   unprovenKeyGrouping: undefined,
   binary64Types: undefined,
   answersInexactLive: false,
   containerCatalog: undefined,
   caseSensitiveCollationNames: false,
   readOnly: false,
   nativeQueryTag: false,
   orphanStatements: undefined,
   stampsWithCreate: false,
   inPlaceFence: undefined,
   displayName: undefined,
});

/** Each dialect's capabilities. */
export const CAPABILITIES: Record<DialectName, DialectRow> = {
   duckdb: Object.freeze({
      ...NONE,
      caseBlindColumnNames: true,
      renamesCaseFoldedColumn: true,
      incrementalSourceRange: true,
      incrementalTargetDml: true,
      merge: true,
      transactionalSwap: true,
      orphanStatements: "in_process",
      inPlaceFence: "unkeyed",
      relationProbe: true,
      tableOwnership: true,
      nestedColumns: true,
      driverKeepsBigIntegers: true,
      bigIntegerSumType: "DECIMAL(38,0)",
      bigIntegerSumCast: "HUGEINT",
      castsToIntegerType: true,
      foldsTableNameCase: true,
      decodedTablePath: true,
      utcSessions: true,
      naiveWatermarkExact: true,
      bytewiseStringCompare: true,
      leafBudget: 120,
      stringCollation: "instance",
      realColumns: "read",
      describesWithoutRunning: true,
      mixedBigintKeys: true,
      binary64Types: ["DOUBLE", "FLOAT8"],
      containerCatalog: "duckdb_schemas",
   }),
   postgres: Object.freeze({
      ...NONE,
      orphanStatements: "backend",
      stampsWithCreate: true,
      inPlaceFence: "keyed",
      caseSensitiveCollationNames: true,
      containerCatalog: "pg_namespace",
      naiveWatermarkExact: true,
      bytewiseStringCompare: true,
      stringCollation: "column",
      realColumns: "read",
      describesWithoutRunning: true,
      passthroughNumericAsDouble: true,
      incrementalSourceRange: true,
      incrementalTargetDml: true,
      merge: true,
      mergeGatedByServerVersion: true,
      decodedTablePath: true,
      transactionalSwap: true,
      relationProbe: true,
      tableOwnership: true,
      bigIntegerSumType: "numeric",
      castsToIntegerType: true,
      liveRoundsBigIntegersMeasured: true,
      liveWritesFloat4Shortest: true,
      // `format_type` spells float8 and float(25..53) so.
      binary64Types: ["DOUBLE PRECISION"],
      answersInexactLive: true,
      // No equality operator: "could not identify an equality operator for
      // type json" (and its arrays). `jsonb` groups.
      ungroupableTypes: {
         malloy: [],
         native: [
            "json",
            "xml",
            "point",
            "line",
            "lseg",
            "box",
            "path",
            "polygon",
            "circle",
            "txid_snapshot",
            "pg_snapshot",
         ],
      },
   }),
   standardsql: Object.freeze({
      ...NONE,
      orphanStatements: "job_labels",
      displayName: "standardsql (BigQuery)",
      nativeQueryTag: true,
      decodedTablePath: true,
      naiveWatermarkExact: true,
      bytewiseStringCompare: true,
      incrementalSourceRange: true,
      incrementalTargetDml: true,
      merge: true,
      relationProbe: true,
      tableOwnership: true,
      needsQualifiedTable: true,
      caseBlindColumnNames: true,
      // A BigQuery table holds an ARRAY or STRUCT column natively, and a
      // Malloy nest is stored as one (not as JSON, as on Postgres or
      // Snowflake), so Malloy reads it back as the list or record it built.
      nestedColumns: true,
      castsToIntegerType: true,
      onlyBigIntegerType: "INT64",
      leafBudget: 120,
      stringCollation: "dataset",
      realColumns: "read",
      describesWithoutRunning: true,
      containerCatalog: "dataset",
      ungroupableTypes: {
         malloy: ["json", "array", "record"],
         native: ["geography"],
      },
   }),
   snowflake: Object.freeze({
      ...NONE,
      orphanStatements: "query_tag",
      nativeQueryTag: true,
      containerCatalog: "schemata",
      realColumns: "text_unproved",
      naiveWatermarkExact: true,
      bytewiseStringCompare: true,
      decodedTablePath: true,
      catalogHidesTables: true,
      incrementalSourceRange: true,
      incrementalTargetDml: true,
      merge: true,
      relationProbe: true,
      tableOwnership: true,
      castsToIntegerType: true,
      leafBudget: 120,
      // `TIMESTAMP_TZ` `=` compares the UTC instant; whether GROUP BY puts
      // one instant written at two offsets in one group is unproven. Lift
      // this entry only once the nightly warehouse conformance run
      // (pending) proves it: its Snowflake case writes one instant at two
      // offsets in a joined source, and the build must fail.
      unprovenKeyGrouping: {
         malloy: ["timestamptz"],
         native: /^TIMESTAMP_?TZ\b/i,
         what: "a timestamp with time zone on Snowflake",
      },
      // Every Snowflake float type is a double; its catalog names each
      // `FLOAT`.
      binary64Types: [
         "FLOAT",
         "FLOAT4",
         "FLOAT8",
         "DOUBLE",
         "DOUBLE PRECISION",
         "REAL",
      ],
   }),
   databricks: Object.freeze({
      ...NONE,
      caseBlindColumnNames: true,
      relationProbe: true,
      tableOwnership: true,
      castsToIntegerType: true,
      foldsTableNameCase: true,
      // An extract's build reads on a session it pins to UTC and checks
      // (extracts/databricks_build_session.ts).
      naiveWatermarkExact: true,
      leafBudget: 120,
   }),
   trino: Object.freeze({
      ...NONE,
      caseBlindColumnNames: true,
      relationProbe: true,
      tableOwnership: true,
      castsToIntegerType: true,
      foldsTableNameCase: true,
   }),
   presto: Object.freeze({
      ...NONE,
      caseBlindColumnNames: true,
      tableOwnership: true,
      castsToIntegerType: true,
      foldsTableNameCase: true,
   }),
   mysql: Object.freeze({
      ...NONE,
      caseBlindColumnNames: true,
      catalogHidesTables: true,
      tableOwnership: true,
      naiveWatermarkExact: true,
   }),
   sqlserver: Object.freeze({
      ...NONE,
      readOnly: true,
      caseBlindColumnNames: true,
      relationProbe: true,
      tableOwnership: true,
      castsToIntegerType: true,
      foldsTableNameCase: true,
      naiveWatermarkExact: true,
      leafBudget: 115,
   }),
};

/**
 * Whether `nativeType`, a column's type as `dialect`'s catalog names it, is
 * one of its {@link Capabilities.binary64Types}.
 */
export function isBinary64Type(dialect: unknown, nativeType: string): boolean {
   const named = nativeType.trim().replace(/\s+/g, " ").toUpperCase();
   return capabilitiesOf(dialect).binary64Types?.includes(named) === true;
}

/** A dialect's row; no capability for a dialect the table does not name. */
export function capabilitiesOf(dialect: unknown): DialectRow {
   const name = registeredDialect(dialect);
   return name === undefined ? NONE : CAPABILITIES[name];
}

/**
 * Whether `dialect` reads string collations per dataset (BigQuery's
 * `INFORMATION_SCHEMA`), not off a statement or the instance: a table's are
 * read from its dataset's catalog, and a build SQL's from a dry run.
 */
export function readsCollationsPerDataset(dialect: unknown): boolean {
   return capabilitiesOf(dialect).stringCollation === "dataset";
}

/**
 * `dialect` as a registered dialect, or undefined for one this table does not
 * name. A caller holding a connection's own `dialectName` (a string) narrows
 * it here once, so its branches compare a `DialectName` and a switch over it
 * is checked for a missing case.
 */
export function registeredDialect(dialect: unknown): DialectName | undefined {
   return typeof dialect === "string" && Object.hasOwn(CAPABILITIES, dialect)
      ? (dialect as DialectName)
      : undefined;
}

/** The dialects that have a capability or fact (any but the leaf budget, a number). */
export function dialectsWith(
   capability: Exclude<keyof DialectRow, "leafBudget">,
): ReadonlySet<DialectName> {
   return new Set(
      (Object.keys(CAPABILITIES) as DialectName[]).filter(
         (d) => CAPABILITIES[d][capability],
      ),
   );
}

/** A dialect set as message text, e.g. `postgres, standardsql (BigQuery)`. */
export function describeDialects(dialects: ReadonlySet<string>): string {
   return [...dialects]
      .sort()
      .map((d) => capabilitiesOf(d).displayName ?? d)
      .join(", ");
}
