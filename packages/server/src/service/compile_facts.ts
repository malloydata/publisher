// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Inspection compiles (architecture rule K-1, "policy over data":
 * docs/materialization-architecture.md): a query compiled to READ facts
 * about it — which leg answers, the shape of its result, which tables its
 * SQL reads, which build IDs it looks up — and never to run it.
 *
 * {@link CompileFacts} carries no SQL string and nothing that can produce
 * one: the generated SQL stays inside this module, read through the
 * predicates below. So an inspection can never reach SQL execution; a
 * caller's rows come only from a `CallerRunnable` (`./query_execution.ts`)
 * and a table's build only from a `BuildRunnable` (`./build_statement.ts`).
 * `governance/sql_generation_sites.spec.ts` pins that this module, those
 * two and nothing else turn a compiled query into SQL.
 *
 * One narrow exception lets an inspection read the warehouse's METADATA
 * about a compiled query: {@link readMetadata} hands a probe's SQL
 * ({@link ProbeSql}, opaque everywhere else) to a reader whose result must be
 * one of the {@link MetadataFacts} types, the column types and collations a
 * describe or a collation probe reads, never a row value. The extract
 * describe at its origin and the bind-time collation reads use it.
 */

import type {
   PersistSource,
   PreparedQuery,
   PreparedResult,
   QueryMaterializer,
   Runtime,
} from "@malloydata/malloy";
import type * as Malloy from "@malloydata/malloy-interfaces";
import { computeSqlFingerprint } from "./entities/dim_index_entity_id";
import {
   type Collation,
   type DryRunGap,
   unfinalizedPostgresSQL,
} from "./materialization/domain/collation";
import type { GeneratedDescription } from "./extracts/storage_rewrite";

declare const PROBE: unique symbol;

/**
 * A compiled query's SQL as a metadata read sends it: opaque outside this
 * module, so it can be kept, passed and compared ({@link probeKey}) but only
 * read inside {@link readMetadata}.
 */
export interface ProbeSql {
   readonly [PROBE]: true;
}

const probeTexts = new WeakMap<ProbeSql, string>();

function probeOf(sql: string): ProbeSql {
   const probe = Object.freeze({}) as ProbeSql;
   probeTexts.set(probe, sql);
   return probe;
}

/**
 * A collation's identity as the warehouse's catalog names it (Postgres's
 * `PG_COLLATION_IDENTITY`, BigQuery's `binary` or `bigquery:<name>`): read
 * from catalog metadata, never from a row of the query.
 */
export type CollationIdentity = string;

/**
 * What a metadata read may return, and nothing else, so no row of the
 * probed query leaves {@link readMetadata}:
 *
 * - an extract's describe: its columns' names and types (the origin's
 *   schema), and its findings, whose `detail` may quote the probe's own SQL
 *   and the origin's error, never a row;
 * - a BigQuery dry run's result collations, by column key, and why it could
 *   not read them (a fixed {@link DryRunGap});
 * - Postgres columns' judged collations ({@link Collation}, a fixed union)
 *   and identities.
 */
export type MetadataFacts =
   | GeneratedDescription
   | {
        readonly identities: ReadonlyMap<string, CollationIdentity>;
        readonly gap?: DryRunGap;
     }
   | readonly {
        readonly collation: Collation;
        readonly identity?: CollationIdentity;
     }[]
   | undefined;

/**
 * Read the warehouse's metadata about `probes`: `read` gets their SQL, in
 * order, and must reduce what it reads to {@link MetadataFacts} before
 * anything leaves.
 */
export function readMetadata<F extends MetadataFacts>(
   probes: readonly ProbeSql[],
   read: (sqls: readonly string[]) => Promise<F>,
): Promise<F> {
   return read(
      probes.map((p) => {
         const sql = probeTexts.get(p);
         if (sql === undefined) throw new Error("not a probe of this module");
         return sql;
      }),
   );
}

/** A probe's identity, for a map key or a set: its SQL's sha256, hex. */
export function probeKey(probe: ProbeSql): string {
   const sql = probeTexts.get(probe);
   if (sql === undefined) throw new Error("not a probe of this module");
   return computeSqlFingerprint(sql);
}

/** The options a compile takes, as Malloy names them. */
export type CompileOptions = NonNullable<
   Parameters<QueryMaterializer["getPreparedResult"]>[0]
>;

/** What an inspection compile answers; see the module doc. */
export interface CompileFacts {
   /** The result's explore: its name, fields and struct. */
   readonly resultExplore: PreparedResult["resultExplore"];
   /** The connection the query would run on. */
   readonly connectionName: string;
   /**
    * The compiled query's metadata (its result structs and their
    * `resultMetadata`, the source explore and arguments), with the SQL
    * removed.
    */
   readonly metadata: Readonly<Record<string, unknown>>;
   /** The SQL's sha256, hex: the dimension index's fingerprint. */
   readonly sqlDigest: string;
   /** Whether the SQL reads the table at `tablePath` (`FROM` / `JOIN`). */
   readsTable(tablePath: string): boolean;
   /** How many times the SQL reads the table at `tablePath`. */
   tableReadCount(tablePath: string): number;
   /** Whether the SQL contains `text` anywhere. */
   sqlIncludes(text: string): boolean;
   /** How many matches `pattern` (global) has in the SQL. */
   sqlCount(pattern: RegExp): number;
   /** The stable result, without its SQL. */
   stableResult(): Omit<Malloy.Result, "sql">;
   /**
    * The SQL as a metadata read's probe ({@link readMetadata}); `unfinalized`
    * takes Postgres's final JSON stage off, so a column keeps its collation.
    */
   probe(options?: { unfinalized?: boolean }): ProbeSql;
}

/**
 * Compile `target` (a query materializer, or a prepared query) under
 * `options` and read its facts. Throws what the compile throws.
 */
export async function compileFacts(
   target:
      | Pick<QueryMaterializer, "getPreparedResult">
      | Pick<PreparedQuery, "getPreparedResult">,
   options?: CompileOptions,
): Promise<CompileFacts> {
   return factsOf(
      await (options === undefined
         ? target.getPreparedResult()
         : target.getPreparedResult(options)),
   );
}

/** {@link compileFacts} of a query already compiled, synchronously. */
export function compileFactsNow(
   prepared: Pick<PreparedQuery, "getPreparedResult">,
   options?: CompileOptions,
): CompileFacts {
   return factsOf(
      options === undefined
         ? prepared.getPreparedResult()
         : prepared.getPreparedResult(options),
   );
}

function factsOf(result: PreparedResult): CompileFacts {
   const sql = result.sql;
   // MALLOY-GAP: the compiled query's metadata is not public; read as the
   // drill metadata reader always has (extract_result_metadata.ts).
   const inner =
      (result as unknown as { inner?: Record<string, unknown> }).inner ?? {};
   const { sql: _sql, ...metadata } = inner;
   return {
      resultExplore: result.resultExplore,
      connectionName: result.connectionName,
      metadata,
      get sqlDigest() {
         return computeSqlFingerprint(sql);
      },
      readsTable: (tablePath) => sqlReadsTable(sql, tablePath),
      tableReadCount: (tablePath) => sqlTableReads(sql, tablePath),
      sqlIncludes: (text) => sql.includes(text),
      sqlCount: (pattern) => (sql.match(pattern) ?? []).length,
      stableResult: () => {
         const { sql: _omitted, ...rest } = result.toStableResult();
         return rest;
      },
      probe: (probeOptions) =>
         probeOf(probeOptions?.unfinalized ? unfinalizedPostgresSQL(sql) : sql),
   };
}

/**
 * Whether `sql` reads the table at `tablePath` (as its binding
 * spells it): the path right after a `FROM` or `JOIN`, and not followed by
 * more of a name. A bare substring test is not enough: a database table's
 * path is often one quoted name (`"orders"`), which a result column of the
 * same name (`AS "orders"`) also spells.
 */
export function sqlReadsTable(sql: string, tablePath: string): boolean {
   return sqlTableReads(sql, tablePath) > 0;
}

/** How many times `sql` reads the table at `tablePath` ({@link sqlReadsTable}). */
export function sqlTableReads(sql: string, tablePath: string): number {
   const path = tablePath.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
   return (
      sql.match(
         new RegExp(`\\b(?:FROM|JOIN)\\s+${path}(?![\\w$".\x60])`, "gi"),
      ) ?? []
   ).length;
}

/**
 * A package data file's facts, for its listing (`Package.getDatabaseInfo`):
 * its columns and how many rows it holds. The file is read as a raw DuckDB
 * table, not through any model, so no gate applies (as a raw SQL route's
 * read); the text is built here, so nothing but a count of a raw table runs.
 * `tableString` is the table path, already a quoted Malloy string literal.
 */
export async function rawTableFacts(
   runtime: Pick<Runtime, "loadModel">,
   tableString: string,
): Promise<{ fields: readonly unknown[]; rowCount: number }> {
   // malloy-text: a raw table read, with the path as a Malloy string literal
   const model = runtime.loadModel(
      `source: temp is duckdb.table(${tableString})`,
   );
   // MALLOY-GAP: a raw table's columns, read off the compiled model's IR, as
   // the package listing always has; Model exposes no source's fields.
   const modelDef = await model.getModel();
   const fields = (
      modelDef._modelDef.contents["temp"] as { fields: readonly unknown[] }
   ).fields;
   const result = await model
      .loadQuery("run: temp->{aggregate: row_count is count()}")
      .run();
   const rowCount = result.data.value[0].row_count?.valueOf() as number;
   return { fields, rowCount };
}

/**
 * The build ID Malloy files a persistent struct's table under
 * (`persistedTableFor`): its compiled SQL hashed with its connection's
 * digest. The SQL never leaves; only the ID does.
 */
export function persistBuildIdOf(
   persist: Pick<PersistSource, "makeBuildId" | "_compileSQL">,
   digest: string,
): string {
   // MALLOY-GAP: `persistedTableFor` keys a struct by `_compileSQL`, which
   // Malloy exposes no public form of; moved here from text/persist_build_ids.ts.
   return persist.makeBuildId(digest, persist._compileSQL({}));
}
