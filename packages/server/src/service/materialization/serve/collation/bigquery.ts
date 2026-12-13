// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The BigQuery dialect's collation reads: a project's collated datasets
 * (read region-qualified from `INFORMATION_SCHEMA`), the types of the tables
 * a query reads, and a dataset's tables with their collated columns and
 * `STRUCT` fields, each through the CatalogIO; and, for author SQL, a dry
 * run's result schema, column by column, held to a per-connection canary
 * and to the catalog of every table the dry run references
 * (`resultCollations`). A source whose tables are known is read
 * query-wide from the catalog.
 *
 * The reads are kept in a map the caller holds per loaded model's runtime
 * and bind (`admission_lookup.ts`, `source_capability.ts`), for as long as
 * that bind serves; nothing expires on a clock. This module keeps none.
 */

import {
   type ForwardedCollations,
   RELAYED_COLUMNS_CUT,
   TOO_MANY_FIELD_PATHS,
} from "../../../dialects/types";
import { quoteIdentifier } from "../../../quoting";
import {
   BINARY_COLLATION,
   type BigQueryBuildUnread,
   bigqueryCollatedSql,
   bigqueryHoldsOwnCollation,
   bigqueryResultIdentity,
   type DryRunGap,
} from "../../domain/collation";
import type { CatalogIO, DryRunStatistics } from "./catalog_io";

/**
 * `run`'s answer, read once per `parts` in `byKey` (the reads of one runtime
 * and bind, which the caller keeps); a failed read is kept too, and answers
 * live until the next bind. Nothing expires on a clock: a catalog changed in
 * place is read again at the next bind (`source_capability.ts` reads it at
 * every bind for the lookups).
 */
function bigqueryProbeOnce<T>(
   byKey: Map<string, Promise<unknown>>,
   parts: readonly (string | undefined)[],
   run: () => Promise<T>,
): Promise<T> {
   const key = JSON.stringify(parts);
   let p = byKey.get(key) as Promise<T> | undefined;
   if (!p) {
      // Bounded: at most this many entries per bind.
      if (byKey.size >= 1000) byKey.clear();
      p = run();
      p.catch(() => undefined);
      byKey.set(key, p);
   }
   return p;
}

/** A name segment quoted as `io`'s dialect quotes it (BigQuery's backquotes). */
function bqName(io: CatalogIO, segment: string): string {
   return quoteIdentifier(segment, io.dialectName);
}

/**
 * A BigQuery catalog predicate: `collation_name` names a collation. BigQuery
 * reports an uncollated column's as the string `'NULL'`, not as NULL, so
 * that (and NULL and `''`) reads as none: the same rule a build's contract
 * capture records by (`bigqueryColumnCollation`).
 */
const BQ_COLLATED = bigqueryCollatedSql("collation_name");

/** Most datasets one project-wide read lists before it proves nothing. */
const MAX_PROJECT_DATASETS = 10000;

/**
 * The datasets of BigQuery project `project` in region `location` that hold
 * a table with a collated column or `STRUCT` field (an empty set: none
 * does), or undefined when there are more than {@link MAX_PROJECT_DATASETS}.
 * One region-qualified `INFORMATION_SCHEMA` query over `COLUMNS` and
 * `COLUMN_FIELD_PATHS` (the region in lower case, as BigQuery's
 * documentation writes it: `region-us`), billed on demand at least 10 MB for
 * each view it reads, run in that region.
 */
async function bigqueryCollatedDatasets(
   io: CatalogIO,
   project: string,
   location: string,
): Promise<ReadonlySet<string> | undefined> {
   const schema = `${bqName(io, project)}.${bqName(io, `region-${location.toLowerCase()}`)}.INFORMATION_SCHEMA`;
   const found = await io.completeRows(
      `SELECT DISTINCT table_schema FROM (SELECT table_schema FROM ${schema}.COLUMNS WHERE ${BQ_COLLATED} UNION ALL SELECT table_schema FROM ${schema}.COLUMN_FIELD_PATHS WHERE ${BQ_COLLATED}) LIMIT ${MAX_PROJECT_DATASETS + 1}`,
   );
   if (found.length > MAX_PROJECT_DATASETS) return undefined;
   return new Set(found.map((r) => String(r.table_schema)));
}

/** A string literal for BigQuery SQL. */
function bqString(s: string): string {
   // MALLOY-GAP(unfiled): Dialect.sqlLiteralString in a form Publisher's bounded statement reader reads the same way
   return `'${s.replace(/\\/g, "\\\\").replace(/'/g, "\\'")}'`;
}

/**
 * The type (`BASE TABLE`, `VIEW`, …) of each of `tables` (dataset, name) that
 * a region-qualified `INFORMATION_SCHEMA.TABLES` read of `project` in
 * `location` sees, by `dataset.name`; a table it does not see is absent.
 * One query, filtered to those tables, billed at least 10 MB.
 */
async function bigqueryTableTypes(
   io: CatalogIO,
   project: string,
   location: string,
   tables: readonly { dataset: string; name: string }[],
): Promise<ReadonlyMap<string, string>> {
   const schema = `${bqName(io, project)}.${bqName(io, `region-${location.toLowerCase()}`)}.INFORMATION_SCHEMA`;
   // A dataset or table name holds no dot, so `dataset.table` names one.
   const wanted = tables
      .map((t) => bqString(`${t.dataset}.${t.name}`))
      .join(", ");
   const found = await io.completeRows(
      `SELECT table_schema, table_name, table_type FROM ${schema}.TABLES WHERE CONCAT(table_schema, '.', table_name) IN (${wanted})`,
   );
   return new Map(
      found.map((r) => [
         `${String(r.table_schema)}.${String(r.table_name)}`,
         String(r.table_type),
      ]),
   );
}

/** What one dataset's read sees of a table: its type and collated paths. */
export interface DatasetTable {
   readonly type: string;
   readonly collated: ReadonlyMap<string, string>;
}

/**
 * A table's columns as the host a `publisher` proxy forwards to reports them
 * with `include=collations`, as the proxy relays them: each column's
 * collation identity, null for a column that is not a string, each field
 * below a `STRUCT` by dotted path, what the host read the relation as, and
 * where it read the collations.
 */
export type HostTableCollations = Readonly<
   Pick<
      ForwardedCollations,
      "relationKind" | "collationRead" | "collationUnsupported" | "columns"
   >
>;

/**
 * A table's collated columns and fields, by path, as a build's catalog read
 * records them ({@link DatasetTable}) (the collation's BigQuery name), from
 * a host's answer; undefined when the answer cannot prove every string's
 * collation. It proves nothing unless it says the relation is a table, read
 * from the catalog a build reads (`collationRead: "information_schema"`): a
 * view's columns may read binary over a collated column, a table the host
 * read from its own metadata (`table_metadata`) is one its own build cannot
 * read, and a host on an older release says neither. A `STRING` or an `ARRAY<STRING>` is judged by
 * its own collation; a `STRUCT` (or an array of one) carries none, so it is
 * judged by its fields, and only when the answer lists a string field for
 * every `STRING` its type holds, at any depth.
 */
export function hostCollated(
   answer: HostTableCollations | undefined,
): ReadonlyMap<string, string> | undefined {
   if (!answer || answer.collationUnsupported !== undefined) return undefined;
   if (answer.relationKind !== "table") return undefined;
   if (answer.collationRead !== "information_schema") return undefined;
   const columns = answer.columns;
   if (!columns || columns.length === 0) return undefined;
   const collated = new Map<string, string>();
   for (const c of columns) {
      const { nativeType } = c;
      if (nativeType.trim() === "") return undefined;
      if (bigqueryHoldsOwnCollation(nativeType)) {
         const { collation } = c;
         if (collation === undefined || collation === null) return undefined;
         if (collation === BINARY_COLLATION) continue;
         if (!collation.startsWith(BIGQUERY_IDENTITY)) return undefined;
         collated.set(c.name, collation.slice(BIGQUERY_IDENTITY.length));
         continue;
      }
      const strings = stringsIn(nativeType);
      if (strings === 0) continue;
      const prefix = `${c.name}.`;
      const listed = columns.filter(
         (m) =>
            m.name.startsWith(prefix) &&
            bigqueryHoldsOwnCollation(m.nativeType),
      ).length;
      if (listed < strings) return undefined;
   }
   return collated;
}

/**
 * `collationUnsupported` reasons a table keeps until it changes: reading it
 * again gives the same answer.
 */
const LASTING_REASONS: ReadonlySet<string> = new Set([
   TOO_MANY_FIELD_PATHS,
   RELAYED_COLUMNS_CUT,
]);

/**
 * Why a host's answer {@link hostCollated} does not prove is unread.
 * `host_read_failed` when the answer shows a read of the host's own failed,
 * which a later read may complete: a table whose collations or fields did
 * not read (`relationKind: "table"` with `collationUnsupported`), or one
 * whose collations read but whose kind did not (`collationRead` with no
 * `relationKind`). The answer does not say why the kind did not read, so an
 * account refused `tables.get`, which no later read clears, is labeled this
 * way too. Otherwise `host_table_unread`, an answer that is the same until
 * the table or the host changes: a view, a table read through `tables.get`,
 * a string field it did not list, a table with too many fields to read, a
 * column list the proxy cut, or a host on an earlier release, which says
 * neither field. A host on this release whose kind and collations both
 * failed to read says neither too, and is read as one on an earlier release.
 */
export function hostUnreadReason(
   answer: HostTableCollations,
): "host_table_unread" | "host_read_failed" {
   if (
      answer.collationUnsupported !== undefined &&
      LASTING_REASONS.has(answer.collationUnsupported)
   ) {
      return "host_table_unread";
   }
   if (
      answer.relationKind === "table" &&
      answer.collationUnsupported !== undefined
   ) {
      return "host_read_failed";
   }
   if (
      answer.relationKind === undefined &&
      answer.collationRead !== undefined
   ) {
      return "host_read_failed";
   }
   return "host_table_unread";
}

/**
 * How many `STRING`s a BigQuery type spells, at any depth: at least the
 * string fields it holds (a field named `STRING` counts too, which only
 * asks for more than the answer lists).
 */
function stringsIn(nativeType: string): number {
   return nativeType.match(/\bSTRING\b/gi)?.length ?? 0;
}

/** The prefix of a BigQuery collation's identity (`bigquery:und:ci`). */
const BIGQUERY_IDENTITY = "bigquery:";

/**
 * Every table of BigQuery dataset `dataset` (`project.dataset`, or a dataset
 * of the job's own project) the read sees, with its type and its collated
 * columns and `STRUCT` fields by path. One `INFORMATION_SCHEMA` query over
 * `TABLES`, `COLUMNS` and `COLUMN_FIELD_PATHS`, billed at least 10 MB for
 * each.
 */
async function bigqueryDatasetTables(
   io: CatalogIO,
   dataset: string,
): Promise<ReadonlyMap<string, DatasetTable>> {
   const parts = bqPathSegments(dataset);
   if (parts.length > 2 || parts.some((p) => p === "")) {
      throw new Error("not a dataset");
   }
   const schema = `${parts.map((p) => bqName(io, p)).join(".")}.INFORMATION_SCHEMA`;
   const found = await io.completeRows(
      `SELECT table_name, table_type, '' AS path, '' AS collation_name FROM ${schema}.TABLES UNION ALL SELECT table_name, '' AS table_type, column_name AS path, collation_name FROM ${schema}.COLUMNS WHERE ${BQ_COLLATED} UNION ALL SELECT table_name, '' AS table_type, field_path AS path, collation_name FROM ${schema}.COLUMN_FIELD_PATHS WHERE ${BQ_COLLATED}`,
   );
   const types = new Map<string, string>();
   const collated = new Map<string, Map<string, string>>();
   for (const r of found) {
      const table = String(r.table_name);
      const path = String(r.path ?? "");
      if (path === "") {
         types.set(table, String(r.table_type));
         continue;
      }
      let cols = collated.get(table);
      if (!cols) {
         cols = new Map();
         collated.set(table, cols);
      }
      cols.set(path, String(r.collation_name));
   }
   const out = new Map<string, DatasetTable>();
   for (const [table, type] of types) {
      out.set(table, { type, collated: collated.get(table) ?? new Map() });
   }
   return out;
}

/**
 * Most distinct datasets whose own `INFORMATION_SCHEMA` is read, one query
 * each, in place of the project-wide region reads (two queries per project
 * and region however many datasets) when those are refused the caller and
 * every table read is known up front (a build's, or a model's `.table()`
 * sources at bind). Past it, a refused project-wide read answers live.
 */
export const MAX_DATASET_READS = 20;

/**
 * `unread` with the connection's project and location where it names none:
 * what a failed catalog read reports, never a driver's text.
 */
export function withJobContext(
   unread: BigQueryBuildUnread,
   io: CatalogIO,
): BigQueryBuildUnread {
   let job: { projects: string[]; location: string | undefined } = {
      projects: [],
      location: undefined,
   };
   try {
      job = io.jobContext();
   } catch {
      // Nothing more to name.
   }
   const project = unread.project ?? job.projects[0];
   return {
      ...unread,
      ...(project !== undefined ? { project } : {}),
      ...(job.location !== undefined ? { location: job.location } : {}),
   };
}

/** BigQuery's error reasons for a caller refused a read for want of a permission. */
const PERMISSION_REASONS = new Set(["accessDenied", "forbidden"]);

/**
 * BigQuery's error reasons for a failure that passes, which it may also
 * answer with an HTTP 403: never a refusal.
 */
const TRANSIENT_REASONS = new Set([
   "rateLimitExceeded",
   "quotaExceeded",
   "backendError",
   "internalError",
]);

/**
 * Whether `err`, a catalog read's failure, is BigQuery refusing the caller
 * the read, as a dataset-scoped account is refused the project-wide region
 * views: `refused` when its reason is a permission one (`accessDenied`);
 * `likely` when it names no reason but reads as one (an HTTP 403, "Access
 * Denied", a missing permission); otherwise undefined, including a 403 for
 * a rate limit or a quota, and any other failure (a timeout, a bad
 * request). Each dataset's own catalog is worth reading instead either
 * way; only a `refused` read settles what it leaves unproved, since a
 * rebuild reads the same until a grant.
 */
function accessRefusal(err: unknown): "refused" | "likely" | undefined {
   const e = err as {
      code?: unknown;
      reason?: unknown;
      errors?: { reason?: unknown }[];
      message?: unknown;
   } | null;
   if (e === null || typeof e !== "object") return undefined;
   const reasons = [e.reason, ...(e.errors ?? []).map((x) => x?.reason)].filter(
      (r): r is string => typeof r === "string" && r !== "",
   );
   if (reasons.some((r) => TRANSIENT_REASONS.has(r))) return undefined;
   if (reasons.some((r) => PERMISSION_REASONS.has(r))) return "refused";
   if (reasons.length > 0) return undefined;
   if (e.code === 403 || e.code === "403") return "likely";
   const message = typeof e.message === "string" ? e.message.toLowerCase() : "";
   return message.includes("access denied") ||
      message.includes("permission denied") ||
      /does not have (the )?(permission|\S+ permission)/.test(message) ||
      /permission [\w.]+ denied/.test(message)
      ? "likely"
      : undefined;
}

/**
 * The table types whose columns hold their own collation in the catalog.
 * A view's (or a materialized view's, an external table's) columns are not
 * documented to carry the collation of what it reads.
 */
export const TABLE_TYPES = new Set(["BASE TABLE", "CLONE", "SNAPSHOT"]);

/** A table a dry run lists as referenced: its project, dataset and name. */
export interface ReferencedTable {
   readonly project: string;
   readonly dataset: string;
   readonly table: string;
}

/**
 * What a BigQuery dry run of a query says of its result: the result schema,
 * each output column with its collation as the engine resolved it (views
 * resolved, `%{}` embeds inlined, `COLLATE` applied, collation propagated),
 * and the base tables it references. The list names a view's base tables
 * rather than the view, and leaves out an authorized view and its base
 * tables when the caller cannot read them, so it may be partial: the result
 * schema's collation is what covers such a view.
 */
export interface DryRunResult {
   readonly schema: unknown;
   readonly tables: readonly ReferencedTable[];
}

/**
 * Fewest referenced tables a dry run lists that may not be all of them:
 * BigQuery documents the list of a query that references more than 50 as
 * incomplete.
 */
export const MAX_REFERENCED_TABLES = 50;

/**
 * What a dry run's query statistics say of its result ({@link DryRunResult}),
 * or why they cannot say all of it ({@link DryRunGap}): no query statistics;
 * a statement other than a `SELECT` (a script, which setup SQL makes of
 * every statement, carries neither); no referenced table; at least
 * {@link MAX_REFERENCED_TABLES} of them; a referenced routine, whose body
 * may read a table the list does not name; or a table that names no
 * project, dataset or name.
 */
export function dryRunResult(
   query: DryRunStatistics | undefined,
): DryRunResult | DryRunGap {
   if (query === null || typeof query !== "object") return "no_statistics";
   if (query.statementType !== undefined && query.statementType !== "SELECT") {
      return "not_select";
   }
   const listed = query.referencedTables;
   if (!Array.isArray(listed) || listed.length === 0) {
      return "no_referenced_tables";
   }
   if (listed.length >= MAX_REFERENCED_TABLES) return "too_many_tables";
   const routines = query.referencedRoutines;
   if (
      routines !== undefined &&
      (!Array.isArray(routines) || routines.length > 0)
   ) {
      return "routines";
   }
   const tables: ReferencedTable[] = [];
   for (const t of listed) {
      const { project, dataset, table } = t ?? {};
      if (
         typeof project !== "string" ||
         project === "" ||
         typeof dataset !== "string" ||
         dataset === "" ||
         typeof table !== "string" ||
         table === ""
      ) {
         return "table_without_name";
      }
      tables.push({ project, dataset, table });
   }
   return { schema: query.schema, tables };
}

/**
 * The canary each connection's dry runs are held to before an absent
 * collation proves anything: a collated literal and a plain one. BigQuery
 * documents no promise that a dry run's result schema carries `collation`;
 * this proves it does on the connection, at each bind and build.
 */
export const DRY_RUN_CANARY_SQL =
   "SELECT COLLATE('a', 'und:ci') AS c, 'a' AS b";

/**
 * Whether a dry run of {@link DRY_RUN_CANARY_SQL} reported the collated
 * literal under `und:ci` and the plain one under none.
 */
export function canaryPassed(query: DryRunStatistics | undefined): boolean {
   if (query === null || typeof query !== "object") return false;
   return (
      bigqueryResultIdentity(query.schema, ["c"]) === "bigquery:und:ci" &&
      bigqueryResultIdentity(query.schema, ["b"]) === BINARY_COLLATION
   );
}

/** The key a column path is kept under: its segments, NUL-joined. */
export function columnKey(path: readonly string[]): string {
   return path.join("\u0000");
}

/**
 * How each column of a query's result compares, from a dry run: by
 * {@link columnKey}, its collation identity (`binary`, or
 * `bigquery:<name>`); a path absent is unknown, and `gap` says why when one
 * is. A column reads `binary` only when the canary passed, the result
 * schema names no collation for it ({@link bigqueryResultIdentity}, its
 * members' for a record), and every table the dry run references is a base
 * table whose own dataset catalog lists it holding no collated column at
 * all. One the result schema names a collation for reads that collation
 * whatever else holds.
 */
export interface ResultCollations {
   readonly identities: ReadonlyMap<string, string>;
   readonly gap?: DryRunGap;
}

/** A BigQuery table path placed: the projects it may be in, its dataset, its name. */
export interface PlacedTable {
   readonly projects: readonly string[];
   /** As written: `dataset` or `project.dataset`. */
   readonly dataset: string;
   /** The dataset's own name. */
   readonly datasetName: string;
   readonly name: string;
}

/**
 * A BigQuery path's dotted segments, backquotes removed. A domain-scoped
 * project ID (`example.com:proj`, written `` `example.com:proj`.ds.t ``)
 * holds dots of its own: the segment holding the colon runs to the first dot
 * after it.
 */
export function bqPathSegments(path: string): string[] {
   const text = path.split("`").join("");
   const colon = text.indexOf(":");
   if (colon < 0) return text.split(".");
   const dot = text.indexOf(".", colon);
   if (dot < 0) return [text];
   return [text.slice(0, dot), ...text.slice(dot + 1).split(".")];
}

/** `path` placed under the job's `projects`, or undefined when it cannot be. */
export function placeTable(
   path: string,
   projects: readonly string[],
): PlacedTable | undefined {
   const segments = bqPathSegments(path);
   if (segments.length < 2 || segments.length > 3) return undefined;
   // Only a project ID holds a colon, and it is only ever the first of three.
   if (
      segments.slice(segments.length === 3 ? 1 : 0).some((s) => s.includes(":"))
   ) {
      return undefined;
   }
   const name = segments[segments.length - 1];
   // A wildcard (`events_*`) names no one table the catalog lists.
   if (name.includes("*")) return undefined;
   return {
      projects: segments.length === 3 ? [segments[0]] : projects,
      dataset: segments.slice(0, -1).join("."),
      datasetName: segments[segments.length - 2],
      name,
   };
}

/**
 * The catalog reads one BigQuery query's checks go through: its
 * connection, and each project's regions and collated datasets, read once
 * per loaded model.
 */
export class BigQueryCatalog {
   readonly job: ReturnType<CatalogIO["jobContext"]>;
   /** Each project whose project-wide read was refused the caller ({@link accessRefusal}). */
   private readonly refused = new Map<string, "refused" | "likely">();

   /** The project whose project-wide table-type read failed last. */
   tableTypesFailedOn: string | undefined;

   /**
    * Whether a project-wide region read so far was refused the caller, or
    * reads as refused: each dataset's own catalog is worth reading instead.
    */
   get projectReadDenied(): boolean {
      return this.refused.size > 0;
   }

   /**
    * Whether `project`'s project-wide read was refused for want of a
    * permission (a permission reason, not a bare 403), so a rebuild reads
    * the same until a grant.
    */
   projectReadRefused(project: string | undefined): boolean {
      return project !== undefined && this.refused.get(project) === "refused";
   }

   /** Records `err`, a failed project-wide read of `project`, when it is a refusal. */
   private noteRefusal(project: string, err: unknown): void {
      const refusal = accessRefusal(err);
      if (refusal === undefined || this.refused.get(project) === "refused") {
         return;
      }
      this.refused.set(project, refusal);
   }

   /**
    * The projects whose project-wide region read listed more than
    * {@link MAX_PROJECT_DATASETS} collated datasets, so proved nothing.
    */
   private readonly overflowed = new Set<string>();

   /** Whether `project`'s region read listed too many datasets to prove anything. */
   projectReadOverflowed(project: string | undefined): boolean {
      return project !== undefined && this.overflowed.has(project);
   }

   constructor(
      /** The reads of one runtime and bind, which the caller keeps. */
      private readonly reads: Map<string, Promise<unknown>>,
      readonly io: CatalogIO,
      private readonly connectionName: string | undefined,
   ) {
      this.job = io.jobContext();
   }

   /**
    * `project`'s regions: the connection's `location`, or each location
    * `datasets.list` names; undefined when neither can be read, or when it
    * lists no dataset (no region to prove anything in).
    */
   async regions(project: string): Promise<string[] | undefined> {
      if (this.job.location !== undefined) return [this.job.location];
      try {
         const regions = await bigqueryProbeOnce(
            this.reads,
            [this.connectionName, "locations", project],
            () => this.io.datasetLocations(project),
         );
         return regions.length > 0 ? regions : undefined;
      } catch {
         return undefined;
      }
   }

   /**
    * `project`'s collated datasets, across its regions; undefined when they
    * cannot be read or proved (a failed read, too many datasets, no region).
    */
   async collatedDatasets(
      project: string,
   ): Promise<ReadonlySet<string> | undefined> {
      const regions = await this.regions(project);
      if (regions === undefined) return undefined;
      const out = new Set<string>();
      for (const region of regions) {
         let r: ReadonlySet<string> | undefined;
         try {
            r = await bigqueryProbeOnce(
               this.reads,
               [this.connectionName, "project", project, region],
               () => bigqueryCollatedDatasets(this.io, project, region),
            );
         } catch (err) {
            this.noteRefusal(project, err);
            return undefined;
         }
         if (r === undefined) {
            this.overflowed.add(project);
            return undefined;
         }
         for (const d of r) out.add(d);
      }
      return out;
   }

   /**
    * Each of `tables`' type, read project-wide in each of its projects'
    * regions, by `project.dataset.name`; `no_region` when a project has no
    * region to read; undefined when a read fails.
    */
   async tableTypes(
      tables: readonly PlacedTable[],
   ): Promise<Map<string, string> | "no_region" | undefined> {
      const out = new Map<string, string>();
      const byProject = new Map<string, PlacedTable[]>();
      for (const t of tables) {
         for (const p of t.projects) {
            byProject.set(p, [...(byProject.get(p) ?? []), t]);
         }
      }
      for (const [project, list] of byProject) {
         const regions = await this.regions(project);
         if (regions === undefined) return "no_region";
         const wanted = list
            .map((t) => ({ dataset: t.datasetName, name: t.name }))
            .sort((a, b) =>
               `${a.dataset}.${a.name}` < `${b.dataset}.${b.name}` ? -1 : 1,
            );
         for (const region of regions) {
            let types: ReadonlyMap<string, string>;
            try {
               types = await bigqueryProbeOnce(
                  this.reads,
                  [
                     this.connectionName,
                     "tables",
                     project,
                     region,
                     ...wanted.map((w) => `${w.dataset}.${w.name}`),
                  ],
                  () => bigqueryTableTypes(this.io, project, region, wanted),
               );
            } catch (err) {
               this.noteRefusal(project, err);
               this.tableTypesFailedOn = project;
               return undefined;
            }
            for (const [k, v] of types) out.set(`${project}.${k}`, v);
         }
      }
      return out;
   }

   /**
    * Whether the connection's dry runs report collation
    * ({@link canaryPassed}), dry-run once per reads the caller keeps; or why
    * not: the I/O runs no dry run, the connection prepends setup SQL, the
    * canary's dry run fails, or it reports the wrong collations.
    */
   async dryRunVerified(): Promise<true | DryRunGap> {
      const io = this.io;
      if (io.dryRun === undefined || io.hasSetupSQL === undefined) {
         return "no_dry_run";
      }
      const dryRun = io.dryRun.bind(io);
      try {
         if (io.hasSetupSQL()) return "setup_sql";
         const canary = await bigqueryProbeOnce(
            this.reads,
            [this.connectionName, "dry_run_canary"],
            () => dryRun(DRY_RUN_CANARY_SQL),
         );
         return canaryPassed(canary) ? true : "canary_failed";
      } catch {
         return "dry_run_failed";
      }
   }

   /**
    * What a dry run of `sql` on the connection says of its result
    * ({@link dryRunResult}), run once per `sql` in the reads the caller
    * keeps, after the canary ({@link dryRunVerified}); or why it cannot say.
    * A dry run reads no rows and bills no bytes, and needs the
    * `bigquery.jobs.create` a query already needs.
    */
   async dryRunOf(sql: string): Promise<DryRunResult | DryRunGap> {
      const verified = await this.dryRunVerified();
      if (verified !== true) return verified;
      const io = this.io;
      if (io.dryRun === undefined) return "no_dry_run";
      const dryRun = io.dryRun.bind(io);
      try {
         return dryRunResult(
            await bigqueryProbeOnce(
               this.reads,
               [this.connectionName, "dry_run", sql],
               () => dryRun(sql),
            ),
         );
      } catch {
         return "dry_run_failed";
      }
   }

   /**
    * Whether every table in `tables` is a base table (`TABLE_TYPES`) its own
    * dataset's catalog lists holding no collated column or `STRUCT` field,
    * each dataset read once in its own `INFORMATION_SCHEMA` (which a
    * dataset's READER may read); else why not: a wildcard table, or one the
    * catalog lists as another type (an external table, a materialized
    * view), is `referenced_table_unsupported`, which a rebuild reads the
    * same; a read that fails, or does not list the table, is unread.
    */
   async referencedTablesClean(
      tables: readonly ReferencedTable[],
   ): Promise<
      | true
      | "referenced_table_unread"
      | "referenced_table_unsupported"
      | "referenced_table_collated"
   > {
      for (const t of tables) {
         if (t.table.includes("*")) return "referenced_table_unsupported";
         let listed: ReadonlyMap<string, DatasetTable>;
         try {
            listed = await this.datasetTables(`${t.project}.${t.dataset}`);
         } catch {
            return "referenced_table_unread";
         }
         const table = listed.get(t.table);
         if (table === undefined) return "referenced_table_unread";
         if (!TABLE_TYPES.has(table.type)) {
            return "referenced_table_unsupported";
         }
         if (table.collated.size > 0) return "referenced_table_collated";
      }
      return true;
   }

   /**
    * How each of `paths`, output columns of `sql`, compares
    * ({@link ResultCollations}), from one dry run of `sql` and the catalog of
    * each table it references.
    */
   async resultCollations(
      sql: string,
      paths: readonly (readonly string[])[],
   ): Promise<ResultCollations> {
      const result = await this.dryRunOf(sql);
      if (typeof result === "string") {
         return { identities: new Map(), gap: result };
      }
      const clean = await this.referencedTablesClean(result.tables);
      const identities = new Map<string, string>();
      let missing = false;
      for (const path of paths) {
         const identity = bigqueryResultIdentity(result.schema, path);
         if (identity === undefined) {
            missing = true;
         } else if (identity !== BINARY_COLLATION || clean === true) {
            identities.set(columnKey(path), identity);
         }
      }
      const gap =
         clean !== true ? clean : missing ? "column_missing" : undefined;
      return { identities, ...(gap !== undefined ? { gap } : {}) };
   }

   /** Dataset `dataset`'s tables, read once per loaded model. */
   datasetTables(dataset: string): Promise<ReadonlyMap<string, DatasetTable>> {
      return bigqueryProbeOnce(
         this.reads,
         [this.connectionName, "dataset", dataset],
         () => bigqueryDatasetTables(this.io, dataset),
      );
   }
}

/**
 * The BigQuery dialect's reader: read from the catalog
 * ({@link BigQueryCatalog}), query-wide for a source whose tables are
 * known, and per column from a dry run for author SQL.
 */
export const BIGQUERY_COLLATION = Object.freeze({ scope: "dataset" as const });
