// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How each source of a compiled model compares its strings live, read once
 * per bind (a load, a reload, a publish and a rebuild each bind) and kept
 * with the model's runtime, so a query looks it up instead of probing the
 * warehouse (`admission_lookup.ts`). The source-side half of what
 * `admission_lookup.ts` reads per query:
 *
 * - Postgres: each string field of each named source, through its joins to
 *   {@link MAX_JOIN_DEPTH} joins deep, as the database compares it
 *   (`pg_collation_for` of the field as the source computes it, judged and
 *   identified), from one compile per source and one catalog statement; and
 *   each connection's default collation, for a literal or a given;
 * - DuckDB: each connection's `default_collation` and whether any definition
 *   it holds names a `COLLATE` (the source's own text is scanned per query,
 *   with no read);
 * - BigQuery: each connection's catalog for every table a source of the
 *   model reads, through every join, as `BigQueryCatalog` reads them: the
 *   project-wide region reads first (the projects' collated datasets, the
 *   tables' types, then each collated dataset's tables). When those are
 *   refused the caller (a dataset-scoped account) and the tables span at
 *   most `MAX_DATASET_READS` datasets, each dataset's own
 *   `INFORMATION_SCHEMA` instead, which a dataset's READER may read, as a
 *   `storage=` build reads it. Author SQL, which may read any dataset, and a
 *   view are proved only project-wide. Author SQL is dry-run once per bind,
 *   and the projects of the tables it references are read in place of every
 *   project its text names; when the dry run cannot say, the text's projects
 *   are read (`irProjects`). The list names a view's base tables, not the
 *   view, and it omits an authorized view and its base tables when the
 *   caller cannot read them, so it can be partial while it looks whole. A
 *   view's own columns carry no collation the catalog reads (the text scan
 *   missed the same), so what covers a view is the dry run's result schema:
 *   a result field under a collation reads the source unknown.
 *
 * A field past the join bound, one Malloy cannot select alone (a measure),
 * and anything a read failed on is absent, which a lookup reads as unknown:
 * the comparison answers live. Never thrown: a failed read records nothing.
 *
 * Kept per runtime, so a reload (a new runtime) starts from nothing and a
 * rebind of the same model replaces what it read. The compiles are kept per
 * compiled model, so a rebind only reads the catalog again: a collation
 * altered in the warehouse is seen at the next bind.
 */

import {
   type Connection,
   EMPTY_BUILD_MANIFEST,
   type ModelDef,
   type QueryMaterializer,
} from "@malloydata/malloy";
import { malloyIdentifiers } from "../../query_text";
import { identifier } from "../../malloy_text";
import { queryTableReads } from "../../governance/ir/source_reads";
import {
   type Collation,
   PG_COLLATION_COLUMNS,
   PG_COLLATION_IDENTITY,
   postgresJudged,
} from "../domain/collation";
import { DUCKDB_COLLATE_DEFINITIONS } from "../domain/collation";
import { collationReaderOf } from "./collation";
import type { BigQueryBuildUnread, CapabilityRound } from "../domain/collation";
import {
   BigQueryCatalog,
   type DryRunFallback,
   type DryRunReads,
   MAX_DATASET_READS,
   type PlacedTable,
   placeTable,
   sqlProjects,
   TABLE_TYPES,
   withJobContext,
} from "./collation/bigquery";
import {
   type CatalogIO,
   CatalogReadReleasedError,
   type HeldCatalogIO,
   heldCatalogIO,
} from "./collation/catalog_io";
import {
   isColumnError,
   isUncollatableType,
   POSTGRES_COLLATION,
   unfinalizedPostgresSQL,
} from "./collation/postgres";
import { errorCodeOf } from "../../../error_code";

/** How many joins deep a source's string fields are read; past it, unknown. */
export const MAX_JOIN_DEPTH = 4;

/** Most string fields read for one source; past it, the rest are unknown. */
const MAX_FIELDS_PER_SOURCE = 2000;

/** Most columns one Postgres catalog statement reads. */
const COLUMNS_PER_STATEMENT = 100;

/** How one string field compares live. */
export interface FieldCapability {
   readonly collation: Collation;
   /** Postgres: the collation's resolved identity (`PG_COLLATION_IDENTITY`). */
   readonly identity?: string;
}

/** What a BigQuery connection's catalog held for a model's tables. */
export interface RecordedBigQuery {
   readonly projects: readonly string[];
   /** Each project's collated datasets; undefined: not read or not provable. */
   readonly collated: ReadonlyMap<string, ReadonlySet<string> | undefined>;
   /**
    * Every table's type by `project.dataset.name`, as `tableTypes` read it;
    * `per_dataset`: every table's dataset was read in its own catalog
    * instead, so `datasets` holds every table the model reads, by type.
    */
   readonly types:
      | ReadonlyMap<string, string>
      | "no_region"
      | "per_dataset"
      | undefined;
   /** The datasets read table by table; undefined: the read failed. */
   readonly datasets: ReadonlyMap<
      string,
      | ReadonlyMap<
           string,
           { type: string; collated: ReadonlyMap<string, string> }
        >
      | undefined
   >;
   /**
    * What a dry run said each source's author SQL reads, by its text
    * (`irProjects`); SQL absent was not dry-run or could not be answered
    * for, and is read by its text.
    */
   readonly sqlReads?: ReadonlyMap<string, DryRunReads>;
}

/** How one connection compares strings, apart from any one column. */
export interface ConnectionCapability {
   readonly dialect: string;
   /** Postgres: the database's default collation, judged. */
   readonly defaultCollation?: Collation;
   /** Postgres: its identity. */
   readonly defaultIdentity?: string;
   /** DuckDB: the instance sets no `default_collation`. */
   readonly noDefaultCollation?: boolean;
   /** DuckDB: no definition the instance holds names a `COLLATE`. */
   readonly noCollateDefinitions?: boolean;
   /** BigQuery: its catalog, for every table the model reads. */
   readonly catalog?: RecordedBigQuery;
}

/** How one named source's string fields compare, by path. */
interface SourceCapability {
   readonly connectionName: string | undefined;
   /** By `path.join("\0")`; a path absent is unknown. */
   readonly fields: ReadonlyMap<string, FieldCapability>;
}

/** What a model's bind read of how its sources compare strings. */
export interface StringCapabilities {
   readonly connections: ReadonlyMap<string, ConnectionCapability>;
   /** By source name in the model. */
   readonly sources: ReadonlyMap<string, SourceCapability>;
}

/** The key a field path is looked up by. */
export function fieldKey(path: readonly string[]): string {
   return path.join("\u0000");
}

const recorded = new WeakMap<object, StringCapabilities>();
/** The read {@link refreshStringCapabilities} is making for a runtime, while it runs. */
const reading = new WeakMap<object, Promise<void>>();

/** Keep `capabilities` for queries compiled by `runtime`. */
export function recordStringCapabilities(
   runtime: object,
   capabilities: StringCapabilities,
): void {
   recorded.set(runtime, capabilities);
}

/**
 * How long a query waits for a capability read still running before it
 * judges with none (a catalog read can hang on an unreachable host). The read
 * goes on, and records when it lands.
 */
const CAPABILITY_WAIT_MS = 3_000;
let capabilityWaitMs = CAPABILITY_WAIT_MS;

/** Set the bound {@link stringCapabilitiesOf} waits; returns a restore. */
export function setCapabilityWaitMsForTests(ms: number): () => void {
   const before = capabilityWaitMs;
   capabilityWaitMs = ms;
   return () => {
      capabilityWaitMs = before;
   };
}

/**
 * What the last read recorded for `runtime`'s model (at load, or at the last
 * commit), or undefined: none. A read still running for it, such as the one
 * a load or a commit starts without waiting, is waited for, so a query over
 * a table bound since never judges it before the record lands; but only up
 * to {@link CAPABILITY_WAIT_MS}: past it the answer is none, so a stored
 * answer that needs a capability declines and is answered live.
 */
export async function stringCapabilitiesOf(
   runtime: object | undefined,
): Promise<StringCapabilities | undefined> {
   if (!runtime) return undefined;
   const inFlight = reading.get(runtime);
   if (inFlight && !(await settlesWithin(inFlight, capabilityWaitMs))) {
      return undefined;
   }
   return recorded.get(runtime);
}

/** Whether `promise` settles within `ms`; the timer never holds the process open. */
async function settlesWithin(
   promise: Promise<unknown>,
   ms: number,
): Promise<boolean> {
   let timer: ReturnType<typeof setTimeout> | undefined;
   const expired = new Promise<false>((resolve) => {
      timer = setTimeout(() => resolve(false), ms);
      (timer as { unref?: () => void }).unref?.();
   });
   try {
      return await Promise.race([
         promise.then(
            () => true,
            () => true,
         ),
         expired,
      ]);
   } finally {
      clearTimeout(timer);
   }
}

/** A named source of a compiled model, as this module reads it. */
interface SourceShape {
   type?: unknown;
   dialect?: unknown;
   connection?: unknown;
   fields?: unknown;
}

/** One string field of a source: its path and whether it can be selected alone. */
interface StringLeaf {
   path: string[];
   selectable: boolean;
}

/**
 * Every string field of `struct` and of its joins, to {@link MAX_JOIN_DEPTH}
 * joins deep, by path. A field Malloy cannot select alone (an aggregate or
 * an analytic one), or whose name Malloy would not read back as one
 * identifier, is listed unselectable.
 */
export function stringLeaves(struct: unknown): StringLeaf[] {
   const out: StringLeaf[] = [];
   const walk = (fields: unknown, prefix: string[], depth: number) => {
      if (!Array.isArray(fields)) return;
      for (const f of fields as Record<string, unknown>[]) {
         if (out.length >= MAX_FIELDS_PER_SOURCE) return;
         const name = String(f.as ?? f.name ?? "");
         if (name === "") continue;
         if (typeof f.join === "string" && Array.isArray(f.fields)) {
            if (depth < MAX_JOIN_DEPTH)
               walk(f.fields, [...prefix, name], depth + 1);
            continue;
         }
         if (f.type !== "string") continue;
         const path = [...prefix, name];
         const kind = f.expressionType;
         out.push({
            path,
            selectable:
               (kind === undefined || kind === "scalar") &&
               path.every((p) => malloyIdentifiers(p).length === 1),
         });
      }
   };
   walk((struct as SourceShape | undefined)?.fields, [], 0);
   return out;
}

/** The compiled probe SQL of a source's fields, kept per compiled model. */
const compiled = new WeakMap<
   object,
   Map<string, Promise<{ sql: string; column: string }[] | undefined>[]>
>();

/**
 * Why a bind's BigQuery catalog read could not prove what it read, and where:
 * a comparison over it answers live. Told, never logged here: the caller logs
 * it, with no driver text in it.
 */
export type CapabilityUnread = BigQueryBuildUnread & {
   readonly connectionName: string;
};

/**
 * Why a bind read a BigQuery source's SQL text in place of a dry run's
 * answer: a bounded reason, never a project (the text's projects are
 * candidates, not reads). `past_limit`: the bind dry-ran
 * {@link MAX_DRY_RUNS} other SQL texts on the connection first.
 */
export interface DryRunFallbackTold {
   readonly connectionName: string;
   readonly sourceName: string;
   readonly reason: DryRunFallback | "past_limit";
}

/** What failed in one {@link CapabilityReadRound}, by connection. */
interface CapabilityReadFailures {
   readonly connection: string;
   /**
    * Distinct statements the round sent: a repeat answers from the first
    * send, failure included, and is counted once.
    */
   readonly statements: number;
   readonly failed: number;
   /** Failures by {@link errorCodeOf}; never a message. */
   readonly codes: Readonly<Record<string, number>>;
}

/**
 * The capability reads of one package load or bind commit, across all of its
 * models. Each connection's reads share one {@link heldCatalogIO}: on
 * Postgres one session, one statement at a time, and a statement two models
 * send (a source both import, the connection's default collation) reaches
 * the database once. {@link end} it when every model's read is done, or
 * {@link stop} it when the package is released.
 */
export class CapabilityReadRound implements CapabilityRound {
   readonly kind = "capability-read-round" as const;
   private readonly ios = new Map<string, Promise<HeldCatalogIO>>();
   private readonly sent = new Map<string, number>();
   /** The statements each connection's reads sent, by SQL text. */
   private readonly seen = new Map<string, Set<string>>();
   private readonly failed = new Map<string, Map<string, number>>();
   private stopped = false;

   /** The I/O of connection `name`, opened through `open` on first use. */
   io(name: string, open: () => Promise<Connection>): Promise<CatalogIO> {
      if (this.stopped) return Promise.reject(new CatalogReadReleasedError());
      let held = this.ios.get(name);
      if (!held) {
         // A column-scoped reader is Postgres's: one held session.
         held = open().then(
            (connection) =>
               heldCatalogIO(
                  connection,
                  collationReaderOf(connection.dialectName)?.scope === "column",
               ),
            (err) => {
               this.noteFailure(name, err);
               throw err;
            },
         );
         this.ios.set(name, held);
      }
      return held.then((io) => this.counted(name, io));
   }

   /** `io`, counting what it sends and what fails, for the summary. */
   private counted(name: string, io: HeldCatalogIO): CatalogIO {
      return {
         ...io,
         rows: async (sql) => {
            const seen = this.seen.get(name) ?? new Set<string>();
            this.seen.set(name, seen);
            // `io` answers a repeat from its first send: count each once.
            const first = !seen.has(sql);
            seen.add(sql);
            if (first) this.sent.set(name, (this.sent.get(name) ?? 0) + 1);
            try {
               return await io.rows(sql);
            } catch (err) {
               // A stopped round, and a column whose type takes no
               // collation (read again alone), are not failures to report.
               if (first && !isUncollatableType(err)) {
                  this.noteFailure(name, err);
               }
               throw err;
            }
         },
      };
   }

   private noteFailure(name: string, err: unknown): void {
      // A stopped round's reads fail because it was stopped: not reported.
      if (this.stopped || err instanceof CatalogReadReleasedError) return;
      const code = errorCodeOf(err);
      const byCode = this.failed.get(name) ?? new Map<string, number>();
      byCode.set(code, (byCode.get(code) ?? 0) + 1);
      this.failed.set(name, byCode);
   }

   /**
    * Every read is done: release the sessions, and say what failed, for the
    * caller to log (a probe that fails is otherwise silent: the comparison
    * over its field answers live).
    */
   end(): CapabilityReadFailures[] {
      this.release();
      if (this.stopped) return [];
      return [...this.failed].map(([connection, byCode]) => ({
         connection,
         statements: this.sent.get(connection) ?? 0,
         failed: [...byCode.values()].reduce((a, b) => a + b, 0),
         codes: Object.fromEntries(byCode),
      }));
   }

   /** The package is released: refuse every later read and free the sessions. */
   stop(): void {
      this.stopped = true;
      this.release();
   }

   private release(): void {
      for (const held of this.ios.values()) {
         held.then(
            (io) => io.release(),
            () => undefined,
         );
      }
   }
}

/** What reading a model's capabilities goes through. */
interface CapabilityReadArgs {
   /**
    * The round this read shares connections and answers with; absent, the
    * read is a round of its own.
    */
   readonly round?: CapabilityRound;
   readonly modelDef: ModelDef;
   /** Compiles a query in the model as it serves (`Model.authorQueryLoader`). */
   readonly load: (query: string) => QueryMaterializer;
   /** The model's live connection of that name. */
   readonly connection: (name: string) => Promise<Connection>;
   /** A value for each given that has no default, for the probe compiles. */
   readonly givens?: Record<string, unknown>;
   /** Told each BigQuery catalog read that failed or saw too little. */
   readonly onUnread?: (unread: CapabilityUnread) => void;
   /**
    * Told, once per BigQuery source whose author SQL a dry run could not
    * answer for, why its SQL text is read instead.
    */
   readonly onDryRunFallback?: (fallback: DryRunFallbackTold) => void;
   /** `MAX_DATASET_READS`, which a spec lowers. */
   readonly datasetReadLimit?: number;
}

/**
 * Read how every named source of a model compares its strings, and each
 * connection those sources read. Never throws: what fails is left out.
 */
export async function readStringCapabilities(
   args: CapabilityReadArgs,
): Promise<StringCapabilities> {
   // The one CapabilityRound there is; a model hands it on as the token.
   if (args.round instanceof CapabilityReadRound) {
      return readWithin(args.round, args);
   }
   const round = new CapabilityReadRound();
   try {
      return await readWithin(round, args);
   } finally {
      round.end();
   }
}

async function readWithin(
   round: CapabilityReadRound,
   args: CapabilityReadArgs,
): Promise<StringCapabilities> {
   const contents = ((args.modelDef as unknown as { contents?: unknown })
      .contents ?? {}) as Record<string, SourceShape>;
   const named = Object.entries(contents).filter(
      ([, s]) =>
         s !== undefined &&
         typeof s.dialect === "string" &&
         typeof s.connection === "string" &&
         Array.isArray(s.fields),
   );
   const connectionNames = [
      ...new Set(named.map(([, s]) => s.connection as string)),
   ];
   const connections = new Map<string, ConnectionCapability>();
   const ios = new Map<string, CatalogIO>();
   for (const name of connectionNames) {
      try {
         const io = await round.io(name, () => args.connection(name));
         ios.set(name, io);
         const dialect = named.find(([, s]) => s.connection === name)?.[1]
            .dialect as string;
         connections.set(
            name,
            await connectionCapability(
               io,
               dialect,
               name,
               named.filter(([, s]) => s.connection === name),
               args,
            ),
         );
      } catch {
         // Unread: every comparison over it is unknown.
      }
   }
   const sources = new Map<string, SourceCapability>();
   for (const [name, struct] of named) {
      const connectionName = struct.connection as string;
      const io = ios.get(connectionName);
      const fields =
         io && collationReaderOf(struct.dialect)?.scope === "column"
            ? await postgresFields(args, name, struct, io).catch(
                 () => new Map<string, FieldCapability>(),
              )
            : new Map<string, FieldCapability>();
      sources.set(name, { connectionName, fields });
   }
   return { connections, sources };
}

/** A connection's capability by its dialect's reader. */
async function connectionCapability(
   io: CatalogIO,
   dialect: string,
   name: string,
   sources: readonly (readonly [string, SourceShape])[],
   args: Pick<
      CapabilityReadArgs,
      "onUnread" | "onDryRunFallback" | "datasetReadLimit"
   >,
): Promise<ConnectionCapability> {
   const reader = collationReaderOf(dialect);
   if (reader?.scope === "column") {
      const [defaultCollation, defaultIdentity] = await Promise.all([
         POSTGRES_COLLATION.defaultCollation(io).catch(
            () => "unknown" as const,
         ),
         POSTGRES_COLLATION.defaultIdentity(io).catch(() => undefined),
      ]);
      return {
         dialect,
         defaultCollation,
         ...(defaultIdentity !== undefined ? { defaultIdentity } : {}),
      };
   }
   if (reader?.scope === "instance") {
      const [setting] = await io
         .rows("SELECT current_setting('default_collation') AS c")
         .catch(() => [undefined]);
      const [defs] = await io
         .rows(DUCKDB_COLLATE_DEFINITIONS)
         .catch(() => [undefined]);
      return {
         dialect,
         noDefaultCollation:
            setting !== undefined && String(setting.c ?? "").trim() === "",
         noCollateDefinitions: defs !== undefined && Number(defs.n ?? 1) === 0,
      };
   }
   if (reader?.scope === "dataset") {
      const tell = (unread: BigQueryBuildUnread) => {
         try {
            args.onUnread?.({
               connectionName: name,
               ...withJobContext(unread, io),
            });
         } catch {
            // A listener's failure is not the read's.
         }
      };
      const fellBack = (
         sourceName: string,
         reason: DryRunFallbackTold["reason"],
      ) => {
         try {
            args.onDryRunFallback?.({
               connectionName: name,
               sourceName,
               reason,
            });
         } catch {
            // A listener's failure is not the read's.
         }
      };
      return {
         dialect,
         catalog: await recordBigQuery(
            io,
            name,
            sources,
            tell,
            fellBack,
            args.datasetReadLimit ?? MAX_DATASET_READS,
         ).catch(() => {
            tell({ reason: "read_failed" });
            return {
               projects: [],
               collated: new Map(),
               types: undefined,
               datasets: new Map(),
            };
         }),
      };
   }
   return { dialect };
}

/**
 * Every piece of SQL text in `node`, a compiled source or query: author SQL
 * (`selectStr` and its segments' `sql`), table paths (`tablePath`), and raw
 * SQL expressions (`genericSQLExpr`'s `src`) and string and regex literals:
 * what the query's compiled SQL holds apart from its identifiers, which a
 * query's own check scans for a `COLLATE`. Field names, paths and
 * annotations are not SQL. The projects it may read are {@link irProjects}'.
 */
export function irSql(node: unknown, out: string[] = [], depth = 0): string[] {
   if (depth > 200) return out;
   if (Array.isArray(node)) {
      for (const n of node) irSql(n, out, depth + 1);
   } else if (node !== null && typeof node === "object") {
      const record = node as Record<string, unknown>;
      for (const key of ["selectStr", "tablePath"]) {
         if (typeof record[key] === "string") out.push(record[key] as string);
      }
      if (
         typeof record.sql === "string" &&
         Object.keys(record).every((k) => k === "sql")
      ) {
         out.push(record.sql);
      }
      // A literal is in the SQL a query compiles to, as the probe reads it.
      if (
         (record.node === "stringLiteral" || record.node === "regexpLiteral") &&
         typeof record.literal === "string"
      ) {
         out.push(record.literal);
      }
      if (record.node === "genericSQLExpr" && Array.isArray(record.src)) {
         for (const t of record.src) if (typeof t === "string") out.push(t);
      }
      for (const v of Object.values(record)) irSql(v, out, depth + 1);
   }
   return out;
}

/**
 * The projects the SQL in `node`, a compiled source or query, may read a
 * table of, or `collated` when a dry run says the result of its author SQL
 * holds a string under a collation. Author SQL (`selectStr`) a dry run
 * answered for (`answered`, by its text) reads the projects of the tables it
 * references, in place of every project its text names; the rest of its
 * SQL, author SQL with no answer, table paths and raw SQL expressions, is
 * read by {@link sqlProjects}, piece by piece, outside its literals and
 * comments. A string or regex literal Malloy compiled names no table, so it
 * names no project (`irSql` still scans it for a `COLLATE`). Field names,
 * paths and annotations are not SQL, so a field path such as `params.tags`
 * names no project.
 */
export function irProjects(
   node: unknown,
   answered?: ReadonlyMap<string, DryRunReads>,
): ReadonlySet<string> | "collated" {
   const out = new Set<string>();
   let collated = false;
   const scan = (text: string) => {
      for (const p of sqlProjects(text)) out.add(p);
   };
   const walk = (n: unknown, depth: number): void => {
      if (depth > 200 || collated) return;
      if (Array.isArray(n)) {
         for (const x of n) walk(x, depth + 1);
         return;
      }
      if (n === null || typeof n !== "object") return;
      const record = n as Record<string, unknown>;
      // Its author SQL as a whole, which a dry run answered for: what its
      // segments hold is in it.
      let whole = false;
      if (typeof record.selectStr === "string") {
         const reads = answered?.get(record.selectStr);
         if (reads !== undefined && "collated" in reads) {
            collated = true;
            return;
         }
         if (reads !== undefined) {
            for (const p of reads.projects) out.add(p);
            whole = true;
         } else {
            scan(record.selectStr);
         }
      }
      if (typeof record.tablePath === "string") scan(record.tablePath);
      if (
         typeof record.sql === "string" &&
         Object.keys(record).every((k) => k === "sql")
      ) {
         scan(record.sql);
      }
      if (record.node === "genericSQLExpr" && Array.isArray(record.src)) {
         for (const t of record.src) if (typeof t === "string") scan(t);
      }
      for (const [k, v] of Object.entries(record)) {
         if (whole && (k === "selectStr" || k === "selectSegments")) continue;
         walk(v, depth + 1);
      }
   };
   walk(node, 0);
   return collated ? "collated" : out;
}

/**
 * The author SQL (`selectStr`) in `node` a dry run answers for: each one not
 * inside another's segments, whose own answer covers it.
 */
function irSelects(node: unknown, out = new Set<string>(), depth = 0) {
   if (depth > 200) return out;
   if (Array.isArray(node)) {
      for (const n of node) irSelects(n, out, depth + 1);
   } else if (node !== null && typeof node === "object") {
      const record = node as Record<string, unknown>;
      if (typeof record.selectStr === "string") out.add(record.selectStr);
      for (const [k, v] of Object.entries(record)) {
         if (typeof record.selectStr === "string" && k === "selectSegments") {
            continue;
         }
         irSelects(v, out, depth + 1);
      }
   }
   return out;
}

/**
 * Most distinct author SQL texts one bind dry-runs per connection; past it,
 * a source's SQL text is read (`past_limit`), which over-reads.
 */
const MAX_DRY_RUNS = 100;

/**
 * Most dry runs one bind has in flight per connection: each is a
 * `jobs.insert`, and a burst at boot can meet the API's rate limit, which
 * fails the dry run (`dry_run_failed`) and reads the SQL's text instead.
 */
const DRY_RUN_CONCURRENCY = 8;

/** `fn` over `items`, at most `limit` at a time. */
async function eachLimited<T>(
   items: readonly T[],
   limit: number,
   fn: (item: T) => Promise<void>,
): Promise<void> {
   let next = 0;
   const worker = async () => {
      while (next < items.length) await fn(items[next++]);
   };
   await Promise.all(
      Array.from({ length: Math.min(limit, items.length) }, worker),
   );
}

/**
 * What `catalog` reads for every table `structs` read, through every join:
 * the project-wide region reads, or, when those are refused the caller and
 * the tables are all placed in at most `datasetReadLimit` datasets, each
 * dataset's own catalog. Each read
 * that fails or sees too little is told to `tell`; what it did not read is
 * absent, which a lookup reads as unknown.
 */
async function recordBigQuery(
   io: CatalogIO,
   name: string,
   sources: readonly (readonly [string, SourceShape])[],
   tell: (unread: BigQueryBuildUnread) => void,
   fellBack: (sourceName: string, reason: DryRunFallbackTold["reason"]) => void,
   datasetReadLimit: number,
): Promise<RecordedBigQuery> {
   const structs = sources.map(([, s]) => s);
   const catalog = new BigQueryCatalog(new Map(), io, name);
   const { job } = catalog;
   // The projects an unplaced read (author SQL) may read.
   const unplaced = new Set<string>();
   const placed: PlacedTable[] = [];
   // Each source's author SQL, dry-run once: the projects it references
   // replace those its text names (`irProjects`). The dry run checks the
   // SQL as `selectStr` inlines it; a persisted `%{}` upstream is read live
   // from its manifest table instead, which the text scan never saw either.
   // A CTAS keeps each column's collation, so the result-schema guard still
   // sees a collated upstream column.
   const unplacedSources = sources
      .filter(([, s]) => queryTableReads(s, [{}]) === undefined)
      .map(([sourceName, s]) => ({ sourceName, selects: [...irSelects(s)] }));
   const selects = [
      ...new Set(unplacedSources.flatMap((s) => s.selects)),
   ].slice(0, MAX_DRY_RUNS);
   const sqlReads = new Map<string, DryRunReads>();
   const fallbacks = new Map<string, DryRunFallbackTold["reason"]>();
   await eachLimited(selects, DRY_RUN_CONCURRENCY, async (sql) => {
      const reads = await catalog.sqlReads(sql);
      if (typeof reads === "string") fallbacks.set(sql, reads);
      else sqlReads.set(sql, reads);
   });
   for (const { sourceName, selects: own } of unplacedSources) {
      const why = own
         .map((sql) =>
            sqlReads.has(sql)
               ? undefined
               : (fallbacks.get(sql) ?? "past_limit"),
         )
         .find((r) => r !== undefined);
      if (why !== undefined) fellBack(sourceName, why);
   }
   for (const struct of structs) {
      // One stage with no join usage recorded reads every join it reaches.
      const tables = queryTableReads(struct, [{}]);
      if (tables === undefined) {
         for (const p of job.projects) unplaced.add(p);
         // Collated author SQL is unknown at every lookup: no project to read.
         const named = irProjects(struct, sqlReads);
         if (named !== "collated") for (const p of named) unplaced.add(p);
         continue;
      }
      for (const t of tables) {
         if (t.connectionName !== name) continue;
         const p = placeTable(t.table, job.projects);
         if (p === undefined) continue;
         placed.push(p);
      }
   }
   // The project-wide region views first: two queries per project and
   // region, however many datasets the tables are in.
   const collated = new Map<string, ReadonlySet<string> | undefined>();
   for (const project of new Set([
      ...job.projects,
      ...unplaced,
      ...placed.flatMap((t) => t.projects),
   ])) {
      collated.set(project, await catalog.collatedDatasets(project));
   }
   const types =
      placed.length > 0 ? await catalog.tableTypes(placed) : new Map();
   // Each unread project of `projects`, told.
   const tellUnread = (projects: Iterable<string>) => {
      for (const project of new Set(projects)) {
         if (collated.get(project) === undefined) {
            tell({ reason: "project_unread", project });
         }
      }
   };
   const datasets = new Map<
      string,
      | ReadonlyMap<
           string,
           { type: string; collated: ReadonlyMap<string, string> }
        >
      | undefined
   >();
   const readDataset = async (t: PlacedTable) => {
      if (datasets.has(t.dataset)) return;
      const listed = await catalog.datasetTables(t.dataset).catch(() => {
         tell({
            reason: "dataset_unread",
            project: t.projects[0],
            dataset: t.datasetName,
         });
         return undefined;
      });
      datasets.set(t.dataset, listed);
   };
   const wideProved =
      types !== undefined &&
      placed.every((t) =>
         t.projects.every((p) => collated.get(p) !== undefined),
      );
   if (
      !wideProved &&
      catalog.projectReadDenied &&
      placed.length > 0 &&
      new Set(placed.map((t) => t.dataset)).size <= datasetReadLimit
   ) {
      // Refused the region views (a dataset-scoped account): every placed
      // table's dataset in its own catalog, which a dataset's READER may
      // read. A view and author SQL stay proved project-wide only.
      const unprovable = new Set(unplaced);
      for (const t of placed) {
         await readDataset(t);
         const listed = datasets.get(t.dataset);
         if (listed === undefined) continue;
         const table = listed.get(t.name);
         const where = {
            project: t.projects[0],
            dataset: t.datasetName,
            table: t.name,
         };
         if (table === undefined) {
            tell({ reason: "dataset_table_not_listed", ...where });
         } else if (!TABLE_TYPES.has(table.type)) {
            // A view's columns carry no collation of what it reads: proved
            // only by its whole project holding no collated column.
            for (const p of t.projects) unprovable.add(p);
         }
      }
      tellUnread(unprovable);
      return {
         projects: job.projects,
         collated,
         types: "per_dataset",
         datasets,
         sqlReads,
      };
   }
   tellUnread(collated.keys());
   if (types === undefined) {
      tell({ reason: "table_types_unread", project: placed[0]?.projects[0] });
   }
   for (const t of placed) {
      const inCollated = t.projects.some((p) => {
         const d = collated.get(p);
         return d === undefined || d.has(t.datasetName);
      });
      if (types !== "no_region" && !inCollated) continue;
      await readDataset(t);
   }
   return { projects: job.projects, collated, types, datasets, sqlReads };
}

/** One source's string fields on Postgres, each judged and identified. */
async function postgresFields(
   args: CapabilityReadArgs,
   sourceName: string,
   struct: SourceShape,
   io: CatalogIO,
): Promise<Map<string, FieldCapability>> {
   const leaves = stringLeaves(struct).filter((l) => l.selectable);
   if (leaves.length === 0) return new Map();
   let byModel = compiled.get(args.modelDef);
   if (!byModel) {
      byModel = new Map();
      compiled.set(args.modelDef, byModel);
   }
   let probes = byModel.get(sourceName);
   if (!probes) {
      probes = probeQueries(args, sourceName, leaves);
      byModel.set(sourceName, probes);
   }
   const [all, ...each] = await Promise.all(probes);
   const out = new Map<string, FieldCapability>();
   const reads: { leaf: StringLeaf; sql: string; column: string }[] = [];
   // One compile per source, or one per field after it failed.
   if (all) {
      all.forEach((col, j) => reads.push({ leaf: leaves[j], ...col }));
   } else {
      each.forEach((c, j) => {
         if (c?.[0]) reads.push({ leaf: leaves[j], ...c[0] });
      });
   }
   // One statement per batch. A batch that fails on an error only a column
   // can cause (a type that takes no collation, a `bytea` or an `interval`
   // Malloy reads as a string; a value the column cannot read) is read
   // column by column, so only that column is unknown. Any other failure
   // (the source's SQL refused, a lock timeout, a refused or lost
   // connection) leaves the batch unknown: every single-column statement
   // carries the same source SQL and would fail the same way.
   const read = async (
      batch: typeof reads,
   ): Promise<(Record<string, unknown> | undefined)[]> => {
      let failure: unknown;
      const rows = await io.rows(collationStatement(batch)).catch((err) => {
         failure = err;
         return undefined;
      });
      if (rows !== undefined) {
         const row = rows[0];
         return batch.map((_, j) =>
            row
               ? (fieldOf(row, `c${j}`) as Record<string, unknown>)
               : undefined,
         );
      }
      if (batch.length === 1 || !isColumnError(failure)) {
         return batch.map(() => undefined);
      }
      const each: (Record<string, unknown> | undefined)[] = [];
      for (const r of batch) each.push(...(await read([r])));
      return each;
   };
   for (let i = 0; i < reads.length; i += COLUMNS_PER_STATEMENT) {
      const batch = reads.slice(i, i + COLUMNS_PER_STATEMENT);
      const judged = await read(batch);
      batch.forEach((r, j) => {
         const raw = judged[j];
         const judgedRow =
            typeof raw === "string"
               ? (JSON.parse(raw) as Record<string, unknown>)
               : (raw as Record<string, unknown> | null | undefined);
         const collation = postgresJudged(judgedRow ?? undefined);
         const identity =
            typeof judgedRow?.id === "string" ? judgedRow.id : undefined;
         out.set(fieldKey(r.leaf.path), {
            collation,
            ...(identity !== undefined ? { identity } : {}),
         });
      });
   }
   return out;
}

/**
 * The probe compiles of a source's fields: one selecting every field, and,
 * only when that one fails, one per field, in the fields' order.
 */
function probeQueries(
   args: CapabilityReadArgs,
   sourceName: string,
   leaves: readonly StringLeaf[],
): Promise<{ sql: string; column: string }[] | undefined>[] {
   const compile = async (
      chosen: readonly StringLeaf[],
   ): Promise<{ sql: string; column: string }[] | undefined> => {
      const dims = chosen
         .map(
            (l, i) =>
               `gate_probe_value__${i} is ${l.path.map((p) => identifier(p)).join(".")}`,
         )
         .join(", ");
      const select = chosen
         .map((_, i) => `probe_value_${i} is gate_probe_value__${i}`)
         .join(", ");
      try {
         const { sql } = await args
            .load(
               `run: ${identifier(sourceName)} extend { dimension: ${dims} } -> { select: ${select}; limit: 1 }`,
            )
            .getPreparedResult({
               ...(args.givens ? { givens: args.givens } : {}),
               buildManifest: EMPTY_BUILD_MANIFEST,
            } as never);
         const unfinalized = unfinalizedPostgresSQL(sql);
         return chosen.map((_, i) => ({
            sql: unfinalized,
            column: `probe_value_${i}`,
         }));
      } catch {
         return undefined;
      }
   };
   const all = compile(leaves);
   const each = leaves.map(async (leaf) =>
      (await all) === undefined ? compile([leaf]) : undefined,
   );
   return [all, ...each];
}

/** One statement reading each column's collation, judged and identified. */
function collationStatement(
   reads: readonly { sql: string; column: string }[],
): string {
   const ctes = new Map<string, string>();
   for (const r of reads) {
      if (!ctes.has(r.sql)) ctes.set(r.sql, `q${ctes.size}`);
   }
   const withs = [...ctes].map(([sql, name]) => `${name} AS (${sql})`);
   const select = reads
      .map(
         (r, i) =>
            `(SELECT row_to_json(j) FROM (SELECT ${PG_COLLATION_COLUMNS}, ${PG_COLLATION_IDENTITY} AS id FROM pg_collation c, pg_database d ` +
            `WHERE c.oid = (pg_collation_for((SELECT b.${r.column} FROM ${ctes.get(r.sql)} b LIMIT 1)))::regcollation ` +
            `AND d.datname = current_database()) j) AS c${i}`,
      )
      .join(", ");
   return `SELECT row_to_json(x) AS row FROM (WITH ${withs.join(", ")} SELECT ${select}) x`;
}

/** A row's field, matched exactly then case-blind. */
function fieldOf(row: Record<string, unknown>, name: string): unknown {
   if (name in row) return row[name];
   const key = Object.keys(row).find(
      (k) => k.toLowerCase() === name.toLowerCase(),
   );
   return key === undefined ? undefined : row[key];
}

/**
 * Read a model's capabilities and keep them with `runtime`, for the
 * lookups: what a bind commit runs for each model. Never throws.
 */
export async function refreshStringCapabilities(
   runtime: object,
   args: CapabilityReadArgs,
): Promise<void> {
   // Only the latest read records: an earlier one landing late (a load's,
   // overtaken by a commit's) never replaces what the later one read.
   const read: Promise<void> = readStringCapabilities(args).then(
      (capabilities) => {
         if (reading.get(runtime) === read) {
            recordStringCapabilities(runtime, capabilities);
         }
      },
   );
   reading.set(runtime, read);
   try {
      await read;
   } finally {
      if (reading.get(runtime) === read) reading.delete(runtime);
   }
}
