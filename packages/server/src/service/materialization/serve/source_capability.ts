// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How each source of a compiled model compares its strings live, read once
 * per bind (a load, a reload, a publish and a rebuild each bind) and kept
 * in the version's facts of the model, so a query looks it up instead of
 * probing the warehouse (`admission_lookup.ts`). The source-side half of what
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
 *   `INFORMATION_SCHEMA` instead, which a dataset's READER may read. A view is proved only project-wide.
 * - BigQuery author SQL (a source whose tables Publisher cannot trace: an
 *   `.sql()` source, a raw SQL expression): each string field of each such
 *   source, as Postgres's are, from one compile per source (the probe) and
 *   one dry run of it (`BigQueryCatalog.resultCollations`). A field reads
 *   binary only when the connection's canary passed, the dry run's result
 *   schema names no collation for its column, and every table the dry run
 *   references holds no collated column in its own dataset's catalog; one
 *   the schema names a collation for reads that collation. The list names a
 *   view's base tables, not the view, and it omits an authorized view and
 *   its base tables when the caller cannot read them, so it can be partial
 *   while it looks whole: what covers such a view is the result schema,
 *   which carries the view's column collations. Anything the dry run cannot
 *   say (setup SQL, a script, 50 or more tables, a routine, a failed dry
 *   run, a column not in the schema) leaves the field absent: unknown.
 *   The probe compiles with no build manifest, so a persisted source the
 *   query reaches (itself, a `%{}` embed, a join at any depth, extended or
 *   not) is judged by its own SQL; the lookup holds each one a run may read
 *   from a bound table, found by the build ID Malloy computes for it (with
 *   the connection's digest recorded here), to the contract of every table
 *   filed under that ID (`admission_lookup.ts`).
 *
 * A field past the join bound, one Malloy cannot select alone (a measure),
 * and anything a read failed on is absent or `unread`, which a lookup reads
 * as unknown: the comparison answers live. Never thrown.
 *
 * Kept per model of a version, so a reload (a new model) starts from nothing
 * and a rebind of the same model replaces what it read, except that what a rebind
 * could not read keeps what the previous read of that model found
 * ({@link keepingLastRead}). The compiles are kept there
 * too, so a rebind only reads the catalog again: a collation
 * altered in the warehouse is seen at the next bind.
 */

import {
   probeKey,
   readMetadata,
   type ProbeSql,
} from "../../model/compile_facts";
import { type StringLeaf, stringLeaves } from "../reads/string_leaves";
import { probeQueries, type ProbeCompiles } from "../text/string_probes";
import { runBounded } from "../domain/bounded_pool";
import { type Connection, type ModelDef } from "@malloydata/malloy";
import { type ModelFacts, versionFact } from "../../model/version_facts";
import { tablesHeldBy } from "../../model/ir/prepared_query";
import { queryTableReads } from "../../model/ir/source_reads";
import {
   type Collation,
   PG_COLLATION_COLUMNS,
   PG_COLLATION_IDENTITY,
   postgresJudged,
} from "../domain/collation";
import {
   DUCKDB_COLLATIONS_HELD,
   DUCKDB_TABLES_THAT_COMPUTE,
} from "../domain/collation";
import { collationReaderOf } from "./collation";
import { readRealColumns } from "../../connections/real_columns";
import { type RealTables, tellsRealColumns } from "../domain/real_tables";
import {
   boundSessionCollation,
   identityOf,
   isExtractBound,
} from "../../connections/connection_type";
import {
   BINARY_COLLATION,
   type BigQueryBuildUnread,
   type CapabilityRound,
   type DryRunGap,
} from "../domain/collation";
import {
   BigQueryCatalog,
   columnKey,
   MAX_DATASET_READS,
   type DatasetTable,
   hostCollated,
   type HostTableCollations,
   hostUnreadReason,
   type PlacedTable,
   placeTable,
   TABLE_TYPES,
   withJobContext,
} from "./collation/bigquery";
import {
   type CatalogIO,
   CatalogReadReleasedError,
   type SharedCatalogIO,
   sharedCatalogIO,
} from "./collation/catalog_io";
import {
   isColumnError,
   isUncollatableType,
   POSTGRES_COLLATION,
} from "./collation/postgres";
import { errorCodeOf } from "../../../error_code";
import { assertTestSeam } from "../../../test_seam";

/** Most columns one Postgres catalog statement reads. */
const COLUMNS_PER_STATEMENT = 100;

/** How one string field compares live. */
export interface FieldCapability {
   readonly collation: Collation;
   /**
    * The collation's resolved identity: Postgres's (`PG_COLLATION_IDENTITY`);
    * BigQuery's, `binary` or `bigquery:<name>`.
    */
   readonly identity?: string;
   /**
    * The statement that reads it failed (Postgres), or the dry run of its
    * probe did (BigQuery `dry_run_failed`), so nothing is known of it: the
    * collation reads `unknown`, and a later read of the same model keeps
    * what an earlier one found for it ({@link keepingLastRead}). A field a
    * read that succeeded could not judge (a dry run's other gaps) is never
    * marked so.
    */
   readonly unread?: true;
}

/** What a BigQuery connection's catalog held for a model's tables. */
export interface RecordedBigQuery {
   readonly projects: readonly string[];
   /** Each project's collated datasets; undefined: not read or not provable. */
   readonly collated: ReadonlyMap<string, ReadonlySet<string> | undefined>;
   /**
    * Every table's type by `project.dataset.name`, as `tableTypes` read it;
    * `per_dataset`: every table's dataset was read in its own catalog
    * instead, so `datasets` holds every table the model reads, by type;
    * `host`: every table was read through the host a `publisher` proxy
    * forwards to ({@link recordHostBigQuery}), whose answer proves nothing
    * unless the relation is a table, so `datasets` holds each table it
    * proved, by its collated columns and fields.
    */
   readonly types:
      | ReadonlyMap<string, string>
      | "no_region"
      | "per_dataset"
      | "host"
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
}

/** How one connection compares strings, apart from any one column. */
export interface ConnectionCapability {
   readonly dialect: string;
   /** Postgres: the database's default collation, judged. */
   readonly defaultCollation?: Collation;
   /** Postgres: its identity. */
   readonly defaultIdentity?: string;
   /** Where its dialect is asked: which columns of the tables the model reads are real. */
   readonly realTables?: RealTables;
   /** DuckDB: the instance sets no `default_collation`. */
   readonly noDefaultCollation?: boolean;
   /** DuckDB: no definition the instance holds names a `COLLATE`. */
   readonly noCollateDefinitions?: boolean;
   /**
    * DuckDB, where it may use a collation: the tables with a generated column,
    * by name alone and in lower case. Undefined there: not read.
    */
   readonly computingTables?: ReadonlySet<string>;
   /** BigQuery: its catalog, for every table the model reads. */
   readonly catalog?: RecordedBigQuery;
   /**
    * BigQuery: the connection's digest (`getDigest`), which a persisted
    * source's build ID is computed with; absent when it could not be read.
    */
   readonly digest?: string;
}

/** How one named source's string fields compare, by path. */
export interface SourceCapability {
   readonly connectionName: string | undefined;
   /** By `path.join("\0")`; a path absent is unknown. */
   readonly fields: ReadonlyMap<string, FieldCapability>;
   /**
    * BigQuery author SQL, read field by field from a dry run: why a field
    * may be absent, when the dry run could not judge every one
    * ({@link BigQueryFieldGap}). Absent: every field it lists was judged.
    */
   readonly gap?: BigQueryFieldGap;
   /**
    * The read of the whole source failed (its connection's read, or every
    * statement for it, threw), so a field it lacks was not read, not judged
    * absent ({@link keepingLastRead}).
    */
   readonly unread?: true;
}

/**
 * Why a BigQuery source's string fields were not all judged at bind: the dry
 * run's own gap, or `past_limit` (the bind dry-ran {@link MAX_DRY_RUNS}
 * other texts on the connection first), or `probe_failed` (the probe did not
 * compile). Bounded, never naming a project.
 */
type BigQueryFieldGap = DryRunGap | "past_limit" | "probe_failed";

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

const RECORDED = versionFact<StringCapabilities>("string capabilities");
/** The read {@link refreshStringCapabilities} is making for a model, while it runs. */
const READING = versionFact<Promise<void>>("string capabilities being read");

/** Keep `capabilities` in `kept`, the model's facts. */
export function recordStringCapabilities(
   kept: ModelFacts,
   capabilities: StringCapabilities,
): void {
   kept.set(RECORDED, capabilities);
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
   assertTestSeam("setCapabilityWaitMsForTests");
   const before = capabilityWaitMs;
   capabilityWaitMs = ms;
   return () => {
      capabilityWaitMs = before;
   };
}

/**
 * What the last read recorded in `kept`, the model's facts (at load, or at the
 * last commit), or undefined: none. A read still running for it, such as the one
 * a load or a commit starts without waiting, is waited for, so a query over
 * a table bound since never judges it before the record lands; but only up
 * to {@link CAPABILITY_WAIT_MS}: past it the answer is none, so a stored
 * answer that needs a capability declines and is answered live.
 */
export async function stringCapabilitiesOf(
   kept: ModelFacts | undefined,
): Promise<StringCapabilities | undefined> {
   if (!kept) return undefined;
   const inFlight = kept.get(READING);
   if (inFlight && !(await settlesWithin(inFlight, capabilityWaitMs))) {
      return undefined;
   }
   return kept.get(RECORDED);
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

/**
 * The compiled probe SQL of a source's fields, by dialect reader and source
 * name. Compiled through one version's runtime, so kept in its facts.
 */
const PROBES =
   versionFact<
      Map<string, Promise<{ probe: ProbeSql; column: string }[] | undefined>[]>
   >("probes");

/** The probes of `sourceName`'s `leaves`, compiled once per model and reader. */
function probesOf(
   args: CapabilityReadArgs,
   scope: "column" | "dataset",
   sourceName: string,
   leaves: readonly StringLeaf[],
): Promise<{ probe: ProbeSql; column: string }[] | undefined>[] {
   const compile = () =>
      probeQueries(args, sourceName, leaves, scope === "column");
   const known = args.kept?.getOrMake(PROBES, () => new Map());
   if (!known) return compile();
   const key = `${scope}\u0000${sourceName}`;
   let probes = known.get(key);
   if (!probes) {
      probes = compile();
      known.set(key, probes);
   }
   return probes;
}

/**
 * Why a bind's BigQuery catalog read could not prove what it read, and where:
 * a comparison over it answers live. Told, never logged here: the caller logs
 * it, with no driver text in it.
 */
export type CapabilityUnread = BigQueryBuildUnread & {
   readonly connectionName: string;
};

/**
 * Why a bind could not judge every string field of a BigQuery source from a
 * dry run, so a comparison of one it left unjudged answers live: a bounded
 * reason ({@link BigQueryFieldGap}), never a project.
 */
export interface DryRunFallbackTold {
   readonly connectionName: string;
   readonly sourceName: string;
   readonly reason: BigQueryFieldGap;
}

/** Tables of a DuckDB connection that count as collated, since DuckDB could not plan a read of them. */
export interface UnplannedTables {
   readonly connectionName: string;
   /** Their names, or the first of them. */
   readonly tables: string;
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
 * models. Each connection's reads share one {@link sharedCatalogIO}: one
 * statement at a time, each on a session the broker lends from the
 * database's `metadata` lane, and a statement two models send (a source both
 * import, the connection's default collation) reaches the database once. {@link end} it when every model's read is done, or
 * {@link stop} it when the package is released.
 */
export class CapabilityReadRound implements CapabilityRound {
   readonly kind = "capability-read-round" as const;
   private readonly ios = new Map<string, Promise<SharedCatalogIO>>();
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
         held = open().then(
            (connection) => sharedCatalogIO(connection),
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
   private counted(name: string, io: SharedCatalogIO): CatalogIO {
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
interface CapabilityReadArgs extends ProbeCompiles {
   /**
    * The round this read shares connections and answers with; absent, the
    * read is a round of its own.
    */
   readonly round?: CapabilityRound;
   readonly modelDef: ModelDef;
   /** The model's facts, which keep the compiled probes for the next read. */
   readonly kept?: ModelFacts;
   /** The model's live connection of that name. */
   readonly connection: (name: string) => Promise<Connection>;
   /** Told each BigQuery catalog read that failed or saw too little. */
   readonly onUnread?: (unread: CapabilityUnread) => void;
   /**
    * Told, once per BigQuery source whose string fields a dry run could not
    * all judge, why.
    */
   readonly onDryRunFallback?: (fallback: DryRunFallbackTold) => void;
   /** Told, once per read of a DuckDB connection, the tables it could not plan. */
   readonly onUnplanned?: (unplanned: UnplannedTables) => void;
   /** `MAX_DATASET_READS`, which a spec lowers. */
   readonly datasetReadLimit?: number;
   /**
    * The host a `publisher` proxy forwards to, which answers a table's
    * collations from its own catalog. Absent: every BigQuery connection's
    * catalog is read with SQL, through the connection.
    */
   readonly host?: HostCollationReader;
}

/** Reads a `publisher` proxy's tables through the host it forwards to. */
export interface HostCollationReader {
   /** Whether `connection` is a proxy whose host this reads. */
   proxies(connection: Connection): boolean;
   /**
    * The table's collations as the host reports them; throws when it does
    * not answer, or when the request passes its introspection timeout.
    */
   tableCollations(
      connection: Connection,
      tablePath: string,
   ): Promise<HostTableCollations>;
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
   const bigquery = new Map<string, Map<string, SourceCapability>>();
   /** The connections whose read threw: nothing of their sources was read. */
   const failed = new Set<string>();
   for (const name of connectionNames) {
      try {
         const dialect = named.find(([, s]) => s.connection === name)?.[1]
            .dialect as string;
         const bound = await args.connection(name);
         if (isExtractBound(bound)) {
            const { said } = await extractBoundCapability(
               dialect,
               name,
               bound,
               () =>
                  round.io(name, async () => identityOf(bound) as Connection),
               args,
            );
            connections.set(name, said);
            continue;
         }
         const io = await round.io(name, () => args.connection(name));
         ios.set(name, io);
         const own = named.filter(([, s]) => s.connection === name);
         const capability = await connectionCapability(
            io,
            dialect,
            name,
            () =>
               collationReaderOf(dialect)?.scope === "dataset"
                  ? tablesRead(own, name)
                  : tablesHeldBy(contents, args.modelDef, name),
            args,
            await args.connection(name),
         );
         connections.set(name, capability);
         if (collationReaderOf(dialect)?.scope === "dataset") {
            // The digest a persisted source's build ID is computed with.
            try {
               const digest = (await args.connection(name)).getDigest();
               if (typeof digest === "string") {
                  connections.set(name, { ...capability, digest });
               }
            } catch {
               // Unread: a persisted source on it refuses while bound.
            }
            bigquery.set(name, await bigqueryAuthorFields(args, io, name, own));
         }
      } catch {
         // Unread: every comparison over it is unknown.
         failed.add(name);
      }
   }
   const sources = new Map<string, SourceCapability>();
   for (const [name, struct] of named) {
      const connectionName = struct.connection as string;
      const read = bigquery.get(connectionName)?.get(name);
      if (read !== undefined) {
         sources.set(name, read);
         continue;
      }
      const io = ios.get(connectionName);
      let unread = failed.has(connectionName);
      const fields =
         io && collationReaderOf(struct.dialect)?.scope === "column"
            ? await postgresFields(args, name, struct, io).catch(() => {
                 unread = true;
                 return new Map<string, FieldCapability>();
              })
            : new Map<string, FieldCapability>();
      sources.set(name, {
         connectionName,
         fields,
         ...(unread ? { unread: true as const } : {}),
      });
   }
   return { connections, sources };
}

/**
 * What a package's extract-bound connection says of itself. It refuses every
 * statement but a read of its own extracts, so nothing is sent through it:
 * Publisher reads the default collation of the session its statements run on
 * ({@link boundSessionCollation}), and the `COLLATE` definitions of its
 * database on its managed connection (`managed`). No table is read, so a
 * query over it reads its stored tables only where both say that text is
 * compared by bytes. A read that fails is recorded as not read (`unread`);
 * a connection of any other dialect is recorded so with nothing sent.
 */
export async function extractBoundCapability(
   dialect: string,
   name: string,
   bound: Connection,
   managed: () => Promise<CatalogIO>,
   { onUnplanned }: Pick<CapabilityReadArgs, "onUnplanned">,
): Promise<{ said: ConnectionCapability; unread: boolean }> {
   if (collationReaderOf(dialect)?.scope !== "instance") {
      return {
         said: {
            dialect,
            noDefaultCollation: false,
            noCollateDefinitions: false,
         },
         unread: false,
      };
   }
   const setting = await boundSessionCollation(bound).catch(() => undefined);
   const [defs] = await managed()
      .then((io) => io.rows(DUCKDB_COLLATIONS_HELD))
      .catch(() => [undefined]);
   if (typeof defs?.unplanned === "string" && defs.unplanned !== "") {
      onUnplanned?.({ connectionName: name, tables: defs.unplanned });
   }
   return {
      said: {
         dialect,
         noDefaultCollation: setting !== undefined && setting.trim() === "",
         noCollateDefinitions: defs !== undefined && Number(defs.n ?? 1) === 0,
      },
      unread: setting === undefined || defs === undefined,
   };
}

/** A connection's capability by its dialect's reader. */
export async function connectionCapability(
   io: CatalogIO,
   dialect: string,
   name: string,
   /** The tables whose catalog is asked. */
   tables: () => readonly string[],
   args: Pick<
      CapabilityReadArgs,
      "onUnread" | "onUnplanned" | "datasetReadLimit" | "host"
   >,
   connection: Connection,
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
         realTables: await readRealColumns(dialect, tables(), io.rows),
      };
   }
   if (reader?.scope === "instance") {
      const [setting] = await io
         .rows("SELECT current_setting('default_collation') AS c")
         .catch(() => [undefined]);
      const [defs] = await io
         .rows(DUCKDB_COLLATIONS_HELD)
         .catch(() => [undefined]);
      if (typeof defs?.unplanned === "string" && defs.unplanned !== "") {
         args.onUnplanned?.({ connectionName: name, tables: defs.unplanned });
      }
      const noDefaultCollation =
         setting !== undefined && String(setting.c ?? "").trim() === "";
      const noCollateDefinitions =
         defs !== undefined && Number(defs.n ?? 1) === 0;
      const computing =
         noDefaultCollation && noCollateDefinitions
            ? undefined
            : await io.rows(DUCKDB_TABLES_THAT_COMPUTE).catch(() => undefined);
      return {
         dialect,
         noDefaultCollation,
         noCollateDefinitions,
         ...(computing && {
            computingTables: new Set(computing.map(({ t }) => String(t))),
         }),
         realTables: await readRealColumns(dialect, tables(), io.rows),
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
      const host = args.host?.proxies(connection) ? args.host : undefined;
      return {
         dialect,
         catalog: await (
            host
               ? recordHostBigQuery(io, tables(), tell, (path) =>
                    host.tableCollations(connection, path),
                 )
               : recordBigQuery(
                    io,
                    name,
                    tables(),
                    tell,
                    args.datasetReadLimit ?? MAX_DATASET_READS,
                 )
         ).catch(() => {
            tell({ reason: "read_failed" });
            return {
               projects: [],
               collated: new Map(),
               types: undefined,
               datasets: new Map(),
            };
         }),
         // A proxy may refuse the statement, and is not asked.
         ...(!host && {
            realTables: await readRealColumns(dialect, tables(), async (sql) =>
               io.completeRows(sql).catch((error: unknown) => {
                  tell({ reason: "read_failed" });
                  throw error;
               }),
            ),
         }),
      };
   }
   return tellsRealColumns(dialect)
      ? {
           dialect,
           realTables: await readRealColumns(dialect, tables(), io.rows),
        }
      : { dialect };
}

/**
 * Every piece of SQL text in `node`, a compiled source or query: author SQL
 * (`selectStr` and its segments' `sql`), table paths (`tablePath`), and raw
 * SQL expressions (`genericSQLExpr`'s `src`) and string and regex literals:
 * what the query's compiled SQL holds apart from its identifiers, which a
 * query's own check scans for a `COLLATE`. Field names, paths and
 * annotations are not SQL.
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
 * Most distinct probe texts one bind dry-runs per connection; past it, a
 * source's fields are unknown (`past_limit`).
 */
const MAX_DRY_RUNS = 100;

/**
 * Most sources whose probes one bind dry-runs at once per connection: each
 * dry run is a `jobs.insert`, and a burst at boot can meet the API's rate
 * limit, which fails the dry run (`dry_run_failed`) and leaves the source's
 * fields unknown.
 */
export const DRY_RUN_CONCURRENCY = 8;

/**
 * What `catalog` reads for every table `structs` read, through every join
 * (author SQL is read field by field instead, `bigqueryAuthorFields`):
 * the project-wide region reads, or, when those are refused the caller and
 * the tables are all placed in at most `datasetReadLimit` datasets, each
 * dataset's own catalog. Each read
 * that fails or sees too little is told to `tell`; what it did not read is
 * absent, which a lookup reads as unknown.
 */
async function recordBigQuery(
   io: CatalogIO,
   name: string,
   tables: readonly string[],
   tell: (unread: BigQueryBuildUnread) => void,
   datasetReadLimit: number,
): Promise<RecordedBigQuery> {
   const catalog = new BigQueryCatalog(new Map(), io, name);
   const { job } = catalog;
   const placed: PlacedTable[] = [];
   for (const table of tables) {
      const p = placeTable(table, job.projects);
      if (p !== undefined) placed.push(p);
   }
   // The project-wide region views first: two queries per project and
   // region, however many datasets the tables are in.
   const collated = new Map<string, ReadonlySet<string> | undefined>();
   for (const project of new Set([
      ...job.projects,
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
      // read. A view stays proved project-wide only.
      const unprovable = new Set<string>();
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
   return { projects: job.projects, collated, types, datasets };
}

/**
 * The tables of the connection `name` that `sources` read, through every join.
 * Author SQL is read field by field (`bigqueryAuthorFields`).
 */
function tablesRead(
   sources: readonly (readonly [string, SourceShape])[],
   name: string,
): string[] {
   return sources.flatMap(([, struct]) =>
      // One stage with no join usage recorded reads every join it reaches.
      (queryTableReads(struct, [{}]) ?? []).flatMap((read) =>
         read.connectionName === name ? read.table : [],
      ),
   );
}

/** Most host reads in flight at once, per bind ({@link recordHostBigQuery}). */
const HOST_READ_CONCURRENCY = 8;

/**
 * What {@link recordBigQuery} records, read from the host a `publisher`
 * proxy forwards to instead: each table the sources read, through the host's
 * collation route, which reads the host's own catalog. The SQL catalog reads
 * would run through the proxy, which a host may refuse. The record says
 * `host` rather than naming a type per table: {@link hostCollated} proves a
 * table only when the host says it is one, read from the catalog a build
 * reads, so a view is never proved. A table the host did not answer for
 * (`host_unreachable`), or answered in a way {@link hostCollated} cannot
 * judge ({@link hostUnreadReason}), is absent (unknown), and told.
 */
async function recordHostBigQuery(
   io: CatalogIO,
   tables: readonly string[],
   tell: (unread: BigQueryBuildUnread) => void,
   read: (tablePath: string) => Promise<HostTableCollations>,
): Promise<RecordedBigQuery> {
   const { projects } = io.jobContext();
   const placed = new Map<string, PlacedTable & { path: string }>();
   for (const path of tables) {
      const p = placeTable(path, projects);
      if (p === undefined) continue;
      placed.set(`${p.dataset}\u0000${p.name}`, { ...p, path });
   }
   const datasets = new Map<string, Map<string, DatasetTable>>();
   const readOne = async (p: PlacedTable & { path: string }) => {
      const answered = await read(p.path).then(
         (answer) => ({ answer, collated: hostCollated(answer) }),
         () => undefined,
      );
      const collated = answered?.collated;
      if (collated === undefined) {
         tell({
            reason: answered
               ? hostUnreadReason(answered.answer)
               : "host_unreachable",
            dataset: p.datasetName,
            table: p.name,
         });
         return;
      }
      let listed = datasets.get(p.dataset);
      if (!listed) {
         listed = new Map();
         datasets.set(p.dataset, listed);
      }
      listed.set(p.name, { type: "host", collated });
   };
   await runBounded(
      [...placed.values()].map((p) => () => readOne(p)),
      HOST_READ_CONCURRENCY,
   );
   return { projects, collated: new Map(), types: "host", datasets };
}

/**
 * Each BigQuery author-SQL source of `sources` (one whose tables Publisher
 * cannot trace, `queryTableReads` undefined), by name, with its string
 * fields judged from a dry run of its probe
 * (`BigQueryCatalog.resultCollations`): a field the dry run proves binary
 * or names a collation for, by path; any other absent (unknown), with why
 * (`gap`), which `onDryRunFallback` is told. One compile per source (one per
 * field after it fails), at most {@link MAX_DRY_RUNS} distinct probe texts
 * and {@link DRY_RUN_CONCURRENCY} sources at once per connection.
 */
async function bigqueryAuthorFields(
   args: CapabilityReadArgs,
   io: CatalogIO,
   connectionName: string,
   sources: readonly (readonly [string, SourceShape])[],
): Promise<Map<string, SourceCapability>> {
   const out = new Map<string, SourceCapability>();
   const authored = sources.filter(
      ([, s]) => queryTableReads(s, [{}]) === undefined,
   );
   if (authored.length === 0) return out;
   const dryRuns = new DryRuns(io, connectionName);
   await runBounded(
      authored.map(([name, struct]) => async () => {
         const fields = new Map<string, FieldCapability>();
         let gap: BigQueryFieldGap | undefined;
         let unread = false;
         try {
            const leaves = stringLeaves(struct).filter((l) => l.selectable);
            const [all, ...each] =
               leaves.length === 0
                  ? [undefined]
                  : await Promise.all(probesOf(args, "dataset", name, leaves));
            const reads: ProbedField[] = [];
            if (all) {
               all.forEach((c, j) =>
                  reads.push({ path: leaves[j].path, ...c }),
               );
            } else {
               each.forEach((c, j) => {
                  if (c?.[0]) reads.push({ path: leaves[j].path, ...c[0] });
               });
            }
            if (reads.length < leaves.length) gap = "probe_failed";
            const read = await dryRuns.read(reads);
            gap ??= read.gap;
            for (const [key, field] of read.fields) fields.set(key, field);
         } catch {
            gap ??= "dry_run_failed";
            unread = true;
         }
         if (gap !== undefined) {
            try {
               args.onDryRunFallback?.({
                  connectionName,
                  sourceName: name,
                  reason: gap,
               });
            } catch {
               // A listener's failure is not the read's.
            }
         }
         out.set(name, {
            connectionName,
            fields,
            ...(gap !== undefined ? { gap } : {}),
            ...(unread ? { unread: true as const } : {}),
         });
      }),
      DRY_RUN_CONCURRENCY,
   );
   return out;
}

/** The dry runs of one read on a BigQuery connection, at most {@link MAX_DRY_RUNS}. */
export class DryRuns {
   private readonly sent = new Set<string>();
   private readonly catalog: BigQueryCatalog;

   constructor(io: CatalogIO, connectionName: string) {
      this.catalog = new BigQueryCatalog(new Map(), io, connectionName);
   }

   /** What tells the collation of each of `reads`; `gap`: why of some nothing does. */
   async read(reads: readonly ProbedField[]): Promise<{
      fields: Map<string, FieldCapability>;
      gap?: BigQueryFieldGap;
   }> {
      const fields = new Map<string, FieldCapability>();
      let gap: BigQueryFieldGap | undefined;
      // Each probe text, with the fields whose columns it selects.
      const bySql = new Map<string, ProbedField[]>();
      for (const one of reads) {
         const key = probeKey(one.probe);
         bySql.set(key, [...(bySql.get(key) ?? []), one]);
      }
      for (const [key, cols] of bySql) {
         if (!this.sent.has(key) && this.sent.size >= MAX_DRY_RUNS) {
            gap ??= "past_limit";
            continue;
         }
         this.sent.add(key);
         const read = await readMetadata([cols[0].probe], ([sql]) =>
            this.catalog.resultCollations(
               sql,
               cols.map((c) => [c.column]),
            ),
         );
         gap ??= read.gap;
         for (const c of cols) {
            const identity = read.identities.get(columnKey([c.column]));
            if (identity !== undefined) {
               fields.set(fieldKey(c.path), {
                  collation:
                     identity === BINARY_COLLATION ? "binary" : "unknown",
                  identity,
               });
            } else if (read.gap === "dry_run_failed") {
               // The dry run itself failed: not read, as a failed Postgres
               // statement is not. Any other gap is a read that succeeded and
               // could not judge it: absent.
               fields.set(fieldKey(c.path), {
                  collation: "unknown",
                  unread: true,
               });
            }
         }
      }
      return { fields, ...(gap !== undefined && { gap }) };
   }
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
   const [all, ...each] = await Promise.all(
      probesOf(args, "column", sourceName, leaves),
   );
   const reads: ProbedField[] = [];
   // One compile per source, or one per field after it failed.
   if (all) {
      all.forEach((col, j) => reads.push({ path: leaves[j].path, ...col }));
   } else {
      each.forEach((c, j) => {
         if (c?.[0]) reads.push({ path: leaves[j].path, ...c[0] });
      });
   }
   return readOnPostgres(reads, io, "one row");
}

/** A string field, and the column that is it in the query that selects it. */
export interface ProbedField {
   readonly path: readonly string[];
   readonly probe: ProbeSql;
   readonly column: string;
}

/**
 * The collation of each of `reads` on Postgres. `over`: with `one row` the query of
 * a probe runs, so a column whose first value cannot be computed gives none; with
 * `no row` the database plans the query and runs nothing of it.
 */
export async function readOnPostgres(
   reads: readonly ProbedField[],
   io: Pick<CatalogIO, "rows">,
   over: "one row" | "no row",
): Promise<Map<string, FieldCapability>> {
   const out = new Map<string, FieldCapability>();
   // One statement per batch. A batch that fails on an error only a column
   // can cause (a type that takes no collation, a `bytea` or an `interval`
   // Malloy reads as a string; a value the column cannot read) is read
   // column by column, so only that column is unknown. Any other failure
   // (the source's SQL refused, a lock timeout, a refused or lost
   // connection) leaves the batch unknown: every single-column statement
   // carries the same source SQL and would fail the same way.
   // Judged before it leaves the read (readMetadata): a collation and its
   // identity, never a value. `raw` undefined: the statement failed for a
   // reason not the column's (not read); null: the column itself cannot be
   // read (judged unknown).
   const judge = (raw: unknown): FieldCapability => {
      const judgedRow =
         typeof raw === "string"
            ? (JSON.parse(raw) as Record<string, unknown>)
            : (raw as Record<string, unknown> | null | undefined);
      const collation = postgresJudged(judgedRow ?? undefined);
      const identity =
         typeof judgedRow?.id === "string" ? judgedRow.id : undefined;
      return {
         collation,
         ...(identity !== undefined ? { identity } : {}),
         ...(raw === undefined ? { unread: true as const } : {}),
      };
   };
   const read = async (
      batch: readonly ProbedField[],
   ): Promise<readonly FieldCapability[]> => {
      let failure: unknown;
      const judged = await readMetadata(
         batch.map((r) => r.probe),
         async (sqls) => {
            const rows = await io
               .rows(
                  collationStatement(
                     batch.map((r, j) => ({ sql: sqls[j], column: r.column })),
                     over === "one row" ? 1 : 0,
                  ),
               )
               .catch((err) => {
                  failure = err;
                  return undefined;
               });
            if (rows === undefined) return undefined;
            const row = rows[0];
            return batch.map((_, j) =>
               judge(row ? fieldOf(row, `c${j}`) : undefined),
            );
         },
      );
      if (judged !== undefined) return judged;
      if (!isColumnError(failure)) return batch.map(() => judge(undefined));
      if (batch.length === 1) return [judge(null)];
      const each: FieldCapability[] = [];
      for (const r of batch) each.push(...(await read([r])));
      return each;
   };
   for (let i = 0; i < reads.length; i += COLUMNS_PER_STATEMENT) {
      const batch = reads.slice(i, i + COLUMNS_PER_STATEMENT);
      const judged = await read(batch);
      batch.forEach((r, j) => out.set(fieldKey(r.path), judged[j]));
   }
   return out;
}

/** One statement reading each column's collation, judged and identified. */
function collationStatement(
   reads: readonly { sql: string; column: string }[],
   rows: 0 | 1,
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
            `WHERE c.oid = (pg_collation_for((SELECT b.${r.column} FROM ${ctes.get(r.sql)} b LIMIT ${rows})))::regcollation ` +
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
 * Read a model's capabilities and keep them in `kept`, its facts, for the
 * lookups: what a bind commit runs for each model. Never throws.
 */
export async function refreshStringCapabilities(
   kept: ModelFacts,
   args: CapabilityReadArgs,
): Promise<void> {
   // Only the latest read records: an earlier one landing late (a load's,
   // overtaken by a commit's) never replaces what the later one read.
   const read: Promise<void> = readStringCapabilities({ ...args, kept }).then(
      (capabilities) => {
         if (kept.get(READING) === read) {
            recordStringCapabilities(
               kept,
               keepingLastRead(kept.get(RECORDED), capabilities),
            );
         }
      },
   );
   kept.set(READING, read);
   try {
      await read;
   } finally {
      if (kept.get(READING) === read) kept.delete(READING);
   }
}

/**
 * `next`, a read of a model, keeping what `last`, the previous read of the
 * same model, found for what `next` could not read: a
 * connection whose read threw (absent from `next`), a field whose statement
 * failed ({@link FieldCapability.unread}), and every field a source whose
 * whole read failed lacks ({@link SourceCapability.unread}). A field a read
 * that succeeded left absent (BigQuery's dry run found a collated or
 * unsupported referenced table, or a column missing) was judged, and is
 * never restored. Whatever `next` read replaces `last`, so an altered
 * collation is seen at the next bind that reads it.
 *
 * Not kept, so still answered live until a read succeeds: a Postgres
 * default collation whose read failed (`unknown`), a DuckDB connection's
 * failed read (its flags false), and a BigQuery catalog read that failed.
 *
 * A stored table keeps serving over a broken upstream within its bound
 * (docs/inputs.md, §5): an upstream table dropped since the last read fails
 * every statement over its source, and judging the source with nothing
 * would send its string comparisons live, to the dropped table. It is
 * judged by how it compared strings when it was last read instead.
 */
export function keepingLastRead(
   last: StringCapabilities | undefined,
   next: StringCapabilities,
): StringCapabilities {
   if (!last) return next;
   const connections = new Map(next.connections);
   for (const [name, capability] of last.connections) {
      if (!connections.has(name)) connections.set(name, capability);
   }
   const sources = new Map(next.sources);
   for (const [name, before] of last.sources) {
      const now = sources.get(name);
      if (now === undefined) continue;
      let fields: Map<string, FieldCapability> | undefined;
      for (const [key, field] of before.fields) {
         if (field.unread) continue;
         const current = now.fields.get(key);
         const notRead =
            current === undefined ? now.unread === true : current.unread;
         if (notRead) {
            fields ??= new Map(now.fields);
            fields.set(key, field);
         }
      }
      if (fields) sources.set(name, { ...now, fields });
   }
   return { connections, sources };
}
