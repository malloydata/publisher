// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Read admission's collation port answered by lookups: the same rules
 * `admission_lookup.ts` applies, judged from what load, bind and build
 * recorded, with no catalog read and no compile of its own.
 *
 * - The source side reads `source_capability.ts`, which every bind reads
 *   for the model's runtime: each source's string fields by path (Postgres,
 *   and BigQuery author SQL from a dry run), each connection's default
 *   collation (Postgres), instance settings (DuckDB) or catalog (BigQuery).
 *   What the query itself adds is judged from its compiled IR alone: its
 *   paths, a `COLLATE` or a table in its own text.
 * - The stored side reads each table's column contract (the snapshot's
 *   `contracts`), which its build recorded and every bind holds its table
 *   to: a column whose collation was altered is unbound at the next bind
 *   (`collation_changed`), not refused on the next answer.
 *
 * - A database table's column read through a query-shaped base's own
 *   pipeline, which has no path from the entry point, is judged by the
 *   contract of the stored upstream it passes through, when the table's
 *   entry records its build read that upstream (`builtFrom`)
 *   ({@link elsewhereCollations}).
 *
 * What was not recorded is unknown and refuses: the answer is then not
 * kept, and the query answers live.
 */

import {
   Explore,
   Model as MalloyModel,
   type ModelDef,
   PersistSource,
   type QueryMaterializer,
} from "@malloydata/malloy";
import {
   readPreparedQuery,
   resolveStructRefSource,
} from "../../governance/ir/prepared_query";
import { queryTableReads } from "../../governance/ir/source_reads";
import type { Snapshot } from "../domain/binding";
import {
   BINARY_COLLATION,
   type Collation,
   postgresColumnCollation,
} from "../domain/collation";
import type {
   ComparisonCompare,
   ComparisonDecline,
   ComparisonWhy,
} from "../domain/admission";
import { type ColumnContract, parseContract } from "../domain/column_contract";
import { collationReaderOf } from "./collation";
import { placeTable, TABLE_TYPES } from "./collation/bigquery";
import { fieldPathsIn } from "../reads/gate_paths";
import { holdColumn, stringPaths } from "../reads/string_paths";
import { entryGates } from "../reads/gate_reads";
import type { GateReads, ProbedTable } from "../reads/gate_reads_types";
import {
   type ConnectionCapability,
   fieldKey,
   type FieldCapability,
   irSql,
   type RecordedBigQuery,
   type StringCapabilities,
   stringCapabilitiesOf,
} from "./source_capability";

/** The entry point of a compiled query, as the lookups read it. */
interface Entry {
   modelDef: ModelDef;
   prepared: Awaited<ReturnType<typeof readPreparedQuery>>;
   struct: { dialect?: unknown; connection?: unknown; filterList?: unknown };
   entryName: string | undefined;
   dialect: string;
   connectionName: string | undefined;
   capabilities: StringCapabilities | undefined;
}

async function entryOf(runnable: QueryMaterializer): Promise<Entry | string> {
   let prepared: Entry["prepared"];
   try {
      prepared = await readPreparedQuery(runnable);
   } catch {
      return "no author compile";
   }
   const modelDef = prepared.modelDef as ModelDef | undefined;
   if (!modelDef) return "no author compile";
   const struct = (resolveStructRefSource(
      prepared.structRef as never,
      modelDef as never,
   ) ?? {}) as Entry["struct"];
   const runtime = (runnable as unknown as { runtime?: object }).runtime;
   return {
      modelDef,
      prepared,
      struct,
      entryName: namedEntryOf(prepared.structRef, struct, modelDef),
      dialect: typeof struct.dialect === "string" ? struct.dialect : "",
      connectionName:
         typeof struct.connection === "string" ? struct.connection : undefined,
      capabilities: await stringCapabilitiesOf(runtime),
   };
}

/** Whether nothing the reads compare is a string: no collation matters. */
function comparesNoString(reads: GateReads | undefined): boolean {
   return reads !== undefined && !reads.unresolved && reads.comparesNoString;
}

/** What a comparison needs of a collation: equality any deterministic one. */
function needOf(reads: GateReads | undefined): readonly Collation[] {
   return reads?.equalityOnly === true
      ? ["binary", "deterministic"]
      : ["binary"];
}

/** Whether SQL text names a `COLLATE`. */
const COLLATE = /\bcollate\b/i;

/** The SQL in the query's own IR (its author SQL, a caller's raw SQL) names a `COLLATE`. */
function namesCollate(entry: Entry): boolean {
   return irSql([entry.struct, entry.prepared.pipeline]).some((s) =>
      COLLATE.test(s),
   );
}

/**
 * The caller's half of {@link namesCollate}: a `COLLATE` in the query's own
 * pipeline, or in a field an inline `extend` adds to the named source (one
 * the model's source does not declare as it is). A `COLLATE` in the named
 * source's own SQL is the source's, which a BigQuery dry run of its probe
 * resolves into each field's collation.
 */
function callerNamesCollate(entry: Entry): boolean {
   if (irSql(entry.prepared.pipeline).some((s) => COLLATE.test(s))) {
      return true;
   }
   if (entry.entryName === undefined) return namesCollate(entry);
   const base = (
      entry.modelDef as unknown as {
         contents?: Record<string, { fields?: unknown }>;
      }
   ).contents?.[entry.entryName];
   const own = new Set(
      ((base?.fields ?? []) as unknown[]).map((f) => JSON.stringify(f)),
   );
   const added = (
      ((entry.struct as { fields?: unknown }).fields ?? []) as unknown[]
   ).filter((f) => !own.has(JSON.stringify(f)));
   return irSql(added).some((s) => COLLATE.test(s));
}

/**
 * A refusal, and the comparison it declined on: the field path of the
 * queried source to blame (when one is), how it compares, and why
 * ({@link ComparisonDecline}).
 */
export interface SourceRefusal {
   readonly refusal: string;
   readonly comparison?: ComparisonDecline;
}

/** A refusal over `path` (or the whole query), compared `compare`, for `why`. */
function refused(
   refusal: string,
   why: ComparisonWhy,
   compare: ComparisonCompare,
   path?: readonly string[],
): SourceRefusal {
   return {
      refusal,
      comparison: {
         ...(path !== undefined && path.length > 0
            ? { field: path.join(".") }
            : {}),
         compare,
         why,
      },
   };
}

/**
 * `path` when the caller can see it through the entry point, which a
 * decline may then name: each segment a field of the compiled entry source
 * (or of the join or record before it) that carries no access modifier
 * (`private`, `internal`). A field only the source's own row scope reads,
 * kept private or curated out of the entry point, is not named: the decline
 * still says how it compares and why.
 */
function visiblePath(
   entry: Entry,
   path: readonly string[],
): readonly string[] | undefined {
   let fields = (entry.struct as { fields?: unknown }).fields;
   for (const segment of path) {
      if (!Array.isArray(fields)) return undefined;
      const field = (fields as Record<string, unknown>[]).find(
         (f) => (f?.as ?? f?.name) === segment,
      );
      if (field === undefined || field.accessModifier !== undefined) {
         return undefined;
      }
      fields = field.fields;
   }
   return path;
}

/** How a field judged `collation` compares, as a decline names it. */
function compareOf(collation: Collation): ComparisonCompare {
   return collation === "deterministic"
      ? "equality"
      : collation === "unknown"
        ? "unread"
        : "none";
}

/** A recorded field, or unknown. */
function fieldOf(
   entry: Entry,
   path: readonly string[],
): FieldCapability | undefined {
   return entry.entryName === undefined
      ? undefined
      : entry.capabilities?.sources
           .get(entry.entryName)
           ?.fields.get(fieldKey(path));
}

function connectionOf(entry: Entry): ConnectionCapability | undefined {
   return entry.connectionName === undefined
      ? undefined
      : entry.capabilities?.connections.get(entry.connectionName);
}

/**
 * What a BigQuery query's strings compare under, query-wide, from the
 * catalog its connection's bind recorded: unknown for a `COLLATE` in its
 * text, a table the record did not read, a view over a project holding a
 * collated column (or one not read), or author SQL, which is judged field
 * by field instead ({@link bigqueryFieldRefusal}). A table is judged by its
 * own dataset's read when the bind read every dataset that way
 * (`per_dataset`), else by the project-wide reads first.
 */
function bigqueryLookup(entry: Entry):
   | { known: false; authored?: true }
   | {
        known: true;
        collated: ReadonlyMap<string, ReadonlySet<string>>;
        catalog: RecordedBigQuery;
     } {
   const unknown = { known: false } as const;
   const tables = queryTableReads(
      entry.prepared.compositeResolvedSourceDef ?? entry.struct,
      entry.prepared.pipeline,
   );
   // Author SQL (or a raw SQL expression): judged field by field.
   if (tables === undefined) return { known: false, authored: true };
   const catalog = connectionOf(entry)?.catalog;
   if (!catalog || catalog.projects.length === 0) return unknown;
   if (namesCollate(entry)) return unknown;
   const clean = (projects: Iterable<string>) => {
      for (const p of projects) {
         const d = catalog.collated.get(p);
         if (d === undefined || d.size > 0) return false;
      }
      return true;
   };
   const types = catalog.types;
   if (types === undefined) return unknown;
   const collated = new Map<string, Set<string>>();
   const addCollated = (table: ReadonlyMap<string, string>) => {
      for (const [path, c] of table) {
         let set = collated.get(path);
         if (!set) {
            set = new Set();
            collated.set(path, set);
         }
         set.add(c);
      }
   };
   for (const t of tables) {
      if (
         entry.connectionName !== undefined &&
         t.connectionName !== entry.connectionName
      ) {
         return unknown;
      }
      const p = placeTable(t.table, catalog.projects);
      if (p === undefined) return unknown;
      if (types === "per_dataset") {
         // The table's own dataset read: its type and collated columns.
         const table = catalog.datasets.get(p.dataset)?.get(p.name);
         if (table === undefined) return unknown;
         if (!TABLE_TYPES.has(table.type)) {
            if (!clean(p.projects)) return unknown;
            continue;
         }
         addCollated(table.collated);
         continue;
      }
      if (types !== "no_region") {
         const type = p.projects
            .map((project) =>
               types.get(`${project}.${p.datasetName}.${p.name}`),
            )
            .find((x) => x !== undefined);
         if (type === undefined) return unknown;
         if (!TABLE_TYPES.has(type)) {
            if (!clean(p.projects)) return unknown;
            continue;
         }
         let inCollated = false;
         for (const project of p.projects) {
            const d = catalog.collated.get(project);
            if (d === undefined) return unknown;
            if (d.has(p.datasetName)) inCollated = true;
         }
         if (!inCollated) continue;
      }
      const table = catalog.datasets.get(p.dataset)?.get(p.name);
      if (table === undefined || !TABLE_TYPES.has(table.type)) return unknown;
      addCollated(table.collated);
   }
   return { known: true, collated, catalog };
}

/**
 * The source side, looked up (`stringGateCollationRefusal`'s rules): why
 * the source does not compare what `reads` compare byte for byte, with the
 * comparison it declined on, or undefined.
 */
export async function lookupSourceDecline(args: {
   authorRunnable: QueryMaterializer;
   reads: GateReads | undefined;
   /** The bind the query was pinned to (a {@link Snapshot}). */
   bind?: object;
}): Promise<SourceRefusal | undefined> {
   const { reads } = args;
   const unread = (why: string) => refused(why, "strings_unread", "unread");
   if (comparesNoString(reads)) return undefined;
   if (reads === undefined || reads.unresolved) {
      return unread("gate reads unread");
   }
   const need = needOf(reads);
   const entry = await entryOf(args.authorRunnable);
   if (typeof entry === "string") return unread(entry);
   const reader = collationReaderOf(entry.dialect);
   if (reader === undefined) {
      return unread("a dialect whose collation is not read");
   }
   if (entry.capabilities === undefined) {
      return unread("no string capability recorded for this model");
   }
   if (reader.scope === "dataset") {
      if (callerNamesCollate(entry)) {
         return refused(
            "a COLLATE in the query's own SQL",
            "caller_collate",
            "none",
         );
      }
      const source = bigqueryLookup(entry);
      if (source.known && source.collated.size === 0) return undefined;
      if (source.known || source.authored !== true) {
         // Query-wide: a table it reads holds a collated string, or the
         // catalog did not prove what it reads.
         return refused(
            "a query that reads a string under a collation",
            source.known ? "collation_mismatch" : "strings_unread",
            source.known ? "none" : "unread",
         );
      }
      return bigqueryFieldRefusal(
         entry,
         reads,
         need,
         args.bind as Snapshot | undefined,
      );
   }
   if (reader.scope === "instance") {
      const conn = connectionOf(entry);
      const collate = namesCollate(entry);
      if (
         conn?.noDefaultCollation === true &&
         conn.noCollateDefinitions === true &&
         !collate
      ) {
         return undefined;
      }
      return refused(
         "an instance that compares strings under a collation",
         collate
            ? callerNamesCollate(entry)
               ? "caller_collate"
               : "collation_mismatch"
            : conn?.noDefaultCollation === undefined ||
                conn.noCollateDefinitions === undefined
              ? "strings_unread"
              : "collation_mismatch",
         "none",
      );
   }
   if (entry.entryName === undefined) return unread("no named entry point");
   if (!reads.entryPathsComplete) return unread("a scope from elsewhere");
   if (!reads.comparesNoString && reads.comparesOnlyColumns !== true) {
      const fallback = connectionOf(entry)?.defaultCollation ?? "unknown";
      if (!need.includes(fallback)) {
         return refused(
            `a comparison under a ${fallback} default collation`,
            fallback === "unknown" ? "strings_unread" : "collation_mismatch",
            compareOf(fallback),
         );
      }
   }
   return fieldRefusal(entry, reads, need);
}

/**
 * Each string path `reads` compare, judged by its recorded field: one not
 * recorded is unread, one whose collation `need` does not hold refuses, and
 * so does a value combining fields under different identities.
 */
function fieldRefusal(
   entry: Entry,
   reads: GateReads,
   need: readonly Collation[],
): SourceRefusal | undefined {
   const paths = stringPaths(
      entry.struct,
      reads.entryPaths,
      reads.byteExactEntryPaths,
   );
   if (paths === undefined) {
      return refused("an unreadable gate path", "strings_unread", "unread");
   }
   for (const path of paths) {
      const field = fieldOf(entry, path);
      const collation = field?.collation ?? "unknown";
      if (!need.includes(collation)) {
         // A collation the read named (BigQuery's `und:ci`) is a mismatch,
         // not an unread: the read answered.
         const read = collation !== "unknown" || field?.identity !== undefined;
         return refused(
            `\`${path.join(".")}\` compares under a ${collation} collation`,
            read ? "collation_mismatch" : "strings_unread",
            read && collation === "unknown" ? "none" : compareOf(collation),
            visiblePath(entry, path),
         );
      }
   }
   for (const group of reads.sameCollation ?? []) {
      const ids = group.map((p) => fieldOf(entry, p)?.identity);
      if (ids.includes(undefined) || new Set(ids).size > 1) {
         const unreadAt = group.find((p) => !fieldOf(entry, p)?.identity);
         return refused(
            `one value combines columns under different collations (${group.map((p) => p.join(".")).join(", ")})`,
            unreadAt ? "strings_unread" : "collation_mismatch",
            unreadAt ? "unread" : "none",
            visiblePath(entry, unreadAt ?? group[0]),
         );
      }
   }
   return undefined;
}

/**
 * A BigQuery query over author SQL, judged field by field from what the
 * bind's dry run of the source's probe recorded (`source_capability.ts`):
 * each string path the query compares must be recorded binary (a literal or
 * a given compares binary: BigQuery has no session default collation, and
 * the canary proves a plain literal reports none). Unknown for an entry
 * point that is not a named source, a scope from elsewhere, or a path the
 * dry run did not judge; and when a run may read a persisted source the
 * query reaches from its bound table ({@link boundUpstreamRefusal}).
 */
function bigqueryFieldRefusal(
   entry: Entry,
   reads: GateReads,
   need: readonly Collation[],
   snapshot: Snapshot | undefined,
): SourceRefusal | undefined {
   const unread = (why: string) => refused(why, "strings_unread", "unread");
   if (entry.entryName === undefined) return unread("no named entry point");
   if (!reads.entryPathsComplete) return unread("a scope from elsewhere");
   const upstream = boundUpstreamRefusal(entry, snapshot);
   if (upstream !== undefined) return unread(upstream);
   return fieldRefusal(entry, reads, need);
}

/**
 * Why a run may compare a BigQuery source's strings otherwise than the
 * bind's dry run judged them: the probe compiles with no build manifest, so
 * every persisted source the query reaches is judged by its own SQL, while
 * a run that reads bound database tables (the served copy's) substitutes a
 * bound table for any struct marked persistent, by the struct's build ID,
 * from the package-wide manifest filed under its compiler keys (Malloy's
 * `persistedTableFor`, over `underCompilerKeys`): wherever the struct is
 * reached (the entry point, a join at any depth, a `%{}` embed, the query's
 * pipeline), whether or not it keeps a `sourceID`, and whichever source in
 * whichever file the table was built for. So each persistent struct's build
 * ID is computed as Malloy computes it ({@link buildIdOf}), and every
 * database table filed under it, not only the first in plan order, must
 * record each string byte-wise. Fails closed: a struct whose build ID
 * cannot be computed, while a database table is bound.
 */
function boundUpstreamRefusal(
   entry: Entry,
   snapshot: Snapshot | undefined,
): string | undefined {
   const entries = snapshot?.entries ?? {};
   const bound = Object.keys(entries).filter(
      (address) => !snapshot?.withdrawn?.has(address),
   );
   if (bound.length === 0) return undefined;
   const structs = persistentStructs([entry.struct, entry.prepared.pipeline]);
   if (structs.length === 0) return undefined;
   const keys = snapshot?.compilerKeys ?? {};
   for (const struct of structs) {
      const connection = (struct as { connection?: unknown }).connection;
      const digest =
         typeof connection === "string"
            ? entry.capabilities?.connections.get(connection)?.digest
            : undefined;
      const id =
         struct === undefined
            ? undefined
            : buildIdOf(entry.modelDef, struct, digest);
      if (id === undefined) {
         return "a persisted source whose build ID cannot be computed, while a database table is bound";
      }
      // Every table Malloy may read under that key: an entry filed under it,
      // or one whose own address it is.
      for (const address of bound) {
         if (address !== id && keys[address] !== id) continue;
         const contract =
            snapshot?.contracts?.get(address) ??
            parseContract(
               (entries[address] as { contract?: unknown } | undefined)
                  ?.contract,
            );
         if (contract === undefined) {
            return "a persisted source a run may read from its bound table, with no contract recorded";
         }
         if (
            contract.columns.some(
               (c) => c.collation !== null && c.collation !== BINARY_COLLATION,
            )
         ) {
            return "a persisted source a run may read from its bound table, stored under a collation";
         }
      }
   }
   return undefined;
}

/** Malloy's model over a compiled model, built once per model. */
const malloyModels = new WeakMap<object, MalloyModel>();

/** Each persistent struct's build ID, by connection digest, once per struct. */
const buildIds = new WeakMap<object, Map<string, string | undefined>>();

/**
 * The build ID Malloy files `struct`'s table under, computed by Malloy's
 * own `PersistSource` (its relation's SQL, `getCompiledSQL` or the query's
 * compile, hashed with the connection's digest by `mkBuildID`), as
 * `persistedTableFor` computes it; undefined when it cannot be: no digest
 * recorded for its connection, a relation that reads a given (whose ID
 * depends on the values a run supplies), or a compile that fails.
 */
function buildIdOf(
   modelDef: ModelDef,
   struct: object,
   digest: string | undefined,
): string | undefined {
   if (digest === undefined || relationReadsGiven(struct)) return undefined;
   let byDigest = buildIds.get(struct);
   if (!byDigest) {
      byDigest = new Map();
      buildIds.set(struct, byDigest);
   }
   if (byDigest.has(digest)) return byDigest.get(digest);
   let id: string | undefined;
   try {
      let model = malloyModels.get(modelDef);
      if (!model) {
         model = new MalloyModel(modelDef, [], []);
         malloyModels.set(modelDef, model);
      }
      const persist = new PersistSource(
         new Explore(modelDef, struct as never),
         model,
      );
      id = persist.makeBuildId(digest, persist._compileSQL({}));
   } catch {
      id = undefined;
   }
   byDigest.set(digest, id);
   return id;
}

/**
 * Whether a persistable struct's relation (its SQL's segments, or its
 * query) reads a given, so its build ID depends on the values a run
 * supplies.
 */
function relationReadsGiven(struct: object): boolean {
   const s = struct as { selectSegments?: unknown; query?: unknown };
   const walk = (n: unknown, depth: number): boolean => {
      if (depth > 200) return true;
      if (Array.isArray(n)) return n.some((x) => walk(x, depth + 1));
      if (n === null || typeof n !== "object") return false;
      const r = n as Record<string, unknown>;
      if (r.node === "given") return true;
      if (Array.isArray(r.givenUsage) && r.givenUsage.length > 0) return true;
      return Object.values(r).some((v) => walk(v, depth + 1));
   };
   return walk([s.selectSegments, s.query], 0);
}

/** Every struct marked persistent in `node`, at any depth. */
function persistentStructs(
   node: unknown,
   out: object[] = [],
   depth = 0,
): object[] {
   if (depth > 200) return out;
   if (Array.isArray(node)) {
      for (const n of node) persistentStructs(n, out, depth + 1);
   } else if (node !== null && typeof node === "object") {
      const record = node as Record<string, unknown>;
      if (record.persistent === true) out.push(record);
      for (const v of Object.values(record)) {
         persistentStructs(v, out, depth + 1);
      }
   }
   return out;
}

/** The contract `snapshot` holds for the table `t`, when it holds one. */
function contractOf(
   t: ProbedTable,
   snapshot: Snapshot | undefined,
): ColumnContract | undefined {
   return t.virtualHandle === undefined
      ? undefined
      : snapshot?.contracts?.get(t.virtualHandle);
}

/** A stored side's judgement, and why it is unknown when it is. */
type Judged = { collation: Collation; why?: string };

const UNKNOWN = (why: string): Judged => ({ collation: "unknown", why });
const BINARY: Judged = { collation: "binary" };

/** Every string column the contract records is stored byte-wise. */
function storedBinary(contract: ColumnContract | undefined): Judged {
   if (!contract) return UNKNOWN("no contract recorded for the table");
   // The holding engine's default, where the build recorded it.
   if (
      contract.defaultCollation !== undefined &&
      contract.defaultCollation !== BINARY_COLLATION
   ) {
      return UNKNOWN("a default collation recorded for the table");
   }
   const collated = contract.columns.find(
      (c) => c.collation !== null && c.collation !== BINARY_COLLATION,
   );
   return collated === undefined
      ? BINARY
      : UNKNOWN(`\`${collated.name}\` stored under ${collated.collation}`);
}

/**
 * A BigQuery database table against its source
 * (`bigqueryDatabaseTableCollation`): query-wide from the catalog, or, for
 * author SQL, path by path from the bind's dry run, where every string path
 * the query compares must be binary at its source and the table must store
 * every string byte-wise (a copy built in BigQuery keeps its source's
 * collations, so a byte-wise copy of byte-wise fields compares the same).
 */
function bigqueryStored(
   entry: Entry,
   contract: ColumnContract | undefined,
   reads: GateReads | undefined,
   snapshot: Snapshot | undefined,
): Collation {
   if (!contract) return "unknown";
   const source = bigqueryLookup(entry);
   if (!source.known) {
      if (source.authored !== true) return "unknown";
      if (reads === undefined || reads.unresolved) return "unknown";
      if (callerNamesCollate(entry)) return "unknown";
      if (
         bigqueryFieldRefusal(entry, reads, ["binary"], snapshot) !== undefined
      ) {
         return "unknown";
      }
      return storedBinary(contract).collation;
   }

   const stored = new Map<string, string>();
   for (const c of contract.columns) {
      if (c.collation === null || c.collation === BINARY_COLLATION) continue;
      if (!c.collation.startsWith("bigquery:")) return "unknown";
      stored.set(c.name, c.collation.slice("bigquery:".length));
   }
   for (const [path, collations] of source.collated) {
      if (collations.size !== 1 || !collations.has(stored.get(path) ?? "")) {
         return "unknown";
      }
   }
   for (const [path, c] of stored) {
      if (!source.collated.get(path)?.has(c)) return "unknown";
   }
   return "binary";
}

/** One table's stored side, looked up (`storedSide`'s rules). */
function storedSide(
   t: ProbedTable,
   entry: Entry,
   snapshot: Snapshot | undefined,
   reads: GateReads | undefined,
): Judged {
   const contract = contractOf(t, snapshot);
   if (t.tier === "storage") return storedBinary(contract);
   const reader = collationReaderOf(entry.dialect);
   if (reader === undefined) return BINARY;
   if (reader.scope === "dataset") {
      const c = bigqueryStored(entry, contract, reads, snapshot);
      return c === "binary" ? BINARY : UNKNOWN("a BigQuery table unmatched");
   }
   // DuckDB: the table's definition, under the instance's default.
   const name = t.destinationName ?? entry.connectionName ?? "";
   const conn = entry.capabilities?.connections.get(name);
   if (conn?.noDefaultCollation !== true) {
      return UNKNOWN(
         conn === undefined
            ? `no capability recorded for connection ${name}`
            : "a warehouse default collation",
      );
   }
   return storedBinary(contract);
}

/** The name the entry's model declares the source with ID `sourceID` under. */
function modelSourceNamed(entry: Entry, sourceID: string): string | undefined {
   const contents = (
      entry.modelDef as unknown as {
         contents?: Record<string, { sourceID?: unknown }>;
      }
   ).contents;
   for (const [name, def] of Object.entries(contents ?? {})) {
      if (def?.sourceID === sourceID) return name;
   }
   return undefined;
}

/**
 * The collations the columns a result reads through a query-shaped base's
 * own pipeline (`GateReads.elsewhereColumns`) compare under, each from the
 * contract of the stored upstream it passes through, as an entry path's is
 * from its source's recorded field: each one a plain read (no expression, no
 * join) of a column of a database table on the source's own connection,
 * whose contract lists it, and which every table read that holds the column
 * records its build read (its entry's `builtFrom`). That build ran in the
 * same warehouse over that table, so the copy holds the upstream's column,
 * and the bind holds both tables to their contracts. With each, the
 * collation the upstream source's field compares under live, as the bind
 * read it (a source re-collated since the builds differs here), and the
 * collations the tables read hold it under, for the comparison to judge as
 * one. Why not, for anything else: a read from elsewhere that lists no
 * column (a composite member's, a join's, a gate's), an expression or a
 * join, an upstream not resolved or not bound, another connection, or a
 * record missing (no `builtFrom`, no contract, the column not in it, the
 * upstream's live field unread).
 */
function elsewhereCollations(
   tables: readonly ProbedTable[],
   entry: Entry,
   reads: GateReads,
   snapshot: Snapshot | undefined,
   held: ReadonlyMap<string, ReadonlySet<string | null>>,
): string[] | string {
   const listed = reads.elsewhereColumns ?? [];
   if (listed.length === 0) return "a scope from elsewhere";
   const out: string[] = [];
   for (const c of listed) {
      if (c.plain !== true) return "a computed or joined column from elsewhere";
      if (c.upstream === undefined) {
         return "a column from elsewhere with no stored upstream";
      }
      const upstream = snapshot?.bindings.find(
         (b) =>
            b.tier === "database" &&
            (b.sourceIDs ?? []).includes(c.upstream!) &&
            !snapshot.withdrawn?.has(b.virtualHandle),
      );
      if (upstream === undefined) {
         return "a column from elsewhere whose upstream is not bound";
      }
      if (upstream.destinationName !== entry.connectionName) {
         return "a column from elsewhere on another connection";
      }
      const contract = snapshot?.contracts?.get(upstream.virtualHandle);
      const names = new Set(c.held ?? c.names);
      const recorded = (contract?.columns ?? []).filter((col) =>
         names.has(col.name),
      );
      if (recorded.length === 0) {
         return "a column from elsewhere its upstream's contract does not record";
      }
      const holders = tables.filter((t) =>
         (contractOf(t, snapshot)?.columns ?? []).some((col) =>
            c.names.includes(col.name),
         ),
      );
      if (holders.length === 0) {
         return "a column from elsewhere no stored table holds";
      }
      for (const t of holders) {
         const builtFrom =
            t.virtualHandle === undefined
               ? undefined
               : snapshot?.entries[t.virtualHandle]?.builtFrom;
         if (
            !(builtFrom ?? []).some(
               (b) => b.sourceEntityId === upstream.virtualHandle,
            )
         ) {
            return "a column from elsewhere in a table not recorded as built over its upstream";
         }
      }
      // What live compares it under now: the upstream source's field as the
      // bind read it, as an entry path is judged. The stored contracts say
      // what the tables hold; a source re-collated since their builds is
      // caught only here.
      // By the entry model's own source the column resolved to (its
      // sourceID), never the binding's name, which may name another source.
      const upstreamName = modelSourceNamed(entry, c.upstream);
      if (upstreamName === undefined) {
         return "a column from elsewhere whose upstream the model does not name";
      }
      const fields = entry.capabilities?.sources.get(upstreamName)?.fields;
      const live = [...names].flatMap((n) => {
         const f = fields?.get(fieldKey([n]));
         return f?.identity === undefined
            ? []
            : [postgresColumnCollation(f.identity, f.collation)];
      });
      if (live.length === 0) {
         return "a column from elsewhere whose upstream's live collation is unread";
      }
      out.push(...live);
      for (const col of recorded) {
         if (col.collation !== null) out.push(col.collation);
      }
      for (const n of c.names) {
         for (const id of held.get(n) ?? []) if (id !== null) out.push(id);
      }
   }
   return out;
}

/**
 * Database tables in a per-column dialect, against their source, looked up
 * (`databaseCollationRefusal`'s rules): each compared source path and each
 * stored column the reads name hold one and the same collation.
 */
function databaseRefusal(
   tables: readonly ProbedTable[],
   entry: Entry,
   reads: GateReads | undefined,
   snapshot: Snapshot | undefined,
): string | undefined {
   if (reads === undefined || reads.unresolved) return "gate reads unread";
   if (!reads.entryPathsComplete && !reads.elsewhereColumns?.length) {
      return "a scope from elsewhere";
   }
   if (entry.entryName === undefined) return "no named entry point";
   const source = connectionOf(entry);
   if (source?.defaultIdentity === undefined) {
      return "the source's default unread";
   }
   // Every collation each name is held under, by any table read: a read
   // names its column, not the table holding it, so a name two tables hold
   // under different collations compares under both (fail closed).
   const held = new Map<string, Set<string | null>>();
   for (const t of tables) {
      if (t.tablePath === undefined) return "a table with no path";
      const storedName = t.destinationName ?? entry.connectionName;
      if (storedName !== entry.connectionName) {
         const stored = entry.capabilities?.connections.get(storedName ?? "");
         if (stored?.defaultIdentity !== source.defaultIdentity) {
            return "a stored table's connection has another default collation";
         }
      }
      const contract = contractOf(t, snapshot);
      if (!contract) return "a table with no contract";
      for (const c of contract.columns) holdColumn(held, c.name, c.collation);
   }
   const elsewhere = reads.entryPathsComplete
      ? []
      : elsewhereCollations(tables, entry, reads, snapshot, held);
   if (typeof elsewhere === "string") return elsewhere;
   const live = new Set((reads.livePaths ?? []).map((p) => p.join("\u0000")));
   const kept = reads.entryPaths
      .map((path, i) => ({ path, names: reads.columns[i] ?? [] }))
      .filter(
         ({ path, names }) =>
            !live.has(path.join("\u0000")) || names.some((n) => held.has(n)),
      );
   const paths = stringPaths(
      entry.struct,
      kept.map((k) => k.path),
      reads.byteExactEntryPaths,
   );
   if (paths === undefined) return "an unreadable gate path";
   const compared = new Set<string>(elsewhere);
   for (const path of paths) {
      const field = fieldOf(entry, path);
      if (field?.identity === undefined) return `\`${path.join(".")}\` unread`;
      // As a contract records a column: byte-wise ones alike.
      compared.add(postgresColumnCollation(field.identity, field.collation));
   }
   const ownWhere = new Set(fieldPathsIn(entry.struct.filterList).flat());
   const rollupRead = tables.some(
      (t) => (t as { kind?: unknown }).kind === "rollup",
   );
   let storedStrings = 0;
   const columns = live.size === 0 ? reads.columns : kept.map((k) => k.names);
   for (const names of columns) {
      const found = names.filter((n) => held.has(n));
      if (found.length === 0) {
         if (rollupRead && names.some((n) => ownWhere.has(n))) continue;
         return "a scope column no stored table holds";
      }
      for (const n of found) {
         for (const id of held.get(n) ?? []) {
            if (id === null) continue;
            storedStrings++;
            compared.add(id);
         }
      }
   }
   if (storedStrings > 0 && paths.length === 0 && elsewhere.length === 0) {
      return "a stored string column with no compared source path";
   }
   return compared.size <= 1 ? undefined : "a column under another collation";
}

/** The stored side, looked up (`storedTableCollationRefusal`'s rules). */
export async function lookupStoredRefusal(args: {
   tables: readonly ProbedTable[];
   authorRunnable: QueryMaterializer;
   reads: GateReads | undefined;
   bind?: object;
}): Promise<string | undefined> {
   if (args.tables.length === 0) return undefined;
   if (comparesNoString(args.reads)) return undefined;
   const need = needOf(args.reads);
   const snapshot = args.bind as Snapshot | undefined;
   const entry = await entryOf(args.authorRunnable);
   // A source that cannot be read judges its tables as an unread dialect.
   const resolved: Entry =
      typeof entry === "string"
         ? {
              modelDef: {} as ModelDef,
              prepared: {} as Entry["prepared"],
              struct: {},
              entryName: undefined,
              dialect: "",
              connectionName: undefined,
              capabilities: undefined,
           }
         : entry;
   const perColumn = collationReaderOf(resolved.dialect)?.scope === "column";
   let sameNeeded = false;
   for (const t of args.tables) {
      if (perColumn && t.tier === "database") {
         sameNeeded = true;
         continue;
      }
      const { collation, why } = storedSide(t, resolved, snapshot, args.reads);
      if (!need.includes(collation)) {
         return `a stored table compares strings under a ${collation} collation${why ? ` (${why})` : ""}`;
      }
   }
   if (!sameNeeded) return undefined;
   const why = databaseRefusal(
      args.tables.filter((t) => t.tier === "database"),
      resolved,
      args.reads,
      snapshot,
   );
   return why === undefined
      ? undefined
      : `a stored table does not keep its source's collation: ${why}`;
}

/**
 * How read admission judges collation: whether the source compares what
 * `reads` compare as a byte-exact copy does, and whether the stored tables an
 * answer read compare their strings as their sources do. Each answers why
 * not, or undefined, from what the bind and the build recorded. The one
 * implementation is {@link collationLookup}; a spec may hand in a fake.
 */
export interface CollationLookup {
   /** Why not, as text, or with the comparison it declined on. */
   sourceRefusal(args: {
      authorRunnable: QueryMaterializer;
      reads: GateReads | undefined;
      givens?: Record<string, unknown>;
      /** The bind the query was pinned to: a lookup may keep reads per bind. */
      bind?: object;
   }): Promise<string | SourceRefusal | undefined>;
   storedRefusal(args: {
      tables: readonly ProbedTable[];
      answerRunnable: QueryMaterializer;
      virtualMap: ReadonlyMap<string, ReadonlyMap<string, string>> | undefined;
      authorRunnable: QueryMaterializer;
      reads: GateReads | undefined;
      givens?: Record<string, unknown>;
      /**
       * The stored side's warehouse reads for one answer, by what they read:
       * every comparison asked of that answer shares them.
       */
      storedReads?: Map<string, Promise<unknown>>;
      /** The bind the query was pinned to: a lookup may keep reads per bind. */
      bind?: object;
      /** A database table its catalog does not list is passed over (a result's). */
      unlistedPasses?: boolean;
   }): Promise<string | undefined>;
}

/** Collation, judged by lookups. */
export const collationLookup: CollationLookup = {
   sourceRefusal: lookupSourceDecline,
   storedRefusal: lookupStoredRefusal,
};

/**
 * The model source a compiled query's entry point is judged as: its own name,
 * or, for an inline `extend` (`run: t extend { dimension: z is 1 } -> …`),
 * the name of the source it extends when the extension adds no `where:` and
 * no gate of its own; else undefined.
 */
export function namedEntryOf(
   structRef: unknown,
   struct: unknown,
   modelDef: ModelDef,
): string | undefined {
   if (typeof structRef === "string") return structRef;
   type Shape = {
      as?: unknown;
      extends?: unknown;
      sourceID?: unknown;
      type?: unknown;
      name?: unknown;
      connection?: unknown;
      filterList?: unknown;
      fields?: unknown;
   };
   const s = struct as Shape | undefined;
   if (typeof s?.as !== "string") return undefined;
   const base = (modelDef as unknown as { contents?: Record<string, Shape> })
      .contents?.[s.as];
   if (base === undefined) return undefined;
   // The same source: where Malloy records what it extends, that; and the
   // same root (type, table or SQL, connection), with every one of the
   // source's fields kept as it is (an extension only adds fields).
   if (s.extends !== undefined && s.extends !== base.sourceID) return undefined;
   if (
      s.type !== base.type ||
      s.name !== base.name ||
      s.connection !== base.connection
   ) {
      return undefined;
   }
   const fields = new Set(
      ((s.fields ?? []) as unknown[]).map((f) => JSON.stringify(f)),
   );
   if (
      !((base.fields ?? []) as unknown[]).every((f) =>
         fields.has(JSON.stringify(f)),
      )
   ) {
      return undefined;
   }
   const same = (a: unknown, b: unknown) =>
      JSON.stringify(a ?? []) === JSON.stringify(b ?? []);
   if (!same(base.filterList, s.filterList)) return undefined;
   // The walk's fail-closed deny reads as unequal.
   const gates = (x: unknown) => {
      const entries = entryGates(x, modelDef);
      return entries === "unreadable"
         ? undefined
         : entries.map((e) => [e.route, [...e.exprs]]);
   };
   const own = gates(struct);
   if (own === undefined || !same(gates(base), own)) return undefined;
   return s.as;
}
