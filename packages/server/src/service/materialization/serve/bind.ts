// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The bind: committed manifest entries joined to the package's plan, as the
 * bindings and the database entries a snapshot holds, and the entries it
 * declines with why. Pure.
 *
 * - {@link bindDatabaseEntries}: a database entry binds only when its
 *   content address is database-eligible, its table name quoted for its
 *   plan's dialect (Malloy pastes a manifest's table name verbatim).
 * - {@link deriveDatabaseServeBindings}: the served copy's bindings for the
 *   database `#(materialize)` and v1 `#@ persist` tables those entries name,
 *   read on the source's own connection. A `#(materialize)` build source is
 *   read by no author query, so Malloy's own manifest substitution never
 *   serves it; the served copy re-roots the author's source on it.
 * - {@link applyObservedColumns}: those bindings and entries held to the
 *   columns the bind read from each table's warehouse, so a column altered
 *   outside a build is read with the type the table holds now.
 *
 * Called by the facade, which logs and counts what each declines; no I/O.
 */

import type { AnnotationFields } from "../domain/types";
import { TablePath, UnquotableIdentifierError } from "../../core/quoting";
import {
   type MaterializePlan,
   type StoredColumn,
   isRollupOrigin,
   type TableOrigin,
} from "../domain/table_plans";
import { capabilitiesOf, STORAGE_DIALECT } from "../domain/dialect";
import {
   compatible,
   declaredMoves as contractDeclaredMoves,
   type IncompatibleCode,
   servableContract,
} from "../domain/column_contract";
import {
   spelledNativeType,
   holdsZonedTimestamp,
   capturedOfNative,
   storedColumnsOfOutput,
   storedMalloyType,
} from "../stored_column_types";
import type {
   FreshnessManifest,
   ObservedColumns,
   UnreadReason,
} from "../domain/types";
import {
   addressMoved,
   type Binding,
   primaryKeyColumnsOf,
   primaryKeysOf,
} from "../domain/binding";
import type { BindDeclineReason as SourceBindDecline } from "../domain/source_decline";

/** Why the bind declined an entry: the plan could not be computed, or it refused the source. */
type BindDeclineReason = Exclude<SourceBindDecline, "missing_table">;

const PLAN_UNAVAILABLE =
   "the package build plan could not be computed, so no source was examined for eligibility";
const NOT_IN_PLAN =
   "the source is not in the package build plan, so it was never examined (a `#@ persist` on a non-query-shaped source is dropped)";

/** One database entry the bind declined, for the facade's log and counter. */
interface DatabaseBindDecline {
   reason: BindDeclineReason;
   sourceEntityId: string;
   detail: string;
}

/**
 * Why an entry built on `connectionName` is not the table of the sources
 * planned at its address, which are on `planned`; undefined when it is.
 * Malloy substitutes a table by its key alone, so an address names one
 * connection's table only when exactly one connection's sources are planned
 * at it, and an entry that names its connection names that one. An entry
 * that names none is that connection's only when no other configured
 * connection may share its digest: else the address alone cannot say which
 * connection built it (a twin removed since, a rollback, another version's
 * manifest).
 */
export function connectionMismatch(
   connectionName: string | undefined,
   planned: ReadonlySet<string> | undefined,
   guard: ConnectionGuard & { address?: string } = {},
): string | undefined {
   if (guard.address !== undefined && guard.withheld?.has(guard.address)) {
      return "sources on more than one connection share its content address";
   }
   if (!planned || planned.size === 0) {
      return "no planned source names the connection its table was built on";
   }
   if (planned.size > 1) {
      return "sources on more than one connection share its content address";
   }
   if (connectionName !== undefined && !planned.has(connectionName)) {
      return "it was built on another connection than its source reads";
   }
   if (
      connectionName === undefined &&
      [...planned].some((c) => guard.digestShared?.has(c))
   ) {
      return (
         "it names no connection, and another configured connection may " +
         "share its source's connection digest, so its address does not say " +
         "which connection built it"
      );
   }
   return undefined;
}

/**
 * What a bind holds an entry's connection to besides its address's planned
 * sources: the keys the plan withheld because sources on two connections
 * share them (`withheldKeysOf`), declined whatever connection an entry
 * names; and the connections that may share a digest with another
 * configured connection (connection_digest_peers.ts), to which an entry that
 * names no connection is never bound.
 */
export interface ConnectionGuard {
   withheld?: ReadonlySet<string>;
   digestShared?: { has(connectionName: string): boolean };
}

/**
 * The database entries a manifest binds, filtered POSITIVELY against the
 * database eligibility (a miss is declined, not fatal), each table name
 * quoted for its plan's dialect: a table named by a reserved word or needing
 * its case kept reaches the warehouse only quoted, as the builder created it.
 * A name written as SQL is parsed and re-quoted; one its dialect cannot read
 * or quote is declined (`unquotable_name`), and the rest still bind. An
 * entry built on another connection than its address's sources are on is
 * declined (`connection_mismatch`, {@link connectionMismatch}), and one
 * whose `builtAddress` is not its key (`address_moved`, {@link addressMoved}).
 */
export function bindDatabaseEntries(args: {
   entries: FreshnessManifest;
   eligibility:
      | {
           eligibleEntityIds: ReadonlySet<string>;
           refused: Record<string, string>;
        }
      | undefined;
   /** Each planned source's dialect, by its content address. */
   dialects: ReadonlyMap<string, string>;
   /** The connections of the planned sources at each content address. */
   connections: ReadonlyMap<string, ReadonlySet<string>>;
   /** See {@link ConnectionGuard}. */
   guard?: ConnectionGuard;
}): { entries: FreshnessManifest; declined: DatabaseBindDecline[] } {
   const { eligibility } = args;
   const entries: FreshnessManifest = {};
   const declined: DatabaseBindDecline[] = [];
   for (const [sourceEntityId, entry] of Object.entries(args.entries)) {
      // An address the plan withheld is declined first, whatever the entry
      // names: no planned source is at it to read it.
      const withheld = args.guard?.withheld?.has(sourceEntityId);
      if (withheld || eligibility?.eligibleEntityIds.has(sourceEntityId)) {
         const moved = addressMoved(sourceEntityId, entry);
         if (moved !== undefined) {
            declined.push({
               reason: "address_moved",
               sourceEntityId,
               detail: moved,
            });
            continue;
         }
         const mismatch = connectionMismatch(
            entry.connectionName,
            args.connections.get(sourceEntityId),
            { ...args.guard, address: sourceEntityId },
         );
         if (mismatch !== undefined) {
            declined.push({
               reason: "connection_mismatch",
               sourceEntityId,
               detail: mismatch,
            });
            continue;
         }
         const dialect = args.dialects.get(sourceEntityId);
         if (!dialect) {
            // Never inlined as given: with no dialect to quote it in, the
            // entry is not bound.
            declined.push({
               reason: "unquotable_name",
               sourceEntityId,
               detail:
                  "no dialect is known for its table, to quote its name in",
            });
            continue;
         }
         try {
            entries[sourceEntityId] = {
               ...entry,
               tableName: TablePath.renderManifest(entry.tableName, dialect),
            };
         } catch (err) {
            if (!(err instanceof UnquotableIdentifierError)) throw err;
            declined.push({
               reason: "unquotable_name",
               sourceEntityId,
               detail: err.message,
            });
         }
         continue;
      }
      declined.push({
         reason:
            eligibility === undefined ? "build_plan_unavailable" : "refused",
         sourceEntityId,
         detail:
            eligibility === undefined
               ? PLAN_UNAVAILABLE
               : (eligibility.refused[sourceEntityId] ?? NOT_IN_PLAN),
      });
   }
   return { entries, declined };
}

/** The connections of `sources` at each content address. */
export function connectionsByAddress(
   sources: Iterable<{ sourceEntityId?: string; connectionName?: string }>,
): Map<string, Set<string>> {
   const out = new Map<string, Set<string>>();
   for (const { sourceEntityId, connectionName } of sources) {
      if (!sourceEntityId || connectionName === undefined) continue;
      const set = out.get(sourceEntityId) ?? new Set<string>();
      set.add(connectionName);
      out.set(sourceEntityId, set);
   }
   return out;
}

/** What a binding reads of a build-plan source. */
interface DatabasePlanSource {
   name: string;
   sourceEntityId: string;
   connectionName: string;
   dialect?: string;
   origin?: TableOrigin;
   annotationFields?: AnnotationFields;
}

/**
 * The served copy's bindings for the database `#(materialize)` tables the
 * bound manifest holds: one per planned `#(materialize)` source whose content
 * address the manifest names, admitted by `eligible` (positive eligibility).
 *
 * Its columns are the plan's compiled output columns
 * ({@link MaterializePlan.storedColumns}) and each one the build captured from
 * the table it wrote that the plan cannot spell (a zoned timestamp). With neither, it binds
 * nothing: its table's columns are unknown, so it serves live.
 */
export function deriveDatabaseServeBindings(args: {
   /** The bound database manifest, freshness fields included. */
   entries: FreshnessManifest | undefined;
   /** The build plan's sources, by sourceID. */
   planSources: Readonly<Record<string, DatabasePlanSource>>;
   /** The `#(materialize)` plans, by the author's sourceID. */
   materializePlans: Readonly<Record<string, MaterializePlan>>;
   /** Whether the bind admits a planned source (positive eligibility). */
   eligible: (sourceID: string) => boolean;
   /**
    * A `#@ persist` source's stored columns derived
    * from its compiled output, for a table whose build captured no schema;
    * undefined when it cannot be derived. Absent, no `#@ persist` source is
    * bound.
    */
   persistSchema?: (sourceID: string) => StoredColumn[] | undefined;
   /**
    * Planned sources that are not `#@ persist` sources of the author's
    * (a persisted view's generated build source), never bound as one.
    */
   notPersist?: (sourceID: string) => boolean;
   /** See {@link ConnectionGuard}. */
   guard?: ConnectionGuard;
}): Binding[] {
   const { entries, planSources, materializePlans } = args;
   if (!entries) return [];
   const connectionsAt = connectionsByAddress(Object.values(planSources));
   const bindings: Binding[] = [];
   for (const [sourceID, source] of Object.entries(planSources)) {
      const plan = materializePlans[sourceID];
      if (isRollupOrigin(source.origin)) continue;
      if (!plan && (!args.persistSchema || args.notPersist?.(sourceID)))
         continue;
      const entry = entries[source.sourceEntityId];
      if (!entry?.tableName) continue;
      const schema = plan
         ? plannedWithCaptured(
              plan.storedColumns,
              entry.schema?.length
                 ? entry.schema
                 : capturedOfNative(entry.nativeSchema, source.dialect),
           )
         : // What its build captured, else what its compiled output derives
           // (a table built before the capture).
           entry.schema?.length
           ? withNestedNative(entry.schema, entry.nativeSchema, source.dialect)
           : args.persistSchema?.(sourceID);
      if (!schema?.length) continue;
      // Built on another connection than the plan names (a manifest from
      // another configuration), or at an address sources on two connections
      // share: not this source's table.
      if (
         connectionMismatch(
            entry.connectionName,
            connectionsAt.get(source.sourceEntityId),
            { ...args.guard, address: source.sourceEntityId },
         ) !== undefined
      ) {
         continue;
      }
      if (!args.eligible(sourceID)) continue;
      // Never inlined as given: with no dialect, or a name the dialect
      // cannot read or quote, it is not bound and the source answers live.
      if (!source.dialect) continue;
      let tablePath: string;
      try {
         tablePath = TablePath.renderManifest(entry.tableName, source.dialect);
      } catch (err) {
         if (!(err instanceof UnquotableIdentifierError)) throw err;
         continue;
      }
      bindings.push({
         kind: plan ? "materialize" : "persist",
         tier: "database",
         sourceName: source.name,
         sourceIDs: [sourceID],
         connectionName: source.connectionName,
         virtualHandle: source.sourceEntityId,
         // Canonical for the connection's dialect, as Malloy's manifest
         // substitution pastes it (a reserved or case-preserved name quoted).
         tablePath,
         schema: schema.map((c) => ({ ...c })),
         ...(entry.nativeSchema?.length
            ? { nativeSchema: entry.nativeSchema.map((c) => ({ ...c })) }
            : {}),
         ...(entry.dataAsOf !== undefined ? { freshAsOf: entry.dataAsOf } : {}),
         ...(entry.freshnessWindowSeconds !== undefined
            ? { freshnessWindowSeconds: entry.freshnessWindowSeconds }
            : {}),
         ...(entry.freshnessFallback !== undefined
            ? { freshnessFallback: entry.freshnessFallback }
            : {}),
         // The key checks the table's contract records (a pair table's leaf
         // key), as a bind read them off it; internal, never on the wire.
         ...(primaryKeysOf(entry) ? { primaryKeys: primaryKeysOf(entry) } : {}),
         ...(primaryKeyColumnsOf(entry)
            ? { primaryKeyColumns: primaryKeyColumnsOf(entry) }
            : {}),
      });
   }
   return bindings;
}

/**
 * A database `#(materialize)` table's columns: the plan's, typed as Malloy
 * declares them (a truncation's `DATE`, which the warehouse may hold as a
 * timestamp), and each column the build captured that holds a zoned
 * timestamp (one, or a list or struct of them), as it captured it. The plan
 * cannot spell those: whether a warehouse stores a `timestamptz` with its
 * zone is known only from the table, and the served copy declares it a
 * `timestamptz` only where it does. No other captured column is added: one
 * the plan leaves out has no faithful declaration. With no capture (a table
 * built before it), the plan's alone; with the plan's columns unknown, undefined.
 */
function plannedWithCaptured(
   planned: StoredColumn[] | undefined,
   captured: StoredColumn[] | undefined,
): StoredColumn[] | undefined {
   if (!planned) return planned;
   const named = new Set(planned.map((c) => c.name));
   return [
      ...planned,
      ...(captured ?? []).filter(
         (c) => !named.has(c.name) && holdsZonedTimestamp(c.type),
      ),
   ];
}

/**
 * A v1 table's captured columns, with each nested (list or record) column
 * its catalog names that the capture lacks, spelled from its native type
 * (`spelledNativeType`): a BigQuery table built while its capture left
 * nests out still holds its `ARRAY<…>` and `STRUCT<…>` columns. A column
 * whose native type has no nested spelling stays out.
 */
function withNestedNative(
   captured: StoredColumn[],
   nativeSchema: readonly { name: string; type: string }[] | undefined,
   dialect: string | undefined,
): StoredColumn[] {
   if (!nativeSchema?.length || !dialect) return captured;
   const named = new Set(captured.map((c) => c.name.toLowerCase()));
   const nested = (capturedOfNative(nativeSchema, dialect) ?? []).filter(
      (c) =>
         !named.has(c.name.toLowerCase()) &&
         (/\]\s*$/.test(c.type) || /^\s*STRUCT\s*\(/i.test(c.type)),
   );
   return nested.length === 0 ? captured : [...captured, ...nested];
}

/**
 * The columns a v1 database `#@ persist` build wrote, derived from the
 * source's compiled definition (for a table built before its build captured
 * a schema). A v1 build source is query-shaped, so its
 * stored columns are the query's output fields. They are read from the
 * persisted query's output struct when the compiled source records it (what
 * the `extend` block drops with `except:` or `accept:` is still a column);
 * otherwise from the source's fields with no expression, minus views, with
 * two corrections that make the compiled field list read as the table:
 *
 * - a stored column is the field's name before any `rename:` (`as`), since
 *   the rename is applied in the source's `extend` block, after the build;
 * - a nest is a column (an array or record), though Malloy gives it a
 *   `join`, while every other joined field is not stored.
 *
 * A computed dimension in the `extend` block has an expression, so it is not
 * a column (the served copy keeps its definition). A field whose type has no
 * faithful stored spelling is left out ({@link storedColumnsOfOutput}), so
 * the served copy finds it missing and that source serves live.
 */
export function persistStoredColumnsOf(
   def: unknown,
): StoredColumn[] | undefined {
   const outputs = storedFieldsOf(def);
   const { dialect } = (def ?? {}) as { dialect?: unknown };
   return (
      outputs &&
      storedColumnsOfOutput(outputs, {
         nested: capabilitiesOf(dialect).nestedColumns,
         bigint: true,
         timestamptz: true,
      })
   );
}

/** The fields of {@link persistStoredColumnsOf}, those with no stored spelling too. */
export function storedFieldsOf(
   def: unknown,
): Record<string, unknown>[] | undefined {
   const d = def as
      | {
           fields?: unknown[];
           query?: { pipeline?: { outputStruct?: { fields?: unknown[] } }[] };
        }
      | undefined;
   // The persisted query's own output, when the compiled source records it:
   // exactly the build's columns, before the `extend` block renames, drops
   // (`except:`, `accept:`) or re-hides any.
   const output = d?.query?.pipeline?.at(-1)?.outputStruct?.fields;
   const fields = Array.isArray(output) ? output : d?.fields;
   if (!Array.isArray(fields)) return undefined;
   return fields
      .filter((f) => {
         const x = f as Record<string, unknown>;
         return (
            x !== null &&
            typeof x === "object" &&
            !("e" in x) &&
            x.type !== "turtle" &&
            (!("join" in x) || x.type === "array" || x.type === "record")
         );
      })
      .map((f) => {
         const { as: _as, ...rest } = f as Record<string, unknown>;
         return rest;
      });
}

/** A bound database table the bind could not read, and why. */
export interface UnreadTable {
   sourceEntityId: string;
   reason: UnreadReason;
   /** The read's own error, its connection's secrets redacted. */
   detail?: string;
   /**
    * This server's session broker turned the read away, so the table stays
    * bound on its column contract (its previous verdict) and is read again:
    * a check that could not finish never moves a table to live.
    */
   kept?: true;
}

/**
 * A bound table kept, a column of which reads now as a wider type than its
 * build recorded: its table, the source it serves, and the columns.
 */
export interface WidenedTable {
   sourceEntityId: string;
   tableName: string;
   /** The Malloy source its binding serves, when one does. */
   sourceName?: string;
   columns: string[];
   /** Set where the type of `columns` holds less now, and not more. */
   narrowed?: true;
   /** When a bind first found it so (ISO 8601); stamped by the binding lifecycle. */
   detectedAt?: string;
}

/**
 * One bound table that no longer matches its column contract, which the bind
 * left out (it answers live): the generation it judged (`tableName`, its
 * `generation` and the `builtAt` it compared against), what changed, and
 * which columns.
 */
export interface IncompatibleTable {
   sourceEntityId: string;
   tableName: string;
   generation?: number;
   builtAt?: string;
   code: IncompatibleCode;
   columns: string[];
}

/**
 * `b` with each of `doubles`, columns its engine holds as a DOUBLE, declared
 * as the DOUBLE it holds, so the served copy's read plan leaves it out and a
 * gate over it is never read as exact.
 */
function asHeldDoubles(b: Binding, doubles: readonly string[]): Binding {
   const named = new Set(doubles.map((n) => n.toLowerCase()));
   return {
      ...b,
      schema: b.schema.map((c) =>
         named.has(c.name.toLowerCase()) ? { ...c, type: "DOUBLE" } : c,
      ),
      ...(b.nativeSchema
         ? {
              nativeSchema: b.nativeSchema.map((n) =>
                 named.has(n.name.toLowerCase()) ? { ...n, type: "DOUBLE" } : n,
              ),
           }
         : {}),
      retypedColumns: doubles.map((name) => ({ name, type: "DOUBLE" })),
   };
}
/**
 * The database bindings and entries held to the columns the bind read from
 * each table's warehouse ({@link ObservedColumns}), judged against each
 * table's column contract, the one comparator:
 *
 * - a table with no contract, or one listing no column, is left out
 *   (`contractMissing`);
 * - a table whose read failed, or that was not read, is left out (`unread`),
 *   except one this server's session broker turned away, which stays bound
 *   on its contract and is read again (`unread`, `kept`);
 * - a table that no longer matches its contract, or whose source now declares
 *   another type than it was built for, is left out (`incompatible`).
 *
 * A table left out answers live until a build rebuilds it: never cast or
 * narrowed. A kept table's columns are declared as the types it holds, and a
 * column its engine holds as a DOUBLE (a DuckLake 128-bit integer) is left out
 * of every read. A kept table the observation places elsewhere for the
 * package's model SQL ({@link ObservedColumns} `servedAt`) is bound at that
 * path. With no observation (`observed` undefined) everything with a
 * contract is returned as is.
 */
export function applyObservedColumns(args: {
   entries: FreshnessManifest;
   bindings: readonly Binding[];
   observed: ReadonlyMap<string, ObservedColumns> | undefined;
   /**
    * The columns a bound entry's build source declares now, by name, and its
    * connection. Without it, no declared move is judged.
    */
   declared?: (sourceEntityId: string) => DriftDeclaration | undefined;
}): {
   entries: FreshnessManifest;
   bindings: Binding[];
   unread: UnreadTable[];
   /** The tables left out because their entry carries no column contract. */
   contractMissing: string[];
   /** The tables left out because they no longer match their contract. */
   incompatible: IncompatibleTable[];
   /** The tables kept whose columns read now as a lossless widening. */
   widened: WidenedTable[];
} {
   const { observed } = args;
   if (!observed) return asBound(args.entries, args.bindings);
   const entries: FreshnessManifest = {};
   const unread: UnreadTable[] = [];
   const left = new Set<string>();
   const reads = new Map<
      string,
      Extract<ObservedColumns, { columns: unknown }>
   >();
   const served = new Set(args.bindings.map((b) => b.virtualHandle));
   /** Each bound table's columns its engine holds lossily, by address. */
   const lossy = new Map<string, string[]>();
   const contractMissing: string[] = [];
   const incompatible: IncompatibleTable[] = [];
   const widened: WidenedTable[] = [];
   for (const [id, entry] of Object.entries(args.entries)) {
      // A table with no contract, or one listing no column, is never served
      // from (contract_missing): it answers live, and the next build
      // rebuilds it in full.
      const contract = servableContract(entry.contract);
      if (!contract) {
         contractMissing.push(id);
         left.add(id);
         continue;
      }
      const observedRead: ObservedColumns = observed.get(id) ?? {
         unread: "not_read",
      };
      if ("unread" in observedRead && !observedRead.brokerRefused) {
         unread.push({
            sourceEntityId: id,
            reason: observedRead.unread,
            ...(observedRead.detail !== undefined
               ? { detail: observedRead.detail }
               : {}),
         });
         left.add(id);
         continue;
      }
      // A read the session broker turned away says nothing of the table: it
      // is judged as its contract recorded it (its previous verdict), so
      // every check that needs no warehouse read still runs (a declaration
      // that moved, a DuckLake column held as a DOUBLE), and a table kept is
      // read again by the unread retry, never moved to live for it.
      const keptReason =
         "unread" in observedRead ? observedRead.unread : undefined;
      const read =
         "unread" in observedRead
            ? asRecorded(contract, entry.contract)
            : observedRead;
      const keep = () => {
         if (keptReason !== undefined) {
            unread.push({ sourceEntityId: id, reason: keptReason, kept: true });
         }
      };
      // The one comparator: the table as read now against its contract.
      // A table that no longer matches is left out, never cast or narrowed.
      const verdict = compatible(contract, read);
      const tableOf = {
         sourceEntityId: id,
         tableName: entry.tableName,
         ...(entry.generation !== undefined
            ? { generation: entry.generation }
            : {}),
         ...(entry.builtAt ? { builtAt: entry.builtAt } : {}),
      };
      if (!verdict.ok) {
         incompatible.push({
            ...tableOf,
            code: verdict.code,
            columns: verdict.columns,
         });
         left.add(id);
         continue;
      }
      // A table whose address cannot see its source retyped (a `.sql()`
      // source's, or a source reading one): its source now declaring a type
      // the table's value does not read as is drift as surely as an altered
      // column (the bind's declared-versus-stored check).
      const declaration = args.declared?.(id);
      const moved = declaration
         ? contractDeclaredMoves(
              contract,
              declaration.columns.flatMap((c) =>
                 c.name ? [{ name: c.name, type: c.type }] : [],
              ),
           )
         : [];
      if (moved.length > 0) {
         incompatible.push({
            ...tableOf,
            code: "declared_moved",
            columns: moved,
         });
         left.add(id);
         continue;
      }
      reads.set(id, read);
      for (const [columns, how] of [
         [verdict.widened, {}],
         [verdict.narrowed, { narrowed: true }],
      ] as const) {
         if (!columns) continue;
         const sourceName = args.bindings.find(
            (b) => b.virtualHandle === id,
         )?.sourceName;
         widened.push({
            sourceEntityId: id,
            tableName: entry.tableName,
            ...(sourceName ? { sourceName } : {}),
            columns,
            ...how,
         });
      }
      // A column its engine holds as a DOUBLE whatever it was built as (a
      // DuckLake 128-bit integer): a fact of what the build wrote, not a
      // drift, so the table serves, but never that column, which no read
      // gets exact.
      const asDouble = read.columns
         .filter((c) => c.storedAsDouble)
         .map((c) => c.name);
      if (asDouble.length > 0) {
         lossy.set(id, asDouble);
         if (!served.has(id)) {
            const connectionName =
               entry.connectionName ?? declaration?.connectionName;
            if (!connectionName) {
               left.add(id);
               continue;
            }
            entries[id] = {
               ...entry,
               heldRead: {
                  connectionName,
                  columns: read.columns.flatMap((c) =>
                     c.type !== undefined && !c.storedAsDouble
                        ? [
                             {
                                name: c.name,
                                type: c.type,
                                ...(c.nativeType !== undefined
                                   ? { nativeType: c.nativeType }
                                   : {}),
                             },
                          ]
                        : [],
                  ),
               },
               leftOutColumns: asDouble,
            };
            keep();
            continue;
         }
      }
      entries[id] = entry;
      keep();
   }
   const bindings = args.bindings.flatMap((b): Binding[] => {
      if (left.has(b.virtualHandle)) return [];
      // Each column declared as the type its table holds, as its contract
      // recorded it (a date truncation a warehouse stores as a timestamp):
      // a fact of what the build wrote, which the served copy reads its
      // columns by, never a drift.
      b = asStored(b, reads.get(b.virtualHandle));
      // Read where the package's model SQL names it (an extract-bound
      // view's destination path), never where it was built.
      const servedAt = observed.get(b.virtualHandle)?.servedAt;
      if (servedAt !== undefined) b = { ...b, tablePath: servedAt };
      const doubles = lossy.get(b.virtualHandle);
      return [doubles ? asHeldDoubles(b, doubles) : b];
   });
   return {
      entries,
      bindings,
      unread,
      contractMissing,
      incompatible,
      widened,
   };
}

/**
 * A table as its column contract recorded it, for one whose read the
 * session broker turned away: each column with the native type its build
 * captured. A DuckLake 128-bit integer, which the build recorded as the
 * DOUBLE its files hold with `gateExact` false (`deriveContract`), is read
 * as `storedAsDouble`, so it is left out of every read as a read would
 * leave it.
 */
function asRecorded(
   contract: NonNullable<ReturnType<typeof servableContract>>,
   /** The contract as the entry holds it, before parsing defaults a missing `gateExact`. */
   raw: unknown,
): Extract<ObservedColumns, { columns: unknown }> {
   // Only a column that recorded `gateExact: false` is a DuckLake double: an
   // older contract that recorded none says nothing, and its column stays.
   const recordedInexact = new Set<string>();
   const parsedRaw = typeof raw === "string" ? safeJson(raw) : raw;
   const rawColumns = (parsedRaw as { columns?: unknown } | undefined)?.columns;
   if (Array.isArray(rawColumns)) {
      for (const c of rawColumns as { name?: unknown; gateExact?: unknown }[]) {
         if (typeof c?.name === "string" && c.gateExact === false) {
            recordedInexact.add(c.name);
         }
      }
   }
   return {
      dialect: contract.dialect,
      columns: contract.columns.map((c) => {
         const spelled = spelledOrUnknown(c.nativeType, contract.dialect);
         const asDouble =
            // DuckLake's tables are in the DuckDB family's dialect.
            contract.dialect === STORAGE_DIALECT &&
            recordedInexact.has(c.name) &&
            spelled === "DOUBLE";
         return {
            name: c.name,
            ...(spelled ? { type: spelled } : {}),
            nativeType: c.nativeType,
            ...(asDouble ? { storedAsDouble: true as const } : {}),
         };
      }),
   };
}

/**
 * `nativeType` spelled for `dialect`, or undefined when it cannot be (a
 * dialect this server does not know): the column then keeps its binding's
 * declared type.
 */
function spelledOrUnknown(
   nativeType: string,
   dialect: string,
): string | undefined {
   try {
      return spelledNativeType(nativeType, dialect);
   } catch {
      return undefined;
   }
}

/** `text` parsed as JSON, or undefined when it does not parse. */
function safeJson(text: string): unknown {
   try {
      return JSON.parse(text);
   } catch {
      return undefined;
   }
}

/**
 * `b` with each column declared as the type its table holds (`read`, the
 * bind's read, which matched the table's contract), where that reads as
 * another Malloy type than the binding declares: the stored type the served
 * copy's read plan casts from. A column of no basic type keeps its own.
 */
function asStored(
   b: Binding,
   read: Extract<ObservedColumns, { columns: unknown }> | undefined,
): Binding {
   if (!read) return b;
   const retyped: { name: string; type: string }[] = [];
   const schema = b.schema.map((c) => {
      const held = read.columns.find(
         (r) => r.name.toLowerCase() === c.name.toLowerCase(),
      );
      if (!held?.type || held.type === c.type) return c;
      const family = (t: string) =>
         storedMalloyType(t) ?? t.trim().toUpperCase();
      if (family(held.type) === family(c.type)) return c;
      retyped.push({ name: c.name, type: held.nativeType ?? held.type });
      return { ...c, type: held.type };
   });
   return retyped.length === 0 ? b : { ...b, schema, retypedColumns: retyped };
}

/** With no observation, everything with a contract as bound: nothing read. */
function asBound(
   entries: FreshnessManifest,
   bindings: readonly Binding[],
): ReturnType<typeof applyObservedColumns> {
   const contractMissing = Object.entries(entries)
      .filter(([, e]) => !servableContract(e.contract))
      .map(([id]) => id);
   const missing = new Set(contractMissing);
   return {
      entries: Object.fromEntries(
         Object.entries(entries).filter(([id]) => !missing.has(id)),
      ),
      bindings: bindings.filter((b) => !missing.has(b.virtualHandle)),
      unread: [],
      contractMissing,
      incompatible: [],
      widened: [],
   };
}

/** What a bound table's source declares now. */
export interface DriftDeclaration {
   /** The build source's declared columns, with their Malloy types. */
   columns: readonly { name?: string; type?: string }[];
   /** The connection its table is on, when its entry does not name it. */
   connectionName?: string;
}
