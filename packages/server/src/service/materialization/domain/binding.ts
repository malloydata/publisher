// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What serving may read, and one query's fixed view of it.
 *
 * A {@link Binding} is one stored table as serving reads it, under one source
 * name: its kind and tier, carried from the plan, never inferred from a name.
 * A {@link Snapshot} is every binding a package serves, with the database
 * manifest entries Malloy's own build-manifest substitution reads (the
 * database rollup and view legs) and the extract generations bound (the
 * manifest entries that carry `extract`). It is immutable and replaced by one
 * reference swap; a cache keyed by a snapshot's `bindings` array is
 * invalidated exactly when the bindings change.
 *
 * A query pins the snapshot once, before routing ({@link pin}): freshness is
 * evaluated there and nowhere else, so every leg, the run and the path report
 * read the same tables at the same instant, and a rebind mid-query cannot
 * split it. That holds for extracts too: a query's statements read the
 * generations its snapshot holds, never ones bound after it was pinned. The pinned compiler manifest is never undefined.
 *
 * Made by `serve/bind.ts` and the facade (the snapshot); pinned by `Model` once per query; read by the three legs, the query
 * pipeline and the path report.
 *
 * Pure: the caller passes the instant.
 */

import type { StoredTier, TableKind } from "./vocabulary";
import {
   freshnessOf,
   storeFailureFallbackOf,
   type Freshness,
   type FreshnessFallback,
   type StoreFailureFallback,
} from "./freshness";
import type {
   BuildManifest,
   FreshnessAwareManifestEntry,
   FreshnessManifest,
   KeyUniqueness,
   ManifestEntry,
} from "./types";
import type { ColumnContract } from "./column_contract";
import type { components } from "../../../api";

/** What a stored table holds, from the plan: never read off a name. */
export type BindingKind = Exclude<TableKind, "pair">;

/**
 * One stored table as serving reads it, under one source name: a
 * `#(materialize)` or v1 `#@ persist` table in the source's own warehouse,
 * named in the served copy's text on the connection {@link connectionName}
 * names.
 */
export interface Binding {
   readonly kind: BindingKind;
   /**
    * Its stored relation reads the current time, so it holds the rows as of
    * its build (`PackagePlan.asOfBuild`); see `TableRead.asOfBuild`.
    */
   readonly asOfBuild?: boolean;
   readonly tier: StoredTier;
   /** The Malloy source name it rebinds (`source: <sourceName> is ...`). */
   sourceName: string;
   /**
    * The sourceIDs of this package's own sources the table stores, at this
    * content address, from this server's own compile. A model reads a
    * binding only for its own source of that name carrying one of them, so
    * an unrelated same-named source elsewhere is never served from it.
    * Absent, as on a hand-made binding, the name alone decides.
    */
   sourceIDs?: string[];
   /**
    * What the run that wrote or carried the table found of each stored
    * source's primary key, by sourceID: true when no value repeats and none
    * is NULL. Internal: absent on every binding a host's manifest makes.
    */
   primaryKeys?: Record<string, boolean>;
   /** The key column each of {@link primaryKeys} checked, by sourceID. */
   primaryKeyColumns?: Record<string, string>;
   /**
    * A database table's columns whose type the bind found moved since its
    * build, each with the type the warehouse holds it as now (its native
    * type when known): a column altered in the warehouse, and a 128-bit
    * integer a DuckLake catalog holds as a DOUBLE (`storedAsDouble`). A
    * row-level gate over one is judged by that type, so one now stored
    * inexactly is not read from the table (`domain/gate_policy.ts`,
    * `gateColumnTypes`). Set by the bind.
    */
   retypedColumns?: { name: string; type: string }[];
   /** The source's own connection. */
   connectionName: string;
   /** The `virtual()` handle: the table's content address. */
   virtualHandle: string;
   /** The table's path, canonical for its connection's dialect. */
   tablePath: string;
   /** The stored columns as the build captured them. */
   schema: { name: string; type: string }[];
   /**
    * A database table's columns with the warehouse's own types
    * (`ManifestEntry.nativeSchema`): a big-integer column is cast to exactly
    * its type.
    */
   nativeSchema?: { name: string; type: string }[];
   /** The data-as-of instant the freshness window is aged from. */
   freshAsOf?: string;
   freshnessWindowSeconds?: number;
   freshnessFallback?: FreshnessFallback;
   /** The declared `freshness.max`, stamped by the snapshot (see `withDeclaredFreshness`). */
   freshnessMaxSeconds?: number;
   /**
    * What a run-time store failure of this table does, resolved with its
    * freshness (`domain/freshness.ts` `storeFailureFallbackOf`). Absent on a
    * hand-made binding, which resolves it the same way when read.
    */
   storeFailureFallback?: StoreFailureFallback;
}

/**
 * Every table a package serves, fixed. `entries` are the database run
 * manifest entries, freshness facts and key checks included, that Malloy's
 * compiler manifest substitutes; `bindings` are the tables the served copy
 * reads.
 */
/**
 * A database table read by Malloy's build-manifest substitution, altered
 * outside its build (its entry's `heldRead`): read instead through a typed
 * `virtual()` source over the columns it holds now,
 * on its own connection. Its handle is its content address. Undefined when
 * the bind recorded no `heldRead`.
 *
 * The rollup leg hands this binding to the gate policy (`gateTablesRead`),
 * so a gate over a held table is judged on it. It does not set
 * `retypedColumns` (a binding's columns retyped since the build, with the
 * type held now, which the gate policy's `gateColumnTypes` judges a gate
 * column by): that field is not on `Binding` here. The held read's `moved`
 * columns are what it would carry (`{ name, type: nativeType ?? type }`),
 * and whichever change lands second wires the two together. Until then a
 * moved column is read as it is only on a lossless widening, so a gate over
 * a held column never compares a rounded value.
 */
export function heldReadBinding(
   kind: BindingKind,
   sourceEntityId: string,
   entry: FreshnessAwareManifestEntry,
): Binding | undefined {
   const held = entry.heldRead;
   if (!held) return undefined;
   const nativeSchema = held.columns.flatMap((c) =>
      c.nativeType !== undefined ? [{ name: c.name, type: c.nativeType }] : [],
   );
   // What the gate policy judges a gate over a moved column by: the type it
   // holds now, as the bind records for any other drifted database table.
   const retypedColumns = held.columns.flatMap((c) =>
      c.moved ? [{ name: c.name, type: c.nativeType ?? c.type }] : [],
   );
   return {
      kind,
      tier: "database",
      sourceName: sourceEntityId,
      connectionName: held.connectionName,
      virtualHandle: sourceEntityId,
      tablePath: entry.tableName,
      schema: held.columns.map(({ name, type }) => ({ name, type })),
      ...(nativeSchema.length > 0 ? { nativeSchema } : {}),
      ...(retypedColumns.length > 0 ? { retypedColumns } : {}),
   };
}

export interface Snapshot {
   readonly bindings: readonly Binding[];
   readonly entries: Readonly<FreshnessManifest>;
   /**
    * The key Malloy files each address's table under, where it is not the
    * address (`PackagePlan.compilerKeys`): what {@link underCompilerKeys}
    * files a manifest handed to Malloy under.
    */
   readonly compilerKeys?: Readonly<Record<string, string>>;
   /**
    * Each served table's column contract, as its build recorded it and the
    * bind held its table to, by content address: what read admission looks
    * a stored column's collation up in (`serve/admission_lookup.ts`).
    */
   readonly contracts?: ReadonlyMap<string, ColumnContract>;
   /**
    * How the package's tables came to be (`MaterializationMode`). Under
    * `simulated` no table exists: a query routed to one is answered from
    * live, and the routed SQL never runs (`model_serving.ts`). Absent:
    * not known (a spec's snapshot), which is never `simulated`.
    */
   readonly mode?: MaterializationMode;
   /**
    * The extract generations bound (each a manifest entry carrying
    * `extract`): what an extract's readers read, for every statement of a
    * query pinned over this snapshot. Absent: none known here (a spec's
    * snapshot, or a model with no package), when the extract binder reads
    * its own bound entries.
    */
   readonly extracts?: readonly ManifestEntry[];
   /**
    * Each planned stored table whose `freshness.fallback` refuses live
    * (`refuse`, or the retired `stale_ok`), by content address, with the
    * sources it stores: whether or not a table is bound for it now (none
    * built yet, withdrawn for drift or an incompatibility, or expired). A
    * query that reaches one of those sources while no table of it serves is
    * refused, never answered live (docs/inputs.md, §5). Absent: none.
    */
   readonly refusing?: ReadonlyMap<string, RefusingTable>;
}

/** A planned stored table whose fallback refuses live (see {@link Snapshot.refusing}). */
export interface RefusingTable {
   /** The name of the source it stores, as the model writes it. */
   readonly sourceName: string;
   /** The sourceIDs of the sources it stores. */
   readonly sourceIDs: readonly string[];
   /**
    * Whether a table of it was ever built here: the bound manifest names its
    * address, though the bind may have left it out (drift, an
    * incompatibility). False only before its first build.
    */
   readonly built: boolean;
   /**
    * Built, but taken out of serving: the bind left its table out for drift,
    * an incompatibility or a failed read, so the snapshot holds no binding
    * or entry for it (`load-table-withdrawn`).
    */
   readonly withdrawn?: boolean;
}

/** How a package's tables came to be, as the summary names it. */
type MaterializationMode = components["schemas"]["MaterializationMode"];

/**
 * A snapshot of `bindings` and `entries`. Pass the previous snapshot's
 * `bindings` array when they did not change, so caches keyed by it survive.
 */
export function makeSnapshot(
   bindings: readonly Binding[],
   entries: Readonly<FreshnessManifest> = {},
   compilerKeys?: Readonly<Record<string, string>>,
   contracts?: ReadonlyMap<string, ColumnContract>,
   mode?: MaterializationMode,
   extracts?: readonly ManifestEntry[],
   refusing?: ReadonlyMap<string, RefusingTable>,
): Snapshot {
   return Object.freeze({
      bindings,
      entries,
      ...(refusing && refusing.size > 0 ? { refusing } : {}),
      ...(extracts ? { extracts: Object.freeze([...extracts]) } : {}),
      ...(mode ? { mode } : {}),
      ...(compilerKeys && Object.keys(compilerKeys).length > 0
         ? { compilerKeys }
         : {}),
      ...(contracts && contracts.size > 0 ? { contracts } : {}),
   });
}

/** Nothing bound: every query is answered live. */
export const EMPTY_SNAPSHOT: Snapshot = makeSnapshot(
   Object.freeze([]) as readonly Binding[],
   Object.freeze({}),
);

/**
 * A stored table at the pin's instant: within its window (or with none),
 * past it and within its bound (`stale`, read and marked stale), past its
 * bound (`expired`: not read, its binding kept for what a report says of
 * it), or not bound.
 */
type TableLookup =
   | { state: "fresh"; binding: Binding }
   | { state: "stale"; binding: Binding }
   | { state: "expired"; binding: Binding }
   | { state: "not_built" };

/** One query's fixed view of a snapshot. */
export interface Pinned {
   readonly snapshot: Snapshot;
   readonly asOf: Date;
   /** The bindings a query may read at {@link asOf}: fresh, or stale within the bound. */
   readonly fresh: readonly Binding[];
   /**
    * The database entries a query may read at {@link asOf}, as Malloy's
    * build manifest: never undefined, empty when nothing is bound.
    */
   readonly compilerManifest: BuildManifest;
   /** Whether any database entry is bound at all, fresh or not. */
   readonly hasEntries: boolean;
   /** Whether `binding` may be read at {@link asOf}. */
   serves(binding: Binding): boolean;
   /** Whether `binding` is read at {@link asOf} past its window (stale, within its bound). */
   isStale(binding: Binding): boolean;
   /** The binding of `kind` storing `sourceID`, at {@link asOf}. */
   tableFor(sourceID: string, kind: BindingKind): TableLookup;
}

/** The freshness facts of a binding, as the rule reads them. */
function factsOf(b: Binding) {
   return {
      dataAsOf: b.freshAsOf,
      freshnessWindowSeconds: b.freshnessWindowSeconds,
      freshnessMaxSeconds: b.freshnessMaxSeconds,
      freshnessFallback: b.freshnessFallback,
   };
}

/** Whether a table in `state` is read (fresh, or stale within its bound). */
export function readable(state: Freshness): boolean {
   return state !== "expired";
}

/**
 * Whether `b`'s table is read at `at`: within its bound (docs/inputs.md,
 * §5). The one rule a query's pin, a served copy's lanes and discovery read
 * a binding's freshness by.
 */
export function readAt(b: Binding, at: Date): boolean {
   return readable(freshnessOf(factsOf(b), at));
}

/**
 * Pin `snapshot` for a compile that never reads its tables (a preview of a
 * served copy declared from the plan): no window has passed, so every
 * binding is read.
 */
export function pinDeclared(snapshot: Snapshot): Pinned {
   return pin(snapshot, new Date(0));
}

/** Nothing bound, pinned at `asOf` (the epoch when none is given). */
export function pinNothing(asOf: Date = new Date(0)): Pinned {
   return pin(EMPTY_SNAPSHOT, asOf);
}

/**
 * Pin `snapshot` at `asOf`: the one place freshness is evaluated for a query.
 * Evaluated lazily and once each.
 */
export function pin(snapshot: Snapshot, asOf: Date): Pinned {
   const states = new Map<Binding, Freshness>();
   const stateOf = (b: Binding): Freshness => {
      let state = states.get(b);
      if (state === undefined) {
         state = freshnessOf(factsOf(b), asOf);
         states.set(b, state);
      }
      return state;
   };
   let fresh: readonly Binding[] | undefined;
   let compilerManifest: BuildManifest | undefined;
   return Object.freeze({
      snapshot,
      asOf,
      get fresh() {
         fresh ??= Object.freeze(
            snapshot.bindings.filter((b) => readable(stateOf(b))),
         );
         return fresh;
      },
      get compilerManifest() {
         if (!compilerManifest) {
            const entries: BuildManifest["entries"] = {};
            for (const [id, entry] of Object.entries(snapshot.entries)) {
               if (readable(freshnessOf(entry, asOf))) {
                  entries[id] = { tableName: entry.tableName };
               }
            }
            compilerManifest = Object.freeze({
               entries: Object.freeze(entries),
               strict: false,
            }) as BuildManifest;
         }
         return compilerManifest;
      },
      hasEntries: Object.keys(snapshot.entries).length > 0,
      serves: (b: Binding) => readable(stateOf(b)),
      isStale: (b: Binding) => stateOf(b) === "stale",
      tableFor(sourceID: string, kind: BindingKind): TableLookup {
         const stored = snapshot.bindings.filter(
            (b) => b.kind === kind && (b.sourceIDs ?? []).includes(sourceID),
         );
         if (stored.length === 0) return { state: "not_built" };
         // A fresh table first, then a stale one within its bound.
         for (const wanted of ["fresh", "stale"] as const) {
            const binding = stored.find((b) => stateOf(b) === wanted);
            if (binding) return { state: wanted, binding };
         }
         return { state: "expired", binding: stored[0] };
      },
   });
}

/**
 * Each content address paired with the key Malloy files its table under
 * (`PackagePlan.compilerKeys`, where the two differ), in plan order.
 */
type CompilerKeys =
   | Readonly<Record<string, string>>
   | Iterable<readonly [address: string, key: string]>;

function pairsOf(keys: CompilerKeys): Iterable<readonly [string, string]> {
   return Symbol.iterator in keys
      ? (keys as Iterable<readonly [string, string]>)
      : Object.entries(keys as Readonly<Record<string, string>>);
}

/**
 * Which address fills each compiler key {@link underCompilerKeys} files:
 * the first address, in plan order, with an entry, whose key is neither
 * its own address, `claimed`, nor already a key of `entries`.
 */
function filings(
   entries: Readonly<Record<string, unknown>>,
   keys: CompilerKeys,
   claimed: ReadonlySet<string>,
): Map<string, string> {
   const filed = new Map<string, string>();
   for (const [address, key] of pairsOf(keys)) {
      if (
         key === address ||
         claimed.has(key) ||
         !(address in entries) ||
         key in entries ||
         filed.has(key)
      ) {
         continue;
      }
      filed.set(key, address);
   }
   return filed;
}

/**
 * `manifest`, keyed by Publisher's content addresses, as Malloy must see
 * it: each entry also under the key Malloy files its table under, so
 * Malloy's own lookup finds it (an address folds in more than Malloy's key
 * does: a destination, a `name=`, the upstream column types). Sources
 * folded apart share one key; the first in plan order with an entry fills
 * it, unless the key is an entry's own address or `claimed` (a key the
 * caller decided itself). Every manifest handed to a Malloy runtime, a
 * compile or a package load passes through here; Publisher's own reads of
 * a manifest (freshness, the path report, verdicts) stay on addresses.
 * Unchanged when nothing is filed.
 */
export function underCompilerKeys<M extends BuildManifest | undefined>(
   manifest: M,
   keys: CompilerKeys | undefined,
   claimed: ReadonlySet<string> = new Set(),
): M {
   if (!manifest || !keys) return manifest;
   const filed = filings(manifest.entries, keys, claimed);
   if (filed.size === 0) return manifest;
   const entries = { ...manifest.entries };
   for (const [key, address] of filed) entries[key] = entries[address];
   return { ...manifest, entries };
}

/**
 * The manifest entries a run over {@link underCompilerKeys}`(manifest, keys)`
 * read, by address: a read of a key it filed is a read of the address that
 * filled it.
 */
export function readsUnderCompilerKeys(
   read: ReadonlySet<string>,
   manifest: BuildManifest | undefined,
   keys: CompilerKeys | undefined,
): ReadonlySet<string> {
   if (!manifest || !keys || read.size === 0) return read;
   const filed = filings(manifest.entries, keys, new Set());
   if (![...read].some((k) => filed.has(k))) return read;
   return new Set([...read].map((k) => filed.get(k) ?? k));
}

/**
 * A database table Malloy files under a key that is not its address: sources
 * of one build placed in two tables (foldDistinctTableNames) each have an
 * address of their own, and Malloy files every one under the build's
 * `buildId` (PlannedTable.compilerKey).
 */
export interface KeyedTable {
   readonly tableId: string;
   readonly compilerKey: string;
}

/**
 * `manifest` with `table`'s entry also under its compiler key, so a compile
 * that reads `table`'s source substitutes `table`, not a twin filed under the
 * same key. Unchanged when `manifest` holds no entry at `table`'s address.
 */
export function manifestUnderCompilerKey<M extends BuildManifest | undefined>(
   manifest: M,
   table: KeyedTable | undefined,
): M {
   const own = table ? manifest?.entries[table.tableId] : undefined;
   if (!manifest || !table || !own) return manifest;
   return {
      ...manifest,
      entries: { ...manifest.entries, [table.compilerKey]: own },
   };
}

/**
 * The manifest entries a run read, by address: a read under `table`'s
 * compiler key is a read of `table`, since {@link manifestUnderCompilerKey}
 * put its entry there.
 */
export function readsByAddress(
   read: ReadonlySet<string>,
   table: KeyedTable | undefined,
): ReadonlySet<string> {
   if (!table || !read.has(table.compilerKey)) return read;
   const byAddress = new Set(read);
   byAddress.delete(table.compilerKey);
   byAddress.add(table.tableId);
   return byAddress;
}

/**
 * A stored entry's `keyUniqueness`, each part kept only when it is well formed
 * and not empty: the rollup's own check (`keyColumn` with `unique`), the
 * primary key checks by sourceID (`parentKeys`), the column each read
 * (`parentKeyColumns`), and the grain join key checks (`grainJoinKeys`).
 * Undefined when no part is.
 */
function parseKeyUniqueness(raw: unknown): KeyUniqueness | undefined {
   if (!raw || typeof raw !== "object") return undefined;
   const k = raw as Record<string, unknown>;
   const own =
      typeof k.keyColumn === "string" && typeof k.unique === "boolean"
         ? { keyColumn: k.keyColumn, unique: k.unique }
         : undefined;
   const parentKeys = recordOf(k.parentKeys, "boolean") as
      | Record<string, boolean>
      | undefined;
   const parentKeyColumns = recordOf(k.parentKeyColumns, "string") as
      | Record<string, string>
      | undefined;
   const grainJoinKeys = recordOf(k.grainJoinKeys, "boolean") as
      | Record<string, boolean>
      | undefined;
   if (!own && !parentKeys && !parentKeyColumns && !grainJoinKeys) {
      return undefined;
   }
   return {
      ...(own ?? {}),
      ...(grainJoinKeys ? { grainJoinKeys } : {}),
      ...(parentKeys ? { parentKeys } : {}),
      ...(parentKeyColumns ? { parentKeyColumns } : {}),
   };
}

/** `value`'s entries of type `of`, or undefined when it has none. */
function recordOf(
   value: unknown,
   of: "boolean" | "string",
): Record<string, unknown> | undefined {
   if (!value || typeof value !== "object") return undefined;
   const out = Object.fromEntries(
      Object.entries(value).filter(([, v]) => typeof v === of),
   );
   return Object.keys(out).length > 0 ? out : undefined;
}

/**
 * The primary key checks a stored entry carries, by sourceID: internal, set
 * only by a bind, off the table's contract (`keyUniquenessOfContract`).
 */
export function primaryKeysOf(
   entry: object,
): Record<string, boolean> | undefined {
   return keyUniquenessOf(entry)?.parentKeys;
}

/** The key column each of {@link primaryKeysOf}'s checks read, by sourceID. */
export function primaryKeyColumnsOf(
   entry: object,
): Record<string, string> | undefined {
   return keyUniquenessOf(entry)?.parentKeyColumns;
}

/** The `keyUniqueness` a stored entry carries, parsed ({@link parseKeyUniqueness}). */
function keyUniquenessOf(entry: object): KeyUniqueness | undefined {
   return parseKeyUniqueness(
      (entry as { keyUniqueness?: unknown }).keyUniqueness,
   );
}

/**
 * Whether `columns` records `sourceID`'s primary key check as one of `key`:
 * a check of another column, or one with no column recorded, says nothing,
 * so a primary key moved since the check reads as unchecked.
 */
export function checkedKeyIs(
   columns: Readonly<Record<string, string>> | undefined,
   sourceID: string,
   key: string | undefined,
): boolean {
   return key !== undefined && columns?.[sourceID] === key;
}

/** `b`'s resolved store-failure fallback (see {@link Binding.storeFailureFallback}). */
export function storeFailureFallbackOfBinding(
   b: Binding,
): StoreFailureFallback | undefined {
   return (
      b.storeFailureFallback ??
      storeFailureFallbackOf(b.kind, b.freshnessFallback)
   );
}

/**
 * Why an entry filed under `sourceEntityId` is not the table of the
 * definition at that address; undefined when it is, or when the entry does
 * not say (no `builtAddress`, an entry written before 0.26.0, which binds as
 * before). Malloy substitutes a table by its key alone, so a host that files
 * the table built for a source's pre-edit definition under the source's new
 * address would serve the old rows as current; the build's own record of
 * the address it built at says it is not.
 */
export function addressMoved(
   sourceEntityId: string,
   entry: { builtAddress?: string | null },
): string | undefined {
   // A reference's `null` (accepted on the wire) is no address, as absent.
   if (
      entry.builtAddress === undefined ||
      entry.builtAddress === null ||
      entry.builtAddress === sourceEntityId
   ) {
      return undefined;
   }
   return (
      "its table was built at another content address than the one it is " +
      "filed under, so it holds another definition's rows"
   );
}
