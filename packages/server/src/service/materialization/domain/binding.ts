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
 * A snapshot is the binding store: one handle per table serving may read
 * ({@link Snapshot.handles}). A stored table's handle is its content
 * address under the reserved prefix `stored:` ({@link storedHandle}); an
 * extract's is its content address, holding the generations its manifest
 * entries name.
 *
 * A query pins the snapshot once, before routing ({@link pin}): freshness is
 * evaluated there and nowhere else, so every leg, the run and the path report
 * read the same tables at the same instant, and a rebind mid-query cannot
 * split it. That holds for extracts too: a query's statements read the
 * generations its snapshot holds, never ones bound after it was pinned. The pinned compiler manifest is never undefined.
 *
 * The pin resolves each handle once ({@link PinnedStore}), by the resolver
 * a build's pin also uses, under serving's policy (`resolver.ts`): bound
 * (fresh or stale), live, or refused. From those resolutions it builds the
 * relation map Publisher would hand Malloy ({@link RelationMap}), keyed by
 * `source:<sourceID>` and `table:<connection>:<path>`, never by a build
 * hash. A translator delivers the map through today's paths: the build
 * manifest filed under Malloy's compiler keys ({@link PinnedStore.file}),
 * the served copy's re-root ({@link Pinned.fresh}), and the extract
 * binding connection, which fills the map's `table:` entries as a query's
 * first statement reads each extract (`domain/extract_resolution.ts`). A
 * refused stored table stays enforced by read admission, and a refused
 * extract by its binding connection: the build manifest has no refused
 * entry.
 *
 * Made by `serve/bind.ts` and the facade (the snapshot); pinned by `Model` once per query; read by the three legs, the query
 * pipeline and the path report.
 *
 * Pure: the caller passes the instant.
 */

import type { StoredTier, TableKind } from "./vocabulary";
import {
   freshnessOf,
   refusesPastBound,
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
import {
   NO_OVERLAY,
   refusedCode,
   resolve as resolveHandle,
   SERVING_POLICY,
   type Candidate,
   type RefusedCode,
   type ResolverFacts,
} from "./resolver";
import type { SavedBases } from "./saved_bases";
import type { RefusedReason } from "./types";
import type { components } from "../../../api";

/** What a stored table holds, from the plan: never read off a name. */
type BindingKind = Exclude<TableKind, "pair">;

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
    * Every handle serving may read, in one map: each stored table under
    * `stored:<address>` ({@link storedHandle}), and each extract under its
    * address, with the generations bound for it.
    */
   readonly handles: ReadonlyMap<Handle, HandleEntry>;
   /**
    * Whether the snapshot holds the extract generations bound: false on a
    * spec's snapshot, or a model with no package, when the extract binder
    * reads its own bound entries ({@link extractEntriesOf}).
    */
   readonly extractsHeld: boolean;
   /**
    * Whether a connection edit has unbound any of `addresses` since this
    * snapshot was made (`PlanLifecycle.unboundSince`). Absent on a snapshot
    * no package made.
    */
   readonly unboundSince?: (addresses: Iterable<string>) => boolean;
   /**
    * Whether the table at `address` is no longer where its connection or its
    * destination points. No query reads one, as none reads a table past its bound.
    * Absent: not known, so each is where it was.
    */
   readonly lost?: (address: string) => boolean;
   /**
    * Whether a manifest is named that could not be read, with no record of what it
    * held: a table that is not bound may be built all the same.
    */
   readonly manifestUnread?: true;
   /**
    * The models over these tables, compiled before the bind. With them no query
    * compiles one, and what has none is not answered from its table. Absent: a
    * query compiles what it needs.
    */
   readonly models?: WrittenSaves;
   /**
    * What the plan's sources are written over: a query on a source whose file does not
    * import what declares `refuse` is held by it. Absent: no plan made the snapshot.
    */
   readonly saved?: SavedBases;
}

/** What is saved of a version's models over its stored tables (`serve/saved_copy.ts` reads it). */
export interface WrittenSaves {
   /** Of the model file at `modelPath`, for that block of a table's joins. */
   form(modelPath: string, block: number): Promise<WrittenSave | undefined>;
   /** Of the rollup, stored view or stored query that `sourceID` names. */
   small(modelPath: string, sourceID: string): Promise<WrittenSave | undefined>;
}

/** `value`: what the save of `key` holds. */
interface WrittenSave {
   key: string;
   value: object;
}

/** The reserved prefix of a built stored table's handle. */
const STORED = "stored:";

/** A stored table's handle: its content address under `stored:`. */
type StoredHandle = `stored:${string}`;

/** A handle in the binding store: a stored table's, or an extract's address. */
export type Handle = StoredHandle | string;

/** The handle of the stored table at content address `address`. */
export function storedHandle(address: string): StoredHandle {
   return `${STORED}${address}`;
}

/**
 * An extract's handle: its address, unless that address falls under the
 * reserved prefix, which only a stored table's handle uses.
 */
export function extractHandle(address: string): Handle {
   return address.startsWith(STORED) ? `extract:${address}` : address;
}

/**
 * One handle's facts in the binding store, one shape for stored tables and
 * extracts alike: its kind, its address and the bound manifest entries,
 * each naming the generation it is (an entry written before stored
 * generations names none). `kind` stays for the physical write and the
 * per-mechanism outcome.
 */
export type HandleEntry =
   | HandleFacts<"stored", FreshnessAwareManifestEntry>
   | HandleFacts<"extract", ManifestEntry>;

/** {@link HandleEntry} for one kind, whose entries are of type `E`. */
interface HandleFacts<K extends "stored" | "extract", E> {
   readonly kind: K;
   readonly address: string;
   /**
    * Its bound manifest entries, in bind order: a stored table's one, when
    * one is bound (none otherwise); an extract's generations bound.
    */
   readonly entries: readonly E[];
   /** The bindings that read it (the served copy's tables); none for an extract. */
   readonly bindings: readonly Binding[];
   /**
    * A stored table planned with a `freshness.fallback` that refuses live
    * (`refuse`), with the sources it stores:
    * whether or not a table is bound for it now (none built yet, withdrawn
    * for drift or an incompatibility, or expired). A query that reaches one
    * of those sources while no table of it serves is refused, never
    * answered live (docs/inputs.md, §5). Never set on an extract's.
    */
   readonly refusing?: RefusingTable;
}

/** A planned stored table whose fallback refuses live (see {@link HandleEntry}). */
export interface RefusingTable {
   /** The name of the source it stores, as the model writes it. */
   readonly sourceName: string;
   /** The sourceIDs of the sources it stores. */
   readonly sourceIDs: readonly string[];
   /** A stored query over no named source: the file and name it is run by. */
   readonly query?: { readonly modelPath: string; readonly name: string };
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
   /** Why the plan holds no table for it: no build makes one until a later plan does. */
   readonly unplanned?: RefusedReason;
   /**
    * With no table of its own: the address of the stored source that it refines, or
    * that its view or query is over, whose table answers it as it answers a reader of that source that refuses live.
    */
   readonly over?: string;
   /** What it is held for, where it may answer live itself (`RefusingDeclaration.heldFor`). */
   readonly heldFor?: readonly string[];
   /** For a rollup with no planned table: the measure whose queries it holds (`HeldRollup`). */
   readonly measure?: { readonly baseSourceID: string; readonly name: string };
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
      handles: handlesOf(bindings, entries, extracts, refusing),
      extractsHeld: extracts !== undefined,
      ...(mode ? { mode } : {}),
      ...(compilerKeys && Object.keys(compilerKeys).length > 0
         ? { compilerKeys }
         : {}),
      ...(contracts && contracts.size > 0 ? { contracts } : {}),
   });
}

/**
 * The store's handles: each stored table by address, in the order the
 * refusing tables, then the bindings, then the entries name them; then
 * each extract by its address, its entries in bind order.
 */
function handlesOf(
   bindings: readonly Binding[],
   entries: Readonly<FreshnessManifest>,
   extracts: readonly ManifestEntry[] | undefined,
   refusing: ReadonlyMap<string, RefusingTable> | undefined,
): ReadonlyMap<Handle, HandleEntry> {
   const handles = new Map<Handle, HandleEntry>();
   const stored = (address: string) => {
      const handle = storedHandle(address);
      if (!handles.has(handle)) {
         const refused = refusing?.get(address);
         handles.set(handle, {
            kind: "stored",
            address,
            entries: entries[address] !== undefined ? [entries[address]] : [],
            bindings: bindings.filter((b) => b.virtualHandle === address),
            ...(refused ? { refusing: refused } : {}),
         });
      }
   };
   for (const address of refusing?.keys() ?? []) stored(address);
   for (const b of bindings) stored(b.virtualHandle);
   for (const address of Object.keys(entries)) stored(address);
   let unreadable = 0;
   for (const entry of extracts ?? []) {
      const e = entry as ManifestEntry & {
         extract?: { address?: unknown };
         sourceEntityId?: unknown;
      };
      const raw = e.extract?.address ?? e.sourceEntityId;
      // A manifest's address is never coerced: one that is not a string
      // is held under a handle of its own, so one bad entry cannot stop
      // the snapshot being built. An address under the reserved prefix is
      // no valid extract address, and must never replace a stored table's
      // handle (its refusal with it), so it is held apart too. The extract
      // resolver still reads both, and refuses them, as before.
      const address = typeof raw === "string" ? raw : "";
      const handle =
         typeof raw === "string"
            ? extractHandle(address)
            : `extract:unreadable:${unreadable++}`;
      const known = handles.get(handle);
      handles.set(handle, {
         kind: "extract",
         address,
         entries:
            known?.kind === "extract" ? [...known.entries, entry] : [entry],
         bindings: [],
      });
   }
   return handles;
}

/**
 * `snapshot` serving none of the stored tables at `addresses`: a source
 * that refuses live is refused as withdrawn, any other answers live.
 */
export function withoutStoredTables(
   snapshot: Snapshot,
   addresses: ReadonlySet<string>,
): Snapshot {
   const handles = new Map<Handle, HandleEntry>();
   for (const [handle, h] of snapshot.handles) {
      if (h.kind !== "stored" || !addresses.has(h.address)) {
         handles.set(handle, h);
      } else if (h.refusing) {
         const held = h.entries.length > 0 || h.bindings.length > 0;
         handles.set(handle, {
            ...h,
            entries: [],
            bindings: [],
            refusing: held ? { ...h.refusing, withdrawn: true } : h.refusing,
         });
      }
   }
   return Object.freeze({
      ...snapshot,
      bindings: Object.freeze(
         snapshot.bindings.filter((b) => !addresses.has(b.virtualHandle)),
      ),
      entries: Object.fromEntries(
         Object.entries(snapshot.entries).filter(([id]) => !addresses.has(id)),
      ),
      handles,
   });
}

/**
 * The extract generations bound (each a manifest entry carrying
 * `extract`), in bind order: what an extract's readers read, for every
 * statement of a query pinned over `snapshot`. Undefined when the snapshot
 * holds none ({@link Snapshot.extractsHeld}).
 */
export function extractEntriesOf(
   snapshot: Snapshot,
): readonly ManifestEntry[] | undefined {
   if (!snapshot.extractsHeld) return undefined;
   const out: ManifestEntry[] = [];
   for (const h of snapshot.handles.values()) {
      if (h.kind === "extract") out.push(...h.entries);
   }
   return out;
}

/**
 * The handle a refused `refuse` source with no address is held under: no
 * stored address takes this form (an address is a hex digest).
 */
export function unaddressedHandle(sourceID: string): string {
   return `unaddressed:${sourceID}`;
}

/** The address whose table answers `address`: its own, or the one it refines ({@link RefusingTable.over}). */
export function tableAddress(snapshot: Snapshot, address: string): string {
   return refusingAt(snapshot, address)?.over ?? address;
}

/** The refusing table at `address` ({@link HandleEntry}), if it is one. */
export function refusingAt(
   snapshot: Snapshot,
   address: string,
): RefusingTable | undefined {
   const h = snapshot.handles.get(storedHandle(address));
   return h?.kind === "stored" ? h.refusing : undefined;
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
   /** The binding store resolved at {@link asOf}: one decision, one map. */
   readonly store: PinnedStore;
}

/** One handle's resolution at the pin. */
type Resolution =
   /** A table is read: within its window, or past it and within its bound. */
   | { state: "bind"; freshness: "fresh" | "stale" }
   /** No table serves, and the source is answered live. */
   | { state: "live" }
   /** No table serves, and its fallback refuses live. */
   | { state: "refused"; code: RefusedCode };

/** How a query is refused that a table which does not serve it had to answer. */
export interface TableRefusal
   extends Pick<RefusingTable, "unplanned" | "heldFor"> {
   sourceName?: string;
   code: RefusedCode;
}

/** A stored handle the pin refuses, with the sources it stores. */
interface RefusedHandle extends RefusingTable {
   readonly address: string;
   readonly code: RefusedCode;
}

/** A relation-map key: a source (by sourceID) or a table on a connection. */
type RelationKey = `source:${string}` | `table:${string}:${string}`;

/** What the relation map says a key reads at the pin. */
export type RelationEntry =
   | { kind: "table"; table: string; connection: string }
   | { kind: "table@snapshot"; table: string; snapshot: number }
   | { kind: "live" }
   | { kind: "refused"; code: string };

/**
 * The relation map Publisher would hand Malloy at SQL generation: each
 * source a stored table binds, by `source:<sourceID>`, and each extract a
 * query has read, by `table:<connection>:<address>`. Never keyed by a build
 * hash, so two sources with the same SQL bind apart. Internal: delivered
 * through today's paths ({@link PinnedStore.file}, the served copy, the
 * extract binding connection).
 */
export interface RelationMap {
   get(key: RelationKey): RelationEntry | undefined;
   /** Every stored `source:` entry, and the `table:` entries decided so far. */
   entries(): IterableIterator<[RelationKey, RelationEntry]>;
   /**
    * The extract decision a query's first statement made for `key`, read by
    * every later statement of the query; set by the extract binding
    * connection once per key.
    */
   decided<T>(key: `table:${string}:${string}`): T | undefined;
   decide<T>(
      key: `table:${string}:${string}`,
      decision: T,
      entry: RelationEntry,
   ): void;
}

/** The binding store at one pin. */
export interface PinnedStore {
   /** The resolution of the stored table at `address`. */
   resolve(address: string): Resolution;
   /**
    * The stored tables whose fallback refuses live that no table serves at
    * the pin, in the order the snapshot names them: what read admission
    * refuses a query that reaches one of their sources for.
    */
   readonly refused: readonly RefusedHandle[];
   /**
    * The tables read at the pin past their window and within their bound,
    * by content address: a binding or a database entry at it.
    */
   readonly stale: ReadonlySet<string>;
   /**
    * The refusal a query reaching the table at `address` takes when that
    * table does not serve it ({@link refusalAt}).
    */
   refusalAt(address: string): TableRefusal | undefined;
   /**
    * The refused sources that a stored source they refine answers at the pin
    * ({@link RefusingTable.over}): refused all the same where no table answers.
    */
   readonly overBase: readonly RefusedHandle[];
   /** {@link Snapshot.lost}, as it was at the pin. */
   lost(address: string): boolean;
   /**
    * Whether the unread manifest ({@link Snapshot.manifestUnread}) may name a table
    * for `address`. It names none for a source that has no address.
    */
   unread(address: string): boolean;
   /** The relation map ({@link RelationMap}). */
   readonly relations: RelationMap;
   /**
    * `manifest` as Malloy must see it ({@link underCompilerKeys}), never
    * filing a key in conflict ({@link keysInConflict}).
    */
   file<M extends BuildManifest | undefined>(manifest: M): M;
   /** The entries a run over {@link file}`(manifest)` read, by address. */
   readsOf(
      read: ReadonlySet<string>,
      manifest: BuildManifest | undefined,
   ): ReadonlySet<string>;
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
function readable(state: Freshness): boolean {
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
   const gone = new Map<string, boolean>();
   const lost = (address: string): boolean => {
      let is = gone.get(address);
      if (is === undefined) {
         is = snapshot.lost?.(address) ?? false;
         gone.set(address, is);
      }
      return is;
   };
   const states = new Map<Binding, Freshness>();
   const stateOf = (b: Binding): Freshness => {
      let state = states.get(b);
      if (state === undefined) {
         state = lost(b.virtualHandle)
            ? "expired"
            : freshnessOf(factsOf(b), asOf);
         states.set(b, state);
      }
      return state;
   };
   const entryStates = new Map<string, Freshness>();
   const entryStateOf = (id: string): Freshness | undefined => {
      const entry = snapshot.entries[id];
      if (entry === undefined) return undefined;
      let state = entryStates.get(id);
      if (state === undefined) {
         state = lost(id) ? "expired" : freshnessOf(entry, asOf);
         entryStates.set(id, state);
      }
      return state;
   };
   let fresh: readonly Binding[] | undefined;
   let compilerManifest: BuildManifest | undefined;
   const manifest = (): BuildManifest => {
      if (!compilerManifest) {
         const entries: BuildManifest["entries"] = {};
         for (const [id, entry] of Object.entries(snapshot.entries)) {
            if (readable(entryStateOf(id)!)) {
               entries[id] = { tableName: entry.tableName };
            }
         }
         compilerManifest = Object.freeze({
            entries: Object.freeze(entries),
            strict: false,
         }) as BuildManifest;
      }
      return compilerManifest;
   };
   let store: PinnedStore | undefined;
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
         return manifest();
      },
      get store() {
         store ??= pinStore(snapshot, {
            stateOf,
            entryStateOf,
            lost,
            manifest,
         });
         return store;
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
 * The binding store's stored handles as the resolver's facts: each one's
 * bindings, then its bound database entry, aged at the pin by `stateOf` and
 * `entryStateOf`, with its refusing mark: the plan's, or `built` when a
 * binding's own stamped fallback refuses. Serving's bind admitted every
 * table, so the pin admits each one. An extract's handle holds no stored
 * table: its readers resolve it from its catalog
 * (`extract_resolution.ts`).
 */
export function storeFacts(
   snapshot: Snapshot,
   stateOf: (b: Binding) => Freshness,
   entryStateOf: (id: string) => Freshness | undefined,
): ResolverFacts<never> {
   return {
      at(handle) {
         const h = snapshot.handles.get(handle);
         if (h?.kind !== "stored") return undefined;
         const at = tableAddress(snapshot, h.address);
         const table = snapshot.handles.get(storedHandle(at));
         const tables: Candidate<never>[] = (table?.bindings ?? []).map(
            (b) => ({ age: () => stateOf(b) }),
         );
         if (table?.entries[0] !== undefined) {
            tables.push({ age: () => entryStateOf(at)! });
         }
         const refusing =
            h.refusing ??
            (h.bindings.some((b) => refusesPastBound(b.freshnessFallback))
               ? { built: true }
               : undefined);
         return { tables, ...(refusing ? { refusing } : {}) };
      },
   };
}

/**
 * The binding store of `snapshot` at `asOf`: each stored handle resolved
 * once, the refusals read admission enforces, the relation map, and the
 * compiler keys in conflict.
 */
function pinStore(
   snapshot: Snapshot,
   {
      stateOf,
      entryStateOf,
      lost,
      manifest,
   }: {
      stateOf: (b: Binding) => Freshness;
      entryStateOf: (id: string) => Freshness | undefined;
      lost: (address: string) => boolean;
      manifest: () => BuildManifest;
   },
): PinnedStore {
   const resolutions = new Map<string, Resolution>();
   const facts = storeFacts(snapshot, stateOf, entryStateOf);
   const resolve = (address: string): Resolution => {
      let r = resolutions.get(address);
      if (r) return r;
      const resolved = resolveHandle(
         storedHandle(address),
         facts,
         NO_OVERLAY,
         SERVING_POLICY,
      );
      if (resolved.state === "refused" && resolved.code === "upstream-moved") {
         throw new Error("serving's policy has no drift check");
      }
      r = resolved;
      resolutions.set(address, r);
      return r;
   };
   let refused: RefusedHandle[] | undefined;
   const refusedHandles = (): readonly RefusedHandle[] => {
      if (refused) return refused;
      refused = [];
      // The plan's refusing tables first, then each binding whose own
      // stamped fallback refuses: the order a fail-closed refusal names.
      const seen = new Set<string>();
      const consider = (address: string, table: RefusingTable) => {
         if (seen.has(address)) return;
         seen.add(address);
         const r = resolve(address);
         if (r.state === "refused") {
            // One that refines a stored source waits for that source's table.
            const { unplanned, ...rest } = table;
            refused!.push({
               ...rest,
               ...(unplanned && !table.over ? { unplanned } : {}),
               address,
               code: r.code,
            });
         }
      };
      for (const h of snapshot.handles.values()) {
         if (h.kind === "stored" && h.refusing) {
            consider(h.address, h.refusing);
         }
      }
      for (const b of snapshot.bindings) {
         if (refusesPastBound(b.freshnessFallback)) {
            consider(b.virtualHandle, {
               sourceName: b.sourceName,
               sourceIDs: b.sourceIDs ?? [],
               built: true,
            });
         }
      }
      return refused;
   };
   let conflicts: Set<string> | undefined;
   const conflictsOf = (): ReadonlySet<string> => {
      conflicts ??= keysInConflict(snapshot, manifest(), resolve);
      return conflicts;
   };
   let relations: RelationMap | undefined;
   let stale: Set<string> | undefined;
   return Object.freeze({
      resolve,
      get refused() {
         return refusedHandles();
      },
      get overBase() {
         return [...snapshot.handles.values()].flatMap((h) =>
            h.kind === "stored" &&
            h.refusing?.over &&
            resolve(h.address).state === "bind"
               ? {
                    ...h.refusing,
                    address: h.address,
                    code: "load-table-unbuilt" as const,
                 }
               : [],
         );
      },
      get stale() {
         if (!stale) {
            stale = new Set();
            for (const b of snapshot.bindings) {
               if (stateOf(b) === "stale") stale.add(b.virtualHandle);
            }
            for (const id of Object.keys(snapshot.entries)) {
               if (entryStateOf(id) === "stale") stale.add(id);
            }
         }
         return stale;
      },
      refusalAt(address: string) {
         return refusalAt(snapshot, address);
      },
      lost: (address: string) => lost(tableAddress(snapshot, address)),
      unread: (address: string) =>
         snapshot.manifestUnread === true &&
         !tableAddress(snapshot, address).startsWith(unaddressedHandle("")),
      get relations() {
         relations ??= relationMapOf(snapshot, resolve);
         return relations;
      },
      file<M extends BuildManifest | undefined>(m: M): M {
         return fileUnderCompilerKeys(
            m,
            snapshot.compilerKeys,
            new Set(),
            conflictsOf(),
         );
      },
      readsOf(read: ReadonlySet<string>, m: BuildManifest | undefined) {
         return readsUnderKeys(read, m, snapshot.compilerKeys, conflictsOf());
      },
   });
}

/**
 * The refusal a query reaching the table at `address` takes when that table
 * does not serve it (a covering table declined as stale or not built): a
 * planned refusing table's code; else, when the fallback its entry (or its
 * first binding) carries refuses live, `load-table-expired`; else none.
 */
function refusalAt(
   snapshot: Snapshot,
   address: string,
): TableRefusal | undefined {
   const planned = refusingAt(snapshot, address);
   const at = planned?.over ?? address;
   const entry = snapshot.entries[at];
   const binding = snapshot.bindings.find((b) => b.virtualHandle === at);
   const fallback = entry?.freshnessFallback ?? binding?.freshnessFallback;
   if (!planned && !refusesPastBound(fallback)) return undefined;
   const sourceName = planned?.sourceName ?? binding?.sourceName;
   return {
      ...(sourceName !== undefined ? { sourceName } : {}),
      code: planned
         ? refusedCode(planned, entry !== undefined || binding !== undefined)
         : "load-table-expired",
      // One that refines a stored source waits for that source's table.
      ...(planned?.unplanned && !planned.over
         ? { unplanned: planned.unplanned }
         : {}),
      ...(planned?.heldFor && { heldFor: planned.heldFor }),
   };
}

/**
 * The stored half of the relation map, keyed by `source:<sourceID>` for
 * every source a stored handle stores, from its resolution: a bound handle
 * to its table, a refused one refused, any other live. A source two
 * handles store is keyed by the first that binds it, else the first that
 * refuses it. The `table:` entries are added as the extract binding
 * connection decides each extract ({@link RelationMap.decide}).
 */
function relationMapOf(
   snapshot: Snapshot,
   resolve: (address: string) => Resolution,
): RelationMap {
   const rank = { table: 0, refused: 1, live: 2 } as const;
   const map = new Map<RelationKey, RelationEntry>();
   for (const h of snapshot.handles.values()) {
      if (h.kind !== "stored") continue;
      const r = resolve(h.address);
      const at = tableAddress(snapshot, h.address);
      const base = snapshot.handles.get(storedHandle(at));
      const { entries, bindings } = base?.kind === "stored" ? base : h;
      const table = entries[0]?.tableName ?? bindings[0]?.tablePath ?? at;
      const connection = bindings[0]?.connectionName ?? "";
      const entry: RelationEntry =
         r.state === "bind"
            ? { kind: "table", table, connection }
            : r.state === "refused"
              ? { kind: "refused", code: r.code }
              : { kind: "live" };
      const ids = new Set([
         ...h.bindings.flatMap((b) => b.sourceIDs ?? []),
         ...(h.refusing?.sourceIDs ?? []),
      ]);
      for (const id of ids) {
         // A map key, not Malloy text: concatenated, never spliced.
         const key = ("source:" + id) as RelationKey;
         const known = map.get(key);
         if (
            !known ||
            rank[entry.kind as keyof typeof rank] <
               rank[known.kind as keyof typeof rank]
         ) {
            map.set(key, entry);
         }
      }
   }
   const decisions = new Map<string, unknown>();
   return {
      get: (key) => map.get(key),
      entries: () => map.entries(),
      decided: <T>(key: `table:${string}:${string}`) =>
         decisions.get(key) as T | undefined,
      decide: (key, decision, entry) => {
         decisions.set(key, decision);
         map.set(key, entry);
      },
   };
}

/**
 * The compiler keys whose stored tables the pin resolves in conflict: two
 * or more addresses filed under one key (with the key's own address, when
 * a table is bound or refused there) where the pin's manifest binds two
 * different tables, or binds one while another is refused. A bound table
 * beside a live one is no conflict: a stored table equals live.
 */
function keysInConflict(
   snapshot: Snapshot,
   manifest: BuildManifest,
   resolve: (address: string) => Resolution,
): Set<string> {
   const groups = new Map<string, string[]>();
   for (const [address, key] of pairsOf(snapshot.compilerKeys ?? {})) {
      if (key === address) continue;
      let group = groups.get(key);
      if (!group) {
         group = snapshot.handles.has(storedHandle(key)) ? [key] : [];
         groups.set(key, group);
      }
      if (!group.includes(address)) group.push(address);
   }
   const out = new Set<string>();
   for (const [key, addresses] of groups) {
      if (addresses.length < 2) continue;
      const tables = new Set<string>();
      let refused = false;
      for (const address of addresses) {
         const bound = manifest.entries[address];
         if (bound) tables.add(bound.tableName);
         else if (resolve(address).state === "refused") refused = true;
      }
      if (tables.size > 1 || (tables.size > 0 && refused)) out.add(key);
   }
   return out;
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
   conflicts: ReadonlySet<string> = new Set(),
): Map<string, string> {
   const filed = new Map<string, string>();
   for (const [address, key] of pairsOf(keys)) {
      if (
         key === address ||
         claimed.has(key) ||
         // Filed by plan order, it would give one source the other's table.
         conflicts.has(key) ||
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
   return fileUnderCompilerKeys(manifest, keys, claimed, new Set());
}

/** {@link underCompilerKeys}, never filing a key in `conflicts`. */
function fileUnderCompilerKeys<M extends BuildManifest | undefined>(
   manifest: M,
   keys: CompilerKeys | undefined,
   claimed: ReadonlySet<string>,
   conflicts: ReadonlySet<string>,
): M {
   if (!manifest || !keys) return manifest;
   const filed = filings(manifest.entries, keys, claimed, conflicts);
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
   return readsUnderKeys(read, manifest, keys, new Set());
}

/**
 * The manifest entries a run over a manifest filed under `keys` (with
 * `conflicts` left out) read, by address: a read of a key it filed is a
 * read of the address that filled it.
 */
function readsUnderKeys(
   read: ReadonlySet<string>,
   manifest: BuildManifest | undefined,
   keys: CompilerKeys | undefined,
   conflicts: ReadonlySet<string>,
): ReadonlySet<string> {
   if (!manifest || !keys || read.size === 0) return read;
   const filed = filings(manifest.entries, keys, new Set(), conflicts);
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

/**
 * Whether `handle` is how a read of a table bound in `snapshot` names it on that
 * connection. An entry with no binding says no connection.
 */
export const isBoundIn = (
   { bindings, entries }: Pick<Snapshot, "bindings" | "entries">,
   connectionName: string,
   handle: string,
): boolean => {
   const named = bindings.filter((bound) => bound.virtualHandle === handle);
   return named.length > 0
      ? named.some((bound) => bound.connectionName === connectionName)
      : Object.hasOwn(entries, handle);
};
