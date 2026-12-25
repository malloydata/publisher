// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One package version's binding over its life, held for the facade
 * (`package_materialization.ts`): the bound manifest entries,
 * the snapshot made from them, and every commit that publishes it to the
 * models, one at a time. Beside the bind it holds the commit at a freshness
 * edge (the lapse), the retries of the tables a bind left unread, the rebind
 * after a stored read fails, the hold of a run's carried tables to their
 * contracts, the contract verdicts, the admitting of entries, and the string
 * capability reads.
 *
 * Every read of a bound table's columns goes through one
 * {@link ObservedColumnsSource}: the warehouse, or a
 * simulated build's prediction ({@link BindingLifecycle.readColumnsFrom}),
 * so the bind, the retries and the rebind all answer from the same place.
 *
 * Effects: logs, the bind and read metrics, and timers, each stopped by
 * {@link BindingLifecycle.dispose}.
 */

import type { BoundBuild } from "./domain/types";
import { outsideQueryPin } from "../extracts/extract_pin";
import {
   digestSharedConnections,
   digestSharedConnectionsOf,
} from "../connections/connection_digest_peers";
import {
   type ColumnContract,
   compatible,
   contractWithoutPassedKeys,
   type KeyedSource,
   keyUniquenessOfContract,
   parseContract,
} from "./domain/column_contract";
import { servedFreshnessIndex } from "./run/freshness_stamp";
import { splitManifestEntries } from "./run/manifest_loader";
import type { SimulatedBuild } from "./simulated_build";
import { packageRelativeSourceID } from "./text/read_text";
import {
   CapabilityReadRound,
   type CapabilityUnread,
   type DryRunFallbackTold,
   refreshStringCapabilities,
} from "./serve/source_capability";
import {
   expiresAt,
   refusesPastBound,
   withDeclaredFreshness,
   storeFailureFallbackOf,
} from "./domain/freshness";
import { heldRefused } from "./domain/never_live";
import { noteDeprecated } from "../../deprecations/deprecation_notes";
import { type BuildCarrier, buildIdentity } from "./domain/generation";
import { recordScopeFacts } from "./serve/scope_facts";
import type { Connection, MalloyConfig } from "@malloydata/malloy";
import { components } from "../../api";
import { logger } from "../../logger";
import {
   recordIncompatibleDetected,
   recordReadRetry,
   recordRebind,
   recordTableReads,
   type BuildTier,
   type TableReadTrigger,
   recordSourceBound,
   recordSourceDeclined,
} from "../../materialization_metrics";
import { errorCodeOf } from "../../error_code";
import type { MaterializationSummary } from "./materialization_summary";
import type { Model } from "../package/model";
import {
   type Binding,
   type RefusingTable,
   makeSnapshot,
   pin,
   type Snapshot,
   underCompilerKeys,
   withExtracts,
   withoutStoredTables,
} from "./domain/binding";
import {
   type BoundCatalogScope,
   catalogConnection,
   extractScopeOf,
} from "../connections/connection_type";
import { destinationTableParts } from "./domain/destination_table_path";
import { observedDatabaseColumns } from "./run/database_column_read";
import {
   applyObservedColumns,
   type DriftDeclaration,
   bindDatabaseEntries,
   connectionsByAddress,
   type ConnectionGuard,
   deriveDatabaseServeBindings,
   type IncompatibleTable,
   type WidenedTable,
   type UnreadTable,
   persistStoredColumnsOf,
} from "./serve/bind";
import type { ContractVerdict } from "./serve/serve_verdict";
import { TablePath, UnquotableIdentifierError } from "../core/quoting";
import * as warnings from "./package_warnings";
import type { PlanLifecycle } from "./plan_lifecycle";
import type { BoundTables } from "./host";
import { SourceMap } from "./text/source_map";
import {
   entryDestination,
   type LateRows,
   type MergeKeyNotUnique,
} from "./domain/types";
import type { LedgerParent } from "./domain/incremental";
import {
   boundParentReads,
   incrementalEntriesOf,
} from "./run/incremental_upstream";
import { pairLeavesOf } from "./domain/table_plans";
import { HOST_COLLATIONS } from "./simulation_facts";
import { locks } from "../locks";
import type {
   BuildManifest,
   FreshnessManifest,
   ManifestEntry,
   ObservedColumns,
   RefusedReason,
} from "./domain/types";

type ApiPackage = components["schemas"]["Package"];
type ApiPackageWarning = NonNullable<ApiPackage["warnings"]>[number];

/**
 * Project wire entries to the `sourceEntityId -> { tableName }` map that
 * hydrates models. Freshness fields gate the serve path per query, not hydration.
 */
export function toTableNameManifest(
   entries: FreshnessManifest,
): BuildManifest["entries"] {
   const out: BuildManifest["entries"] = {};
   for (const [sourceEntityId, entry] of Object.entries(entries)) {
      out[sourceEntityId] = { tableName: entry.tableName };
   }
   return out;
}

/** A bound table's path as a person reads it: its parts, unquoted. */
function tableNameOf(name: string | undefined): { tableName?: string } {
   if (!name) return {};
   return { tableName: (TablePath.parts(name, "") ?? [name]).join(".") };
}

/** Tries to read a table a bind left unread, before polls alone retry it. */
const UNREAD_RETRY_ATTEMPTS = 10;

/**
 * Tries to read a table whose read failed for a reason of its own (not a
 * transient database error, a timeout or the session broker), which reading
 * again would only repeat.
 */
const NON_TRANSIENT_RETRY_ATTEMPTS = 1;
/** The first retry's delay; each next one doubles, up to {@link UNREAD_RETRY_MAX_MS}. */
const UNREAD_RETRY_BASE_MS = 1_000;
const UNREAD_RETRY_MAX_MS = 60_000;

/**
 * How long a standalone run's read of the tables it keeps may take in all
 * ({@link BindingLifecycle.holdCarriedToContracts}) before the run
 * starts without the rest. A table not read by then (or whose read failed)
 * is reported `unread`, never moved: a carried one is carried, held only by
 * the bind and by each downstream build's upstream check; an incremental
 * one a delta would advance is reseeded instead (deriveHoldingCarried),
 * since nothing else checks the table a delta writes into.
 */
const CARRIED_READ_BUDGET_MS = 60_000;

/**
 * The refusals a plan makes for what it read of the warehouse, which a later
 * reading may contradict: a `name=` container that did not exist yet, an
 * upstream table whose columns could not be read. A run's own plan that
 * plans such a source finds the held plan out of date
 * (the facade's `refusalsPlannedBy`).
 */
export const REREAD_REFUSALS: ReadonlySet<RefusedReason> =
   new Set<RefusedReason>(["container_not_found", "upstream_unread"]);

/**
 * What {@link BindingLifecycle.holdCarriedToContracts} found: the
 * tables that no longer match their contracts, and those with a contract it
 * did not read (a failed read, the budget, the run's cancel).
 */
interface CarriedHold {
   moved: ReadonlySet<string>;
   unread: ReadonlySet<string>;
}

/**
 * Where a bind reads its tables' columns: the warehouse
 * ({@link warehouseColumns}), or a simulated build's
 * prediction ({@link simulatedColumns}).
 */
export interface ObservedColumnsSource {
   readDatabase(
      entries: FreshnessManifest,
      trigger: TableReadTrigger,
   ): Promise<ReadonlyMap<string, ObservedColumns>>;
}

/** What {@link warehouseColumns} reads through. */
interface WarehouseColumnsDeps {
   plan: PlanLifecycle;
   connection(connectionName: string): Promise<Connection>;
   /** A connection's configuration, which a failure to open it is redacted against. */
   connectionConfig?(connectionName: string): object | undefined;
}

/** The tables as their warehouse holds them now, each read counted. */
export function warehouseColumns(
   deps: WarehouseColumnsDeps,
): ObservedColumnsSource {
   return {
      async readDatabase(entries, trigger) {
         const observed = await readDatabaseTables(deps, entries);
         recordTableReads(trigger, "database", observed.values());
         return observed;
      },
   };
}

/**
 * What a bind's read would observe of each of `ids`' simulated tables:
 * their predicted columns. An address the simulated build did not
 * predict reads `not_found`, so it answers live.
 */
export function simulatedColumns(build: SimulatedBuild): ObservedColumnsSource {
   const predicted = (ids: Iterable<string>) => {
      const out = new Map<string, ObservedColumns>();
      for (const id of ids) {
         const table = build.tables.get(id);
         out.set(id, table ? table.observed : { unread: "not_found" });
      }
      return out;
   };
   return {
      readDatabase: async (entries) => predicted(Object.keys(entries)),
   };
}

async function readDatabaseTables(
   deps: WarehouseColumnsDeps,
   entries: FreshnessManifest,
): Promise<ReadonlyMap<string, ObservedColumns>> {
   const planConnections = new Map<string, string>();
   for (const source of Object.values(deps.plan.buildPlan?.sources ?? {})) {
      if (source.sourceEntityId && source.connectionName) {
         planConnections.set(source.sourceEntityId, source.connectionName);
      }
   }
   const connectionNameOf = (id: string) =>
      entries[id]?.connectionName ?? planConnections.get(id);
   const observed = await observedDatabaseColumns({
      entries,
      connectionNameOf,
      connection: (name) => catalogConnection(deps.connection(name)),
      ...(deps.connectionConfig
         ? { connectionConfig: (name) => deps.connectionConfig!(name) }
         : {}),
   });
   return servedThroughBoundViews(observed, entries, connectionNameOf, deps);
}

/**
 * `observed`, each table on a package's extract-bound view of a managed
 * connection that has a storage destination placed where that view's
 * statements read it: the view runs them on the destination's session, held
 * to names in full (`boundCatalogReads`), so a table the managed connection
 * names bare, or by its own catalog name, is read at the destination's name
 * for it ({@link destinationTableParts}, the move the view makes of a
 * `.table()` path). The path comes from the bound table's manifest entry and
 * the view's own scope, never from model text. A table the move cannot
 * place is unread (`unparseable`), so it answers live, as one the view
 * could not read. Any other table is as observed.
 */
async function servedThroughBoundViews(
   observed: Map<string, ObservedColumns>,
   entries: FreshnessManifest,
   connectionNameOf: (sourceEntityId: string) => string | undefined,
   deps: WarehouseColumnsDeps,
): Promise<Map<string, ObservedColumns>> {
   const scopes = new Map<
      string,
      Promise<{ scope: BoundCatalogScope; dialect: string } | undefined>
   >();
   const scopeOf = (name: string) => {
      let scope = scopes.get(name);
      if (!scope) {
         scope = deps.connection(name).then(
            (c) => {
               const s = extractScopeOf(c);
               return s ? { scope: s, dialect: c.dialectName } : undefined;
            },
            () => undefined,
         );
         scopes.set(name, scope);
      }
      return scope;
   };
   for (const [id, read] of observed) {
      const name = connectionNameOf(id);
      const tableName = entries[id]?.tableName;
      if (!name || !tableName) continue;
      const bound = await scopeOf(name);
      if (!bound) continue;
      let servedAt: string | undefined;
      try {
         // The name as written, which a manifest may quote, as its parts,
         // kept as parts: a quoted part may itself hold a dot.
         const parts = TablePath.manifestParts(tableName, bound.dialect);
         const placed = destinationTableParts(parts, {
            connection: name,
            destination: bound.scope.catalog,
            schemas: bound.scope.schemas,
         });
         servedAt = placed && TablePath.render(placed, bound.dialect);
      } catch (err) {
         if (!(err instanceof UnquotableIdentifierError)) throw err;
      }
      observed.set(
         id,
         servedAt !== undefined
            ? { ...read, servedAt }
            : {
                 unread: "unparseable",
                 detail: `${tableName} has no name on ${name}'s storage destination`,
              },
      );
   }
   return observed;
}

/** The unread tables the "Gave up reading bound tables again" warning names, at most. */
const GAVE_UP_TABLES_LOGGED = 10;

/** What a {@link BindingLifecycle} reads of the package that holds it. */
interface BindingLifecycleOwner {
   packageName(): string;
   versionId(): string | undefined;
   /** The models in service now; replaced wholesale on a reload. */
   models(): Map<string, Model>;
   packagePath(): string;
   malloyConfig(): MalloyConfig;
}

/** What a {@link BindingLifecycle} reads of the facade beside it. */
interface BindingLifecycleDeps {
   owner: BindingLifecycleOwner;
   plan: PlanLifecycle;
   /** The mode the snapshot carries (the facade's `snapshotMode`). */
   mode(): MaterializationSummary["mode"] | undefined;
   /** Where the bind reads its tables' columns, until {@link BindingLifecycle.readColumnsFrom}. */
   columns: ObservedColumnsSource;
   /**
    * How the rebind's plan refresh installs what it derived (see
    * DeploymentFacts.planInstaller); undefined installs it as derived.
    */
   planInstaller?(): ((apply: () => void) => Promise<boolean>) | undefined;
}

/** A bind's update: see {@link BindingLifecycle.bind}. */
export interface BindUpdate {
   database?: FreshnessManifest;
   databaseAsGiven?: boolean;
   /**
    * What {@link BindingLifecycle.readDatabaseColumns} read of `database`'s
    * tables: each table is then read as its warehouse holds it now. Every
    * server bind passes it; absent, the tables are read as their builds
    * wrote them.
    */
   observed?: ReadonlyMap<string, ObservedColumns>;
   /**
    * The entries in a storage destination: an extract's generations are
    * bound; any other is declined and never served.
    */
   extracts?: Record<string, ManifestEntry>;
   /** Models a reload just installed: publish to them even when the bindings did not move. */
   models?: "installed";
   /**
    * Models a reload compiled but has not installed: the commit compiles
    * their served copies over the new tables and calls `install` at the
    * instant it swaps them in, so no reader meets the new models beside the
    * tables from before, or the old models beside the new tables. A commit
    * that fails never calls it.
    */
   staged?: StagedModels;
}

/** See {@link BindUpdate.staged}. */
interface StagedModels {
   models: Map<string, Model>;
   install: () => void;
}

/** The bound state a commit changes, kept so a commit that fails puts it back. */
interface BoundState {
   databaseEntries: FreshnessManifest | undefined;
   buildManifestEntries: BuildManifest["entries"] | undefined;
   manifestEntryCount: number;
   manifestBindingStatus: "unbound" | "bound" | "bind_failed";
   boundManifestUri: string | null;
   boundManifestDigest: string | null;
   observedColumns: ReadonlyMap<string, ObservedColumns> | undefined;
   readFailed: ReadonlySet<string>;
   extractEntries: Readonly<Record<string, ManifestEntry>>;
   publishedBindings: readonly Binding[] | undefined;
   unreadRetry: boolean;
   declinedDatabase: ReadonlyMap<string, string>;
   givenDatabase: FreshnessManifest | undefined;
}

export class BindingLifecycle implements BoundTables {
   /**
    * The database manifest entries bound now, freshness fields and key
    * checks included: the snapshot's `entries`. Undefined when serving live.
    */
   private databaseEntries: FreshnessManifest | undefined;
   /**
    * The same entries as table names only, the manifest models hydrate with
    * and /compile reads. Surfaced on /status so the control plane can confirm
    * a worker bound it.
    */
   private buildManifestEntries: BuildManifest["entries"] | undefined;
   /**
    * What the bind read of each database table's columns from its warehouse
    * ({@link readDatabaseColumns}), for the entries bound with it: one read
    * per table per bind, never per query. Undefined for a bind that read
    * none (a hand-made bind), whose tables are read as their build wrote them.
    */
   private observedColumns: ReadonlyMap<string, ObservedColumns> | undefined;
   /** Set by {@link dispose}: the package is released. */
   private disposed = false;
   /** The capability reads still running, stopped by {@link dispose}. */
   private readonly capabilityRounds = new Set<CapabilityReadRound>();
   /** The pending re-read of the tables the last read left unread: `ids`, the tables it reads. */
   private unreadRetry:
      | {
           timer: ReturnType<typeof setTimeout>;
           attempt: number;
           ids: ReadonlySet<string>;
        }
      | undefined;
   /**
    * In this bind's retries, the attempt at which each table's read was
    * first seen failing for a reason of its own ({@link failsAgain}): each
    * table is read again {@link NON_TRANSIENT_RETRY_ATTEMPTS} times from
    * there, whatever the attempts before it found.
    */
   private readonly failingSince = new Map<string, number>();
   /** What the last snapshot found of the observation: tables left out, and why. */
   private observedOutcome: {
      unread: UnreadTable[];
      /** Bound tables whose entry carries no column contract. */
      contractMissing: string[];
      /** Bound tables that no longer match their contract. */
      incompatible: IncompatibleTable[];
      /** Bound tables kept whose columns read now as a lossless widening. */
      widened: WidenedTable[];
   } = {
      unread: [],
      contractMissing: [],
      incompatible: [],
      widened: [],
   };
   /** {@link contractVerdicts}, for the snapshot it was read from. */
   private contractVerdictsMemo:
      | { snapshot: Snapshot; verdicts: ReadonlyMap<string, ContractVerdict> }
      | undefined;
   /**
    * Tables a stored read failed on, by address: failed closed (unread,
    * answered live) until the rebind {@link onIncompatible} starts reads
    * them again. Only that rebind's catalog read, held to each contract,
    * may find one incompatible.
    */
   private readFailed: ReadonlySet<string> = new Set();
   /**
    * Tables a build found altered since their build (reportIncompatible), by
    * address, each with the build it was judged at (its table and
    * domain/generation.ts `buildIdentity`), bound by the first run that reads it
    * ({@link incompatibleTables}): rebuilt rather than carried until a new
    * generation replaces it. A rebind does not clear them, since a table
    * this package has no binding for is never judged by one; so one
    * generation never fails `schema_incompatible` twice in a row.
    */
   private buildFound = new Map<string, string | undefined>();
   /** The rebind {@link onIncompatible} runs, and whether another is due after it. */
   private rebinding: { again: boolean } | undefined;
   /** The commits in order ({@link commit}): each starts after the last ends. */
   private commitChain: Promise<void> = Promise.resolve();
   /** The snapshot from before a bind that is compiling ({@link servedSnapshot}). */
   private committing: Snapshot | undefined;
   /**
    * What the serve verdicts read of the bound state, as it stood before the
    * commit that is compiling: the verdicts describe the tables queries read,
    * judged by the served copies compiled over them, never new tables against
    * copies that have not compiled for them yet.
    */
   private committingFacts:
      | {
           databaseEntries: FreshnessManifest | undefined;
           contractVerdicts: ReadonlyMap<string, ContractVerdict>;
           /** What {@link bindingState} reported before the commit began. */
           bindingState: ReturnType<BindingLifecycle["currentBindingState"]>;
        }
      | undefined;
   /**
    * The commit at the next freshness edge ({@link scheduleLapse}): when a
    * bound table's window lapses, the tables a query reads change with no
    * bind, so the served copy is compiled over them then.
    */
   private lapseTimer: ReturnType<typeof setTimeout> | undefined;
   /**
    * Counts every change to what is bound or served from it: each commit
    * (a bind, a retry's, a rebind after drift), each publish that hands the
    * models new bindings, and each mark that the package serves live or
    * failed to bind. {@link manifestRebindUnchanged} reads it to tell that
    * nothing moved since a manifest bound.
    */
   private stateGeneration = 0;
   /** What the last manifest bind bound, over which state ({@link recordManifestBound}). */
   private lastManifestBind:
      | {
           key: string;
           generation: number;
           models: ReadonlyMap<string, unknown>;
           buildPlan: unknown;
        }
      | undefined;
   /**
    * The database entries the last bind was given and declined, by address,
    * each with its decline's reason code ({@link admitDatabase}): an entry
    * the manifest holds that binds no table here. Empty for a bind taken as
    * given.
    */
   private declinedDatabase: ReadonlyMap<string, string> = new Map();
   /** The bound manifest's entries its split left out ({@link markManifestBound}). */
   private manifestHeld: ReadonlyMap<string, string> = new Map();
   /** The database entries the last bind was given, as given. */
   private givenDatabaseEntries: FreshnessManifest | undefined;
   /**
    * The last bind was judged while a connection edit had tables unbound:
    * each plan derived until the next bind judges what it declined again
    * ({@link planChanged}), since another edit may move the address back.
    */
   private admittedDuringEdit = false;
   /** The bound extract generations, by address. */
   private extractEntries: Readonly<Record<string, ManifestEntry>> = {};
   /** {@link snapshot}, keyed on every fact it is made from. */
   private snapshotMemo:
      | { key: readonly unknown[]; snapshot: Snapshot; signature: string }
      | undefined;
   /** The bindings the models last compiled their served copies over. */
   private publishedBindings: readonly Binding[] | undefined;
   private manifestBindingStatus: "unbound" | "bound" | "bind_failed" =
      "unbound";
   private manifestEntryCount = 0;
   private boundManifestUri: string | null = null;
   /** The sha256 of the bound manifest's bytes ({@link markManifestBound}). */
   private boundManifestDigest: string | null = null;
   /**
    * The declined bindings already warned of under the plan they were
    * judged by ({@link logDecline}); a new plan warns afresh.
    */
   private warnedDeclines: { plan: unknown; keys: Set<string> } = {
      plan: undefined,
      keys: new Set(),
   };

   private readonly owner: BindingLifecycleOwner;
   private readonly plan: PlanLifecycle;
   private readonly mode: () => MaterializationSummary["mode"] | undefined;
   /** Where every read of a bound table's columns goes ({@link readColumnsFrom}). */
   private columns: ObservedColumnsSource;
   private readonly planInstaller: BindingLifecycleDeps["planInstaller"];

   constructor(deps: BindingLifecycleDeps) {
      this.owner = deps.owner;
      this.plan = deps.plan;
      this.mode = deps.mode;
      this.columns = deps.columns;
      this.planInstaller = deps.planInstaller;
   }

   /**
    * Read every bound table's columns from `source` from now on: the bind,
    * the rebind from the catalog and the retries alike. Simulation hands
    * its prediction here ({@link simulatedColumns}).
    */
   readColumnsFrom(source: ObservedColumnsSource): void {
      this.columns = source;
   }

   /** Every bound address: the database entries'. */
   boundAddresses(): Set<string> {
      return new Set(Object.keys(this.databaseEntries ?? {}));
   }

   /**
    * What the serve verdicts read of the bound state: as it stood before
    * the commit that is compiling, while one is ({@link committingFacts}).
    */
   servedDatabaseEntries(): FreshnessManifest | undefined {
      return this.committingFacts
         ? this.committingFacts.databaseEntries
         : this.databaseEntries;
   }

   /** See {@link servedDatabaseEntries}. */
   servedContractVerdicts(): ReadonlyMap<string, ContractVerdict> {
      return this.committingFacts?.contractVerdicts ?? this.contractVerdicts();
   }

   /**
    * What the package is bound to, for `Package.getOperationalFields`: the
    * binding's status and size, and its manifest.
    */
   bindingState(): {
      manifestBindingStatus: "unbound" | "bound" | "bind_failed";
      manifestEntryCount: number;
      boundManifestUri: string | null;
      boundManifestDigest: string | null;
   } {
      // While a commit compiles, queries read the snapshot from before it
      // (servedSnapshot): so does the state reported, so `bound` is never
      // read before queries serve from what was bound. A refused bind and its
      // restore hold the state from before it ({@link holdBindingState}).
      return (
         this.heldBindingState ??
         this.committingFacts?.bindingState ??
         this.currentBindingState()
      );
   }

   /**
    * The state {@link bindingState} reports while a bind that may be refused
    * runs, and the restore after it: the state from before it. A refused
    * bind is undone; reporting what it applied for a moment, mid-way, would
    * read to a host as the bind landing.
    */
   private heldBindingState:
      | ReturnType<BindingLifecycle["currentBindingState"]>
      | undefined;

   /** Report `state` until {@link releaseBindingState}. */
   holdBindingState(
      state: ReturnType<BindingLifecycle["currentBindingState"]>,
   ): void {
      this.heldBindingState = state;
   }

   releaseBindingState(): void {
      this.heldBindingState = undefined;
   }

   /** {@link bindingState} as the fields hold it now, mid-commit included. */
   private currentBindingState(): {
      manifestBindingStatus: "unbound" | "bound" | "bind_failed";
      manifestEntryCount: number;
      boundManifestUri: string | null;
      boundManifestDigest: string | null;
   } {
      return {
         manifestBindingStatus: this.manifestBindingStatus,
         manifestEntryCount: this.manifestEntryCount,
         boundManifestUri: this.boundManifestUri,
         boundManifestDigest: this.boundManifestDigest,
      };
   }

   /**
    * The bound manifest entries as Malloy reads them (each also under its
    * compiler key, underCompilerKeys), or undefined when serving live;
    * reused by /compile.
    */
   getBuildManifestEntries(): BuildManifest["entries"] | undefined {
      if (!this.buildManifestEntries) return undefined;
      return underCompilerKeys(
         { entries: this.buildManifestEntries },
         this.plan.compilerKeys,
      ).entries;
   }

   /**
    * Whether a non-empty database manifest is bound.
    */
   hasBoundTableNameManifest(): boolean {
      return (
         this.buildManifestEntries !== undefined &&
         Object.keys(this.buildManifestEntries).length > 0
      );
   }

   /**
    * The database entries a query may read at `now` (fresh, un-gated, or
    * stale within the bound), as table names: what /compile reads. Undefined
    * when nothing is bound.
    */
   private getFreshBuildManifest(
      now: number = Date.now(),
   ): BuildManifest["entries"] | undefined {
      if (!this.databaseEntries) return undefined;
      return pin(this.snapshot(), new Date(now)).compilerManifest.entries;
   }

   /**
    * {@link getFreshBuildManifest} as Malloy reads it: each entry also under
    * its compiler key (underCompilerKeys). What a compile is handed.
    */
   getFreshCompilerManifest(
      now: number = Date.now(),
   ): BuildManifest["entries"] | undefined {
      const fresh = this.getFreshBuildManifest(now);
      if (!fresh) return undefined;
      return underCompilerKeys({ entries: fresh }, this.plan.compilerKeys)
         .entries;
   }

   /**
    * The column contract bound for the table of `sourceID`: the database
    * table the plan the bind is served under addresses it at; undefined when
    * none is bound. What a plan judges an extension's build over a pair-table
    * parent by (plan/build_plan.ts).
    */
   boundTableContract(sourceID: string): ColumnContract | undefined {
      const address = (this.plan.servingPlan() ?? this.plan.buildPlan)
         ?.sources?.[sourceID]?.sourceEntityId;
      const entry =
         address === undefined ? undefined : this.databaseEntries?.[address];
      return entry ? parseContract(entry.contract) : undefined;
   }

   /**
    * A build's report that an upstream's table is not what the plan it was
    * planned from recorded (SchemaIncompatibleError): the drift handler.
    */
   reportIncompatible(handles: readonly string[]): void {
      for (const h of handles) {
         if (!this.buildFound.has(h)) this.buildFound.set(h, undefined);
      }
      this.onIncompatible(handles);
   }

   /**
    * The drift handler, for a stored read that found its tables not as their
    * bind found them (a column or the table gone), or a build that found an
    * upstream not as its plan recorded it: fail them closed at once,
    * so every leg declines them and their queries answer live, then read
    * and bind every bound table again, where the one comparator judges each
    * against its contract (an incompatible one stays out, `incompatible`),
    * and derive the build plan again from what that bind holds.
    * One rebind at a time; reports during it start one more after it.
    * Per replica: each finds drift at its own next bind or failed read.
    */
   onIncompatible(handles: readonly string[]): void {
      // Reported from inside a query (a stored read that failed), and
      // outliving it: the publish and the rebind it starts, and every timer
      // they arm, read the generations bound, never the query's pin.
      outsideQueryPin(() => this.failClosedAndRebind(handles));
   }

   /** {@link onIncompatible}, outside any query's pin. */
   private failClosedAndRebind(handles: readonly string[]): void {
      if (this.disposed) return;
      // The plan was derived from the tables as they were: derived again
      // after the rebind, from what it then binds.
      this.plan.markStale();
      const known = handles.filter((h) => !this.readFailed.has(h));
      if (known.length > 0) {
         this.readFailed = new Set([...this.readFailed, ...known]);
         this.publish();
      }
      this.rebind();
   }

   /**
    * Read and bind every bound table again, in the background, then derive
    * the plan again if it is stale. One at a time: a call during it starts
    * one more after it.
    */
   private rebind(): void {
      if (this.rebinding) {
         this.rebinding.again = true;
         return;
      }
      const run = { again: false };
      this.rebinding = run;
      locks.detach(async () => {
         try {
            do {
               run.again = false;
               // Again when the read was discarded, or a read failed since
               // it began: every failed-closed table is read.
               if (!(await this.rebindFromCatalog())) run.again = true;
               // Installed under the package's lock, as a connection
               // edit's refresh is: never mid-load or mid-bind.
               const install = this.planInstaller?.();
               await this.plan.refresh(
                  async () => undefined,
                  install ? { install } : {},
               );
            } while (run.again && !this.disposed);
            recordRebind("catalog", "success");
         } catch (err) {
            recordRebind("catalog", "failed");
            logger.warn(
               "Could not read the bound tables again after a stored read failed; they stay answered live until the next bind",
               {
                  packageName: this.owner.packageName(),
                  code: errorCodeOf(err),
               },
            );
         } finally {
            this.rebinding = undefined;
         }
      });
   }

   /**
    * Read every bound table again, and bind what it finds as
    * one commit, clearing the tables {@link onIncompatible} had failed closed
    * when the reads began. False when another rebind is due: the read was
    * discarded (a bind replaced the entries) or a read failed since.
    */
   private async rebindFromCatalog(): Promise<boolean> {
      // Only the tables failed closed before these reads began are judged
      // by them: one a read failed on since is read by the next rebind.
      const judged = this.readFailed;
      const database = this.databaseEntries;
      const observed =
         database && Object.keys(database).length > 0
            ? await this.readDatabaseColumns(database)
            : undefined;
      if (this.disposed) return true;
      // A bind that replaced the entries meanwhile discards what was read
      // of them: the tables stay failed closed, for another rebind.
      if (observed && this.databaseEntries !== database) return false;
      // A table a query's read failed on whose re-read the session broker
      // turned away was not judged: it stays withdrawn, and the unread
      // retry clears it once a read completes.
      const unjudged = new Set(
         [...judged].filter((h) => {
            const o = observed?.get(h);
            return o !== undefined && "unread" in o && o.brokerRefused === true;
         }),
      );
      // Checked again inside the commit: a bind queued ahead of it replaces
      // the entries these reads were for.
      let superseded = false;
      await this.commit(() => {
         if (observed && this.databaseEntries !== database) {
            superseded = true;
            return;
         }
         if (observed) this.observedColumns = observed;
         this.readFailed = new Set(
            [...this.readFailed].filter(
               (h) => !judged.has(h) || unjudged.has(h),
            ),
         );
      });
      if (superseded) return false;
      this.logObservedOutcome();
      // A table still unread (a swap's rename window outlasting the read) is
      // read again with backoff, as a bind's are, and serves once it is.
      if (observed) this.scheduleUnreadRetry(1);
      // The unjudged are the unread retry's, not another rebind's.
      return [...this.readFailed].every((h) => unjudged.has(h));
   }

   /**
    * The plan serving reads changed: derived again (or failed to be), or a
    * connection edit unbound the tables on that connection. A commit in
    * flight serves the snapshot from before it, so that one drops them too.
    * Synchronous up to the publish, so an edit's tables are out of serving
    * before the edited connection answers a query.
    */
   planChanged(): void {
      const unbound = this.plan.unboundAddresses;
      if (this.committing && unbound.size > 0) {
         this.committing = withoutStoredTables(this.committing, unbound);
      }
      outsideQueryPin(() => this.publish());
      if (this.admittedDuringEdit && unbound.size === 0 && !this.plan.failed) {
         this.readmit();
      }
   }

   /**
    * Judge the entries the last bind was given by the plan in force now, and
    * read and bind any it declined then: a bind that arrived between a
    * connection edit and its plan would otherwise stay live until the next.
    */
   private readmit(): void {
      const given = this.givenDatabaseEntries;
      if (this.disposed || !given || this.declinedDatabase.size === 0) return;
      const admitted = this.admissionOf(given).entries;
      const missed = [...this.declinedDatabase.keys()].filter((id) =>
         Object.hasOwn(admitted, id),
      );
      if (missed.length === 0) return;
      locks.detach(async () => {
         try {
            await this.commit(() => {
               // A bind since was judged by the plan in force.
               if (this.givenDatabaseEntries !== given) return;
               this.adoptDatabase(
                  this.admitDatabase(this.withRecordedKeyChecks(given)),
               );
               // Out of serving until the rebind has read them.
               this.readFailed = new Set([...this.readFailed, ...missed]);
            });
            this.rebind();
         } catch (err) {
            logger.warn(
               "Could not bind the tables a connection edit left out; they stay out of serving until the next bind",
               {
                  packageName: this.owner.packageName(),
                  code: errorCodeOf(err),
               },
            );
         }
      });
   }

   /**
    * The snapshot the models read: {@link snapshot}, except while a bind
    * commits ({@link bindCompiled}), when it is the one from before the
    * bind, until every model's served copy has compiled over the new one.
    * So a query never meets tables its served copy has not compiled for, and
    * no verdict read after a bind is pending.
    */
   servedSnapshot(): Snapshot {
      return this.committing ?? this.snapshot();
   }

   /**
    * Every table this package serves now, as one immutable snapshot: the
    * database tables the served copy reads, the database entries, and the
    * extract generations bound. Memoized on
    * every fact it is made from, and the bindings array is kept while they
    * do not change, so caches keyed by it survive an unrelated rebind.
    */
   snapshot(): Snapshot {
      const plan = this.plan;
      const key = [
         this.readFailed,
         this.databaseEntries,
         this.observedColumns,
         plan.buildPlan,
         plan.servingPlan(),
         plan.materializePlans,
         plan.databaseSourceEligibility,
         plan.asOfBuild,
         plan.unboundAddresses,
         plan.compilerKeys,
         this.owner.models(),
         this.mode(),
         this.extractEntries,
      ];
      const memo = this.snapshotMemo;
      if (memo && memo.key.every((part, i) => part === key[i])) {
         return memo.snapshot;
      }
      const made = this.snapshotOf(
         this.databaseEntries ?? {},
         this.observedColumns,
         this.readFailed,
         memo && {
            bindings: memo.snapshot.bindings,
            signature: memo.signature,
         },
      );
      this.observedOutcome = made.outcome;
      const { snapshot, signature } = made;
      this.snapshotMemo = { key, snapshot, signature };
      return snapshot;
   }

   /**
    * The snapshot a bind of `entries` would make, without binding them: the
    * database entries the plan admits, each table's columns read from its
    * warehouse now. A build that reads stored tables in a query's place (an
    * extract over a stored source) routes its query through it. Nothing a
    * query reads changes.
    */
   async snapshotOver(entries: FreshnessManifest): Promise<Snapshot> {
      const admitted = this.admissionOf(entries).entries;
      const observed =
         Object.keys(admitted).length > 0
            ? await this.readDatabaseColumns(admitted, "run")
            : undefined;
      return this.snapshotOf(admitted, observed, new Set()).snapshot;
   }

   /**
    * The snapshot of `entries`, each table held to `observedColumns`, those
    * in `readFailed` serving nothing; with `previous`, its bindings array is
    * kept when the bindings are unchanged.
    */
   private snapshotOf(
      entries: FreshnessManifest,
      observedColumns: ReadonlyMap<string, ObservedColumns> | undefined,
      readFailed: ReadonlySet<string>,
      previous?: { bindings: readonly Binding[]; signature: string },
   ): {
      snapshot: Snapshot;
      signature: string;
      outcome: NonNullable<BindingLifecycle["observedOutcome"]>;
   } {
      const plan = this.plan;
      // Each database table held to the columns its warehouse holds now.
      const observed = applyObservedColumns({
         entries,
         bindings: this.databaseServeBindings(entries),
         observed: observedColumns,
         declared: (id) => this.driftDeclaration(id),
      });
      const outcome = {
         // A table a stored read failed on is unread until the rebind reads
         // it: a failed read is never a verdict on the table (a swap's
         // rename window, a permission, a live table it joined).
         unread: [
            ...observed.unread,
            ...[...readFailed].map((id) => ({
               sourceEntityId: id,
               reason: "not_read" as const,
               detail: "a query's read of it failed; it is read again",
            })),
         ],
         contractMissing: observed.contractMissing,
         incompatible: observed.incompatible,
         // Stamped when a bind first finds a table widened: a later
         // snapshot that finds the same columns keeps the stamp.
         widened: observed.widened.map((w) => {
            const before = this.observedOutcome.widened.find(
               (p) =>
                  p.sourceEntityId === w.sourceEntityId &&
                  p.columns.join("\u0000") === w.columns.join("\u0000"),
            );
            return {
               ...w,
               detectedAt: before?.detectedAt ?? new Date().toISOString(),
            };
         }),
      };
      const { addresses, binding: asOfBuild } = this.asOfBuildTables();
      // Every table held to its declarations alone: their window, fallback
      // and max, whatever its manifest entry carried (domain/freshness.ts).
      // Sources sharing a table hold it to the strictest of theirs: the
      // narrowest window and max, and `refuse` over `live`
      // (declaredFreshnessIndex). A simulated table has no window or max.
      const declared = servedFreshnessIndex(
         this.plan.servingPlan(),
         this.mode() === "simulated",
      );
      const bindings = observed.bindings.map((b) => {
         const stamped = withDeclaredFreshness(
            b,
            declared.factsAt(b.virtualHandle),
         );
         const resolved = storeFailureFallbackOf(
            stamped.kind,
            stamped.freshnessFallback,
         );
         const withFailure =
            resolved !== undefined
               ? { ...stamped, storeFailureFallback: resolved }
               : stamped;
         return asOfBuild(withFailure)
            ? { ...withFailure, asOfBuild: true }
            : withFailure;
      });
      // A table a stored read failed on serves nothing until the rebind
      // judges it again, nor does one a connection edit unbound until a plan
      // derived after the edit holds its address again.
      const failed =
         plan.unboundAddresses.size === 0
            ? readFailed
            : new Set([...readFailed, ...plan.unboundAddresses]);
      const served =
         failed.size === 0
            ? bindings
            : bindings.filter((b) => !failed.has(b.virtualHandle));
      bindings.splice(0, bindings.length, ...served);
      const signature = JSON.stringify(bindings);
      const servedEntries = Object.fromEntries(
         Object.entries(observed.entries)
            .filter(([id]) => !failed.has(id))
            .map(([id, e]) => [
               id,
               withDeclaredFreshness(e, declared.factsAt(id)),
            ]),
      );
      const made = makeSnapshot(
         previous && previous.signature === signature
            ? previous.bindings
            : Object.freeze(bindings),
         addresses.size === 0
            ? servedEntries
            : Object.fromEntries(
                 Object.entries(servedEntries).map(([id, e]) => [
                    id,
                    addresses.has(id) ? { ...e, asOfBuild: true } : e,
                 ]),
              ),
         plan.compilerKeys,
         this.servedContracts(bindings, servedEntries, entries),
         this.mode(),
         Object.values(this.extractEntries),
         this.refusingTables(
            new Set([
               ...bindings.map((b) => b.virtualHandle),
               ...Object.keys(servedEntries),
            ]),
         ),
      );
      const snapshot = Object.freeze({
         ...made,
         unboundSince: plan.unboundSince(),
      });
      return { snapshot, signature, outcome };
   }

   /**
    * Each planned stored table whose fallback refuses live, by address, with
    * the sources it stores (`Snapshot.refusing`). An extract's entry is the
    * extract binder's to refuse, so it is left out.
    */
   private refusingTables(
      /** The addresses the snapshot serves a binding or entry for. */
      held: ReadonlySet<string>,
   ): Map<string, RefusingTable> {
      const out = new Map<
         string,
         {
            sourceName: string;
            sourceIDs: string[];
            built: boolean;
            withdrawn?: boolean;
         }
      >();
      // What the bound manifest names, before the bind left anything out:
      // a table withdrawn for drift or an incompatibility was built.
      const named = this.databaseEntries ?? {};
      for (const [sourceID, source] of Object.entries(
         this.plan.servingPlan()?.sources ?? {},
      )) {
         // The fallback its declaration gives it, which alone decides: a
         // declared `refuse` holds while the table is withdrawn, when no
         // binding is left to carry it.
         if (source.extract || !refusesPastBound(source.freshness?.fallback)) {
            continue;
         }
         const at = out.get(source.sourceEntityId);
         if (at) at.sourceIDs.push(sourceID);
         else {
            out.set(source.sourceEntityId, {
               sourceName: source.name,
               sourceIDs: [sourceID],
               built: Object.hasOwn(named, source.sourceEntityId),
               // Built, and left out of the snapshot by the bind.
               ...(Object.hasOwn(named, source.sourceEntityId) &&
               !held.has(source.sourceEntityId)
                  ? { withdrawn: true }
                  : {}),
            });
         }
      }
      // A refused source declared `refuse` whose address could not be
      // computed (`address_unresolved`) or whose upstream was not read
      // (`upstream_unread`) has no table and no address: it is held under
      // its own handle, unbuilt, so a query that reaches it is refused,
      // never answered live (docs/addressing-design.md §4.1). An extract's
      // refusal is the extract binder's.
      const planned = this.plan.servingPlan()?.sources ?? {};
      for (const [sourceID, refused] of Object.entries(
         this.plan.servingPlan()?.refusedSources ?? {},
      )) {
         if (Object.hasOwn(planned, sourceID) || !heldRefused(refused)) {
            continue;
         }
         out.set(unaddressedHandle(sourceID), {
            sourceName: refused.name,
            sourceIDs: [sourceID],
            built: false,
         });
      }
      return out;
   }

   /**
    * Each served table's column contract, by content address, from its
    * entry. Every one served has one (a table without is never bound).
    */
   private servedContracts(
      bindings: readonly Binding[],
      entries: Readonly<FreshnessManifest>,
      /** The entries the bindings were made from, for a table `entries` leaves out. */
      bound: Readonly<FreshnessManifest>,
   ): Map<string, ColumnContract> {
      const out = new Map<string, ColumnContract>();
      const keep = (id: string, raw: unknown) => {
         if (out.has(id)) return;
         const contract = parseContract(raw);
         if (contract) out.set(id, contract);
      };
      for (const b of bindings) {
         keep(
            b.virtualHandle,
            (entries[b.virtualHandle] ?? bound[b.virtualHandle])?.contract,
         );
      }
      for (const [id, entry] of Object.entries(entries))
         keep(id, entry.contract);
      return out;
   }

   /**
    * The tables the plan marks `asOfBuild`, by content address, for the
    * database manifest entries; and whether a binding reads one (one of its
    * sources, or its content address, is one). Read admission answers an
    * access decision over such a table live.
    */
   private asOfBuildTables(): {
      addresses: ReadonlySet<string>;
      binding: (b: Binding) => boolean;
   } {
      const ids = new Set(Object.keys(this.plan.asOfBuild));
      if (ids.size === 0) return { addresses: new Set(), binding: () => false };
      // The plan the bindings and `asOfBuild` are read from: after a failed
      // refresh the current plan is gone, and the last good one still serves.
      const sources = this.plan.servingPlan()?.sources ?? {};
      const addresses = new Set(
         [...ids].flatMap((id) => {
            const address = sources[id]?.sourceEntityId;
            return address ? [address] : [];
         }),
      );
      return {
         addresses,
         binding: (b) =>
            addresses.has(b.virtualHandle) ||
            (b.sourceIDs ?? []).some((id) => ids.has(id)),
      };
   }

   /**
    * The tables queries are served from now, by content address: what a
    * manifest bind whose read of one fails transiently keeps serving
    * (`refuseTransientlyUnread`).
    */
   servedTableIds(): ReadonlySet<string> {
      return new Set(
         this.servedSnapshot().bindings.map((b) => b.virtualHandle),
      );
   }

   /**
    * The key of the manifest the last manifest bind bound
    * ({@link recordManifestBound}), while it is still bound.
    */
   boundManifestKey(): string | undefined {
      return this.manifestBindingStatus === "bound"
         ? this.lastManifestBind?.key
         : undefined;
   }

   /**
    * Record that `uri`'s manifest is bound (see the facade's
    * `markManifestBound`), with the entries it holds that its split left out
    * of the database tier before any bind saw them (`held`, by address, with
    * why: `no_table_name`, `unusable_name`, `storage_destination`).
    */
   markManifestBound(
      uri: string,
      digest?: string,
      held?: ReadonlyMap<string, string>,
   ): void {
      this.boundManifestUri = uri;
      this.boundManifestDigest = digest ?? null;
      this.manifestBindingStatus = "bound";
      this.manifestHeld = held ?? new Map();
   }

   /**
    * The entries the bound manifest holds that its split left out of the
    * database tier ({@link markManifestBound}), by address, with why.
    */
   manifestHeldEntries(): ReadonlyMap<string, string> {
      return this.manifestHeld;
   }

   /**
    * Record that no manifest is bound and the package serves live: a cleared
    * `manifestLocation` with nothing taking its place. The status otherwise
    * keeps naming a manifest that bound nothing (an empty one) or did not
    * bind (a failed fetch). Binds nothing; a caller with tables bound drops
    * them too.
    */
   markServingLive(): void {
      this.boundManifestUri = null;
      this.boundManifestDigest = null;
      this.manifestHeld = new Map();
      this.manifestBindingStatus = "unbound";
      this.stateGeneration++;
   }

   /**
    * Record that what is bound came from this server's own store, which no
    * manifest names: the status keeps its `bound`, but no longer names a
    * manifest a bind before it recorded (one refused, say).
    */
   markStoreBound(): void {
      this.boundManifestUri = null;
      this.boundManifestDigest = null;
      this.stateGeneration++;
   }

   /**
    * Mark that a configured `manifestLocation` could not be fetched/bound, so
    * the package is serving live despite intending to be materialized-routed.
    */
   markManifestBindFailed(): void {
      this.manifestBindingStatus = "bind_failed";
      this.stateGeneration++;
   }

   /**
    * Record that the manifest `key` names (its location and what it holds,
    * `Environment.bindManifest`'s) just bound, over the bound state, models
    * and plan as they stand now.
    */
   recordManifestBound(key: string): void {
      this.lastManifestBind = {
         key,
         generation: this.stateGeneration,
         models: this.owner.models(),
         buildPlan: this.plan.buildPlan,
      };
   }

   /**
    * Whether binding the manifest `key` names again would change nothing, so
    * a rebind may skip its reads and its commit: it is the manifest the last
    * manifest bind bound, it is still bound, and since then nothing else
    * moved what is bound or served (no commit, no publish, no mark), the
    * models were not replaced, the plan not derived again, and no table the
    * bind read is unread or awaiting its retry. Each of those makes a
    * rebind a full one.
    */
   manifestRebindUnchanged(key: string): boolean {
      const last = this.lastManifestBind;
      return (
         last !== undefined &&
         last.key === key &&
         last.generation === this.stateGeneration &&
         last.models === this.owner.models() &&
         last.buildPlan === this.plan.buildPlan &&
         this.manifestBindingStatus === "bound" &&
         this.committing === undefined &&
         this.readFailed.size === 0 &&
         !this.hasUnreadDatabaseTables()
      );
   }

   /**
    * Bind a manifest, either half or both, as one commit: every model's
    * served copy is compiled over the new tables before they are swapped in,
    * and the models read the tables from before the bind until then. A
    * query already routing keeps the snapshot it pinned.
    *
    * - `database`: the database entries, filtered POSITIVELY against the
    *   database eligibility (a miss is dropped, not fatal) and quoted for
    *   their dialects; an empty map reverts that tier to live. With
    *   `databaseAsGiven`, recorded as given: a reload that recompiled every
    *   model against them, which relies on the per-query `#(authorize)`
    *   graft, not on this filter.
    * - `extracts`: the entries in a storage destination. An extract's
    *   generations are bound; any other is a table this server does not
    *   serve, so its source answers live ({@link declineStorageTables}).
    */
   async bindCompiled(update: BindUpdate) {
      // Which connections may share a digest, read before the bind holds an
      // entry to them (connectionGuard); unread, every one may.
      await digestSharedConnections(this.owner.malloyConfig?.());
      await this.commit(
         () => this.applyBind(update),
         update.models,
         update.staged,
      );
      this.afterBind(update);
   }

   /**
    * Make `change` to the bound state and publish it as one commit: every
    * model's served copy compiles over the new snapshot while the models go
    * on reading the one from before (`servedSnapshot`), then the two swap.
    */
   private commit(
      change: () => void,
      models?: "installed",
      staged?: StagedModels,
   ): Promise<void> {
      // One commit at a time: a second, started while the first's served
      // copies compile, would snapshot the first's new state, skip its own
      // compile, and clear `committing` before the first's copies exist.
      const run = this.commitChain.then(() =>
         this.commitNow(change, models, staged),
      );
      this.commitChain = run.catch(() => undefined);
      return run;
   }

   /**
    * One commit, both tiers or neither: `change` moves the bound state,
    * every model's served copy compiles over the result (the staged models',
    * when a reload stages them), and only then does the new state, with
    * those models, become what readers see. A commit that fails at any step
    * puts the bound state back as it was and installs nothing, so a reader
    * sees the state from before it, never part of it.
    */
   private async commitNow(
      change: () => void,
      models?: "installed",
      staged?: StagedModels,
   ) {
      const before = this.snapshot();
      const saved = this.boundState();
      this.committingFacts = {
         databaseEntries: this.databaseEntries,
         contractVerdicts: this.contractVerdicts(),
         bindingState: this.currentBindingState(),
      };
      this.committing = before;
      this.stateGeneration++;
      const target = () =>
         staged ? staged.models.values() : this.owner.models().values();
      let installed = false;
      try {
         change();
         const next = this.snapshot();
         // How each model's sources compare strings, read again on every
         // commit that serves a table, and for models a reload just
         // installed: read admission looks it up per query. Started, never
         // awaited: a warehouse catalog read must not hold a commit (or a
         // reload), and a query waits for a read still running only as long
         // as `stringCapabilitiesOf` bounds it.
         if (
            models ||
            staged ||
            next.bindings.length > 0 ||
            Object.keys(next.entries).length > 0
         ) {
            const loaded = [...target()];
            for (const model of loaded) {
               model.setStringCapabilityReader(readStringCapabilitiesLogged);
               model.setScopeFactsRecorder(recordScopeFacts);
            }
            void outsideQueryPin(() => this.readCapabilities(loaded));
         }
         if (next.bindings !== this.publishedBindings || models || staged) {
            this.publishedBindings = next.bindings;
            await Promise.all(
               [...target()].map(async (model) => {
                  this.setServedCopyContextOn(model);
                  await model.prepareServedCopyOver(next);
               }),
            );
         } else {
            // The same tables: each copy is compiled already, unless
            // something dropped it since (an invalidation), which this
            // commit compiles again as any other would.
            await Promise.all(
               [...target()]
                  .filter((model) => model.servedCopyStale())
                  .map((model) => model.prepareServedCopyOver(next)),
            );
         }
         // What each source's gates and row scope read, over this commit's
         // tables: a commit that changes only the manifest entries (a
         // database table) is a new snapshot too.
         if (next.bindings.length > 0 || Object.keys(next.entries).length > 0) {
            for (const model of target()) {
               await model.recordScopeFactsOver(next);
            }
         }
         // The swap: the staged models go in with the state they compiled
         // over, in the same synchronous step that ends the commit.
         if (staged) {
            installed = true;
            staged.install();
         }
      } catch (error) {
         if (!installed) this.restoreBoundState(saved);
         throw error;
      } finally {
         this.committing = undefined;
         this.committingFacts = undefined;
         this.scheduleLapse();
      }
   }

   /** The bound state a commit may change ({@link commitNow}). */
   private boundState(): BoundState {
      return {
         databaseEntries: this.databaseEntries,
         buildManifestEntries: this.buildManifestEntries,
         manifestEntryCount: this.manifestEntryCount,
         manifestBindingStatus: this.manifestBindingStatus,
         boundManifestUri: this.boundManifestUri,
         boundManifestDigest: this.boundManifestDigest,
         observedColumns: this.observedColumns,
         readFailed: this.readFailed,
         extractEntries: this.extractEntries,
         publishedBindings: this.publishedBindings,
         unreadRetry: this.unreadRetry !== undefined,
         declinedDatabase: this.declinedDatabase,
         givenDatabase: this.givenDatabaseEntries,
      };
   }

   /**
    * Put back the bound state a failed commit changed. A served copy it
    * compiled over the state it did not commit is a cache, never read as
    * served: a query compiles its own over what it pins, and the copy no
    * longer matches the published bindings, so the next commit compiles it
    * again (`servedCopyStale`). Synchronous: it waits on no compile, so the
    * commit after it is not held.
    */
   private restoreBoundState(saved: BoundState): void {
      this.databaseEntries = saved.databaseEntries;
      this.buildManifestEntries = saved.buildManifestEntries;
      this.manifestEntryCount = saved.manifestEntryCount;
      this.manifestBindingStatus = saved.manifestBindingStatus;
      this.boundManifestUri = saved.boundManifestUri;
      this.boundManifestDigest = saved.boundManifestDigest;
      this.observedColumns = saved.observedColumns;
      this.readFailed = saved.readFailed;
      this.extractEntries = saved.extractEntries;
      this.publishedBindings = saved.publishedBindings;
      this.declinedDatabase = saved.declinedDatabase;
      this.givenDatabaseEntries = saved.givenDatabase;
      this.stateGeneration++;
      if (saved.unreadRetry && !this.unreadRetry) this.scheduleUnreadRetry(1);
   }

   /**
    * Arm the commit at the next instant a bound table stops being read (it
    * passes its freshness bound, `domain/freshness.ts` `expiresAt`): the
    * bindings a query pins change then with no bind, so each model's served
    * copy, its problems and its scope facts are compiled over the tables
    * read from that edge, as a bind's commit compiles them. Re-armed after
    * every commit; one timer per package, never holding the process open.
    */
   private scheduleLapse(): void {
      if (this.lapseTimer) clearTimeout(this.lapseTimer);
      this.lapseTimer = undefined;
      if (this.disposed) return;
      const now = Date.now();
      let edge: number | undefined;
      const snapshot = this.snapshot();
      const facts = [
         ...snapshot.bindings.map((b) => ({
            dataAsOf: b.freshAsOf,
            freshnessWindowSeconds: b.freshnessWindowSeconds,
            freshnessMaxSeconds: b.freshnessMaxSeconds,
         })),
         // The database entries a rollup, view or query leg reads.
         ...Object.values(snapshot.entries),
      ];
      for (const f of facts) {
         const at = expiresAt(f);
         if (
            at !== undefined &&
            at > now &&
            (edge === undefined || at < edge)
         ) {
            edge = at;
         }
      }
      if (edge === undefined) return;
      // setTimeout's longest delay; a later edge re-arms when this fires.
      const delay = Math.min(edge - now, 2_147_483_647);
      // Armed by a commit, which may run inside a query: the lapse's commit
      // reads the generations bound when it fires.
      const timer = setTimeout(
         () =>
            outsideQueryPin(() => {
               this.lapseTimer = undefined;
               const run = this.commitChain.then(() => this.commitLapse());
               this.commitChain = run.catch(() => undefined);
            }),
         delay,
      );
      (timer as { unref?: () => void }).unref?.();
      this.lapseTimer = timer;
   }

   /** The commit {@link scheduleLapse} arms: every model compiled over the tables read now. */
   private async commitLapse(): Promise<void> {
      if (this.disposed) return;
      try {
         await this.inCapabilityRound((round) =>
            Promise.all(
               [...this.owner.models().values()].map((model) =>
                  model.prepareServedCopy(round),
               ),
            ),
         );
         recordRebind("lapse", "success");
      } catch (err) {
         recordRebind("lapse", "failed");
         throw err;
      } finally {
         this.scheduleLapse();
      }
   }

   /**
    * `entries`, each given the key checks its contract records
    * (`keyUniquenessOfContract`): the rollup and source checks, and a pair
    * table's leaf checks, named through the current plan's pair paths, all
    * under the primary keys the models declare now. The contract is the one
    * store of key verdicts, for a table this server built and one a host
    * built alike; a verdict an entry brings any other way is dropped. Read
    * again on every bind and every change of the models, never kept: a
    * primary key the models moved finds no check recorded under it, and its
    * joins to rollups and through pair tables answer live.
    */
   private withRecordedKeyChecks<
      E extends { contract?: unknown; keyUniqueness?: unknown },
   >(entries: Readonly<Record<string, E>>): Readonly<Record<string, E>> {
      let sources: KeyedSource[] | undefined;
      let leaves:
         | ReadonlyMap<string, ReturnType<typeof pairLeavesOf>>
         | undefined;
      let out: Record<string, E> | undefined;
      for (const [id, entry] of Object.entries(entries)) {
         let keyUniqueness;
         if (entry.contract !== undefined) {
            sources ??= this.keyedSources();
            leaves ??= this.pairLeavesByAddress();
            keyUniqueness = keyUniquenessOfContract(
               entry.contract,
               sources,
               leaves.get(id),
            );
         }
         if (!keyUniqueness && entry.keyUniqueness === undefined) continue;
         out ??= { ...entries };
         if (keyUniqueness) {
            out[id] = { ...entry, keyUniqueness };
         } else {
            const { keyUniqueness: _stale, ...rest } = entry;
            out[id] = rest as E;
         }
      }
      return out ?? entries;
   }

   /** Each pair table's leaves in the current plan ({@link pairLeavesOf}), by the table's content address. */
   private pairLeavesByAddress(): Map<string, ReturnType<typeof pairLeavesOf>> {
      const out = new Map<string, ReturnType<typeof pairLeavesOf>>();
      const plans = this.plan.materializePlans;
      for (const [sourceID, source] of Object.entries(
         this.plan.buildPlan?.sources ?? {},
      )) {
         const plan = plans[sourceID];
         const leaves = plan ? pairLeavesOf(plan) : [];
         if (leaves.length > 0) out.set(source.sourceEntityId, leaves);
      }
      return out;
   }

   /** Every source the models declare with a primary key, as a contract's key checks name it. */
   private keyedSources(): KeyedSource[] {
      const packagePath = this.owner.packagePath();
      const bySourceID = new Map<string, KeyedSource>();
      for (const model of this.owner.models().values()) {
         // An empty or markdown-only notebook has no model definition.
         const contents: Record<string, unknown> =
            model.getModelDef()?.contents ?? {};
         for (const def of Object.values(contents)) {
            const { sourceID, primaryKey } = def as {
               sourceID?: unknown;
               primaryKey?: unknown;
            };
            if (
               typeof sourceID !== "string" ||
               typeof primaryKey !== "string" ||
               bySourceID.has(sourceID)
            ) {
               continue;
            }
            bySourceID.set(sourceID, {
               sourceID,
               relativeID: packageRelativeSourceID(packagePath, sourceID),
               primaryKey,
            });
         }
      }
      return [...bySourceID.values()];
   }

   /**
    * Deprecated in 0.28.0, refusal planned for 0.31.0: a bound stored entry
    * a build wrote (it names `builtAt` or `builtAddress`) that names no
    * generation, written before stored generations. Still read, as a build
    * of its own; counted per entry per bind
    * (`stored_entry_without_generation`) and logged once per lineage (the
    * package's files and the entry's address). An entry that names only
    * its table, as a post-build load binds it, is not one.
    */
   private noteEntriesWithoutGeneration(entries: FreshnessManifest): void {
      for (const [address, entry] of Object.entries(entries)) {
         if (entry.generation !== undefined) continue;
         if (entry.builtAt === undefined && entry.builtAddress === undefined) {
            continue;
         }
         noteDeprecated("stored_entry_without_generation", {
            lineage: [this.owner.packagePath(), address],
            fields: { packageName: this.owner.packageName(), address },
         });
      }
   }

   /** {@link bindCompiled}'s change of the bound state, before any publish. */
   private applyBind(update: BindUpdate) {
      this.stateGeneration++;
      if (update.database) {
         // Every bind, a host's (as given) included.
         this.noteEntriesWithoutGeneration(update.database);
         const database = this.withRecordedKeyChecks(update.database);
         this.givenDatabaseEntries = update.database;
         this.admittedDuringEdit = this.plan.unboundAddresses.size > 0;
         if (update.databaseAsGiven) this.declinedDatabase = new Map();
         this.adoptDatabase(
            update.databaseAsGiven ? database : this.admitDatabase(database),
         );
         this.observedColumns = update.observed;
         this.cancelUnreadRetry();
         // A table a query's read failed on that this bind read without the
         // session broker turning it away is judged by that read: no longer
         // withdrawn. One turned away stays withdrawn for the unread retry.
         const read = update.observed;
         if (read && this.readFailed.size > 0) {
            const judged = [...this.readFailed].filter((h) => {
               const o = read.get(h);
               return o !== undefined && !("unread" in o && o.brokerRefused);
            });
            if (judged.length > 0) {
               this.readFailed = new Set(
                  [...this.readFailed].filter((h) => !judged.includes(h)),
               );
            }
         }
      }
      if (update.extracts) {
         this.extractEntries = this.declineStorageTables(update.extracts);
         // An extract generation needs no served copy compiled over it: a
         // query pinned while an extract-only commit compiles reads the
         // generations bound now. A commit that moves the database tier
         // too keeps both from before until it swaps, so no query reads
         // one tier's new tables beside the other's old ones.
         if (this.committing && !update.database && !update.staged) {
            this.committing = withExtracts(
               this.committing,
               Object.values(this.extractEntries),
            );
         }
      }
   }

   /** {@link bindCompiled}'s logs and retries, once the bound state is published. */
   private afterBind(update: BindUpdate) {
      if (update.database && update.observed) {
         this.logObservedOutcome();
         this.scheduleUnreadRetry(1);
      }
   }

   /**
    * Whether the bound database tables include one the bind could not read
    * (it answers live): a poll that finds the manifest unchanged binds again
    * rather than skip, so the table is read once it can be. A bind still
    * committing counts as unread: its tables are not yet the ones read.
    */
   hasUnreadDatabaseTables(): boolean {
      return this.committing !== undefined || this.knownUnread().length > 0;
   }

   /**
    * The unread tables this package reads: an entry whose address its plan
    * or a served binding names. A manifest entry for a table no source here
    * reads (another definition's) is neither warned of nor rebound for.
    */
   private knownUnread(): UnreadTable[] {
      this.snapshot();
      // The bindings before the observation leaves the unread ones out.
      const known = new Set<string>(
         this.databaseServeBindings(this.databaseEntries ?? {}).map(
            (b) => b.virtualHandle,
         ),
      );
      for (const source of Object.values(
         (this.plan.servingPlan() ?? this.plan.buildPlan)?.sources ?? {},
      )) {
         if (source.sourceEntityId) known.add(source.sourceEntityId);
      }
      return this.observedOutcome.unread.filter((u) =>
         known.has(u.sourceEntityId),
      );
   }

   /**
    * The package is released: cancel the unread tables' retry, and schedule
    * none after it, so no timer outlives its package.
    */
   dispose(): void {
      this.disposed = true;
      for (const round of this.capabilityRounds) round.stop();
      this.capabilityRounds.clear();
      if (this.lapseTimer) clearTimeout(this.lapseTimer);
      this.lapseTimer = undefined;
      this.cancelUnreadRetry();
   }

   /**
    * Whether to arm retry `attempt` of a tier's unread tables, counting it
    * (`publisher_materialization_read_retry_total`): `recovered` when a
    * retry left nothing unread, `exhausted` (and a warning naming the
    * package) when the last try still left some, else `scheduled`.
    */
   private retryDue(
      tier: BuildTier,
      attempt: number,
      unread: number,
      /** Of `unread`, the tables kept bound on their contracts (`UnreadTable.kept`). */
      kept = 0,
      /** The unread tables, by sourceEntityId: what the warning names. */
      ids: readonly string[] = [],
   ): boolean {
      if (unread === 0) {
         if (attempt > 1) recordReadRetry(tier, "recovered");
         return false;
      }
      if (attempt > UNREAD_RETRY_ATTEMPTS) {
         this.giveUp(tier, UNREAD_RETRY_ATTEMPTS, unread, kept, ids);
         return false;
      }
      recordReadRetry(tier, "scheduled");
      return true;
   }

   /**
    * Give up reading `unread` tables again after `attempts` tries, counting
    * it (`exhausted`) and warning with the tables it names.
    */
   private giveUp(
      tier: BuildTier,
      attempts: number,
      unread: number,
      kept: number,
      ids: readonly string[],
   ): void {
      recordReadRetry(tier, "exhausted");
      logger.warn(
         kept === 0
            ? "Gave up reading bound tables again; they answer live until the next bind"
            : kept === unread
              ? "Gave up reading bound tables again; they keep serving on their column contracts until the next bind reads them"
              : "Gave up reading bound tables again; those not kept on their column contracts answer live until the next bind",
         {
            packageName: this.owner.packageName(),
            tier,
            attempts,
            tableCount: unread,
            ...(kept > 0 ? { keptCount: kept } : {}),
            ...(ids.length > 0
               ? {
                    tables: ids.slice(0, GAVE_UP_TABLES_LOGGED).map((id) => ({
                       sourceEntityId: id,
                       ...this.unreadFields(id),
                    })),
                 }
               : {}),
         },
      );
   }

   /**
    * Whether `sourceEntityId`'s last read failed for a reason of its own
    * that reading again would only repeat: the catalog query or the
    * connection failed, not on a transient database error, not turned away
    * by this server's session broker, and not a timeout.
    */
   private failsAgain(sourceEntityId: string): boolean {
      const o = this.observedColumns?.get(sourceEntityId);
      return (
         o !== undefined &&
         "unread" in o &&
         (o.unread === "catalog_query_failed" ||
            o.unread === "connection_failed") &&
         !o.transient &&
         !o.brokerRefused
      );
   }

   /** A retry's commit of what it read, counted as a rebind. */
   private async retryCommit(apply: () => void): Promise<void> {
      try {
         await this.commit(apply);
      } catch (err) {
         recordRebind("retry", "failed");
         throw err;
      }
      recordRebind("retry", "success");
   }

   private cancelUnreadRetry(): void {
      if (this.unreadRetry) clearTimeout(this.unreadRetry.timer);
      this.unreadRetry = undefined;
   }

   /**
    * Read again, with backoff, the tables this bind left unread (a read that
    * failed or timed out), so a transient failure does not keep a table live
    * until something else binds. Stops when every table is read, when a bind
    * replaces these entries, or after {@link UNREAD_RETRY_ATTEMPTS} tries,
    * except for a table whose read the session broker turned away, which is
    * read again at the longest backoff until a read completes.
    */
   private scheduleUnreadRetry(attempt: number): void {
      this.cancelUnreadRetry();
      if (this.disposed) return;
      const observed = this.observedColumns;
      const entries = this.databaseEntries;
      if (!observed || !entries) return;
      // Only tables a source here reads: another definition's never is.
      let unread = this.knownUnread()
         .map((u) => u.sourceEntityId)
         .filter((id) => {
            const o = observed.get(id);
            return (
               o !== undefined && "unread" in o && Object.hasOwn(entries, id)
            );
         });
      const keptIds = new Set(
         this.knownUnread()
            .filter((u) => u.kept)
            .map((u) => u.sourceEntityId),
      );
      // A read that failed for a reason of its own is read again once, then
      // given up: only a transient failure (and one the broker turned
      // away, below) takes every try. Counted per table, from the attempt
      // its read first failed so, not from the bind.
      if (attempt === 1) this.failingSince.clear();
      for (const id of unread) {
         if (!this.failsAgain(id)) this.failingSince.delete(id);
         else if (!this.failingSince.has(id)) {
            this.failingSince.set(id, attempt);
         }
      }
      const triesSince = (id: string) => {
         const since = this.failingSince.get(id);
         return since === undefined ? -1 : attempt - since;
      };
      const settled = unread.filter(
         (id) => triesSince(id) >= NON_TRANSIENT_RETRY_ATTEMPTS,
      );
      if (settled.length > 0) {
         const settledNow = settled.filter(
            (id) => triesSince(id) === NON_TRANSIENT_RETRY_ATTEMPTS,
         );
         if (settledNow.length > 0) {
            this.giveUp(
               "database",
               NON_TRANSIENT_RETRY_ATTEMPTS,
               settledNow.length,
               settledNow.filter((id) => keptIds.has(id)).length,
               settledNow,
            );
         }
         unread = unread.filter((id) => !settled.includes(id));
         if (unread.length === 0) return;
      }
      const kept = unread.filter((id) => keptIds.has(id)).length;
      // A read the session broker turned away said nothing of its table and
      // is never abandoned: past the retries, those alone are read again,
      // at the longest backoff, until a read completes or a bind replaces
      // them. Every other unread table gives up as before.
      const brokerIds = unread.filter((id) => {
         const o = observed.get(id);
         return o !== undefined && "unread" in o && o.brokerRefused === true;
      });
      let toRead = unread;
      if (attempt > UNREAD_RETRY_ATTEMPTS && brokerIds.length > 0) {
         if (
            attempt === UNREAD_RETRY_ATTEMPTS + 1 &&
            brokerIds.length < unread.length
         ) {
            this.retryDue(
               "database",
               attempt,
               unread.length - brokerIds.length,
               kept - brokerIds.filter((id) => keptIds.has(id)).length,
               unread.filter((id) => !brokerIds.includes(id)),
            );
         }
         recordReadRetry("database", "scheduled");
         toRead = brokerIds;
      } else if (
         !this.retryDue("database", attempt, unread.length, kept, unread)
      ) {
         return;
      }
      const delay = Math.min(
         UNREAD_RETRY_BASE_MS * 2 ** (attempt - 1),
         UNREAD_RETRY_MAX_MS,
      );
      const timer = setTimeout(
         () =>
            outsideQueryPin(
               () => void this.retryUnread(entries, observed, toRead, attempt),
            ),
         delay,
      );
      (timer as { unref?: () => void }).unref?.();
      this.unreadRetry = { timer, attempt, ids: new Set(toRead) };
   }

   private async retryUnread(
      entries: FreshnessManifest,
      observed: ReadonlyMap<string, ObservedColumns>,
      unread: string[],
      attempt: number,
   ): Promise<void> {
      const current = () =>
         !this.disposed &&
         this.databaseEntries === entries &&
         this.observedColumns === observed;
      if (!current()) return;
      const reread = await this.readDatabaseColumns(
         Object.fromEntries(unread.map((id) => [id, entries[id]])),
         "retry",
      );
      // A bind while the read ran replaced what it was reading for.
      if (!current()) return;
      const next = new Map(observed);
      for (const [id, o] of reread) next.set(id, o);
      // A table a query's read failed on, kept withdrawn while the broker
      // turned its re-read away, is judged by a read that completed.
      const judged = [...reread]
         .filter(([, o]) => !("unread" in o && o.brokerRefused))
         .map(([id]) => id);
      // Checked again inside the commit: a bind queued ahead of it replaces
      // the entries this read was for, and the read is then dropped.
      let applied = false;
      await this.retryCommit(() => {
         if (!current()) return;
         applied = true;
         this.observedColumns = next;
         if (judged.some((id) => this.readFailed.has(id))) {
            this.readFailed = new Set(
               [...this.readFailed].filter((h) => !judged.includes(h)),
            );
         }
      });
      if (!applied) return;
      // Only what this retry read: the rest was logged and counted already.
      this.logObservedOutcome(new Set(unread));
      this.scheduleUnreadRetry(attempt + 1);
   }

   /**
    * Read each database table's columns from its warehouse, for a bind of
    * `entries` ({@link bindCompiled}'s `observed`): one schema read per table, on
    * the connection its entry names (else its plan source's). A table whose
    * read fails is answered live at that bind, with a warning.
    */
   readDatabaseColumns(
      entries: FreshnessManifest,
      /** Who reads, for `publisher_materialization_table_read_total`. */
      trigger: TableReadTrigger = "bind",
   ): Promise<ReadonlyMap<string, ObservedColumns>> {
      return this.columns.readDatabase(entries, trigger);
   }

   /**
    * Hold each table a standalone run may carry (`prior`) to its contract
    * as it is now, as a bind would: one schema read per database table, on
    * its warehouse. An entry in a storage destination (an extract's
    * generation) is not held here. The bind last held them when it bound, so a table altered
    * since (an out-of-band `ALTER`, a column dropped and re-added) would
    * otherwise be carried, and a downstream built over it. Each that no
    * longer matches goes to the drift handler ({@link reportIncompatible}),
    * so {@link incompatibleTables} names it and the run rebuilds it in full.
    * A table with no contract is left to `rebuiltInFull`. The reads share
    * one budget ({@link CARRIED_READ_BUDGET_MS}) and stop at `signal`: a
    * table not read in time, or whose read failed, is never judged moved,
    * and is returned `unread` for the caller to decide (deriveHoldingCarried
    * reseeds an incremental one rather than advance it).
    */
   async holdCarriedToContracts(
      all: Readonly<Record<string, ManifestEntry>>,
      options: { budgetMs?: number; signal?: AbortSignal } = {},
   ): Promise<CarriedHold> {
      const prior = Object.fromEntries(
         Object.entries(all).filter(([, e]) => !entryDestination(e)),
      );
      if (Object.keys(prior).length === 0) {
         return { moved: new Set(), unread: new Set() };
      }
      const { tableNameManifest } = splitManifestEntries(
         { ...prior },
         `prior entries (package ${this.owner.packageName()})`,
         { quiet: true },
      );
      const observed = new Map<string, ObservedColumns>();
      // Each tier's read lands only while the budget lasts: one that ends
      // after it, or fails, leaves its tables unread, never judged moved.
      let open = true;
      const land = (read: Promise<ReadonlyMap<string, ObservedColumns>>) =>
         read.then(
            (found) => {
               if (open) for (const [id, o] of found) observed.set(id, o);
            },
            () => undefined,
         );
      const reads: Promise<void>[] = [];
      if (Object.keys(tableNameManifest).length > 0) {
         reads.push(land(this.readDatabaseColumns(tableNameManifest, "run")));
      }
      const { signal } = options;
      const budgetMs = options.budgetMs ?? CARRIED_READ_BUDGET_MS;
      let timer: ReturnType<typeof setTimeout> | undefined;
      let stop: (() => void) | undefined;
      const outcome = await Promise.race([
         Promise.all(reads).then(() => "read" as const),
         new Promise<"budget" | "aborted">((resolve) => {
            timer = setTimeout(() => resolve("budget"), budgetMs);
            (timer as { unref?: () => void }).unref?.();
            stop = () => resolve("aborted");
            if (signal?.aborted) stop();
            else signal?.addEventListener("abort", stop, { once: true });
         }),
      ]);
      open = false;
      clearTimeout(timer);
      if (stop) signal?.removeEventListener("abort", stop);
      if (outcome === "aborted") {
         return { moved: new Set(), unread: new Set(Object.keys(prior)) };
      }
      if (outcome === "budget") {
         logger.warn(
            "The read of the tables a run would carry ran past its budget; the run carries the tables it did not read, and each build still checks its upstreams",
            {
               packageName: this.owner.packageName(),
               budgetMs,
               tables: Object.keys(prior).length,
               unread: Object.keys(prior).filter((id) => !observed.has(id))
                  .length,
            },
         );
      }
      const found: string[] = [];
      const unread = new Set<string>();
      for (const [id, entry] of Object.entries(prior)) {
         const contract = parseContract(entry.contract);
         const read = observed.get(id);
         if (!contract) continue;
         if (!read || "unread" in read) {
            unread.add(id);
            continue;
         }
         const verdict = compatible(contract, read);
         if (verdict.ok) continue;
         found.push(id);
         recordIncompatibleDetected("run", verdict.code);
         logger.warn(
            "A table a run would carry no longer matches the column contract its build recorded, so the run rebuilds it in full",
            {
               packageName: this.owner.packageName(),
               sourceEntityId: id,
               reason: "incompatible",
               code: verdict.code,
               columns: verdict.columns,
            },
         );
      }
      if (found.length > 0) this.reportIncompatible(found);
      return { moved: new Set(found), unread };
   }

   /**
    * The tables a standalone run rebuilds in full rather than carry, by
    * address: each a bind found incompatible with its contract or a stored
    * read failed closed, and each a build found altered since its build
    * while `prior` (the entries the run would carry) still holds that
    * generation. The first run to read a build's report binds it to the
    * generation it would have carried.
    */
   incompatibleTables(
      prior?: Readonly<Record<string, ManifestEntry>>,
   ): ReadonlySet<string> {
      const out = new Set(
         [...this.contractVerdicts()]
            .filter(([, v]) => v.reason === "incompatible")
            .map(([id]) => id),
      );
      for (const [id, judged] of [...this.buildFound]) {
         const entry = prior?.[id];
         if (!prior) {
            out.add(id);
            continue;
         }
         const generation =
            entry &&
            JSON.stringify([entry.physicalTableName, buildIdentity(entry, id)]);
         if (generation === undefined) {
            this.buildFound.delete(id);
         } else if (judged === undefined || judged === generation) {
            this.buildFound.set(id, generation);
            out.add(id);
         } else {
            this.buildFound.delete(id);
         }
      }
      return out;
   }

   /**
    * The database entries the last bind was given and did not bind, by
    * address, with the reason code each was declined for (`refused`,
    * `address_moved`, `connection_mismatch`, `unquotable_name`,
    * `build_plan_unavailable`). A bind taken as given declines none: its
    * caller's quoting left them out ({@link givenDatabase}).
    */
   declinedDatabaseEntries(): ReadonlyMap<string, string> {
      return this.declinedDatabase;
   }

   /**
    * The database entries the last bind was given, by identity: a caller
    * that quoted them knows what its quoting left out.
    */
   givenDatabase(): FreshnessManifest | undefined {
      return this.givenDatabaseEntries;
   }

   /**
    * The bound tables the last bind kept whose columns read now as a
    * lossless widening of what their build recorded, reported as
    * `load-type-field-widened` beside the version's input findings.
    */
   widenedTables(): readonly WidenedTable[] {
      return this.observedOutcome.widened;
   }

   /**
    * The bound tables the bind held to their contracts and left out, by
    * address, with the generation judged: the `contract_missing` and
    * `incompatible` serve verdicts. Memoized on the snapshot, so the serve
    * verdicts' own memo keys on it.
    */
   contractVerdicts(): ReadonlyMap<string, ContractVerdict> {
      const snapshot = this.snapshot();
      if (this.contractVerdictsMemo?.snapshot === snapshot) {
         return this.contractVerdictsMemo.verdicts;
      }
      const tableOf = (id: string) => {
         const database = this.databaseEntries?.[id];
         return {
            physicalTableName: database?.tableName ?? "",
            generation: database?.generation,
            builtAt: database?.builtAt,
         };
      };
      const verdicts = new Map<string, ContractVerdict>();
      for (const id of this.observedOutcome.contractMissing) {
         const t = tableOf(id);
         verdicts.set(id, {
            reason: "contract_missing",
            physicalTableName: t.physicalTableName,
            ...(t.generation !== undefined ? { generation: t.generation } : {}),
            ...(t.builtAt ? { builtAt: t.builtAt } : {}),
         });
      }
      // A table whose upstream changed, or could not be read, since its
      // build keeps serving within its freshness bound (docs/inputs.md,
      // §5): no verdict takes it out.
      for (const i of this.observedOutcome.incompatible) {
         verdicts.set(i.sourceEntityId, {
            reason: "incompatible",
            physicalTableName: i.tableName,
            ...(i.generation !== undefined ? { generation: i.generation } : {}),
            ...(i.builtAt ? { builtAt: i.builtAt } : {}),
            incompatibility: { code: i.code, columns: i.columns },
         });
      }
      this.contractVerdictsMemo = { snapshot, verdicts };
      return verdicts;
   }

   /**
    * Log and count what the bind's column read found: tables with no
    * contract, tables that no longer match theirs, and tables it could not
    * read. `only`: the tables a retry read again, so a table is counted and
    * logged once per read of it.
    */
   private logObservedOutcome(only?: ReadonlySet<string>): void {
      const read = (id: string) => only === undefined || only.has(id);
      for (const id of this.observedOutcome.contractMissing) {
         if (!read(id)) continue;
         logger.warn(
            "A bound table's entry carries no column contract, so it is not served from; its sources answer live until a build rebuilds it in full",
            {
               packageName: this.owner.packageName(),
               sourceEntityId: id,
               reason: "contract_missing",
            },
         );
      }
      for (const table of this.observedOutcome.incompatible) {
         if (!read(table.sourceEntityId)) continue;
         recordIncompatibleDetected("bind", table.code);
         logger.warn(
            "A bound table no longer matches the column contract its build recorded, so it is not served from; its sources answer live until a build rebuilds it",
            {
               packageName: this.owner.packageName(),
               sourceEntityId: table.sourceEntityId,
               reason: "incompatible",
               code: table.code,
               columns: table.columns,
            },
         );
      }
      for (const miss of this.observedOutcome.unread) {
         if (!read(miss.sourceEntityId)) continue;
         logger.warn(
            miss.kept
               ? "This server had no free database session to read a bound table's column types at bind; it keeps serving on its column contract, and it is read again"
               : "Could not read a database table's column types at bind; its sources answer live, and it is read again",
            {
               packageName: this.owner.packageName(),
               sourceEntityId: miss.sourceEntityId,
               reason: miss.reason,
               ...this.unreadFields(miss.sourceEntityId),
            },
         );
      }
   }

   /**
    * What the bind's read of `sourceEntityId` said, for the log: the read's
    * own error, its connection's secrets redacted, and whether this
    * server's session broker turned it away.
    */
   private unreadFields(sourceEntityId: string): {
      detail?: string;
      brokerRefused?: true;
   } {
      const o = this.observedColumns?.get(sourceEntityId);
      if (!o || !("unread" in o)) return {};
      return {
         ...(o.detail !== undefined ? { detail: o.detail } : {}),
         ...(o.brokerRefused ? { brokerRefused: true as const } : {}),
      };
   }

   /** The database entries bound now, by identity: a bind replaces them wholesale. */
   boundDatabaseEntries(): FreshnessManifest | undefined {
      return this.databaseEntries;
   }

   /** The bound extract generations. */
   boundExtractEntries(): readonly ManifestEntry[] {
      return Object.values(this.extractEntries);
   }

   /**
    * Which build of each bound table is bound, by content address: its
    * table, its build (domain/generation.ts `buildIdentity`: the address its
    * generation counts at and the generation) and its `dataAsOf`, stored
    * table and extract alike. A bind that serves new data for an address
    * changes its identity, and one that binds the same tables again changes
    * none.
    *
    * What queries read now: while a commit compiles, the database entries
    * from before it ({@link servedDatabaseEntries}), and the extract
    * generations it binds, which a query reads at once. So a value read
    * keyed on an identity reads the data of that identity or newer, never
    * older.
    */
   boundDataIdentities(): ReadonlyMap<string, string> {
      const out = new Map<string, string>();
      const bound: [string, string, BuildCarrier & { dataAsOf?: string }][] = [
         ...Object.entries(this.servedDatabaseEntries() ?? {}).map(
            ([address, e]): [string, string, BuildCarrier] => [
               address,
               e.tableName,
               e,
            ],
         ),
         ...Object.entries(this.extractEntries).map(
            ([address, e]): [string, string, BuildCarrier] => [
               address,
               e.physicalTableName,
               e,
            ],
         ),
      ];
      for (const [address, table, e] of bound) {
         out.set(
            address,
            JSON.stringify([
               table,
               buildIdentity(e, address) ?? null,
               e.dataAsOf ?? null,
            ]),
         );
      }
      return out;
   }

   /**
    * Drop the passed key checks bound for these content addresses: a run is
    * about to write their tables, so what a check found over the rows before
    * no longer describes them. They are stripped from the entries' contracts
    * ({@link contractWithoutPassedKeys}), the one store every bind reads, so
    * no later bind before the run's own (a reload's, for one) reads them
    * back. A check that found its key repeated, or could not run, stays: it
    * only declines. The routing itself is kept; a join that needs a passed
    * check answers live until the run binds a new one.
    */
   forgetKeyUniqueness(sourceEntityIds: Iterable<string>): void {
      this.stateGeneration++;
      const ids = new Set(sourceEntityIds);
      const database =
         this.databaseEntries && withoutPassedKeysAt(this.databaseEntries, ids);
      if (database && database !== this.databaseEntries) {
         this.databaseEntries = this.withRecordedKeyChecks(database);
      }
      this.publish();
   }

   /** Store the database entries; an empty map reverts to live (unbound). */
   private adoptDatabase(entries: FreshnessManifest): void {
      const count = Object.keys(entries).length;
      this.databaseEntries = count > 0 ? entries : undefined;
      this.buildManifestEntries =
         count > 0 ? toTableNameManifest(entries) : undefined;
      this.manifestEntryCount = count;
      this.manifestBindingStatus = count > 0 ? "bound" : "unbound";
      if (count === 0) {
         this.boundManifestUri = null;
         this.boundManifestDigest = null;
      }
   }

   /** The database entries the plan admits, and those it declines with why. */
   private admissionOf(
      entries: FreshnessManifest,
   ): ReturnType<typeof bindDatabaseEntries> {
      const dialects = new Map<string, string>();
      const planned = Object.values(this.plan.buildPlan?.sources ?? {});
      for (const source of planned) {
         if (source.sourceEntityId && source.dialect) {
            dialects.set(source.sourceEntityId, source.dialect);
         }
      }
      return bindDatabaseEntries({
         entries,
         eligibility: this.plan.databaseSourceEligibility,
         dialects,
         connections: connectionsByAddress(planned),
         guard: this.connectionGuard(),
      });
   }

   /** The database entries the bind admits, logging and counting the rest. */
   private admitDatabase(entries: FreshnessManifest): FreshnessManifest {
      const eligibility = this.plan.databaseSourceEligibility;
      const admitted = this.admissionOf(entries);
      this.declinedDatabase = new Map(
         admitted.declined.map((d) => [d.sourceEntityId, d.reason]),
      );
      for (const _entry of Object.keys(admitted.entries)) recordSourceBound();
      for (const decline of admitted.declined) {
         recordSourceDeclined(decline.reason);
         this.logDecline(
            `database\u0000${decline.sourceEntityId}\u0000${decline.reason}`,
            "Refusing a database serve binding: the source is not eligible to be served from a materialized table",
            {
               packageName: this.owner.packageName(),
               sourceEntityId: decline.sourceEntityId,
               // The decline's code: its text can name a host's table.
               reason: decline.reason,
            },
         );
      }
      if (eligibility === undefined && admitted.declined.length > 0) {
         // The whole default tier just reverted to live, not one source.
         logger.warn(
            "Database serve bindings dropped package-wide: the build plan never computed, so no source could be examined for eligibility",
            {
               packageName: this.owner.packageName(),
               droppedCount: admitted.declined.length,
            },
         );
      }
      return admitted.entries;
   }

   /**
    * Log a declined binding: warned the first time under a plan, then at
    * debug, since a rebind of an unchanged manifest (a poll) declines the
    * same entries again. A new plan (a reload, a refresh) warns again, so a
    * decline that comes back after a fix is seen.
    */
   private logDecline(
      key: string,
      message: string,
      fields: Record<string, unknown>,
   ): void {
      const plan = this.plan.buildPlan;
      if (this.warnedDeclines.plan !== plan) {
         this.warnedDeclines = { plan, keys: new Set() };
      }
      if (this.warnedDeclines.keys.has(key)) {
         logger.debug(message, fields);
         return;
      }
      this.warnedDeclines.keys.add(key);
      logger.warn(message, fields);
   }

   /**
    * The extract generations among `entries`. Any other entry in a storage
    * destination is a table this server does not serve: its source answers
    * live, as for a table built from another definition, and is counted and
    * logged once per name under the plan it was judged by.
    */
   private declineStorageTables(
      entries: Record<string, ManifestEntry>,
   ): Record<string, ManifestEntry> {
      const extracts: Record<string, ManifestEntry> = {};
      for (const [id, entry] of Object.entries(entries)) {
         if (entry.extract !== undefined) {
            extracts[id] = entry;
            continue;
         }
         // A database entry is bound by the database map, not declined here.
         if (!entryDestination(entry)) continue;
         recordSourceDeclined("missing_table");
         this.logDecline(
            `storage\u0000${entry.sourceName ?? id}`,
            "Serving a source live: its stored table is in a storage destination, which only an extract is served from",
            {
               packageName: this.owner.packageName(),
               ...(this.owner.versionId() !== undefined
                  ? { versionId: this.owner.versionId() }
                  : {}),
               ...(entry.sourceName ? { sourceName: entry.sourceName } : {}),
               sourceEntityId: id,
            },
         );
      }
      return extracts;
   }

   /**
    * A declaration's compiled definition, from the package model that holds it
    * as a node of its own (the model that declares or imports it). A model
    * that reaches a source only through a join holds the join, not the
    * declaration, so its served copy finds the declaration here. One function
    * for the package's life: the served-copy context is compared by identity.
    */
   readonly declarationLookup = (sourceID: string): unknown => {
      for (const model of this.owner.models().values()) {
         const def = SourceMap.of(model.getModelDef()).node(sourceID)?.def;
         if (def) return def;
      }
      return undefined;
   };

   /**
    * The served copy's bindings for the database `#(materialize)` and v1
    * `#@ persist` tables the bound build manifest holds, admitted by the
    * database tier's positive eligibility, keyed by content address.
    */
   private databaseServeBindings(entries: FreshnessManifest): Binding[] {
      const sources = this.plan.servingPlan()?.sources ?? {};
      const eligible = this.plan.databaseSourceEligibility?.eligibleEntityIds;
      const viewBuilds = this.persistedViewBuildIDs();
      return deriveDatabaseServeBindings({
         entries,
         planSources: sources,
         materializePlans: this.plan.materializePlans,
         eligible: (sourceID) =>
            !!eligible?.has(sources[sourceID]?.sourceEntityId ?? ""),
         persistSchema: (sourceID) =>
            persistStoredColumnsOf(this.declarationLookup(sourceID)),
         notPersist: (sourceID) => viewBuilds.has(sourceID),
         guard: this.connectionGuard(),
      });
   }

   /**
    * What every bind holds an entry's connection to: the plan's withheld
    * keys, and the configured connections that may share a digest.
    */
   connectionGuard(): ConnectionGuard {
      return {
         withheld: this.plan.withheldKeys,
         // A spec's owner may hold no config: then none is known to share.
         digestShared: digestSharedConnectionsOf(this.owner.malloyConfig?.()),
      };
   }

   /** Every model's persisted views' generated build sources, by sourceID. */
   persistedViewBuildIDs(): Set<string> {
      const ids = new Set<string>();
      for (const model of this.owner.models().values()) {
         for (const b of model.persistedViewBuilds() ?? []) {
            ids.add(b.buildSourceID);
         }
      }
      return ids;
   }

   /**
    * Recompute the snapshot and, when its bindings changed (or for models a
    * reload just installed), hand every model its served copy's context and
    * have it compile its served copy over the snapshot once any commit in
    * flight is done, so a copy that does not compile is a package warning
    * before any query. Never throws.
    * Models read the snapshot itself per query, through their policy
    * (the facade's `wireServingResolvers`).
    */
   publish(models?: "installed"): void {
      const { bindings } = this.snapshot();
      if (bindings === this.publishedBindings && !models) return;
      this.stateGeneration++;
      this.publishedBindings = bindings;
      const targets = [...this.owner.models().values()];
      for (const model of targets) this.setServedCopyContextOn(model);
      // Behind any commit in flight, as a lapse is: run now, each copy and
      // its scope facts would be recorded over the snapshot from before that
      // commit's bind (`servedSnapshot`), and could land after the commit's.
      // Published from a query's drift report too: the copies compile over
      // the generations bound, never that query's pin.
      const run = this.commitChain.then(() =>
         outsideQueryPin(async () => {
            if (this.disposed) return;
            await this.inCapabilityRound((round) =>
               Promise.all(
                  targets.map((model) => model.prepareServedCopy(round)),
               ),
            );
         }),
      );
      this.commitChain = run.catch(() => undefined);
      this.scheduleLapse();
   }

   /**
    * Hand every loaded model the package directory, connections and plans its
    * served copy, rollup and persisted-view legs compile with, before any
    * binding exists. A database rollup is read through the build manifest,
    * which a bind sets without pushing bindings, so its leg needs this from
    * load.
    */
   pushServedCopyContextToModels(): void {
      for (const model of this.owner.models().values()) {
         this.setServedCopyContextOn(model);
      }
   }

   /**
    * Start reading how every loaded model's sources compare strings, to
    * record with each model's runtime: read admission only looks it up, and
    * waits a bounded time for a read still running, so a query over a table
    * bound later never judges it unread. Load does not wait for it (a warehouse catalog
    * read must not hold a load). Every commit that serves a table reads it
    * again. Never throws.
    */
   async recordStringCapabilitiesAtLoad(): Promise<void> {
      await this.readCapabilities([...this.owner.models().values()]);
   }

   /**
    * Read every model's string capabilities in one round, so the models
    * share each connection's session and a statement two of them send
    * reaches the database once. Never throws.
    */
   private async readCapabilities(models: readonly Model[]): Promise<void> {
      await this.inCapabilityRound((round) =>
         Promise.all(
            models.map((model) => model.refreshStringCapabilities(round)),
         ),
      );
   }

   /**
    * Run `reads` in one {@link CapabilityReadRound}, stopped if the package
    * is released first, and log what failed in it.
    */
   private async inCapabilityRound(
      reads: (round: CapabilityReadRound) => Promise<unknown>,
   ): Promise<void> {
      if (this.disposed) return;
      const round = new CapabilityReadRound();
      this.capabilityRounds.add(round);
      try {
         await reads(round);
      } finally {
         this.capabilityRounds.delete(round);
         for (const failures of round.end()) {
            logger.warn(
               "Could not read how some sources compare strings; comparisons over them answer live",
               { packageName: this.owner.packageName(), ...failures },
            );
         }
      }
   }

   private setServedCopyContextOn(model: Model): void {
      model.setStringCapabilityReader(readStringCapabilitiesLogged);
      model.setScopeFactsRecorder(recordScopeFacts);
      model.setServedCopyContext(
         this.owner.packagePath(),
         this.owner.malloyConfig(),
         this.plan.materializePlans,
         this.declarationLookup,
      );
   }

   /**
    * The `lateRows` the bound database entries report, by content address: what the warning names, and what an
    * incremental delta carries until a rebuild.
    */
   boundLateRows(): ReadonlyMap<string, LateRows> {
      const bound = new Map<string, LateRows>();
      for (const [id, entry] of Object.entries(this.databaseEntries ?? {})) {
         if (entry.lateRows) bound.set(id, entry.lateRows);
      }
      return bound;
   }

   /** See host.ts, `boundMergeKeysNotUnique`. */
   boundMergeKeysNotUnique(): ReadonlyMap<string, MergeKeyNotUnique> {
      const bound = new Map<string, MergeKeyNotUnique>();
      for (const [id, entry] of Object.entries(this.databaseEntries ?? {})) {
         if (entry.mergeKeyNotUnique) bound.set(id, entry.mergeKeyNotUnique);
      }
      return bound;
   }

   /** See incremental_upstream.ts, `boundParentReads`. */
   boundParentReads(): ReadonlyMap<string, readonly LedgerParent[]> {
      return boundParentReads([
         ...Object.entries(this.extractEntries),
         ...Object.entries(this.databaseEntries ?? {}),
      ]);
   }

   /** See host.ts, `boundIncrementalEntries`. */
   boundIncrementalEntries(): ReadonlyMap<string, BoundBuild> {
      return incrementalEntriesOf([
         ...Object.entries(this.extractEntries),
         ...Object.entries(this.databaseEntries ?? {}),
      ]);
   }

   /**
    * What a bound database table's source declares now, by its content
    * address: its build source's declared columns and connection, which the
    * bind holds the table's contract to (`declared_moved`).
    */
   private driftDeclaration(
      sourceEntityId: string,
   ): DriftDeclaration | undefined {
      const found = Object.entries(this.plan.buildPlan?.sources ?? {}).find(
         ([, s]) => s.sourceEntityId === sourceEntityId,
      );
      if (!found) return undefined;
      const [, source] = found;
      return {
         columns: source.columns ?? [],
         connectionName: source.connectionName,
      };
   }

   /**
    * A warning per bound table the bind could not read, while it is unread
    * (`database-table-unreadable`).
    */
   databaseTableUnreadWarnings(): ApiPackageWarning[] {
      // A table kept on its contract (its read turned away by the session
      // broker) still serves: no warning says it answers live.
      return warnings.databaseTableUnreadWarnings(
         this.knownUnread()
            .filter((u) => !u.kept)
            .map((u) => {
               const { detail } = this.unreadFields(u.sourceEntityId);
               return {
                  ...u,
                  ...tableNameOf(
                     this.databaseEntries?.[u.sourceEntityId]?.tableName,
                  ),
                  ...(detail !== undefined ? { detail } : {}),
               };
            }),
         this.plan.servingPlan() ?? this.plan.buildPlan,
         // Per table: one given up, or left to the broker's retries while
         // others gave up, has none pending.
         (id) => this.unreadRetry?.ids.has(id) === true,
      );
   }
}

/**
 * `entries`, each at one of `ids` without the key checks its contract
 * records as passed ({@link contractWithoutPassedKeys}); `entries` itself
 * when none had one.
 */
function withoutPassedKeysAt<E extends { contract?: unknown }>(
   entries: Readonly<Record<string, E>>,
   ids: ReadonlySet<string>,
): Readonly<Record<string, E>> {
   let out: Record<string, E> | undefined;
   for (const id of ids) {
      const entry = entries[id];
      if (entry?.contract === undefined) continue;
      const contract = contractWithoutPassedKeys(entry.contract);
      if (contract === entry.contract) continue;
      out ??= { ...entries };
      out[id] = { ...entry, contract };
   }
   return out ?? entries;
}

/**
 * The one warning a bind logs for each BigQuery catalog read that could not
 * prove how a model's strings compare: a query comparing them over a stored
 * table then declines it and answers live (`served_copy`, "a query that
 * reads a string under a collation"). Names where the read looked
 * (connection, project, location, dataset, table) and a bounded reason,
 * never a driver's text.
 */
function logStringCapabilityUnread(unread: CapabilityUnread): void {
   logger.warn(
      "BigQuery catalog read did not prove how a model's strings compare; a query comparing them over a stored table answers live",
      {
         connectionName: unread.connectionName,
         reason: unread.reason,
         ...(unread.project !== undefined ? { project: unread.project } : {}),
         ...(unread.location !== undefined
            ? { location: unread.location }
            : {}),
         ...(unread.dataset !== undefined ? { dataset: unread.dataset } : {}),
         ...(unread.table !== undefined ? { table: unread.table } : {}),
         ...(unread.tableType !== undefined
            ? { tableType: unread.tableType }
            : {}),
      },
   );
}

/**
 * The one line a bind logs for each BigQuery source whose string fields a
 * dry run could not all judge: a query that compares one it left unjudged
 * answers live. A failed dry run (a rate limit, a missing
 * `bigquery.jobs.create`) and a failed canary are warnings; the rest, which
 * a rebind reads the same, are info. Names the source and a bounded reason,
 * never a project.
 */
function logDryRunFallback(fallback: DryRunFallbackTold): void {
   const fields = {
      connectionName: fallback.connectionName,
      sourceName: fallback.sourceName,
      reason: fallback.reason,
   };
   const message =
      "BigQuery dry run could not judge every string field of a source; a query comparing one it did not judge answers live";
   if (
      fallback.reason === "dry_run_failed" ||
      fallback.reason === "canary_failed"
   ) {
      logger.warn(message, fields);
   } else {
      logger.info(message, fields);
   }
}

/** {@link refreshStringCapabilities}, logging each unproved BigQuery read. */
const readStringCapabilitiesLogged: typeof refreshStringCapabilities = (
   runtime,
   args,
) =>
   refreshStringCapabilities(runtime, {
      ...args,
      onUnread: logStringCapabilityUnread,
      onDryRunFallback: logDryRunFallback,
      host: HOST_COLLATIONS,
   });

/**
 * The handle a refused `refuse` source with no address is held under: no
 * stored address takes this form (an address is a hex digest).
 */
export function unaddressedHandle(sourceID: string): string {
   return `unaddressed:${sourceID}`;
}
