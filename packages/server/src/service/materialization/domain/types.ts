// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The build protocol's types: the wire shapes (generated from the OpenAPI
 * spec into `api.ts`), the Malloy-facing build manifest, and the
 * freshness-aware manifest entry the serve path binds, with the few pure
 * readers of an entry (a legacy failed entry, a bound table's schema).
 *
 * Imported across the module and by the store, which re-exports them from
 * `storage/DatabaseInterface.ts`.
 *
 * Pure.
 */

import { components } from "../../../api";
import type { TableRecord } from "./physical_table";
import type { TableCollations } from "./collation";

// Wire types for the build protocol.
export type MaterializationStatus =
   components["schemas"]["MaterializationStatus"];
export type BuildPlan = components["schemas"]["BuildPlan"];
export type BuildManifestResult = components["schemas"]["BuildManifest"];
export type ManifestEntry = components["schemas"]["ManifestEntry"];

export { entryDestination } from "./physical_table";

/**
 * What an incremental refresh's late-row check found below one delta's lower
 * bound (run/incremental_apply.ts, `countLateRows`): rows the source holds,
 * stamped in the window `[from, to)` directly below where the delta started
 * reading, that the stored table lacks. No delta reads below that bound, so
 * they stay missing until a rebuild or a `lookback=` that reaches them. The
 * manifest entry's `lateRows`; raised as a package warning
 * (`INCREMENTAL_LATE_ROWS_CODE`, domain/incremental.ts) while it is bound.
 */
export type LateRows = NonNullable<ManifestEntry["lateRows"]>;

/**
 * The manifest entry's `mergeKeyNotUnique`: the newest check of an
 * incremental source's `merge_key=` found a key repeated in its rows. A
 * delta or skip that does not check the key again carries it onto its entry;
 * raised as a package warning (`INCREMENTAL_MERGE_KEY_NOT_UNIQUE_CODE`,
 * domain/incremental.ts) while it is bound.
 */
export type MergeKeyNotUnique = NonNullable<ManifestEntry["mergeKeyNotUnique"]>;
export type BuildInstruction = components["schemas"]["BuildInstruction"];
export type ManifestReference = components["schemas"]["ManifestReference"];
/**
 * One incremental source's `covered_through` boundary as it travels on the
 * wire: reported on `ManifestEntry.ledger`, and returned verbatim in
 * `BuildInstructions.ledger` by a caller that owns the ledger.
 */
export type LedgerEntry = components["schemas"]["LedgerEntry"];

/**
 * A `buildInstructions.ledger` entry dropped at create: the table it named
 * and what was wrong with it. A malformed one's source seeds under
 * `ledger_entry_malformed`; a stale one's (measured under another definition
 * of its source, as after a publish or rollback) under `reasonCode`,
 * `lineage_changed`. An entry naming no string table cannot be attributed to
 * a source and is only logged.
 */
export interface MalformedLedgerEntry {
   physicalTableName: string;
   /**
    * The connection of the table whose source seeds, for a stale entry: a
    * table of the same name on another connection keeps its own reason.
    * Absent for a malformed entry, whose connection may be unreadable.
    */
   connectionName?: string;
   defect: string;
   /** Set for a stale entry; a malformed one seeds under `ledger_entry_malformed`. */
   reasonCode?: "lineage_changed" | "address_scheme_changed" | "table_renamed";
}

/** How a delta advances the serving table. */
export type IncrementalStrategy = "merge" | "range_replace";

/**
 * One source that failed to build, reported beside `entries` rather than inside
 * one.
 *
 * A failure carries the identifying fields it was instructed with, including the
 * `physicalTableName` it was HEADED for, so a table name here is not evidence a
 * table exists. Keeping these out of `entries` is what lets a consumer that
 * resolves an entry to a real table -- serve bindings, reuse decisions, seeds for
 * a downstream build -- do so without a per-entry check.
 */
export type SourceFailure = components["schemas"]["SourceFailure"];

/**
 * Every `SourceFailure.code` a run sets, snake_case (docs/materialization.md,
 * "Build failure codes"). An extract's failure is `extract_finding`, the
 * finding's own code in `extractFinding`.
 */
export const SOURCE_FAILURE_CODES = [
   "contract_capture_failed",
   "schema_incompatible",
   "definition_changed",
   "instruction_unresolved",
   "upstream_connection_unproven",
   "table_owned_elsewhere",
   "table_ownership_unverified",
   "incremental_merge_key_null",
   "cut_swap_unsettled",
   "fence_stale",
   "extract_finding",
   "source_refused",
] as const;

export type SourceFailureCode = (typeof SOURCE_FAILURE_CODES)[number];

/**
 * One persist source a run did not attempt because the eligibility gate refused
 * it. The same shape the build plan reports under `refusedSources`; auto-run
 * records its refusals in the run's `metadata.refusedSources`, keyed by sourceID
 * because a refused source may have no content address to key it by.
 */
export type RefusedSource = components["schemas"]["RefusedSource"];

/** Why a valid declaration is not built (`RefusedSource.reason`). */
export type RefusedReason = RefusedSource["reason"];

/**
 * Which build an entry is, as an incremental run reads it off a bound
 * entry: when it finished, its ledger, its generation, the address it was
 * built at, the upstream columns it recorded and its table's contract.
 */
export type BoundBuild = Pick<
   ManifestEntry,
   "builtAt" | "ledger" | "generation" | "builtAddress" | "upstreamSchemas"
> & { contract?: unknown };

/**
 * Malloy-facing build manifest: maps a sourceEntityId to the physical table backing
 * that persist source. This is the shape the Malloy runtime consumes when
 * (re)loading models so persist references resolve to materialized tables.
 * Distinct from {@link BuildManifestResult} (the wire build output, which also
 * carries caller bookkeeping like materializedTableId and rowCount).
 */
interface BuildManifestEntry {
   tableName: string;
}

export interface BuildManifest {
   entries: Record<string, BuildManifestEntry>;
   strict?: boolean;
}

/**
 * A bound manifest entry: the physical `tableName`, its `dataAsOf`, and,
 * once the snapshot stamps them from the table's declarations alone
 * (`domain/freshness.ts` `withDeclaredFreshness`), its window, fallback and
 * max. This is what the publisher retains at bind so the serve path can
 * re-evaluate `age vs window` per query (see {@link ../freshness}). A
 * `{ tableName }`-only value is structurally assignable here (the freshness
 * fields are optional), so callers that only know a table name — e.g. the
 * post-build auto-load — bind entries the snapshot then stamps.
 *
 *  - `dataAsOf`   the artifact's data-as-of instant (snapshot start); the age
 *                 anchor. `age = now - dataAsOf`. Absent ⇒ never stale. The
 *                 one freshness fact a wire entry gives.
 *  - `freshnessWindowSeconds`  the declared window. Absent ⇒ un-gated.
 *  - `freshnessFallback`       what the source answers past the bound
 *                              (`live`, `refuse`).
 */
export interface FreshnessAwareManifestEntry {
   tableName: string;
   /**
    * Set by the bind for a database table read by Malloy's build-manifest
    * substitution (a rollup, a persisted view or query) whose columns moved
    * since its build: the columns it holds now, on its connection, but those
    * the bind left out. Its leg reads it through a typed `virtual()` source
    * over them, each moved column read by the one stored-column read plan (a
    * faithful cast, or left out); Malloy's
    * substitution, which no cast reaches, is never used for it. Internal,
    * never on the wire.
    */
   heldRead?: HeldRead;
   /**
    * Set by the bind beside {@link heldRead}: the stored columns it left out
    * (gone, a type Malloy reads as no basic type, a timestamp that gained or
    * lost its zone off DuckDB, a big integer now a float). Each leg declines
    * only a query that reads one. Internal, never on the wire.
    */
   leftOutColumns?: string[];
   /**
    * Set when the snapshot is built: the plan stores this table as of its
    * build (`PackagePlan.asOfBuild`), so read admission declines an access
    * decision over it. A database persisted view's or query's table has no
    * serve binding to carry `Binding.asOfBuild`, only this entry. Internal,
    * never on the wire.
    */
   asOfBuild?: boolean;
   /**
    * The connection the physical table lives on, carried from the run
    * manifest so the bind step can quote `tableName` for that connection's
    * dialect (see bindDatabaseEntries). Absent on entries whose
    * producer didn't record it; those bind verbatim.
    */
   connectionName?: string;
   dataAsOf?: string;
   freshnessWindowSeconds?: number;
   freshnessFallback?: "live" | "refuse";
   /**
    * The table's declared `freshness.max`, in seconds, once a snapshot
    * stamps it (`domain/freshness.ts` `withDeclaredFreshness`).
    */
   freshnessMaxSeconds?: number;
   /**
    * The database table's columns as its build captured them (the wire
    * entry's `schema`), in DuckDB's spelling; absent for a table whose
    * build captured none. The served copy binds a v1 database
    * table with it (database_bindings.ts).
    */
   schema?: { name: string; type: string }[];
   /**
    * The database table's columns with their types as the warehouse's own
    * catalog names them (the wire entry's `nativeSchema`), which the served
    * copy casts a big-integer column to exactly.
    */
   nativeSchema?: { name: string; type: string }[];
   /**
    * The key checks the table's contract records, as a bind reads them
    * under the primary keys the models declare now (`keyUniquenessOfContract`):
    * a `#(rollup)` rollup's own key, and each checked source's primary key.
    * Internal, never on the wire: set only by a bind, off the contract.
    */
   keyUniqueness?: KeyUniqueness;
   /**
    * The wire entry's `lateRows`: what the run's late-row check found below
    * an incremental delta, raised as a package warning while it is bound.
    */
   lateRows?: LateRows;
   /**
    * The wire entry's `mergeKeyNotUnique`: the newest check of an incremental
    * source's `merge_key=` found a key repeated, raised as a package warning
    * while it is bound, on every replica that binds it.
    */
   mergeKeyNotUnique?: MergeKeyNotUnique;
   /**
    * The wire entry's `ledger` and `builtFrom`, as an incremental extension's
    * standalone refresh reads them: which build of its parent's table it last
    * read (run/incremental_upstream.ts, `boundParentReads`).
    */
   ledger?: ManifestEntry["ledger"];
   builtFrom?: ManifestEntry["builtFrom"];
   /**
    * The wire entry's `contract`, as the host stored it (read with
    * `parseContract`): a table with none is never served from.
    */
   contract?: unknown;
   /** The wire entry's `builtAt`: when the build that wrote the table finished. */
   builtAt?: string;
   /**
    * The wire entry's `generation`: the build that last wrote the table,
    * counted at its `builtAddress`. Absent on an entry written before
    * stored generations.
    */
   generation?: number;
   /**
    * The wire entry's `builtAddress`: the content address its table was
    * built at. A bind declines an entry whose `builtAddress` is not its key
    * (`address_moved`, serve/bind.ts `addressMoved`).
    */
   builtAddress?: string;
   /**
    * The wire entry's `builtTargetTag`, for a run that carries the entry:
    * nothing compares it.
    */
   builtTargetTag?: string;
   /**
    * The wire entry's `upstreamSchemas`, on an entry with a `ledger`: the
    * upstream types an incremental refresh compares when that ledger records
    * none (run/live_upstream_types.ts, `typesOfEntry`).
    */
   upstreamSchemas?: ManifestEntry["upstreamSchemas"];
}

/** See {@link FreshnessAwareManifestEntry.heldRead}. */
interface HeldRead {
   /** The connection the table is on: its build source's. */
   connectionName: string;
   /**
    * Each column it holds now, in DuckDB's spelling, with its native type;
    * `moved` for one whose type moved since the build (read as it is, a
    * lossless widening, or through a faithful cast).
    */
   columns: {
      name: string;
      type: string;
      nativeType?: string;
      moved?: true;
   }[];
}

/** See {@link FreshnessAwareManifestEntry.keyUniqueness}. */
export interface KeyUniqueness {
   /** The rollup's own key check: absent when it was not checked. */
   keyColumn?: string;
   unique?: boolean;
   /**
    * Each query source's primary key check the rollup's build ran, by the
    * source's sourceID: true when its key was held once per row and never
    * NULL. The join-to-rollup branch reads a join read as a join_many only for a
    * source known true here.
    */
   parentKeys?: Record<string, boolean>;
   /**
    * The primary key column each of {@link parentKeys} checked, by sourceID.
    * A check is read only while the source still declares that key: one with
    * no column recorded, or another, is unknown, and its joins answer live.
    */
   parentKeyColumns?: Record<string, string>;
   /**
    * The key check of each join_one the rollup's grain reads, over the joined
    * source, by `<join>.<keyColumn>` (`account.account_id`): true when no
    * non-NULL value repeats. A query that reads nothing through a join is
    * served only when its key is known true here.
    */
   grainJoinKeys?: Record<string, boolean>;
}

/**
 * One bound database table's columns as the bind read them from its
 * warehouse (DuckDB's spelling, as {@link FreshnessAwareManifestEntry.schema}),
 * or why they could not be read, in which case the table answers live.
 */
export type ObservedColumns = (
   | {
        /**
         * Each column, `type` absent for one whose warehouse type Malloy
         * reads as no basic type (a struct, an array): never a drift.
         */
        columns: {
           name: string;
           type?: string;
           /** Its type as the warehouse's catalog names it (`numeric(10,2)`). */
           nativeType?: string;
           /**
            * The catalog names a 128-bit integer, but the table is in DuckLake,
            * whose Parquet files hold the column as a DOUBLE: `type` and
            * `nativeType` say DOUBLE, what its values hold.
            */
           storedAsDouble?: true;
        }[];
        /** The connection's dialect the types were read on. */
        dialect?: string;
        /**
         * Its column collations, read beside its columns
         * (`readTableCollations`); absent on an engine whose collations are
         * not read.
         */
        collations?: TableCollations;
     }
   | {
        /** Why, as a fixed class: what a package warning may say. */
        unread: UnreadReason;
        /**
         * The driver's own message, its connection's secrets redacted: for
         * the log alone, never the API.
         */
        detail?: string;
        /**
         * The read failed on a transient database error (the database out
         * of sessions, a session lost, a connect refused or timed out:
         * `isTransientDatabaseError`).
         */
        transient?: true;
        /**
         * This server's own session broker turned the read away (no free
         * session within its wait: `sessionBrokerRefusal`), so it says
         * nothing of the table: a check that could not finish, never a
         * verdict. Internal, never on the API.
         */
        brokerRefused?: true;
        /**
         * Publisher refused the read's statement as a bad request
         * (`isRefusedRead`: an extract-bound connection's statement gate,
         * say), so reading again gets the same refusal: never retried.
         * Internal, never on the API.
         */
        refused?: true;
        /**
         * The database denied the login the catalog the read asks
         * (`isAccessDenied`); it may still read the table itself. Internal,
         * never on the API.
         */
        denied?: true;
     }
) & {
   /**
    * The path the package's model SQL names the table at, rendered for its
    * dialect, when that is not where it was built: a managed connection's
    * table read through the package's extract-bound view, on the storage
    * destination's session, at the destination's name for it
    * (`destinationTablePath`). The served copy reads it there.
    */
   servedAt?: string;
};

/**
 * Why a table's columns could not be read, at plan time (an upstream table's
 * reading) or at bind (a bound table): `components["schemas"]["UnreadReason"]`.
 */
export type UnreadReason = components["schemas"]["UnreadReason"];

/**
 * Whether `reason` is a failure to read the catalog, which a later read may
 * not repeat, rather than what the catalog holds (`not_found`, `ambiguous`,
 * `unparseable`), which is stable.
 */
export function isFailedRead(reason: UnreadReason): boolean {
   return (
      reason !== "not_found" &&
      reason !== "ambiguous" &&
      reason !== "unparseable"
   );
}

/** Full (unfiltered) manifest map keyed by sourceEntityId. */
export type FreshnessManifest = Record<string, FreshnessAwareManifestEntry>;

/**
 * How loading an auto-run's manifest into its package went
 * (`Environment.loadRunManifest`): the step that failed, when one did.
 */
export type RunManifestLoad =
   | { loaded: true }
   | {
        loaded: false;
        step: "reload" | "bind";
        error: string;
        /**
         * A host owns what the package or version serves, so none of the
         * run's tables are served and its `error` says so: no consequence
         * of the failed step is appended to it.
         */
        hostOwned?: true;
     };

/** The step of a run's manifest load that did not take. */
export type ManifestLoadStep = "reload" | "bind" | "timeout";

/** Why a table a run replaced is kept rather than reclaimed, and listed. */
export type KeptTableReason =
   | "author_name"
   | "destination_missing"
   | "may_be_served";

/**
 * A table an auto-run replaced and Publisher keeps, listed on the run record
 * (`metadata.keptTables`) and raised as a package warning
 * (`table-kept`) until the table is dropped or the name is
 * reused: one at an author's exact `name=` (`author_name`), which Publisher
 * never drops; one in a storage destination that is no longer configured
 * (`destination_missing`), which it cannot reach; or one at the name the
 * source is served under now, left in its old place by a move
 * (`may_be_served`), which may be the very table served.
 */
export interface KeptTable extends TableRecord {
   sourceEntityId: string;
   sourceName?: string;
   connectionName: string;
   storageDestinationName?: string;
   reason: KeptTableReason;
}

/** A run that can write nothing more. */
export const TERMINAL_RUN_STATUSES = [
   "MANIFEST_FILE_READY",
   "FAILED",
   "CANCELLED",
] as const satisfies readonly MaterializationStatus[];

/** The statuses a run holds its slot in: every status but the terminal ones. */
export const ACTIVE_RUN_STATUSES = [
   "PENDING",
   "MANIFEST_ROWS_READY",
] as const satisfies readonly MaterializationStatus[];

const TERMINAL: ReadonlySet<string> = new Set(TERMINAL_RUN_STATUSES);

/** Whether a run with `status` has not settled: it may still write. */
export function isActiveRun(status: string): boolean {
   return !TERMINAL.has(status);
}

/**
 * A build-plan source's `annotationFields`: each top-level key of its `#@`
 * route, a string, or a list of strings for a list-valued key
 * (`merge_key=["a","b"]`). The keys the control plane reads (`name`,
 * `refresh`) are always strings: a list written there is left out.
 */
export type AnnotationFields = Record<string, string | string[]> & {
   name?: string;
   refresh?: string;
};

/** The columns an {@link AnnotationFields} `merge_key` names, a string standing for one; undefined when it names none. */
export function mergeKeyColumns(
   value: string | string[] | undefined,
): string[] | undefined {
   const names = (typeof value === "string" ? [value] : (value ?? []))
      .map((n) => n.trim())
      .filter((n) => n.length > 0);
   return names.length > 0 ? names : undefined;
}

/**
 * A fetched build manifest, split by tier. An entry in a storage destination
 * (an extract's, which names its destination) lives on another connection and
 * is bound by the extract binder, so it must never enter the same-connection
 * `tableName` substitution.
 */
export interface FetchedManifest {
   /** Database entries: same-connection `tableName` substitution. */
   tableNameManifest: FreshnessManifest;
   /**
    * Entries in a storage destination by sourceEntityId, kept whole for the
    * extract bindings: an extract's generations are bound, any other is
    * declined at bind.
    */
   extractEntries: Record<string, ManifestEntry>;
   /** The entries the split left out (no table name, or one this server would not put in SQL), which the bind serves live. */
   skippedEntries?: string[];
   /** Why each of {@link skippedEntries} was left out, by address: `no_table_name` or `unusable_name`. */
   skippedReasons?: Record<string, "no_table_name" | "unusable_name">;
   /**
    * The sha256 (hex) of the manifest's bytes as fetched: what tells two
    * builds' manifests at one URI apart (`boundManifestDigest`). Absent for
    * entries that were not fetched from a manifest.
    */
   digest?: string;
   /** The manifest's size in bytes as fetched, which bounds what an environment keeps in memory of the manifests it bound. */
   bytes?: number;
   /** Read with a credential its stored location has lost (a signed link), so a rebind binds this and never reads the location. */
   credentialed?: true;
}

/**
 * A manifest a request names by `location`, read once for that request, and
 * never by a kept record of an earlier read. When the location carries a
 * credential, `read` holds it, so nothing else does, and `location` is what is
 * stored and logged; with no `read`, the request reads the bare location.
 */
export interface ManifestPreread {
   location: string;
   read?(options?: { timeoutMs?: number }): Promise<FetchedManifest>;
}
