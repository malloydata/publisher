// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The bind of one version: which stored tables answer for its sources, from what
 * its file knows of them, the settings of this moment, and the tables that a
 * manifest, the version's binding row or this server's own runs name. It loads no
 * model and compiles nothing; it asks a warehouse for the columns of the tables
 * that it admits.
 *
 * No stored table goes out of use without a word: each entry that is not bound is
 * in `declined`, which `bindVersion` (binding_lifecycle.ts) logs and counts, or in
 * `unread`, each with its own reason, and `status` says when the manifest itself
 * could not be read. An entry that a step fails on is left out alone ({@link eachAlone}).
 * An extract is not judged here: it is never answered live, whatever this answers.
 */

import { errorCodeOf } from "../../error_code";
import type { PackageAnnotationFinding } from "../core/annotations/annotation_reader";
import { COMPILE_ROOT } from "../core/compile_root";
import type { Snapshot } from "./domain/binding";
import type { PackagePlan } from "./domain/package_plan";
import { contractWithoutPassedKeys } from "./domain/column_contract";
import type { BindDeclineReason } from "./domain/source_decline";
import {
   entryDestination,
   type FreshnessManifest,
   type ManifestEntry,
   type ObservedColumns,
} from "./domain/types";
import { withheldKeysOf } from "./plan/addressing";
import { planAtSettings, type Settings } from "./plan/plan_at_settings";
import type { RefusingDeclaration } from "./plan/refusing_declarations";
import type { StoredTables } from "./plan/stored_tables";
import type { ConnectionGuard } from "./serve/bind";
import {
   admittedEntries,
   type PlanInForce,
   type PlanSnapshot,
   snapshotOfPlan,
   withKeyChecks,
} from "./plan_snapshot";
import { packageRelativeSourceID } from "./text/read_text";

type SkippedEntry = "no_table_name" | "unusable_name";

/** Tables by address: a warehouse's, and those in a storage destination. */
interface NamedTables {
   tables: FreshnessManifest;
   extracts: Record<string, ManifestEntry>;
}

export type BindFrom = NamedTables &
   (
      | {
           /** `row`: the manifest could not be read, and these are what it held when last bound. */
           from: "manifest" | "row";
           /** As it was given: a rebind compares it, and reads from it again. */
           location: string;
           digest: string | null;
           /** The entries that name no table, or one that no SQL may hold, by address. */
           skipped?: Readonly<Record<string, SkippedEntry>>;
        }
      | {
           from: "runs";
           /** A simulated build's tables, which do not exist: their columns, by address. */
           predicted?: ReadonlyMap<string, ObservedColumns>;
        }
   );

const NONE: NamedTables = { tables: {}, extracts: {} };

export interface BindVersion extends Settings {
   versionId: string | undefined;
   /** Of the version's file. `failed`: why they could not be planned. Absent: it plans none. */
   storedTables:
      | StoredTables
      | { failed: string; refusing: RefusingDeclaration[] }
      | undefined;
   /** Null: a manifest is named that cannot be read, and no row holds what it held. */
   tables: BindFrom | null;
   /** The connections that may share a digest with another. */
   digestShared: NonNullable<ConnectionGuard["digestShared"]> &
      Settings["digestShared"];
   /** The columns of `entries` as their warehouses hold them now. */
   readColumns(
      entries: FreshnessManifest,
      sources: PlanInForce["sources"],
   ): Promise<ReadonlyMap<string, ObservedColumns>>;
   mode: Snapshot["mode"];
   signal?: AbortSignal;
}

/** What a bind read of the databases. A later one goes on from it while one has no room. */
export interface BindReads {
   connections: ReadonlyMap<string, ConnectionNow>;
   columns: ReadonlyMap<string, ObservedColumns>;
}

/**
 * A connection as a bind found it. `config`: its settings then, by reference.
 * `login`: as whom it is read.
 */
export type ConnectionNow = NonNullable<
   ReturnType<BindVersion["connection"]>
> & { config: object | undefined; login: string | undefined };

/** The tables that a version's manifest names when it is bound. */
interface BoundTables {
   /** The manifest's, as it was given. */
   location: string;
   digest: string | null;
   /** By address: a warehouse's, and those in a storage destination. */
   tables: Readonly<FreshnessManifest>;
   extracts: Readonly<Record<string, ManifestEntry>>;
   /** The keys of the saved models that answer from these tables, which so stay on disk. */
   models?: readonly string[];
}

export interface BoundVersion {
   /** Null: the stored tables could not be planned, or the version plans none. */
   plan: PackagePlan<PackageAnnotationFinding> | null;
   /**
    * Why the stored tables could not be planned: what the version stores is unknown,
    * not empty. For operators only: it can hold SQL.
    */
   planFailed?: string;
   snapshot: Snapshot;
   /** The entries that the bind admitted, also of a table that its columns then left out. */
   admitted: FreshnessManifest;
   /** The entries of the extracts that are bound, by address. */
   extracts: Readonly<Record<string, ManifestEntry>>;
   /** The sourceIDs of the stored tables that are bound. */
   boundSources: ReadonlySet<string>;
   outcome: PlanSnapshot["outcome"] & {
      declined: {
         address: string;
         reason: BindDeclineReason;
         /** Of the error that a step failed on, its code: its text can name a host's table. */
         code?: string;
      }[];
      /**
       * The sourceIDs of the stored tables that a manifest has no entry for, where it
       * has entries that the version does not plan. A release that wrote addresses by
       * another rule may have built those. Empty while a connection is away.
       */
      notFound: string[];
      /** The entries of a manifest that no bind tries, by address. */
      leftOut: ReadonlyMap<string, SkippedEntry | "storage_destination">;
   };
   status: {
      manifestBindingStatus: "unbound" | "bound" | "bind_failed";
      manifestEntryCount: number;
      boundManifestUri: string | null;
      boundManifestDigest: string | null;
   };
   /** What the binding row is to hold. Absent: it stays as it is. */
   row?: BoundTables;
}

export async function boundVersion(given: BindVersion): Promise<BoundVersion> {
   const { storedTables, signal } = given;
   const failure =
      storedTables && "failed" in storedTables ? storedTables : undefined;
   const planFailed = failure?.failed;
   const stored =
      storedTables && !("failed" in storedTables) ? storedTables : undefined;
   const plan = stored ? planAtSettings(stored, given) : null;
   const inForce = planInForce(plan, failure?.refusing, given);
   const { tables, extracts: destinations } = given.tables ?? NONE;
   const keyed = Object.entries(stored?.primaryKeys ?? {}).map(
      ([sourceID, primaryKey]) => ({
         sourceID,
         relativeID: packageRelativeSourceID(COMPILE_ROOT, sourceID),
         primaryKey,
      }),
   );
   const failed: FailedEntry[] = [];
   const { entries, declined } = eachAlone(tables, failed, (some) =>
      admittedEntries(
         inForce,
         withKeyChecks(some, () => ({
            sources: inForce.sources,
            materializePlans: inForce.materializePlans,
            keyed,
         })),
      ),
   );
   const observed = await columnsOf(entries, inForce.sources, given);
   signal?.throwIfAborted();
   const at = (some: FreshnessManifest, extracts: ManifestEntry[]) =>
      snapshotOfPlan(inForce, {
         entries: some,
         observed,
         readFailed: new Set(),
         // One that a step failed on was built all the same.
         named: tables,
         extracts,
         mode: given.mode,
         widened: [],
      });
   const { extracts, elsewhere } = eachAlone(destinations, failed, (some) => {
      const found = extractsOf(some);
      at({}, found.extracts);
      return found;
   });
   const { snapshot, outcome, bound } = eachAlone(entries, failed, (some) => ({
      ...at(some, extracts),
      bound: Object.keys(some).length,
   }));
   // A host compares this with what it wrote, so an entry that the plan does not
   // admit counts too. One whose name cannot be read does not.
   const unread = new Set([
      ...failed.map(({ address }) => address),
      ...declined.flatMap(({ reason, sourceEntityId }) =>
         reason === "unquotable_name" ? sourceEntityId : [],
      ),
   ]);
   const taken = Object.keys(tables).filter((address) => !unread.has(address));
   return {
      plan,
      ...(planFailed !== undefined && { planFailed }),
      snapshot:
         given.tables === null
            ? Object.freeze({ ...snapshot, manifestUnread: true as const })
            : snapshot,
      admitted: entries,
      extracts: Object.fromEntries(
         Object.entries(destinations).filter(([, entry]) =>
            extracts.includes(entry),
         ),
      ),
      boundSources: new Set(
         Object.entries(inForce.sources).flatMap(
            ([sourceID, { sourceEntityId = "" }]) =>
               sourceEntityId in snapshot.entries ? sourceID : [],
         ),
      ),
      outcome: {
         ...outcome,
         declined: [
            ...declined.map(({ sourceEntityId, reason }) => ({
               address: sourceEntityId,
               reason,
            })),
            ...elsewhere.map((address) => ({
               address,
               reason: "missing_table" as const,
            })),
            ...failed.map((one) => ({
               ...one,
               reason: "bind_failed" as const,
            })),
         ],
         notFound: notFoundIn(given, stored, plan),
         leftOut: new Map([
            ...Object.entries(skippedIn(given)),
            ...elsewhere.map(
               (address) => [address, "storage_destination"] as const,
            ),
         ]),
      },
      status: statusOf(
         given.tables,
         given.tables?.from === "runs" ? bound : taken.length,
      ),
      ...(given.tables?.from === "manifest" && {
         row: {
            location: given.tables.location,
            digest: given.tables.digest,
            tables,
            extracts: destinations,
         },
      }),
   };
}

/**
 * `bound` without the key checks that passed for the tables at `addresses`, which are
 * about to be written: they say nothing of the new rows. One that found its key
 * repeated stays, as it only declines.
 */
export function withoutPassedKeys(
   bound: BoundVersion,
   addresses: ReadonlySet<string>,
): BoundVersion {
   const entryOf = <E extends FreshnessManifest[string]>(entry: E): E => {
      const { keyUniqueness, ...rest } = entry;
      const checks = keyUniqueness && withoutTrue(keyUniqueness);
      return {
         ...rest,
         ...(checks && { keyUniqueness: checks }),
         ...(entry.contract !== undefined && {
            contract: contractWithoutPassedKeys(entry.contract),
         }),
      } as E;
   };
   const entriesOf = (entries: Readonly<FreshnessManifest>) =>
      Object.fromEntries(
         Object.entries(entries).map(([address, entry]) => [
            address,
            addresses.has(address) ? entryOf(entry) : entry,
         ]),
      );
   const { snapshot } = bound;
   const bindings = snapshot.bindings.map((binding) =>
      binding.primaryKeys && addresses.has(binding.virtualHandle)
         ? { ...binding, primaryKeys: withoutTrue(binding.primaryKeys) }
         : binding,
   );
   const entries = entriesOf(snapshot.entries);
   const handles = new Map(
      [...snapshot.handles].map(([name, handle]) => [
         name,
         handle.kind === "stored" && addresses.has(handle.address)
            ? {
                 ...handle,
                 entries: handle.entries.map(entryOf),
                 bindings: bindings.filter(
                    (b) => b.virtualHandle === handle.address,
                 ),
              }
            : handle,
      ]),
   );
   return {
      ...bound,
      admitted: entriesOf(bound.admitted),
      snapshot: { ...snapshot, bindings, entries, handles },
   };
}

/** `checks` without each that is true, those one level down too. */
function withoutTrue<T extends object>(checks: T): T {
   return Object.fromEntries(
      Object.entries(checks).flatMap(([name, value]) =>
         value === true
            ? []
            : [
                 [
                    name,
                    value && typeof value === "object"
                       ? withoutTrue(value)
                       : value,
                 ],
              ],
      ),
   ) as T;
}

const skippedIn = ({ tables }: BindVersion) =>
   (tables?.from !== "runs" && tables?.skipped) || {};

function notFoundIn(
   given: BindVersion,
   stored: StoredTables | undefined,
   plan: PackagePlan | null,
): string[] {
   const { tables } = given;
   if (!tables || tables.from === "runs" || !stored || !plan) return [];
   const named = { ...skippedIn(given), ...tables.tables };
   const { connectionDigests = {}, addresses = {} } = plan;
   if (!stored.connections.every((name) => name in connectionDigests))
      return [];
   const planned = new Set(Object.values(addresses));
   if (Object.keys(named).every((address) => planned.has(address))) return [];
   return Object.entries(plan.plan?.sources ?? {}).flatMap(
      ([sourceID, { sourceEntityId }]) =>
         sourceEntityId && !(sourceEntityId in named) ? sourceID : [],
   );
}

/** The address that each stored table of a version has at `settings`. */
export const addressesNow = (
   storedTables: StoredTables,
   settings: Settings,
): ReadonlySet<string> =>
   new Set(
      Object.values(planAtSettings(storedTables, settings).addresses).filter(
         (address) => typeof address === "string",
      ),
   );

interface FailedEntry {
   address: string;
   code: string;
}

/**
 * `step` over `entries`, or, where it throws, over those that it takes alone: the
 * others are added to `failed`. So no entry keeps another from being bound.
 */
function eachAlone<E, T>(
   entries: Readonly<Record<string, E>>,
   failed: FailedEntry[],
   step: (some: Record<string, E>) => T,
): T {
   try {
      return step({ ...entries });
   } catch {
      const alone: Record<string, E> = {};
      for (const [address, entry] of Object.entries(entries)) {
         try {
            step({ [address]: entry });
            alone[address] = entry;
         } catch (error) {
            failed.push({ address, code: errorCodeOf(error) });
         }
      }
      return step(alone);
   }
}

/** The columns of `entries`; a table whose read fails is unread, and no other. */
async function columnsOf(
   entries: FreshnessManifest,
   sources: PlanInForce["sources"],
   { readColumns, signal }: BindVersion,
): Promise<ReadonlyMap<string, ObservedColumns> | undefined> {
   if (Object.keys(entries).length === 0) return undefined;
   try {
      return await readColumns(entries, sources);
   } catch {
      signal?.throwIfAborted();
      const observed = new Map<string, ObservedColumns>();
      // One at a time: a database that failed is not asked for all at once.
      for (const [address, entry] of Object.entries(entries)) {
         try {
            const read = await readColumns({ [address]: entry }, sources);
            for (const [id, columns] of read) observed.set(id, columns);
         } catch {
            signal?.throwIfAborted();
            observed.set(address, { unread: "not_read" });
         }
      }
      return observed;
   }
}

function planInForce(
   plan: PackagePlan | null,
   /** Where the stored tables could not be planned. */
   refusing: readonly RefusingDeclaration[] | undefined,
   { digestShared }: BindVersion,
): PlanInForce {
   return {
      sources: plan?.plan?.sources ?? {},
      serving: plan?.plan ?? null,
      eligibility: plan
         ? plan.databaseSourceEligibility
         : refusing
           ? undefined
           : { eligibleEntityIds: new Set(), refused: {} },
      materializePlans: plan?.materializePlans ?? {},
      asOfBuild: plan?.asOfBuild ?? {},
      compilerKeys: {},
      ...(refusing && { refusing }),
      unbound: new Set(),
      guard: { withheld: withheldKeysOf(plan?.addresses), digestShared },
      viewBuilds: () =>
         new Set([
            ...Object.keys(plan?.persistedViews ?? {}),
            ...Object.keys(plan?.persistedQueries ?? {}),
         ]),
   };
}

/** The extract generations in `entries`, and the addresses of any other table there, which nothing reads. */
function extractsOf(entries: NamedTables["extracts"]) {
   const extracts: ManifestEntry[] = [];
   const elsewhere: string[] = [];
   for (const [address, entry] of Object.entries(entries)) {
      if (entry.extract !== undefined) extracts.push(entry);
      else if (entryDestination(entry)) elsewhere.push(address);
   }
   return { extracts, elsewhere };
}

function statusOf(
   tables: BindFrom | null,
   count: number,
): BoundVersion["status"] {
   const none = { boundManifestUri: null, boundManifestDigest: null };
   if (!tables) {
      return {
         manifestBindingStatus: "bind_failed",
         manifestEntryCount: 0,
         ...none,
      };
   }
   if (tables.from === "runs") {
      return {
         manifestBindingStatus: count > 0 ? "bound" : "unbound",
         manifestEntryCount: count,
         ...none,
      };
   }
   return {
      manifestBindingStatus: "bound",
      manifestEntryCount: count,
      boundManifestUri: tables.location,
      boundManifestDigest: tables.digest,
   };
}
