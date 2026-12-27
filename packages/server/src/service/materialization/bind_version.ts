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
import { COMPILE_ROOT } from "../core/compile_root";
import type { Snapshot } from "./domain/binding";
import type { PackagePlan } from "./domain/package_plan";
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
        }
      | { from: "runs" }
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
   digestShared: NonNullable<ConnectionGuard["digestShared"]>;
   /** The columns of `entries` as their warehouses hold them now. */
   readColumns(
      entries: FreshnessManifest,
      sources: PlanInForce["sources"],
   ): Promise<ReadonlyMap<string, ObservedColumns>>;
   mode: Snapshot["mode"];
   signal?: AbortSignal;
}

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
   plan: PackagePlan | null;
   /**
    * Why the stored tables could not be planned: what the version stores is unknown,
    * not empty. For operators only: it can hold SQL.
    */
   planFailed?: string;
   snapshot: Snapshot;
   outcome: PlanSnapshot["outcome"] & {
      declined: {
         address: string;
         reason: BindDeclineReason;
         /** Of the error that a step failed on, its code: its text can name a host's table. */
         code?: string;
      }[];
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
   return {
      plan,
      ...(planFailed !== undefined && { planFailed }),
      snapshot:
         given.tables === null
            ? Object.freeze({ ...snapshot, manifestUnread: true as const })
            : snapshot,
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
      },
      status: statusOf(given.tables, bound),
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
