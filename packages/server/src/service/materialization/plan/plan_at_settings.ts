// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The plan of a version's stored tables under the settings of this moment: what
 * its file knows of them ({@link StoredTables}) with each table's real address,
 * and what follows from the connections decided. Compiles nothing and asks no
 * database.
 *
 * Left out, as a run and a plan request decide it: whether a schema to write to
 * exists, and Malloy's build ids, which only a build hands to the compiler.
 *
 * Each table ends in a state of its own, with its own reason: one that has no
 * address, or whose connection cannot be asked, is left out alone, and what the
 * content refused already (an access rule, for one) keeps that reason.
 */

import {
   storedAddressOfFacts,
   type StoredTableFacts,
} from "../../address/stored_facts";
import type { PackageAnnotationFinding } from "../../core/annotations/annotation_reader";
import { parseSourceID } from "../../core/source_identity";
import type { FreshnessLink } from "../domain/freshness_facts";
import { neverLiveOf } from "../domain/never_live";
import { settledRefusals } from "./settled_refusals";
import { finalizeOmissions } from "../domain/omitted_sources";
import { countRefusal, type PackagePlan } from "../domain/package_plan";
import { catalogAuthorSqlMessage } from "../domain/source_connection_type";
import {
   ConnectionUnresolvedError,
   type UnaddressableSource,
   UNTEXTABLE,
   withholdShared,
} from "./addressing";
import {
   notBuiltFinding,
   overUnusableUpstream,
   projectRefusals,
} from "./build_plan";
import { UPSTREAM_TABLE_UNUSABLE_REASON } from "./downstream_upstreams";
import type { StoredTables } from "./stored_tables";

type Plan = PackagePlan<PackageAnnotationFinding>;
type Wire = NonNullable<Plan["plan"]>;
type Refused = NonNullable<Wire["refusedSources"]>[string];

/** A connection as it is set now. */
interface PlannedConnection {
   /** Its `storedIdentity/1`. */
   identity: string;
   type: string;
   /** Its tables are built inside its catalog, by SQL that Malloy generates alone. */
   managed: boolean;
}

export interface Settings {
   environmentName: string;
   packageName: string;
   /** Undefined: it does not resolve. */
   connection(name: string): PlannedConnection | undefined;
   /** Which connections Malloy tells apart by nothing: those of one digest. */
   digestShared: { shared?(connectionName: string): string | undefined };
   /** Of the sources that Malloy could not key where they are built, why, by sourceID. */
   unkeyable?: ReadonlyMap<string, string>;
}

export function planAtSettings(stored: StoredTables, settings: Settings): Plan {
   const connections = new Map<string, PlannedConnection>();
   for (const name of stored.connections) {
      const connection = answerOf(() => settings.connection(name));
      if (connection) connections.set(name, connection);
   }
   const of = <T>(value: (connection: PlannedConnection) => T) =>
      Object.fromEntries([...connections].map(([name, c]) => [name, value(c)]));
   const plan: Plan = {
      ...stored.plan,
      connectionDigests: of(({ identity }) => identity),
      connectionTypes: of(({ type }) => type),
      managedConnections: [...connections]
         .filter(([, { managed }]) => managed)
         .map(([name]) => name)
         .sort(),
      addresses: addressesOf(stored, settings, connections),
      compilerKeys: {},
      databaseSourceEligibility: { eligibleEntityIds: new Set(), refused: {} },
      eligibilityRefused: { ...stored.plan.eligibilityRefused },
   };
   const why = new Map<string, string>();
   const refused = refuseAuthorSql(atItsAddresses(plan), stored, why);
   return judged(
      {
         ...refused,
         plan: settledRefusals(refused.plan, refused.heldRollups),
      },
      stored,
      why,
   );
}

/** What `ask` answers, and undefined where it throws. */
function answerOf<T>(ask: () => T): T | undefined {
   try {
      return ask();
   } catch {
      return undefined;
   }
}

function addressesOf(
   { plan, tables }: StoredTables,
   { environmentName, packageName, digestShared, unkeyable }: Settings,
   connections: ReadonlyMap<string, PlannedConnection>,
): Plan["addresses"] {
   const addresses: Record<string, string | UnaddressableSource> = {};
   const keysOf: Record<string, string[]> = {};
   // A refused table's too: a key that it shares with a source on another
   // connection names neither one's table.
   for (const [sourceID, { address: facts, sharedSql }] of Object.entries(
      tables,
   )) {
      if (!facts || "untextable" in facts) {
         addresses[sourceID] = {
            unaddressable: facts?.untextable ?? NO_ADDRESS,
            code: UNTEXTABLE,
         };
         continue;
      }
      const noKey = unkeyable?.get(sourceID);
      if (noKey !== undefined) {
         addresses[sourceID] = { unaddressable: noKey };
         continue;
      }
      const { connectionName } = facts;
      const connection = connections.get(connectionName);
      if (!connection) {
         const { message, code } = new ConnectionUnresolvedError({
            name: nameOf(plan, sourceID),
            connectionName,
         });
         addresses[sourceID] = { unaddressable: message, code };
         continue;
      }
      const address = answerOf(() =>
         storedAddressOfFacts(facts, {
            environmentName,
            packageName,
            connectionIdentity: connection.identity,
            // The dialect epochs of an address are by connection type.
            dialect: connection.type,
            tableFold: plan.tableFolds[sourceID],
         }),
      );
      if (address === undefined) {
         addresses[sourceID] = { unaddressable: NO_ADDRESS, code: UNTEXTABLE };
         continue;
      }
      addresses[sourceID] = address;
      const digest = digestShared.shared?.(connectionName);
      // Malloy has one key for both, so a build could read either one's table.
      keysOf[sourceID] =
         sharedSql !== undefined && digest !== undefined
            ? [address, JSON.stringify([digest, sharedSql])]
            : [address];
   }
   withholdShared(
      {
         sourceOf: (id) => ({
            name: nameOf(plan, id),
            connectionName: (tables[id]!.address as StoredTableFacts)
               .connectionName,
         }),
         builds: plan.builds,
      },
      addresses,
      keysOf,
   );
   return addresses;
}

const NO_ADDRESS = "its address could not be computed";

const nameOf = ({ tables }: StoredTables["plan"], sourceID: string) =>
   tables[sourceID]?.name ?? parseSourceID(sourceID)?.name ?? sourceID;

/** The record of `source`, refused for `reason`. */
const refusedAs = (
   sourceID: string,
   source: Wire["sources"][string],
   { reason, message }: Pick<Refused, "reason" | "message">,
): Refused => ({
   name: source.name,
   sourceID,
   modelPath: source.modelPath,
   tier: "database" as const,
   reason,
   message,
   origin: source.origin,
   ...(source.freshness && { freshness: source.freshness }),
   ...(source.neverLive && { neverLive: source.neverLive }),
});

/**
 * `plan` with each source at its address. One that has none is left out, with why;
 * one whose address failed to be computed is refused by name, as a load refuses it.
 * So is one that must not be answered live, whatever keeps it from an address.
 */
function atItsAddresses(plan: Plan): Plan {
   if (!plan.plan) return plan;
   const omitted: { sourceID: string; reason: string }[] = [];
   const sources: Wire["sources"] = {};
   const refusedSources = { ...plan.plan.refusedSources };
   const eligibilityRefused = { ...plan.eligibilityRefused };
   for (const [sourceID, planned] of Object.entries(plan.plan.sources ?? {})) {
      // One that follows its base has no freshness of its own to record.
      const source =
         plan.freshnessFacts?.follows[sourceID] === undefined
            ? planned
            : { ...planned, freshness: undefined };
      const address = plan.addresses[sourceID];
      if (typeof address === "string") {
         sources[sourceID] = { ...planned, sourceEntityId: address };
      } else if (
         address?.code === UNTEXTABLE ||
         neverLiveOf(source.freshness).neverLive
      ) {
         const reason = "address_unresolved";
         countRefusal(eligibilityRefused, reason);
         refusedSources[sourceID] = refusedAs(sourceID, source, {
            reason,
            message: address?.unaddressable ?? NO_ADDRESS,
         });
      } else {
         omitted.push({
            sourceID,
            reason: address?.withheld ? address.code! : "projection_failed",
         });
      }
   }
   const { omittedSources = [], omittedFiles = [] } = plan.plan;
   return {
      ...plan,
      eligibilityRefused,
      plan: {
         ...plan.plan,
         sources,
         refusedSources,
         ...finalizeOmissions(
            [...omittedSources, ...omittedFiles, ...omitted] as Parameters<
               typeof finalizeOmissions
            >[0],
            new Set(Object.keys(sources)),
         ),
      },
   };
}

/**
 * Refuse each table whose build runs SQL that its author wrote on a managed
 * connection, and each whose build reads a refused table.
 */
function refuseAuthorSql(
   plan: Plan,
   { tables }: StoredTables,
   /** Filled with why each is refused. */
   why: Map<string, string>,
): Plan {
   const managed = new Set(plan.managedConnections);
   const planned = plan.plan?.sources ?? {};
   const sources = { ...planned };
   const refusedSources = { ...plan.plan?.refusedSources };
   const eligibilityRefused = { ...plan.eligibilityRefused };
   const runsAuthorSql = (id: string) =>
      tables[id]?.authorSql !== undefined &&
      managed.has(plan.tables[id]?.connectionName ?? "");
   /** Whether a table that its build reads is refused: that is its own reason then, before its SQL. */
   const overRefused = (id: string): boolean =>
      (tables[id]?.builtOver ?? []).some(
         (upstream) =>
            // One that is left out for another reason refuses no reader here.
            upstream in planned &&
            (overRefused(upstream) || runsAuthorSql(upstream)),
      );
   for (const [sourceID, source] of Object.entries(sources)) {
      if (!runsAuthorSql(sourceID) || overRefused(sourceID)) continue;
      const cause = tables[sourceID]!.authorSql!;
      const reason = "managed_author_sql";
      const message = catalogAuthorSqlMessage(source, cause);
      why.set(sourceID, message);
      countRefusal(eligibilityRefused, reason);
      // A rollup's own refusal leaves it in the plan, unbuilt.
      if (source.origin === "rollup") continue;
      delete sources[sourceID];
      refusedSources[sourceID] = refusedAs(sourceID, source, {
         reason,
         message,
      });
   }
   if (why.size === 0) return plan;
   const findings = refuseReaders(plan, tables, why);
   const projected = projectRefusals(
      { ...plan.plan!, sources, refusedSources },
      findings,
      eligibilityRefused,
   );
   const dropped = new Set(findings.map((f) => f.refused!.sourceID));
   const left = <T>(of: Record<string, T>) => without(of, dropped);
   const wire = projected.plan!;
   for (const sourceID of dropped) {
      const source = sources[sourceID];
      // The content refused it already, and that reason stands.
      if (!source) continue;
      const { origin, freshness, neverLive } = source;
      // One that follows its base has no freshness of its own to record.
      const follows = plan.freshnessFacts?.follows[sourceID] !== undefined;
      wire.refusedSources![sourceID] = {
         ...wire.refusedSources![sourceID]!,
         origin,
         ...(freshness && !follows && { freshness }),
         ...(neverLive && { neverLive }),
      };
   }
   return {
      ...plan,
      plan: {
         ...wire,
         sources: left(wire.sources ?? {}),
         graphs: (wire.graphs ?? [])
            .map((graph) => ({
               ...graph,
               nodes: (graph.nodes ?? []).map((level) =>
                  level
                     .filter(({ sourceID }) => !dropped.has(sourceID!))
                     .map((node) => ({
                        ...node,
                        dependsOn: node.dependsOn?.filter(
                           (id) => !dropped.has(id),
                        ),
                     })),
               ),
            }))
            .filter(({ nodes }) => nodes.some((level) => level.length > 0)),
      },
      tables: left(plan.tables),
      builds: plan.builds
         .map((build) => ({
            ...build,
            order: build.order.filter((id) => !dropped.has(id)),
            dependsOn: Object.fromEntries(
               Object.entries(left(build.dependsOn)).map(([id, reads]) => [
                  id,
                  reads.filter((one) => !dropped.has(one)),
               ]),
            ),
         }))
         .filter(({ order }) => order.length > 0),
      ...(plan.freshnessFacts && {
         freshnessFacts: {
            ...plan.freshnessFacts,
            declared: left(plan.freshnessFacts.declared),
            follows: Object.fromEntries(
               Object.entries(left(plan.freshnessFacts.follows)).filter(
                  ([, base]) => !dropped.has(base),
               ),
            ),
            links: linksLeft(plan.freshnessFacts.links, dropped),
         },
      }),
      materializePlans: left(plan.materializePlans),
      incrementalDeclarations: left(plan.incrementalDeclarations),
      asOfBuild: left(plan.asOfBuild ?? {}),
      rollupsKeepingGates: plan.rollupsKeepingGates.filter(
         (id) => !dropped.has(id),
      ),
      refusalNotices: { ...plan.refusalNotices, ...projected.refusalNotices },
      eligibilityRefused,
   };
}

/** A finding on each table whose build reads one of `why`, which it is then in too. */
function refuseReaders(
   plan: Plan,
   tables: StoredTables["tables"],
   why: Map<string, string>,
): PackageAnnotationFinding[] {
   const named = namedTables(plan);
   const readers = new Set<string>();
   const cited = (id: string) =>
      readers.has(id) ? why.get(id)! : `managed_author_sql: ${why.get(id)!}`;
   const findings: PackageAnnotationFinding[] = [];
   for (let before = -1; before < findings.length; ) {
      before = findings.length;
      for (const sourceID of Object.keys(plan.tables)) {
         if (why.has(sourceID)) continue;
         const upstream = tables[sourceID]?.builtOver?.find((id) =>
            why.has(id),
         );
         if (upstream === undefined) continue;
         findings.push(
            notBuiltFinding(
               named,
               sourceID,
               UPSTREAM_TABLE_UNUSABLE_REASON,
               overUnusableUpstream(
                  nameOf(plan, upstream),
                  `it is refused (${cited(upstream)})`,
               ),
            ),
         );
         why.set(sourceID, UPSTREAM_TABLE_UNUSABLE_REASON);
         readers.add(sourceID);
      }
   }
   return findings;
}

const linksLeft = (
   links: Record<string, FreshnessLink[]>,
   dropped: ReadonlySet<string>,
) =>
   Object.fromEntries(
      Object.entries(without(links, dropped))
         .map(([id, of]) => [
            id,
            of.filter(({ upstream }) => !dropped.has(upstream)),
         ])
         .filter(([, of]) => of!.length > 0),
   ) as typeof links;

const without = <T>(of: Record<string, T>, ids: ReadonlySet<string>) =>
   Object.fromEntries(Object.entries(of).filter(([id]) => !ids.has(id)));

/**
 * `plan` with the tables that may answer for a source, by address. A refusal
 * takes the address from every source that shares it: what the content alone
 * refuses is so in the file's handles, and here what the settings refuse is.
 */
function judged(
   plan: Plan,
   { plan: planned, eligibility }: StoredTables,
   refusedHere: ReadonlyMap<string, string>,
): Plan {
   const handles = new Set(eligibility.eligible);
   const eligibleEntityIds = new Set<string>();
   const refused: Record<string, string> = {};
   for (const sourceID of Object.keys(plan.tables)) {
      const address = plan.addresses[sourceID];
      if (typeof address !== "string") continue;
      const handle = planned.plan?.sources?.[sourceID]?.sourceEntityId;
      const why =
         refusedHere.get(sourceID) ??
         (handle !== undefined
            ? eligibility.refused[handle]
            : planned.plan?.refusedSources?.[sourceID]?.message);
      if (why !== undefined) refused[address] = why;
      else if (handle !== undefined && handles.has(handle)) {
         eligibleEntityIds.add(address);
      }
   }
   for (const address of Object.keys(refused))
      eligibleEntityIds.delete(address);
   return {
      ...plan,
      databaseSourceEligibility: { eligibleEntityIds, refused },
   };
}

/** What a finding on one of `plan`'s tables names it by. */
export const namedTables = (
   plan: Pick<Plan, "persistedViews" | "persistedQueries" | "tables">,
) => ({
   persistedViews: plan.persistedViews,
   persistedQueries: plan.persistedQueries,
   tables: Object.fromEntries(
      Object.entries(plan.tables).map(([sourceID, table]) => [
         sourceID,
         { ...table, source: { name: table.name, sourceID } },
      ]),
   ),
});
