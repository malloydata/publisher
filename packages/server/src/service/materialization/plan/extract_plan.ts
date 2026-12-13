// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's extracts in its build plan (docs/extracts.md, "The build
 * plan"): each extract its models declare is a `PersistSourcePlan` keyed by
 * its sourceID, carrying `extract` (`ExtractPlan`), its compiled SQL and
 * output columns, its resolved freshness window and its `freshness.max=`;
 * one refused at load is a `refusedSources` entry with reason
 * `extract_finding` and its `extractFinding`. Each is a node of its origin
 * connection's build graph, depending on the package's extracts and stored
 * tables it reads, in a level after every level of that graph holding one
 * of them, so a host builds an upstream before an extract over it.
 *
 * Pure.
 */

import type { components } from "../../../api";
import {
   extractFindingOf,
   extractOriginOf,
   extractPlanWire,
   extractsInBuildOrder,
   type PlannedExtract,
} from "../domain/extract_generation";
import { neverLiveField } from "../domain/never_live";

type BuildPlan = components["schemas"]["BuildPlan"];
type PersistSourcePlan = components["schemas"]["PersistSourcePlan"];
type RefusedSource = components["schemas"]["RefusedSource"];

/** `plan` with `planned`'s extracts added; `plan` itself is not changed. */
export function withExtractPlan(
   plan: BuildPlan,
   planned: readonly PlannedExtract[],
): BuildPlan {
   if (planned.length === 0) return plan;
   const sources = { ...plan.sources };
   const refusedSources = { ...(plan.refusedSources ?? {}) };
   const graphs = plan.graphs.map((g) => ({
      ...g,
      nodes: g.nodes.map((level) => [...level]),
   }));
   const sourceIdOf = new Map(
      planned.map((p) => [p.target.toLowerCase(), p.sourceID]),
   );
   const levelOf = new Map<string, number>();
   for (const g of graphs) {
      g.nodes.forEach((level, i) => {
         for (const n of level)
            levelOf.set(levelKey(g.connectionName, n.sourceID), i);
      });
   }
   for (const p of extractsInBuildOrder(planned)) {
      const finding = extractFindingOf(p);
      if (finding) {
         const refused: RefusedSource = {
            name: p.queryName,
            sourceID: p.sourceID,
            modelPath: p.modelPath,
            origin: extractOriginOf(p),
            tier: "extract",
            reason: "extract_finding",
            message: `${finding.code}: ${finding.message}`,
            extractFinding: finding,
            ...neverLiveField(true),
         };
         refusedSources[p.sourceID] = refused;
         continue;
      }
      const entry: PersistSourcePlan = {
         name: p.queryName,
         sourceID: p.sourceID,
         connectionName: p.originConnection,
         ...(p.originDialect ? { dialect: p.originDialect } : {}),
         origin: extractOriginOf(p),
         sourceEntityId: p.sourceEntityId,
         sql: p.sql,
         columns: p.columns.map((c) => ({ name: c.name, type: c.type })),
         refresh: p.incremental ? "incremental" : null,
         freshness:
            p.freshnessWindow !== undefined
               ? { window: p.freshnessWindow }
               : null,
         ...(p.freshnessMaxSeconds !== undefined
            ? { freshnessMaxSeconds: p.freshnessMaxSeconds }
            : {}),
         modelPath: p.modelPath,
         extract: extractPlanWire(p),
         ...neverLiveField(true),
      };
      sources[p.sourceID] = entry;
      // It waits for each extract and each stored table it reads.
      const dependsOn = [
         ...p.upstreams.flatMap((u) => {
            const id = sourceIdOf.get(u);
            return id ? [id] : [];
         }),
         ...(p.storedUpstreams ?? []).map((u) => u.sourceID),
      ];
      const node = {
         sourceID: p.sourceID,
         ...(dependsOn.length > 0 ? { dependsOn } : {}),
      };
      let graph = graphs.find((g) => g.connectionName === p.originConnection);
      if (!graph) {
         graph = { connectionName: p.originConnection, nodes: [] };
         graphs.push(graph);
      }
      const level = Math.max(
         0,
         ...(node.dependsOn ?? []).map((id) => {
            const upstream = levelOf.get(levelKey(p.originConnection, id));
            return upstream === undefined ? 0 : upstream + 1;
         }),
      );
      while (graph.nodes.length <= level) graph.nodes.push([]);
      graph.nodes[level].push(node);
      levelOf.set(levelKey(p.originConnection, p.sourceID), level);
   }
   return { ...plan, graphs, sources, refusedSources };
}

/**
 * Whether the one build plan `plan` holds any table the package declares: a
 * stored entry or an extract, planned, refused or omitted (by source, or
 * by a file whose sources could not be named).
 */
export function plansAnyTable(plan: BuildPlan): boolean {
   return (
      Object.keys(plan.sources).length > 0 ||
      Object.keys(plan.refusedSources ?? {}).length > 0 ||
      (plan.omittedSources?.length ?? 0) > 0 ||
      (plan.omittedFiles?.length ?? 0) > 0
   );
}

/** A node's place in `levelOf`: a level is counted within its own graph. */
function levelKey(connectionName: string, sourceID: string): string {
   return `${connectionName}\0${sourceID}`;
}
