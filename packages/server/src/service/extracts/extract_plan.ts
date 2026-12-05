// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's extracts in its build plan (docs/extracts.md, "The build
 * plan"): each extract its models declare is a `PersistSourcePlan` keyed by
 * its sourceID, carrying `extract` (`ExtractPlan`), its compiled SQL and
 * output columns, its resolved freshness window and its `freshness.max=`;
 * one refused at load is a `refusedSources` entry with reason
 * `extract_finding` and its `extractFinding`. Each is a node of its origin
 * connection's build graph, depending on the package's extracts it reads,
 * so a host builds an upstream before a chained extract over it.
 *
 * Pure.
 */

import type { components } from "../../api";
import {
   extractFindingOf,
   extractOriginOf,
   extractPlanWire,
   extractsInBuildOrder,
   type PlannedExtract,
} from "../materialization/domain/extract_generation";
import { neverLiveField } from "../materialization/domain/never_live";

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
   for (const p of extractsInBuildOrder(planned)) {
      const finding = extractFindingOf(p);
      if (finding) {
         const refused: RefusedSource = {
            name: p.queryName,
            sourceID: p.sourceID,
            modelPath: p.modelPath,
            origin: extractOriginOf(p),
            tier: "storage",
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
      const node = {
         sourceID: p.sourceID,
         ...(p.upstreams.length > 0
            ? {
                 dependsOn: p.upstreams.flatMap((u) => {
                    const id = sourceIdOf.get(u);
                    return id ? [id] : [];
                 }),
              }
            : {}),
      };
      const graph = graphs.find((g) => g.connectionName === p.originConnection);
      if (graph) {
         if (graph.nodes.length === 0) graph.nodes.push([]);
         graph.nodes[0].push(node);
      } else {
         graphs.push({ connectionName: p.originConnection, nodes: [[node]] });
      }
   }
   return { ...plan, graphs, sources, refusedSources };
}
