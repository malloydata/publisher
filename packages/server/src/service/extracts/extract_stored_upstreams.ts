// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which of the package's stored tables an extract's query reads
 * (docs/extracts.md, "An extract over a stored source"), joined from the
 * extract plan and the build plan, and the refusal of an extract whose
 * stored upstream the build plan refused.
 *
 * An extract is built over a stored table it reads, never its origin's raw
 * rows (the strict upstream rule). Its query reads one when a definition it
 * reads, by name and declaring file, is:
 *
 * - a `#(materialize)` or `#@ persist` source the plan stores;
 * - the base of a `#(rollup)` rollup the plan stores;
 * - a `#@ persist` query the plan stores;
 * - the source of a `#@ persist` view the plan stores, when its query, or a
 *   query it reads, calls that view by name.
 *
 * When every table that would answer is one the plan refused (a refused
 * source, view or query; for a rollup base, every rollup on it), the extract
 * is refused alone: its readers answer 409 `EXTRACT_REFUSED` naming that
 * upstream, and the load does not fail.
 *
 * Pure.
 */

import type {
   PlannedExtract,
   StoredUpstreamPlan,
} from "../materialization/domain/extract_generation";
import type { BuildPlan } from "../materialization/domain/types";

/** The code an extract is refused with when the build plan refused a stored table it reads. */
export const EXTRACT_UPSTREAM_REFUSED = "extract-upstream-refused";

type PlanSource = NonNullable<BuildPlan["sources"]>[string];
type Refused = NonNullable<BuildPlan["refusedSources"]>[string];

/** The origins a stored table an extract may read is planned under. */
const STORED_ORIGINS: ReadonlySet<string> = new Set([
   "persist",
   "materialize",
   "rollup",
   "view",
   "query",
]);

/** What a plan entry stores, in author names. */
type Stored =
   | { origin: "persist" | "materialize"; source: string }
   | { origin: "rollup"; base: string }
   | { origin: "view"; source: string; view: string }
   | { origin: "query"; query: string };

/**
 * `plan` with each extract's stored upstreams, and each one whose stored
 * upstream the build plan refused refused alone (`extract-upstream-refused`).
 * An extract already refused keeps its refusal.
 */
export function withStoredUpstreams(
   plan: readonly PlannedExtract[],
   buildPlan: Pick<BuildPlan, "sources" | "refusedSources"> | null | undefined,
): PlannedExtract[] {
   return plan.map((p) => {
      const found = storedUpstreamsOf(p, buildPlan);
      if (found.upstreams.length === 0 && !found.refused) {
         const { storedUpstreams: _none, ...rest } = p;
         return rest;
      }
      return {
         ...p,
         storedUpstreams: found.upstreams,
         ...(found.refused && !p.refusal ? { refusal: found.refused } : {}),
      };
   });
}

/**
 * The stored tables `p`'s query reads, by the plan's entries, and the
 * refusal its upstreams decide when every table that would answer one is
 * refused.
 */
export function storedUpstreamsOf(
   p: Pick<PlannedExtract, "reads" | "queryExpression" | "target">,
   buildPlan: Pick<BuildPlan, "sources" | "refusedSources"> | null | undefined,
): { upstreams: StoredUpstreamPlan[]; refused?: PlannedExtract["refusal"] } {
   const reads = p.reads ?? [];
   const read = new Set(reads.map((r) => keyOf(r.modelPath, r.name)));
   const readsName = (modelPath: string | undefined, name: string) =>
      read.has(keyOf(modelPath ?? "", name));
   // A view is read when a text other than its source's own calls it.
   const calls = (
      modelPath: string | undefined,
      source: string,
      view: string,
   ) =>
      [
         p.queryExpression ?? "",
         ...reads
            .filter((r) => !(r.modelPath === modelPath && r.name === source))
            .map((r) => r.text),
      ].some((text) => callsView(text, view));
   const readsStored = (modelPath: string | undefined, s: Stored): boolean => {
      switch (s.origin) {
         case "persist":
         case "materialize":
            return readsName(modelPath, s.source);
         case "rollup":
            return readsName(modelPath, s.base);
         case "query":
            return readsName(modelPath, s.query);
         case "view":
            return (
               readsName(modelPath, s.source) &&
               calls(modelPath, s.source, s.view)
            );
      }
   };
   const upstreams: StoredUpstreamPlan[] = [];
   const rollupBases = new Set<string>();
   for (const source of Object.values(buildPlan?.sources ?? {})) {
      const stored = storedOfPlanned(source);
      if (!stored || !readsStored(source.modelPath, stored)) continue;
      if (stored.origin === "rollup") {
         rollupBases.add(keyOf(source.modelPath ?? "", stored.base));
      }
      upstreams.push({
         sourceEntityId: source.sourceEntityId,
         sourceID: source.sourceID,
         label: labelOf(stored),
         origin: stored.origin,
      });
   }
   upstreams.sort((a, b) =>
      a.sourceID < b.sourceID ? -1 : a.sourceID > b.sourceID ? 1 : 0,
   );
   const refusals: { label: string; origin: string; reason: string }[] = [];
   for (const refused of Object.values(buildPlan?.refusedSources ?? {})) {
      const stored = storedOfRefused(refused);
      if (!stored || !readsStored(refused.modelPath, stored)) continue;
      // A rollup base with a rollup the plan stores is answered by it.
      if (
         stored.origin === "rollup" &&
         rollupBases.has(keyOf(refused.modelPath ?? "", stored.base))
      ) {
         continue;
      }
      refusals.push({
         label: labelOf(stored),
         origin: stored.origin,
         reason: refused.reason,
      });
   }
   refusals.sort((a, b) =>
      a.label < b.label ? -1 : a.label > b.label ? 1 : 0,
   );
   const first = refusals[0];
   return {
      upstreams,
      ...(first
         ? {
              refused: {
                 code: EXTRACT_UPSTREAM_REFUSED,
                 message: `${p.target} reads ${first.label}, a stored ${MECHANISM[first.origin]} the build plan refused (${first.reason}): an extract is built over the stored table its query reads, never from the origin's raw rows, so it is not built`,
                 why: `the build plan refused ${first.label} (${first.reason}), so no table holds what ${p.target} reads`,
                 fix: [],
              },
           }
         : {}),
   };
}

/** How a refusal names what was refused, by origin. */
const MECHANISM: Readonly<Record<string, string>> = {
   persist: "source",
   materialize: "source",
   rollup: "rollup",
   view: "view",
   query: "query",
};

function keyOf(modelPath: string, name: string): string {
   return `${modelPath}\u0000${name}`;
}

/** A planned table's author names: the plan names a view's and a query's build source. */
function storedOfPlanned(source: PlanSource): Stored | undefined {
   const origin = source.origin ?? "persist";
   if (!STORED_ORIGINS.has(origin)) return undefined;
   if (origin === "rollup") {
      const base = source.preaggregate?.baseSourceName;
      return base ? { origin, base } : undefined;
   }
   if (origin === "view") {
      const m = /^(.+)__(.+)__view$/.exec(source.name);
      return m ? { origin, source: m[1], view: m[2] } : undefined;
   }
   if (origin === "query") {
      const m = /^(.+)__query$/.exec(source.name);
      return { origin, query: m ? m[1] : source.name };
   }
   return { origin: origin as "persist" | "materialize", source: source.name };
}

/** A refused table's author names: a rollup as `<base>.<measure>`, a view as `s.v` or its build source. */
function storedOfRefused(refused: Refused): Stored | undefined {
   const origin = refused.origin ?? "persist";
   if (!STORED_ORIGINS.has(origin) || refused.tier !== "database") {
      return undefined;
   }
   if (origin === "rollup") {
      const base = refused.name.split(".")[0];
      return base ? { origin, base } : undefined;
   }
   if (origin === "view") {
      const built = /^(.+)__(.+)__view$/.exec(refused.name);
      const dotted = /^([^.]+)\.(.+)$/.exec(refused.name);
      const m = built ?? dotted;
      return m ? { origin, source: m[1], view: m[2] } : undefined;
   }
   if (origin === "query") {
      const m = /^(.+)__query$/.exec(refused.name);
      return { origin, query: m ? m[1] : refused.name };
   }
   return {
      origin: origin as "persist" | "materialize",
      source: refused.name,
   };
}

function labelOf(s: Stored): string {
   switch (s.origin) {
      case "persist":
      case "materialize":
         return s.source;
      case "rollup":
         return `the rollups of ${s.base}`;
      case "view":
         return `${s.source}.${s.view}`;
      case "query":
         return s.query;
   }
}

/** Whether `text` calls view `view` by name: `-> view`, or `nest: view`. */
function callsView(text: string, view: string): boolean {
   const name = view.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
   return new RegExp(
      `(?:->|nest\\s*:)\\s*(?:\`${name}\`|${name})(?![A-Za-z0-9_])`,
   ).test(text);
}
