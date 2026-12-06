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
 * A view's and a rollup's author names come from the plan's own records
 * ({@link PlanNames}), never from splitting a build source's name. A stored
 * table whose names those records do not give, and that a source the
 * extract reads may own (its build source starts with that source's name),
 * refuses the extract too: it may read that table, so it is never built
 * from the origin.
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

/**
 * The author names the plan records beside its wire entries, by the
 * sourceID of a plan entry or refusal record: each persisted view's source
 * and view, and each refused rollup's base.
 */
export interface PlanNames {
   persistedViews?: Readonly<
      Record<string, { sourceName: string; viewName: string }>
   >;
   refusedRollups?: Readonly<Record<string, { baseSourceName: string }>>;
}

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
   names: PlanNames = {},
): PlannedExtract[] {
   return plan.map((p) => {
      const found = storedUpstreamsOf(p, buildPlan, names);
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
   names: PlanNames = {},
): { upstreams: StoredUpstreamPlan[]; refused?: PlannedExtract["refusal"] } {
   const reads = p.reads ?? [];
   const read = new Set(reads.map((r) => keyOf(r.modelPath, r.name)));
   const readsName = (modelPath: string | undefined, name: string) =>
      read.has(keyOf(modelPath ?? "", name));
   // The view calls the query makes: its own head, and the head of each
   // query or query-shaped source that head names, in turn. A view is read
   // only when one of them calls it on its declaring source.
   const heads = headCallsOf(p.queryExpression ?? "", reads);
   const calls = (source: string, view: string) =>
      heads.some((c) => c.head === source && c.view === view);
   // A call of a stored view through another name (an extension, an import
   // alias): no stored table answers it, so the extract is refused.
   const misdirected: { label: string; through: string }[] = [];
   const noteMisdirected = (s: Stored) => {
      if (s.origin !== "view") return;
      for (const c of heads) {
         if (c.view !== s.view || c.head === s.source) continue;
         const own = reads.find((r) => r.name === c.head)?.text ?? "";
         if (declaresView(own, s.view)) continue;
         misdirected.push({ label: labelOf(s), through: c.head });
      }
   };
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
            return readsName(modelPath, s.source) && calls(s.source, s.view);
      }
   };
   // A refined call of a stored view (`v -> by_id + { … }`): the view leg
   // answers only the view as written, so no stored table answers it.
   const refinedViews: string[] = [];
   const noteRefined = (s: Stored) => {
      if (
         s.origin === "view" &&
         heads.some(
            (c) => c.refined && c.head === s.source && c.view === s.view,
         )
      ) {
         refinedViews.push(labelOf(s));
      }
   };
   const upstreams: StoredUpstreamPlan[] = [];
   const rollupBases = new Set<string>();
   // A stored table whose author names the plan does not record, that a
   // source the extract reads may own: it may be read, so the extract is
   // not built.
   const unresolved: string[] = [];
   const unresolvedIn = (modelPath: string | undefined, name: string) => {
      if (
         reads.some(
            (r) =>
               r.modelPath === (modelPath ?? "") &&
               (name === r.name ||
                  name.startsWith(`${r.name}__`) ||
                  name.startsWith(`${r.name}.`)),
         )
      ) {
         unresolved.push(name);
      }
   };
   for (const [sourceID, source] of Object.entries(buildPlan?.sources ?? {})) {
      const stored = storedOfPlanned(sourceID, source, names);
      if (stored === "unresolved") {
         unresolvedIn(source.modelPath, source.name);
         continue;
      }
      if (!stored) continue;
      if (!readsStored(source.modelPath, stored)) {
         if (readsName(source.modelPath, viewSourceOf(stored))) {
            noteMisdirected(stored);
         }
         continue;
      }
      if (stored.origin === "rollup") {
         rollupBases.add(keyOf(source.modelPath ?? "", stored.base));
      }
      noteRefined(stored);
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
   for (const [sourceID, refused] of Object.entries(
      buildPlan?.refusedSources ?? {},
   )) {
      const stored = storedOfRefused(sourceID, refused, names, (modelPath) =>
         reads
            .filter((r) => r.modelPath === (modelPath ?? ""))
            .map((r) => r.name),
      );
      if (stored === "unresolved") {
         unresolvedIn(refused.modelPath, refused.name);
         continue;
      }
      if (!stored) continue;
      if (!readsStored(refused.modelPath, stored)) {
         if (readsName(refused.modelPath, viewSourceOf(stored))) {
            noteMisdirected(stored);
         }
         continue;
      }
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
   unresolved.sort();
   if (unresolved.length > 0) {
      const name = unresolved[0];
      return {
         upstreams,
         refused: {
            code: EXTRACT_UPSTREAM_REFUSED,
            message: `${p.target} may read the stored table of ${name}, whose source and view the build plan does not record: an extract is built over the stored table its query reads, never from the origin's raw rows, so it is not built`,
            why: `the build plan does not say which definition ${name} stores, so it cannot tell whether ${p.target} reads it`,
            fix: [],
         },
      };
   }
   misdirected.sort((a, b) =>
      a.label < b.label ? -1 : a.label > b.label ? 1 : 0,
   );
   if (misdirected.length > 0) {
      const { label, through } = misdirected[0];
      const declaring = label.slice(0, label.lastIndexOf("."));
      return {
         upstreams,
         refused: {
            code: EXTRACT_UPSTREAM_REFUSED,
            message: `${p.target} calls the stored view ${label} through ${through}, and a persisted view's table answers only a call on its declaring source: call the view on ${declaring}. An extract is built over the stored table its query reads, never from the origin's raw rows, so it is not built`,
            why: `no stored table answers ${through}'s call of ${label}`,
            fix: [],
         },
      };
   }
   refinedViews.sort();
   if (refinedViews.length > 0) {
      const label = refinedViews[0];
      return {
         upstreams,
         refused: {
            code: EXTRACT_UPSTREAM_REFUSED,
            message: `${p.target} refines the stored view ${label} (\`+ { … }\`), and a persisted view's table answers only the view as written: call the view without a refinement, or refine the result in a later stage (\`-> { … }\`). An extract is built over the stored table its query reads, never from the origin's raw rows, so it is not built`,
            why: `no stored table answers a refined call of ${label}`,
            fix: [],
         },
      };
   }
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

/**
 * A planned table's author names, from the plan's own records: a view's from
 * {@link PlanNames.persistedViews}, a rollup's base from its plan entry, a
 * query's from its build source (`<query>__query`, a fixed suffix).
 */
function storedOfPlanned(
   sourceID: string,
   source: PlanSource,
   names: PlanNames,
): Stored | "unresolved" | undefined {
   const origin = source.origin ?? "persist";
   if (!STORED_ORIGINS.has(origin)) return undefined;
   if (origin === "rollup") {
      const base = source.preaggregate?.baseSourceName;
      return base ? { origin, base } : "unresolved";
   }
   if (origin === "view") return viewOf(sourceID, names);
   if (origin === "query") return { origin, query: queryOf(source.name) };
   return { origin: origin as "persist" | "materialize", source: source.name };
}

/** A refused table's author names, as {@link storedOfPlanned} reads a planned one's. */
function storedOfRefused(
   sourceID: string,
   refused: Refused,
   names: PlanNames,
   readIn: (modelPath: string | undefined) => readonly string[],
): Stored | "unresolved" | undefined {
   const origin = refused.origin ?? "persist";
   if (!STORED_ORIGINS.has(origin) || refused.tier !== "database") {
      return undefined;
   }
   if (origin === "rollup") {
      // A rollup refused before it was planned has no recorded base; its
      // record names it `<base>` or `<base>.<measure>`, so a source the
      // extract reads in its file is its base when the record starts with
      // that source's name. Matched forward, never split: every definition
      // the extract reads is in `reads`, so no match means it reads none.
      // More than one candidate base names none: unresolved.
      const recorded = names.refusedRollups?.[sourceID]?.baseSourceName;
      if (recorded) return { origin, base: recorded };
      const bases = readIn(refused.modelPath).filter(
         (name) => refused.name === name || refused.name.startsWith(`${name}.`),
      );
      if (bases.length > 1) return "unresolved";
      return bases.length === 1 ? { origin, base: bases[0] } : undefined;
   }
   if (origin === "view") return viewOf(sourceID, names);
   if (origin === "query") return { origin, query: queryOf(refused.name) };
   return {
      origin: origin as "persist" | "materialize",
      source: refused.name,
   };
}

function viewOf(sourceID: string, names: PlanNames): Stored | "unresolved" {
   const view = names.persistedViews?.[sourceID];
   return view
      ? { origin: "view", source: view.sourceName, view: view.viewName }
      : "unresolved";
}

/** A persisted query's name: its build source's, less the fixed `__query` suffix. */
function queryOf(buildSourceName: string): string {
   return buildSourceName.endsWith(QUERY_SUFFIX)
      ? buildSourceName.slice(0, -QUERY_SUFFIX.length)
      : buildSourceName;
}

const QUERY_SUFFIX = "__query";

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

/** The name a view is declared on, or a stored source's own name. */
function viewSourceOf(s: Stored): string {
   switch (s.origin) {
      case "persist":
      case "materialize":
      case "view":
         return s.source;
      case "rollup":
         return s.base;
      case "query":
         return s.query;
   }
}

const IDENTIFIER = "(`(?:[^`]|``)*`|[A-Za-z_][A-Za-z0-9_]*)";
const HEAD = new RegExp(`^\\s*${IDENTIFIER}\\s*(?:->\\s*${IDENTIFIER})?`);
/** A `+ { … }` refinement right after a view call. */
const REFINED = /^\s*\+\s*\{/;
const DEFINED = new RegExp(
   `^\\s*(?:(?:source|query)\\s*:\\s*)?${IDENTIFIER}\\s+is\\s+`,
);

function unquoted(name: string): string {
   return name.startsWith("`") ? name.slice(1, -1).replace(/``/g, "`") : name;
}

/**
 * The calls an extract's query makes at its head: `<head>` or
 * `<head> -> <view>` (and whether a `+ { … }` refines the view), then the same of the definition its head names when
 * that is one it reads (a query, or a query-shaped source), in turn.
 */
function headCallsOf(
   expression: string,
   reads: readonly { name: string; text: string }[],
): { head: string; view: string; refined: boolean }[] {
   const out: { head: string; view: string; refined: boolean }[] = [];
   const seen = new Set<string>();
   let text: string | undefined = expression;
   while (text !== undefined) {
      const m = HEAD.exec(text);
      if (!m) break;
      const head = unquoted(m[1]);
      if (m[2]) {
         out.push({
            head,
            view: unquoted(m[2]),
            refined: REFINED.test(text.slice(m[0].length)),
         });
      }
      if (seen.has(head)) break;
      seen.add(head);
      const def = reads.find((r) => r.name === head)?.text;
      const named = def ? DEFINED.exec(def) : null;
      text = def && named ? def.slice(named[0].length) : undefined;
   }
   return out;
}

/** Whether a definition's text declares a view named `view` of its own. */
function declaresView(text: string, view: string): boolean {
   const name = view.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
   return new RegExp(`\\bview\\s*:\\s*(?:\`${name}\`|${name})\\s+is\\b`).test(
      text,
   );
}
