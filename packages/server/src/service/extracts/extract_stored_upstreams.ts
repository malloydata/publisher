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
 * is refused alone: its readers answer 409 `SOURCE_REFUSED` (its own
 * `extract-*` finding) naming that
 * upstream, and the load does not fail.
 *
 * A view's and a rollup's author names come from the plan's own records
 * ({@link PlanNames}), never from splitting a build source's name. A stored
 * table whose names those records do not give, and that a source the
 * extract reads may own (its build source starts with that source's name),
 * refuses the extract too: it may read that table, so it is never built
 * from the origin.
 *
 * An extract that reads a stored source with an argument other than its
 * default (`s(cat is 'B')`) is refused alone as well: the table holds the
 * rows of the default. So is each extract built from that one's copy.
 *
 * Pure.
 */

import { posix } from "path";
import type {
   PlannedExtract,
   StoredUpstreamPlan,
} from "../materialization/domain/extract_generation";
import type { BuildPlan } from "../materialization/domain/types";
import { untypedRead, untypedText } from "../inputs/untyped_reads";
import {
   isUnreadTable,
   upstreamTableKey,
   type UpstreamSchemaReadings,
} from "../materialization/domain/upstream_schemas";
import { queryNameOfBuildName } from "../materialization/domain/table_name";

/** The code of an extract that reads a stored table the build plan refused, or a column no database types. */
export const EXTRACT_UPSTREAM_REFUSED = "extract-upstream-refused";

type PlanSource = NonNullable<BuildPlan["sources"]>[string];
type Refused = NonNullable<BuildPlan["refusedSources"]>[string];

/**
 * The author names the plan records beside its wire entries, by the
 * sourceID of a plan entry or refusal record: each persisted view's source
 * and view, and each refused rollup's base.
 */
interface PlanNames {
   persistedViews?: Readonly<
      Record<string, { sourceName: string; viewName: string }>
   >;
   refusedRollups?: Readonly<Record<string, { baseSourceName: string }>>;
}

/**
 * Whether `planned` reads columns of a table that `readings` say nothing of.
 * A read that failed is no such case: the next load reads again, and an outage
 * takes no built copy away.
 */
function isNeverRead(
   planned: PlannedExtract,
   read: NonNullable<PlannedExtract["tableReads"]>[number],
   readings: UpstreamSchemaReadings,
): boolean {
   const files = (planned.packageFiles ?? []).map(
      (path) => [upstreamTableKey({ ...read, table: path }), [path]] as const,
   );
   if (read.columns.length === 0 || readings[upstreamTableKey(read)]) {
      return false;
   }
   // `packageFiles` has a file by its path from the package's folder.
   const table = posix.normalize(read.table.replace(/\\/g, "/"));
   return isUnreadTable({ ...read, table }, readings, new Map(files));
}

/**
 * `planned` with each extract refused alone that reads a column of a table
 * whose type no database gives, by the tables' `readings`: nothing would show
 * that the type changed. One already refused keeps its refusal.
 */
export function withUntypedReads(
   planned: readonly PlannedExtract[],
   readings: UpstreamSchemaReadings,
): PlannedExtract[] {
   return planned.map((p) => {
      if (p.refusal) return p;
      for (const read of p.tableReads ?? []) {
         const found = isNeverRead(p, read, readings)
            ? { neverRead: true as const }
            : untypedRead(
                 read.columns,
                 readings[upstreamTableKey(read)],
                 read.tableColumns,
              );
         if (!found) continue;
         const { message, detail } = untypedText(p.target, read, found);
         return {
            ...p,
            refusal: {
               code: EXTRACT_UPSTREAM_REFUSED,
               message,
               detail,
               fixedBy: "author",
               why: "an extract is built only from columns whose types a database gives",
               fix: [],
            },
         };
      }
      return p;
   });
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
   const joined = plan.flatMap((p): PlannedExtract[] => {
      const found = storedUpstreamsOf(p, buildPlan, names);
      if (found.upstreams.length === 0 && !found.refused) {
         const { storedUpstreams: _none, ...rest } = p;
         return p.argumentsUnread ? [] : [rest];
      }
      // An extract reading both another extract and a stored table is
      // refused at plan time: no build reads both.
      const refused =
         found.refused ??
         (p.argumentsUnread
            ? unreadArgumentRefusal(p.target, found.upstreams[0].label)
            : undefined) ??
         (found.upstreams.length > 0 && (p.upstreams ?? []).length > 0
            ? mixedChainRefusal(p.target, p.upstreams, found.upstreams)
            : undefined);
      return [
         {
            ...p,
            storedUpstreams: found.upstreams,
            ...(refused && !p.refusal ? { refusal: refused } : {}),
         },
      ];
   });
   return withArgumentsPassedOn(joined);
}

/**
 * `plan` with each extract built from one refused for an argument
 * ({@link argumentRefusal}) refused too, through a chain of any length: its
 * copy may hold what the refused one's did.
 */
function withArgumentsPassedOn(plan: PlannedExtract[]): PlannedExtract[] {
   const refused = new Set(
      plan
         .filter((p) => p.refusal?.why === ARGUMENT_WHY)
         .map((p) => p.target.toLowerCase()),
   );
   const out = [...plan];
   for (let grew = refused.size > 0; grew; ) {
      grew = false;
      out.forEach((p, i) => {
         const from = p.upstreams?.find((u) => refused.has(u));
         if (!from || p.refusal) return;
         out[i] = {
            ...p,
            refusal: {
               code: EXTRACT_UPSTREAM_REFUSED,
               message: `${p.target} reads the extract ${from}, which is refused because it reads a stored source with an argument other than its default: an extract is built from the copy of the extract it reads, so it is not built. Correct ${from}, as its own finding says`,
               why: ARGUMENT_WHY,
               fix: [],
            },
         };
         refused.add(p.target.toLowerCase());
         grew = true;
      });
   }
   return out;
}

const ARGUMENT_WHY =
   "a stored table holds the rows of its source's default arguments, so no table holds the rows this query reads";

/** The refusal of an extract that passes an argument and does not compile, over the stored `source`. */
function unreadArgumentRefusal(
   target: string,
   source: string,
): NonNullable<PlannedExtract["refusal"]> {
   return {
      code: EXTRACT_UPSTREAM_REFUSED,
      message: `${target} reads ${source}, a source or one built on it with an argument, and its query does not compile, so it cannot be told whether it asks for the rows of the default, which the stored table of ${source} holds. Correct the query; Malloy keeps no argument past a second definition over the call`,
      why: ARGUMENT_WHY,
      fix: [],
   };
}

/** The refusal of an extract that reads the stored `source` with other arguments than its defaults. */
function argumentRefusal(
   target: string,
   source: string,
   params: readonly string[],
): NonNullable<PlannedExtract["refusal"]> {
   return {
      code: EXTRACT_UPSTREAM_REFUSED,
      message: `${target} reads ${source} with an argument other than its default (${params.join(", ")}), and the stored table of ${source} holds the rows of the default: an extract is built over the stored table its query reads, never from the origin's raw rows, so it is not built. Write the extract over what ${source} is built from, with a \`where:\` for the rows it needs, or read ${source} at its default`,
      why: ARGUMENT_WHY,
      fix: [],
   };
}

/**
 * The refusal of an extract that reads both the package's own
 * extracts (`extracts`) and a stored table (`stored`): a chained build reads
 * only the upstream extracts' generations, and a build over stored tables
 * reads only those, so no build reads both. Refused alone, at plan time,
 * rather than failing every build with a message about the managed database.
 */
function mixedChainRefusal(
   target: string,
   extracts: readonly string[],
   stored: readonly StoredUpstreamPlan[],
): NonNullable<PlannedExtract["refusal"]> {
   const extract = [...extracts].sort()[0];
   const table = [...stored.map((u) => u.label)].sort()[0];
   return {
      code: EXTRACT_UPSTREAM_REFUSED,
      message: `${target} reads both the extract ${extract} and the stored table of ${table}: an extract is built either from the package's own extracts or over its stored tables, never both, so it is not built. Read ${table} through an extract of its own, or read it without ${extract}`,
      why: `a chained extract reads only the package's own extracts, and ${table} is a stored table`,
      fix: [],
   };
}

/**
 * The stored tables `p`'s query reads, by the plan's entries, and the
 * refusal its upstreams decide when every table that would answer one is
 * refused.
 */
export function storedUpstreamsOf(
   p: Pick<
      PlannedExtract,
      "reads" | "queryExpression" | "target" | "viewReads" | "argumentReads"
   >,
   buildPlan: Pick<BuildPlan, "sources" | "refusedSources"> | null | undefined,
   names: PlanNames = {},
): { upstreams: StoredUpstreamPlan[]; refused?: PlannedExtract["refusal"] } {
   const reads = p.reads ?? [];
   const read = new Set(reads.map((r) => keyOf(r.modelPath, r.name)));
   const readsName = (modelPath: string | undefined, name: string) =>
      read.has(keyOf(modelPath ?? "", name));
   // The calls the query makes at its head: its own, and that of each query
   // or query-shaped source its head names, in turn. They decide only which
   // of the views it reads a stored table can answer.
   const steps = headCallsOf(p.queryExpression ?? "", reads);
   const texts = [p.queryExpression ?? "", ...reads.map((r) => r.text)];
   // A stored query at the head, called as written: its table answers what
   // its own text reads, so the views it reaches at the head are its own.
   const storedQueryAtHead = (q: string) =>
      steps[0]?.head === q && !steps[0].refined && steps[0].view === undefined;
   const heldByStoredQuery = new Set<string>();
   for (const source of Object.values(buildPlan?.sources ?? {})) {
      if (source.origin !== "query") continue;
      const q = queryNameOfBuildName(source.name);
      if (readsName(source.modelPath, q) && storedQueryAtHead(q)) {
         heldByStoredQuery.add(q);
      }
   }
   /**
    * How the query reads a stored view `s`: not at all, by a call at its head
    * a stored table answers, or another way no stored table answers (why).
    * Decided from the compiled query (`viewReads`) where it was read, and
    * from the text where it was not: every mention of the view anywhere the
    * query reads, its declaration aside, is a read, so a miss refuses.
    */
   const viewRead = (
      modelPath: string | undefined,
      s: Extract<Stored, { origin: "view" }>,
   ): "none" | "call" | { refuse: Refusal } => {
      if (!readsName(modelPath, s.source)) return "none";
      const ir = p.viewReads?.find(
         (r) =>
            r.modelPath === (modelPath ?? "") &&
            r.source === s.source &&
            r.view === s.view,
      );
      const calls = steps.filter((c) => c.view === s.view);
      // A call the compiled query reads as another source's view of the same
      // name (an inherited `by_id` of another base) is not this view's.
      const theirs = calls.filter((c) =>
         p.viewReads?.some(
            (r) =>
               r.head &&
               r.view === s.view &&
               r.source !== s.source &&
               c.head !== s.source,
         ),
      );
      let head = ir?.head ?? false;
      let other = ir?.other ?? false;
      if (ir?.unlocated || !p.viewReads) {
         // Not read from the compiled query, or a view whose copied stages
         // carry no location there: every mention of it anywhere the query
         // reads, its declaration aside, is a read.
         const mentions =
            texts.reduce((n, t) => n + mentionsOf(t, s.view), 0) -
            theirs.length;
         const own = calls.filter((c) => !theirs.includes(c));
         head = own.length > 0;
         other = mentions > own.length;
      } else if (!ir) {
         // Located in the compiled query and reached nowhere there: only an
         // explicit call at the head the query does not give to another
         // source's view of the same name is still a read.
         head = calls.some((c) => !theirs.includes(c));
      }
      if (!head && !other) return "none";
      if (head && !other && heldByStoredQuery.size > 0) return "none";
      const call = calls.find((c) => c.head === s.source);
      if (head && !other && call && !call.refined) return "call";
      if (call?.refined) return { refuse: { kind: "refined" } };
      const through = calls.find(
         (c) => c.head !== s.source && !theirs.includes(c),
      );
      if (through) return { refuse: { kind: "through", name: through.head } };
      return { refuse: { kind: "other" } };
   };
   /** The stored definitions whose tables the query is read from. */
   const answering = new Set<string>();
   const refusedViews: { label: string; why: Refusal }[] = [];
   const readsStored = (modelPath: string | undefined, s: Stored): boolean => {
      switch (s.origin) {
         case "persist":
         case "materialize":
            return readsName(modelPath, s.source);
         case "rollup":
            return readsName(modelPath, s.base);
         case "query":
            return readsName(modelPath, s.query);
         case "view": {
            const read = viewRead(modelPath, s);
            if (typeof read === "object") {
               refusedViews.push({ label: labelOf(s), why: read.refuse });
            }
            return read === "call";
         }
      }
   };
   // A refined call of a stored query (`q + { … }`): the query leg answers
   // only the query as written.
   const refinedQueries: string[] = [];
   const noteRefined = (s: Stored) => {
      if (
         s.origin === "query" &&
         steps.some((c) => c.head === s.query && c.refined && !c.view)
      ) {
         refinedQueries.push(s.query);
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
      if (!readsStored(source.modelPath, stored)) continue;
      if (stored.origin === "rollup") {
         rollupBases.add(keyOf(source.modelPath ?? "", stored.base));
      }
      noteRefined(stored);
      if (stored.origin !== "query") {
         answering.add(
            keyOf(
               source.modelPath ?? "",
               stored.origin === "rollup" ? stored.base : stored.source,
            ),
         );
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
      if (!readsStored(refused.modelPath, stored)) continue;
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
   // A read inside another stored source, or a stored query as written, is
   // answered from that one's table; a join a later stage adds is not in it.
   const otherwise = p.argumentReads?.find(
      (r) =>
         (heldByStoredQuery.size === 0 ||
            /\bjoin_(?:one|many|cross)\b/i.test(p.queryExpression ?? "")) &&
         answering.has(keyOf(r.modelPath, r.source)) &&
         !r.within.some((w) => answering.has(keyOf(w.modelPath, w.source))),
   );
   if (otherwise) {
      return {
         upstreams,
         refused: argumentRefusal(
            p.target,
            otherwise.source,
            otherwise.arguments,
         ),
      };
   }
   refusedViews.sort((a, b) =>
      a.label < b.label ? -1 : a.label > b.label ? 1 : 0,
   );
   if (refusedViews.length > 0) {
      const { label, why } = refusedViews[0];
      return { upstreams, refused: viewRefusal(p.target, label, why) };
   }
   refinedQueries.sort();
   if (refinedQueries.length > 0) {
      const query = refinedQueries[0];
      return {
         upstreams,
         refused: {
            code: EXTRACT_UPSTREAM_REFUSED,
            message: `${p.target} refines the stored query ${query} (\`+ { … }\`), and a persisted query's table answers only the query as written: refine its result in a later stage (\`-> { … }\`). An extract is built over the stored table its query reads, never from the origin's raw rows, so it is not built`,
            why: `no stored table answers a refined call of ${query}`,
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
   if (origin === "query")
      return { origin, query: queryNameOfBuildName(source.name) };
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
   // Never planned, so never a table: it is read live, like an unstored source.
   if (refused.reason === "dot_directory") return undefined;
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
   if (origin === "query")
      return { origin, query: queryNameOfBuildName(refused.name) };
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

const IDENTIFIER = "(`(?:[^`]|``)*`|[A-Za-z_][A-Za-z0-9_]*)";
const HEAD = new RegExp(`^\\s*${IDENTIFIER}\\s*(?:->\\s*${IDENTIFIER})?`);
/** A `+ { … }` refinement right after a view call. */
const REFINED = /^\s*\+\s*\{/;
const DEFINED = new RegExp(
   `^\\s*(?:(?:source|query)\\s*:\\s*)?${IDENTIFIER}\\s+is\\s+`,
   "i",
);

function unquoted(name: string): string {
   return name.startsWith("`") ? name.slice(1, -1).replace(/``/g, "`") : name;
}

/**
 * The calls an extract's query makes at its head, one per definition its
 * head names: `<head>`, `<head> -> <view>`, and whether a `+ { … }` refines
 * what it calls; then the same of the definition its head names when that is
 * one it reads (a query, or a query-shaped source), in turn.
 */
function headCallsOf(
   expression: string,
   reads: readonly { name: string; text: string }[],
): { head: string; view?: string; refined: boolean }[] {
   const out: { head: string; view?: string; refined: boolean }[] = [];
   const seen = new Set<string>();
   let text: string | undefined = expression;
   while (text !== undefined) {
      const m = HEAD.exec(text);
      if (!m) break;
      const head = unquoted(m[1]);
      out.push({
         head,
         ...(m[2] ? { view: unquoted(m[2]) } : {}),
         refined: REFINED.test(text.slice(m[0].length)),
      });
      if (seen.has(head)) break;
      seen.add(head);
      const def = reads.find((r) => r.name === head)?.text;
      const named = def ? DEFINED.exec(def) : null;
      text = def && named ? def.slice(named[0].length) : undefined;
   }
   return out;
}

/**
 * How many times `text` names `view`, its own declarations
 * (`view: <view> is`) aside: a call, a nest, a field path through it, a view
 * built on it.
 */
function mentionsOf(text: string, view: string): number {
   const name = view.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
   const token = `(?:\`${name}\`|(?<![A-Za-z0-9_])${name}(?![A-Za-z0-9_]))`;
   const all = text.match(new RegExp(token, "g"))?.length ?? 0;
   const declared =
      text.match(new RegExp(`\\bview\\s*:\\s*${token}\\s+is\\b`, "gi"))
         ?.length ?? 0;
   return all - declared;
}

/** Why no stored table answers a read of a stored view. */
type Refusal =
   | { kind: "refined" }
   | { kind: "through"; name: string }
   | { kind: "other" };

function viewRefusal(
   target: string,
   label: string,
   why: Refusal,
): NonNullable<PlannedExtract["refusal"]> {
   const declaring = label.slice(0, label.lastIndexOf("."));
   const notBuilt =
      "An extract is built over the stored table its query reads, never from the origin's raw rows, so it is not built";
   switch (why.kind) {
      case "refined":
         return {
            code: EXTRACT_UPSTREAM_REFUSED,
            message: `${target} refines the stored view ${label} (\`+ { … }\`), and a persisted view's table answers only the view as written: call the view without a refinement, or refine the result in a later stage (\`-> { … }\`). ${notBuilt}`,
            why: `no stored table answers a refined call of ${label}`,
            fix: [],
         };
      case "through":
         return {
            code: EXTRACT_UPSTREAM_REFUSED,
            message: `${target} calls the stored view ${label} through ${why.name}, and a persisted view's table answers only a call on its declaring source: call the view on ${declaring}. ${notBuilt}`,
            why: `no stored table answers ${why.name}'s call of ${label}`,
            fix: [],
         };
      case "other":
         return {
            code: EXTRACT_UPSTREAM_REFUSED,
            message: `${target} reads the stored view ${label} other than by calling it at the head of its query (a nest, a join, an extension, a query-shaped source over it, or another view built on it), and a persisted view's table answers only \`${declaring} -> ${label.slice(declaring.length + 1)}\` at a query's head, before any later stage: call it there. ${notBuilt}`,
            why: `no stored table answers ${target}'s read of ${label}`,
            fix: [],
         };
   }
}
