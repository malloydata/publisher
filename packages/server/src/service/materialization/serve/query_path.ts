// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The path report: what answered a query and why.
 *
 * Built after the query runs, from three things Publisher already has:
 *
 * - the router's decision ({@link routeQuery}'s `considered`), which says how
 *   each candidate (the view, query, rollup and served legs) fared;
 * - the build-manifest entries the run that answered actually read, which say
 *   which database table answered: a database `#@ persist` table (or rollup)
 *   Malloy substituted through the manifest, a tier that never reaches the
 *   router. Read from Malloy's own lookup, never from the SQL text;
 * - the package's catalog of materialized tables (its build plan, bound
 *   manifest and the served copy's bindings), read against the queried source's
 *   chain, with the serve verdict of every table no query can be answered
 *   from, so a skip says why the table will not serve rather than only that it
 *   did not.
 *
 * Reporting only: nothing here changes which table answers, and a report that
 * cannot be assembled is left off the result rather than failing the query.
 *
 * Tables are named by `tableId`, the source's content address
 * (`sourceEntityId`), which the build plan, the manifest and every build
 * instruction already key on. One the plan refused to build before its address
 * was computed is named without it.
 *
 * Pure apart from the IR reads: no I/O, so it is unit-tested on fixtures and
 * on real compiled queries.
 */

import { verdictReasonFacts } from "./serve_verdict";
import { rollupCompanionURLOf } from "../text/read_text";
import { fieldAt, isAggregateExpression } from "../../model/ir/fields";
import { parseSourceID } from "../../core/source_identity";
import { recordedTimezoneOf } from "../../model/ir/compiled_model";
import type { components } from "../../../api";
import type { ConsideredVariant } from "../../query/query_router";
import type { FreshnessManifest } from "../domain/types";
import type { TableOrigin } from "../domain/table_plans";
import { forEachFieldPath } from "../../model/ir/array_query";
import { declineOfCode, LOST_DETAIL } from "../domain/leg_decline";
import {
   rollupQueryKind,
   type RollupQueryFacts,
   type RollupQueryKind,
   type RollupReach,
} from "./rollup_query_kind";

export type ApiQueryPath = components["schemas"]["QueryPath"];
type ApiQueryShape = components["schemas"]["QueryShape"];
type ApiCandidate = components["schemas"]["QueryPathCandidate"];
type ApiNearby = components["schemas"]["QueryPathNearby"];
type ApiServer = components["schemas"]["QueryPathServer"];
type SkipReason = components["schemas"]["SkipReason"];
type ApiWarning = components["schemas"]["QueryPathWarning"];

/** At most this many nearby tables are reported, nearest first. */
export const MAX_NOT_CONSIDERED = 10;

/** One source the package's build plan materializes. */
export interface PlannedTable {
   /** `<declared name>@<file URL>`; never sent on the wire (it is a file path). */
   sourceID: string;
   name: string;
   /** The content address: the table's `tableId` in the path report. */
   sourceEntityId: string;
   origin: TableOrigin;
   /**
    * The key Malloy files the table under in a build manifest, where it is
    * not `sourceEntityId` (an address foldDistinctTableNames moved): a
    * database persisted view or query is substituted under it.
    */
   compilerKey?: string;
   /**
    * The model the plan entry came from. A rollup has no stable `sourceID` on
    * the model side, so it is matched to its plan by name within its model.
    */
   modelPath?: string;
   /**
    * A rollup's columns as its build source declares them (Malloy types), the
    * types its stored table is read back as: the build casts to them, and the
    * rollup leg checks each stored column against them.
    */
   columns?: readonly { name: string; type: string }[];
}

/**
 * A table no query can be answered from, by its serve verdict: every planned
 * source sharing its `sourceEntityId` has a `live` verdict for a
 * reason other than staleness (which the report decides per query, from the
 * freshness window it reads now).
 */
export interface LiveTableVerdict {
   /** The verdict's reason: `unreachable`, `row_level_gate`, `refused`. Open. */
   reason: string;
   /** The source a query names to reach it: a rollup's base, else its own. */
   sourceName: string;
}

/**
 * The package's materialized tables, as the path report reads them. Read per
 * query from the package, so a rebind or a new plan is seen at once.
 */
export interface MaterializedTableCatalog {
   /** Every planned source, keyed by `sourceID`. */
   planned: ReadonlyMap<string, PlannedTable>;
   /** The database tables bound now, keyed by `sourceEntityId`. */
   bound: Readonly<FreshnessManifest>;
   /**
    * The tables whose serve verdict says no query is answered from them,
    * keyed by {@link liveVerdictKey}. Absent
    * when the verdicts are not known.
    */
   liveVerdicts?: ReadonlyMap<string, LiveTableVerdict>;
   /**
    * Each planned source's own serve verdict when it is `live` for a reason
    * other than staleness, keyed by `sourceID`. A source can be live while the
    * table it shares serves another source (a gated extension the eligibility
    * gate refused, beside its base), which {@link liveVerdicts} cannot say.
    * Absent when the verdicts are not known.
    */
   sourceVerdicts?: ReadonlyMap<string, LiveTableVerdict>;
   /**
    * The declarations the plan refused to build
    * (`BuildPlan.refusedSources`), keyed by `sourceID`: one with no entry in
    * {@link planned} has no table a report can address. Read by the index
    * query guard's `unbuiltReason` too. Absent when the plan is not known.
    */
   refused?: ReadonlyMap<string, RefusedTable>;
}

/** What a report reads of a refusal record. */
type RefusedTable = Pick<
   components["schemas"]["RefusedSource"],
   "name" | "tier" | "origin" | "modelPath"
>;

/** The key of {@link MaterializedTableCatalog.liveVerdicts}. */
export function liveVerdictKey(sourceEntityId: string): string {
   return `database:${sourceEntityId}`;
}

/**
 * A served copy binding, as the report reads it: a database `#(materialize)`
 * or `#@ persist` table the served copy reads on the source's own
 * connection.
 */
export interface ServedCopyTable {
   /** The source it materializes, or a rollup's synthesized name. */
   sourceName: string;
   sourceIDs?: readonly string[];
   origin?: TableOrigin;
   tablePath: string;
   freshAsOf?: string;
}

/** A rollup this model's pre-aggregation plans. */
interface ModelRollup {
   rollupSourceName: string;
   baseSourceName: string;
   baseSourceID?: string;
   /** How the query reaches it; absent when it does not. */
   reach?: RollupReach;
   /** The grain dimensions a query may name (none `private` or `internal`). */
   grain?: readonly string[];
   /** A `#(rollup)` rollup, which the router's rollup leg answers. */
   variant?: boolean;
}

/** One table the report can name, with what is known about it now. */
interface TableState {
   /** Internal identity, for de-duplication; never sent. */
   key: string;
   /**
    * The content address. Absent for a binding the plan does not know (a
    * plan that failed to compute): such a table is never named on the wire,
    * since its only other name is a physical table path.
    */
   tableId?: string;
   kind: "materialized" | "rollup" | "view" | "query";
   /** The mechanism that declared it, when known. */
   origin?: TableOrigin;
   /** Built and bound, but withheld: past its freshness bound. */
   stale: boolean;
   /** Not bound to the package at all. */
   unbuilt: boolean;
   /** The plan refused to build it, and computed no address for it. */
   refused?: boolean;
   dataAsOf?: string;
   /** For a database table: the name the SQL substitutes. */
   tableName?: string;
   /** For a table the served copy reads through a binding: the binding. */
   binding?: ServedCopyTable;
   /** For a rollup: its synthesized source name. */
   rollupName?: string;
   /** A `#(rollup)` rollup: the rollup leg decides it. */
   variant?: boolean;
   /** The source it materializes; for a rollup, the source it rolls up. */
   sourceName?: string;
   /** For a rollup: its grain dimensions a query may name. */
   grain?: readonly string[];
   /** For a rollup: what kind of query met it. */
   queryKind?: RollupQueryKind;
}

/** What happened to the query, as the model saw it. */
export interface QueryPathInput {
   shape: ApiQueryShape;
   /** The model the query ran in, to match a rollup to its plan. */
   modelPath?: string;
   /** The queried source's `sourceID`s, nearest first (see `sourceChain` in plan/source_map). */
   chain: readonly string[];
   catalog: MaterializedTableCatalog | undefined;
   /**
    * The database tables inside their freshness window now (the per-query
    * build manifest's keys). Undefined treats every bound table as fresh.
    */
   freshDatabase?: ReadonlySet<string>;
   /**
    * The tables read past their freshness window and within their bound at
    * the pin, by content address (docs/inputs.md, §5): one that answers is
    * marked `stale` on `servedBy`.
    */
   staleTables?: ReadonlySet<string>;
   /** Whether the table at an address is not where its connection points, at the pin. */
   isLost?(address: string): boolean;
   /** This model's served copy bindings, and the fresh subset of them. */
   storage: {
      all: readonly ServedCopyTable[];
      fresh: readonly ServedCopyTable[];
   };
   rollups: readonly ModelRollup[];
   /** What the query says of itself, for each rollup it met. */
   rollupQuery?: RollupQueryFacts;
   /** The router's decision; empty when no candidate existed. */
   considered: readonly ConsideredVariant[];
   /** For a served copy answer: the bindings whose tables the routed query read. */
   storageTablesRead?: readonly ServedCopyTable[];
   /**
    * For a rollup answer: the other stored tables its variant read (a joined
    * side), each of which marks the answer stale when past its window.
    */
   rollupTablesRead?: readonly ServedCopyTable[];
   /**
    * The `sourceID`s the queried source's own `%{}` embeds read, when it is
    * a `.sql()` source (`ownSqlEmbedReach`): the tables of a union it reads
    * in its own place, each named `used`.
    */
   sqlEmbedReach?: ReadonlySet<string>;
   /** The tables only the served copy reads (`#(materialize)`): its decision is theirs. */
   servedCopyTables?: ReadonlySet<string>;
   /**
    * For a table only the served copy reads that it leaves as written for
    * its columns (`column_types`): the columns, named, by table path. The
    * table's `detail` when the served copy declined with none of its own.
    */
   servedCopyDetails?: ReadonlyMap<string, string>;
   /** For a served copy answer: `served_copy` when the served copy on `virtual` answered. */
   via?: "served_copy";
   /**
    * The routed stored read failed at run time and the query ran live. Its
    * error is logged, never reported: it can carry table paths.
    */
   runFailed?: boolean;
   /**
    * The manifest keys (`sourceEntityId`s) the run that answered read, from
    * Malloy's manifest lookup: the database tables it substituted.
    */
   databaseRead?: ReadonlySet<string>;
   /**
    * For a query the rollup leg answered: the rollup it answered from (its
    * synthesized source name).
    */
   rollupMember?: string;
   /**
    * The table of the persisted view the query calls (`#@ persist` on a view),
    * or of the persisted named query it calls (`kind: "query"`), when
    * it calls one: tried before every other table.
    */
   view?: {
      kind?: "query";
      tableId?: string;
      built: boolean;
      stale: boolean;
      /** The plan refused to build it, and computed no address for it. */
      refused?: boolean;
      dataAsOf?: string;
   };
   /** The `sourceID` chain of every source in the model, for `notConsidered`. */
   chains: ReadonlyMap<string, readonly string[]>;
   /**
    * Whether the caller may see a source by this name: the discovery surface
    * (export curation and the package's query boundary), or everything when
    * the caller may see hidden sources. Absent admits every name.
    */
   isVisibleSource?: (sourceName: string) => boolean;
}

/**
 * Assemble the path report. `considered` lists the served copy's tables,
 * then rollups, then database tables nearest first: not the order the
 * router tries the legs (`makeLegs`: persisted results, then rollups, then
 * the served copy).
 */
export function buildQueryPath(input: QueryPathInput): ApiQueryPath {
   const onChain = new Set(input.chain);
   // One decision per kind; where two candidates share a kind (the v1 and
   // `#(rollup)` rollup legs), the one that answered.
   const decided = new Map<ConsideredVariant["kind"], ConsideredVariant>();
   for (const c of input.considered) {
      if (!decided.has(c.kind) || c.outcome === "used") decided.set(c.kind, c);
   }
   // The served copy's decision is the stored tables' decision.
   const servedCopyAnswered = input.via === "served_copy";
   const storageDecision = decided.get("served");
   const rollupDecision = decided.get("rollup");
   // Computed once per report.
   const freshStorage = new Set(input.storage.fresh.map((b) => b.tablePath));
   const tables = tablesFor(input, onChain, freshStorage, storageDecision);
   const tally = pathTally(input);

   const viewAnswer = viewTableDecision(input, tally, decided, onChain);
   if (viewAnswer) return viewAnswer;

   const storageAnswered = storageTableDecisions(
      input,
      tally,
      tables,
      decided,
      storageDecision,
      freshStorage,
   );

   const rollupAnswered = databaseRollupDecisions(
      input,
      tally,
      tables,
      rollupDecision,
      rollupMemberDeclines(input.considered),
      storageAnswered,
   );
   const { considered, skipped, markUsed, skip } = tally;
   // A table the served copy read (its decision names the table) is built,
   // whatever the catalog this report reads says: it is never NOT_BUILT.
   const servedCopyRead = (t: TableState) =>
      t.tableId !== undefined &&
      storageDecision?.tableIds?.includes(t.tableId) === true;

   // Database `#@ persist`: Malloy substitutes the bound table into whatever
   // runnable answered, unless a stored variant replaced the source.
   if (!storageAnswered && !rollupAnswered) {
      let answered = false;
      // The served copy reads the queried source's own database table, the
      // nearest on its chain: a gate it could not keep there is why that
      // table did not answer, and is named rather than dropped.
      let gateNamed = false;
      for (const t of tables) {
         if (
            t.kind !== "materialized" ||
            (t.unbuilt && !servedCopyRead(t)) ||
            t.binding
         ) {
            continue;
         }
         if (t.stale) {
            skip(t, "STALE");
         } else if (!answered && readByRun(input, t)) {
            markUsed(t);
            answered = true;
         } else if (
            !gateNamed &&
            storageDecision?.reason === "row_level_gate" &&
            storageDecision.outcome !== "used"
         ) {
            skip(t, "ROW_LEVEL_GATE");
            gateNamed = true;
         } else if (
            storageDecision !== undefined &&
            (storageDecision.code === "served_copy_column_left_out" ||
               storageDecision.code === "served_copy_other_arguments" ||
               declineOfCode(storageDecision.code)?.code === "served_copy") &&
            storageDecision.outcome !== "used" &&
            t.tableId !== undefined &&
            storageDecision.tableIds?.includes(t.tableId)
         ) {
            // The served copy read this table and declined the query for it
            // (a stored column its type leaves out, other arguments than the
            // table's, or a read admission
            // declined: a scope, a filter or the result the table does not
            // compare as its source does): that is why it was not read.
            skip(
               t,
               skipReasonOf(storageDecision),
               storageDecision.callerDetail,
               undefined,
               declinedOf(storageDecision),
            );
         } else if (
            !gateNamed &&
            storageDecision?.code === "served_copy_not_served" &&
            storageDecision.outcome !== "used" &&
            storageDecision.tableIds === undefined
         ) {
            // The served copy declined the query whole (a row-level gate it
            // cannot graft, or no table it re-roots on the query's chain):
            // the nearest table on the chain is the one it did not read,
            // named as the served copy names its own.
            skip(
               t,
               skipReasonOf(storageDecision),
               storageDecision.callerDetail,
               declineOfCode(storageDecision.code)?.code,
               declinedOf(storageDecision),
            );
            gateNamed = true;
         }
      }
   }

   for (const t of tables) {
      if (t.refused) tally.refuse(t);
      else if (t.unbuilt && !servedCopyRead(t)) skip(t, "NOT_BUILT");
   }

   // Stale is a fact of every table the answer read, not only the one
   // `servedBy` names: a joined side, or a second `%{}` embed.
   if (!input.runFailed) {
      for (const id of input.databaseRead ?? []) tally.noteRead(id);
      for (const b of [
         ...(input.storageTablesRead ?? []),
         ...(input.rollupTablesRead ?? []),
      ]) {
         tally.noteRead(stateOfBinding(input, b, freshStorage).tableId);
      }
   }

   const warnings = applyServeVerdicts(considered, skipped, input);
   // A gate's skip never names what the gate reads, and a grain dimension may
   // be one: the grain is left off it, whichever decided the skip.
   for (const c of considered) {
      if (c.reason === "ROW_LEVEL_GATE" || c.code === "row_level_gate") {
         delete c.grain;
      }
   }
   return {
      query: input.shape,
      servedBy:
         servedCopyAnswered && tally.servedBy.kind === "materialized"
            ? { ...tally.servedBy, via: "served_copy" }
            : tally.servedBy,
      considered,
      notConsidered: nearbyTables(
         input,
         onChain,
         new Set(tables.map((t) => t.tableId)),
      ),
      warnings,
   };
}

/**
 * The candidates a path report names, in the order they were tried, and the
 * table that answered: what each tier's decisions add to.
 */
interface PathTally {
   considered: ApiCandidate[];
   skipped: Set<ApiCandidate>;
   readonly servedBy: ApiServer;
   markUsed(t: TableState): void;
   /**
    * A table the answer read beside the one that answered (a joined side,
    * a second `%{}` embed): past its window, it marks the answer stale.
    */
   noteRead(tableId: string | undefined): void;
   skip(
      t: TableState,
      reason: SkipReason,
      detail?: string,
      code?: string,
      declined?: Declined,
   ): void;
   /** A table the plan refused to build and gave no address: named without a `tableId`. */
   refuse(t: TableState): void;
}

/**
 * The `detail` of a table the plan refused to build: fixed, since the
 * refusal's own text names the package's sources and columns.
 */
const REFUSED_DETAIL =
   "This table is not built: the package's warnings say why.";

/** A candidate's `declineCode` and `comparison`, from the leg that declined it. */
type Declined = Pick<ApiCandidate, "declineCode" | "comparison">;

/**
 * The leg's own decline code, when `decision` carries one the decline table
 * lists, and the comparison it declined on, for the wire.
 */
function declinedOf(
   decision: Pick<ConsideredVariant, "code" | "comparison">,
): Declined {
   return {
      ...(decision.code !== undefined && declineOfCode(decision.code)
         ? { declineCode: decision.code }
         : {}),
      ...(decision.comparison ? { comparison: decision.comparison } : {}),
   };
}

/** A table's `origin` on the wire, when its mechanism is known. */
function originField(t: Pick<TableState, "origin">): {
   origin?: TableOrigin;
} {
   return t.origin ? { origin: t.origin } : {};
}

/**
 * A table's name on the wire: the source it materializes (a rollup's base)
 * and a rollup's grain, so a caller can tell two rollups of one source apart.
 * Neither is given for a source the caller cannot list, as `notConsidered`
 * never names one.
 */
function nameFields(
   t: Pick<TableState, "sourceName" | "grain">,
   isVisibleSource: QueryPathInput["isVisibleSource"],
): { sourceName?: string; grain?: string[] } {
   if (!t.sourceName) return {};
   if (isVisibleSource && !isVisibleSource(t.sourceName)) return {};
   return {
      sourceName: t.sourceName,
      ...(t.grain ? { grain: [...t.grain] } : {}),
   };
}

/**
 * An empty tally: nothing considered, the query answered live. A table of
 * `staleTables` that answers is marked `stale`.
 */
function pathTally({
   staleTables,
   isVisibleSource,
   isLost,
   rollupQuery,
}: Pick<
   QueryPathInput,
   "staleTables" | "isVisibleSource" | "isLost" | "rollupQuery"
>): PathTally {
   const metBy = ({ queryKind }: TableState) =>
      queryKind && rollupQuery
         ? { queryKind, viewCount: rollupQuery.viewCount }
         : {};
   const considered: ApiCandidate[] = [];
   // The candidates skip() recorded, whose table's serve verdict is read.
   const skipped = new Set<ApiCandidate>();
   let servedBy: ApiServer = { kind: "live" };
   let answeredStale = false;
   const markUsed = (t: TableState) => {
      if (t.tableId) {
         considered.push({
            tableId: t.tableId,
            kind: t.kind,
            ...originField(t),
            ...nameFields(t, isVisibleSource),
            ...metBy(t),
            outcome: "used",
         });
      }
      servedBy = {
         kind: t.kind,
         ...originField(t),
         ...(t.tableId ? { tableId: t.tableId } : {}),
         tier: "database",
         ...(t.dataAsOf ? { dataAsOf: t.dataAsOf } : {}),
      };
      // Any table the answer read past its window marks the answer stale.
      if (t.tableId && staleTables?.has(t.tableId)) answeredStale = true;
      if (answeredStale) servedBy = { ...servedBy, stale: true };
   };
   const noteRead = (tableId: string | undefined) => {
      if (!tableId || !staleTables?.has(tableId)) return;
      answeredStale = true;
      if (servedBy.kind !== "live") servedBy = { ...servedBy, stale: true };
   };
   const skip = (
      t: TableState,
      reason: SkipReason,
      detail?: string,
      code?: string,
      declined?: Declined,
   ) => {
      if (!t.tableId) return;
      // It counts as past its bound, whatever its age.
      if (reason === "STALE" && isLost?.(t.tableId)) detail = LOST_DETAIL;
      const candidate: ApiCandidate = {
         tableId: t.tableId,
         kind: t.kind,
         ...originField(t),
         ...nameFields(t, isVisibleSource),
         ...metBy(t),
         outcome: "skipped",
         reason,
         ...(code ? { code } : {}),
         ...(detail ? { detail } : {}),
         ...declined,
      };
      skipped.add(candidate);
      considered.push(candidate);
   };
   // Not in `skipped`: no serve verdict is keyed on a table with no address.
   const refuse = (t: TableState) => {
      considered.push({
         kind: t.kind,
         ...originField(t),
         ...nameFields(t, isVisibleSource),
         ...metBy(t),
         outcome: "skipped",
         reason: "NOT_SERVED",
         code: "refused",
         detail: REFUSED_DETAIL,
      });
   };
   return {
      considered,
      skipped,
      get servedBy() {
         return servedBy;
      },
      markUsed,
      noteRead,
      skip,
      refuse,
   };
}

/**
 * A persisted view's table, first. When it answered, nothing after
 * it was tried, so nothing after it is named: the report is returned.
 */
function viewTableDecision(
   input: QueryPathInput,
   tally: PathTally,
   decided: ReadonlyMap<ConsideredVariant["kind"], ConsideredVariant>,
   onChain: ReadonlySet<string>,
): ApiQueryPath | undefined {
   const { considered, markUsed, skip, refuse } = tally;
   const viewDecision = decided.get(
      input.view?.kind === "query" ? "query" : "view",
   );
   if (input.view) {
      const t: TableState = {
         key: `persisted-view/${input.view.tableId ?? ""}`,
         ...(input.view.tableId ? { tableId: input.view.tableId } : {}),
         kind: input.view.kind ?? "view",
         origin: input.view.kind ?? "view",
         stale: input.view.stale,
         unbuilt: !input.view.built,
         ...(input.view.dataAsOf ? { dataAsOf: input.view.dataAsOf } : {}),
      };
      if (viewDecision?.outcome === "used") {
         if (input.runFailed) {
            skip(t, "READ_FAILED");
         } else {
            markUsed(t);
            return {
               query: input.shape,
               servedBy: tally.servedBy,
               considered,
               notConsidered: nearbyTables(
                  input,
                  onChain,
                  new Set([t.tableId]),
               ),
               warnings: [],
            };
         }
      } else if (input.view.refused) {
         refuse(t);
      } else if (!input.view.built) {
         skip(t, "NOT_BUILT");
      } else if (input.view.stale) {
         skip(t, "STALE");
      } else if (viewDecision?.reason === "row_level_gate") {
         skip(t, "ROW_LEVEL_GATE");
      } else if (viewDecision && viewDecision.reason !== "not_applicable") {
         skip(
            t,
            skipReasonOf(viewDecision),
            viewDecision.callerDetail,
            undefined,
            declinedOf(viewDecision),
         );
      }
   }
   return undefined;
}

/**
 * The served copy's tables: tried only when the served copy was a candidate
 * at all (bindings present). Returns whether a stored table answered.
 */
function storageTableDecisions(
   input: QueryPathInput,
   tally: PathTally,
   tables: readonly TableState[],
   decided: ReadonlyMap<ConsideredVariant["kind"], ConsideredVariant>,
   storageDecision: ConsideredVariant | undefined,
   freshStorage: ReadonlySet<string>,
): boolean {
   const { considered, markUsed, skip } = tally;
   const storageTables = tables.filter((t) => t.binding && !t.variant);
   let storageAnswered = false;
   if (storageDecision) {
      const read = new Set(
         (input.storageTablesRead ?? []).map((b) => b.tablePath),
      );
      for (const t of storageTables) {
         if (t.stale) {
            skip(t, "STALE");
         } else if (storageDecision.reason === "row_level_gate") {
            skip(t, "ROW_LEVEL_GATE");
         } else if (storageDecision.outcome === "used") {
            if (!t.binding || !read.has(t.binding.tablePath)) continue;
            if (input.runFailed) {
               skip(t, "READ_FAILED");
            } else {
               markUsed(t);
               storageAnswered = true;
            }
         } else {
            // A table only the served copy reads skipped for the served
            // copy's reason, whichever candidate the tier reported.
            const served = decided.get("served");
            const servedOnly = input.servedCopyTables?.has(
               t.binding?.tablePath ?? "",
            );
            const decision = served && servedOnly ? served : storageDecision;
            skip(
               t,
               skipReasonOf(decision),
               decision.callerDetail ??
                  (servedOnly && decision.code === "served_copy_not_served"
                     ? input.servedCopyDetails?.get(t.binding?.tablePath ?? "")
                     : undefined),
               declineOfCode(decision.code)?.code,
               declinedOf(decision),
            );
         }
      }
      // The shape answered from a table the chain walk did not place (an IR
      // shape it does not follow): still name it, so `servedBy` never says
      // `live` for a served copy answer.
      // The queried source's own table when it is among them (nearest on
      // its chain first), not whichever the served copy read first: a fact
      // read through a persisted join is not served from the join's table.
      const tablesRead = input.storageTablesRead ?? [];
      const own = input.chain
         .map((id) => tablesRead.find((b) => b.sourceIDs?.includes(id)))
         .find((b) => b !== undefined);
      // None of them on the chain: a `.sql()` source's `%{}` of several
      // stored sources (a union) read each one alike, so each is named; never
      // a table read only through a join, as for any other source.
      const embedded = tablesRead.filter((b) =>
         b.sourceIDs?.some((id) => input.sqlEmbedReach?.has(id)),
      );
      const answering = own
         ? [own]
         : embedded.length > 0
           ? embedded
           : tablesRead.slice(0, 1);
      const placed =
         storageAnswered ||
         considered.some(
            (c) => c.outcome === "used" || c.reason === "READ_FAILED",
         );
      if (storageDecision.outcome === "used" && !placed) {
         const named = new Set<string>();
         for (const b of answering) {
            const t = stateOfBinding(input, b, freshStorage);
            if (t.tableId !== undefined) {
               if (named.has(t.tableId)) continue;
               named.add(t.tableId);
            }
            if (input.runFailed) {
               skip(t, "READ_FAILED");
            } else if (storageAnswered) {
               // The first named is `servedBy`; the rest are used beside it.
               if (t.tableId) {
                  considered.push({
                     tableId: t.tableId,
                     kind: t.kind,
                     ...originField(t),
                     ...nameFields(t, input.isVisibleSource),
                     outcome: "used",
                  });
               }
            } else {
               markUsed(t);
               storageAnswered = true;
            }
         }
      }
   }
   return storageAnswered;
}

/** One rollup's own decline, as the rollup leg explained it. */
type MemberDecline = Pick<
   ConsideredVariant,
   "code" | "callerDetail" | "comparison"
> & { code: string };

/**
 * Each rollup's own decline, by synthesized source name, from every rollup
 * leg that tried it (the v1 and `#(rollup)` legs share the kind).
 */
function rollupMemberDeclines(
   considered: readonly ConsideredVariant[],
): ReadonlyMap<string, MemberDecline> {
   const out = new Map<string, MemberDecline>();
   for (const c of considered) {
      if (c.kind !== "rollup" || !c.members) continue;
      for (const [name, member] of Object.entries(c.members)) {
         if (!out.has(name)) out.set(name, member);
      }
   }
   return out;
}

/**
 * Rollups the rollup leg decides. A rollup the leg tried carries its own reason; one it never
 * tried, the leg's. Returns whether a rollup answered.
 */
function databaseRollupDecisions(
   input: QueryPathInput,
   tally: PathTally,
   tables: readonly TableState[],
   rollupDecision: ConsideredVariant | undefined,
   memberDeclines: ReadonlyMap<string, MemberDecline>,
   storageAnswered: boolean,
): boolean {
   const { markUsed, skip } = tally;
   const databaseRollups = tables.filter(
      (t) => t.kind === "rollup" && !t.unbuilt,
   );
   let rollupAnswered = false;
   if (rollupDecision && !storageAnswered) {
      const used =
         rollupDecision.outcome === "used"
            ? databaseRollups.find(
                 (t) => !t.stale && t.rollupName === input.rollupMember,
              )
            : undefined;
      for (const t of databaseRollups) {
         if (t.stale) {
            skip(t, "STALE");
         } else if (rollupDecision.reason === "row_level_gate") {
            skip(t, "ROW_LEVEL_GATE");
         } else if (rollupDecision.reason === "not_applicable") {
            continue;
         } else if (rollupDecision.outcome === "used") {
            if (t === used) {
               // Its read failed and the query was retried live.
               if (input.runFailed) {
                  skip(t, "READ_FAILED");
               } else {
                  markUsed(t);
                  rollupAnswered = true;
               }
            } else if (!used && input.rollupMember !== undefined) {
               // The rollup leg answered from another rollup.
               skip(t, "GRAIN_TOO_COARSE");
            }
         } else {
            const own =
               t.rollupName !== undefined
                  ? memberDeclines.get(t.rollupName)
                  : undefined;
            if (own) {
               skip(
                  t,
                  skipReasonOf(own),
                  own.callerDetail,
                  undefined,
                  declinedOf(own),
               );
            } else {
               skip(
                  t,
                  skipReasonOf(rollupDecision),
                  rollupDecision.callerDetail,
                  undefined,
                  declinedOf(rollupDecision),
               );
            }
         }
      }
   }
   return rollupAnswered;
}

/**
 * Whether a serve verdict explains a skip better than the query did. Only
 * skips where the router never tried the table: `NOT_BUILT` and `NOT_SERVED`
 * (nothing to try), and `ROW_LEVEL_GATE` when the verdict is the same gate or a
 * refusal (a gated extension the eligibility gate refused at build). A skip
 * the router reached by trying the table (`MISSING_FIELD`, `GRAIN_TOO_COARSE`,
 * `COUNT_SEMANTICS`, …) is this query's own reason, and a caller who can reach
 * a table no published entry point reaches is seeing exactly that; `STALE` and
 * `READ_FAILED` are facts only the query knows.
 */
function verdictExplains(reason: SkipReason | undefined, verdict: string) {
   if (reason === "NOT_BUILT" || reason === "NOT_SERVED") return true;
   return (
      reason === "ROW_LEVEL_GATE" &&
      (verdict === "row_level_gate" || verdict === "refused")
   );
}

/**
 * Re-read each skipped table against its serve verdict: a table no query can
 * be answered from is reported `NOT_SERVED`, with the verdict's reason as `code`,
 * in place of what this query alone showed when the verdict explains it
 * ({@link verdictExplains}): `NOT_BUILT` for a source the bind refuses,
 * `ROW_LEVEL_GATE` for a rollup every entry point gates or a gated source the build
 * refused. A table that answered stays
 * `used`. Returns one warning per such table whose source the caller may see.
 */
function applyServeVerdicts(
   considered: ApiCandidate[],
   skipped: ReadonlySet<ApiCandidate>,
   input: Pick<QueryPathInput, "catalog" | "isVisibleSource" | "chain">,
): ApiWarning[] {
   const verdicts = input.catalog?.liveVerdicts ?? new Map();
   const warnings: ApiWarning[] = [];
   const own = ownSourceVerdict(input);
   if (verdicts.size === 0 && !own) return warnings;
   // A table that answered is no table that "answers no query": a skipped
   // candidate of it keeps the code, and no warning says otherwise.
   const used = new Set(
      considered.filter((c) => c.outcome === "used").map((c) => c.tableId),
   );
   const warned = new Set<string>();
   for (const candidate of considered) {
      if (candidate.outcome !== "skipped") continue;
      const { tableId } = candidate;
      if (tableId === undefined || !skipped.has(candidate)) continue;
      const verdict: LiveTableVerdict | undefined = verdicts.get(
         liveVerdictKey(tableId),
      );
      if (!verdict || !verdictExplains(candidate.reason, verdict.reason)) {
         // The table serves another source; the queried source's own verdict
         // may still explain why this query could not use it.
         if (own && ownVerdictExplains(candidate, own)) {
            candidate.reason = "NOT_SERVED";
            candidate.code = own.verdict.reason;
            delete candidate.detail;
            // As below: a table that answered gets no warning.
            if (!used.has(tableId) && !warned.has(tableId)) {
               warned.add(tableId);
               // The caller queried this source, so naming it reveals nothing.
               warnings.push({
                  code: own.verdict.reason,
                  tableId,
                  sourceName: own.verdict.sourceName,
                  message: verdictWarningMessage(own.verdict.reason),
               });
            }
         }
         continue;
      }
      candidate.reason = "NOT_SERVED";
      candidate.code = verdict.reason;
      delete candidate.detail;
      if (used.has(tableId) || warned.has(tableId)) continue;
      warned.add(tableId);
      // Named like `notConsidered`: never a source the caller cannot list.
      if (input.isVisibleSource && !input.isVisibleSource(verdict.sourceName)) {
         continue;
      }
      warnings.push({
         code: verdict.reason,
         tableId,
         sourceName: verdict.sourceName,
         message: verdictWarningMessage(verdict.reason),
      });
   }
   return warnings;
}

/** The queried source's own `live` verdict, with the table it would have. */
function ownSourceVerdict(
   input: Pick<QueryPathInput, "catalog" | "chain">,
): { verdict: LiveTableVerdict; ownTableId?: string } | undefined {
   const sourceID = input.chain[0];
   if (!sourceID) return undefined;
   const verdict = input.catalog?.sourceVerdicts?.get(sourceID);
   if (!verdict) return undefined;
   if (verdict.reason !== "refused" && verdict.reason !== "row_level_gate") {
      return undefined;
   }
   const ownTableId = input.catalog?.planned.get(sourceID)?.sourceEntityId;
   return { verdict, ...(ownTableId ? { ownTableId } : {}) };
}

/**
 * Whether the queried source's own verdict explains a skip: `ROW_LEVEL_GATE` on any
 * table (the gate that refused the source kept the query off it), and
 * `NOT_BUILT` only on the source's own table, which the refusal left unbuilt.
 * A skip the router reached by trying the table keeps its own reason.
 */
function ownVerdictExplains(
   candidate: ApiCandidate,
   own: { ownTableId?: string },
): boolean {
   if (candidate.reason === "ROW_LEVEL_GATE") return true;
   return (
      candidate.reason === "NOT_BUILT" &&
      own.ownTableId !== undefined &&
      candidate.tableId === own.ownTableId
   );
}

/** A caller-safe sentence for a verdict reason ({@link verdictReasonFacts}). */
function verdictWarningMessage(reason: string): string {
   return (
      verdictReasonFacts(reason)?.callerMessage ??
      "This table carries a publish warning and serves live; the package's warnings say why."
   );
}

/**
 * The reason for a variant the router skipped because it did not answer.
 * Anything unexplained is a compile failure against the stored form: almost
 * always a field or refinement the stored form does not carry.
 */
function skipReasonOf(decision: Pick<ConsideredVariant, "code">): SkipReason {
   return declineOfCode(decision.code)?.reason ?? "MISSING_FIELD";
}

/** Whether the run that answered read this database table from the manifest. */
function readByRun(input: QueryPathInput, t: TableState): boolean {
   return !!t.tableId && !!input.databaseRead?.has(t.tableId);
}

/**
 * The tables that could answer a query on the chain, nearest first: a persist
 * table whose source is on the chain, and a rollup whose base is. A table that
 * the query joins is one only where it kept the served copy from answering.
 */
function tablesFor(
   input: QueryPathInput,
   onChain: ReadonlySet<string>,
   fresh: ReadonlySet<string>,
   /** What the served copy decided, where the router tried it for this query. */
   storageDecision: ConsideredVariant | undefined,
): TableState[] {
   const out: TableState[] = [];
   const seen = new Set<string>();
   const add = (t: TableState) => {
      if (seen.has(t.key)) return;
      seen.add(t.key);
      out.push(t);
   };
   const planned = input.catalog?.planned;
   // The served copy's table when it was tried, else the source's own
   // database table, which Malloy substitutes.
   const addSource = (
      binding: ServedCopyTable | undefined,
      plan: PlannedTable | undefined,
      kind: TableState["kind"],
      rollupName?: string,
      variant?: boolean,
      rollup?: ModelRollup,
      refusal?: Refusal,
   ) => {
      const sourceName = rollup
         ? rollup.baseSourceName
         : (plan?.name ?? binding?.sourceName);
      const named = {
         ...(rollupName ? { rollupName } : {}),
         ...(variant ? { variant } : {}),
         ...(sourceName ? { sourceName } : {}),
         ...(rollup?.grain ? { grain: rollup.grain } : {}),
         ...(rollup?.reach && input.rollupQuery
            ? { queryKind: rollupQueryKind(input.rollupQuery, rollup.reach) }
            : {}),
      };
      if (binding && storageDecision) {
         add({ ...storageState(binding, plan, kind, fresh), ...named });
         return;
      }
      if (!plan) {
         if (!binding && refusal) {
            const name = sourceName ?? refusal.table.name;
            add({ ...refusedState(refusal, kind), ...named, sourceName: name });
         }
         return;
      }
      const database = { ...databaseState(plan, kind, input), ...named };
      if (!binding || !database.unbuilt) add(database);
   };

   // Persist tables, in chain order.
   for (const sourceID of input.chain) {
      const plan = planned?.get(sourceID);
      const binding = input.storage.all.find(
         (b) => b.origin !== "rollup" && b.sourceIDs?.includes(sourceID),
      );
      addSource(
         binding,
         plan?.origin !== "rollup" ? plan : undefined,
         "materialized",
         undefined,
         undefined,
         undefined,
         refusalOf(input, sourceID),
      );
   }

   if (storageDecision?.code === "served_copy_stale") {
      for (const binding of input.storage.all) {
         if (binding.origin === "rollup") continue;
         const id = binding.sourceIDs?.find((s) => planned?.has(s));
         const plan = id === undefined ? undefined : planned?.get(id);
         const { tableId } = storageState(binding, plan, "materialized", fresh);
         if (tableId && storageDecision.tableIds?.includes(tableId)) {
            addSource(binding, plan, "materialized");
         }
      }
   }

   // Rollups of a source on the chain, or that the query reaches otherwise.
   for (const rollup of input.rollups) {
      const baseOnChain = rollup.baseSourceID
         ? rollup.reach !== undefined || onChain.has(rollup.baseSourceID)
         : input.chain.some((id) => nameOf(id) === rollup.baseSourceName);
      if (!baseOnChain) continue;
      const binding = input.storage.all.find(
         (b) =>
            b.origin === "rollup" && b.sourceName === rollup.rollupSourceName,
      );
      addSource(
         binding,
         planForRollup(input, rollup.rollupSourceName),
         "rollup",
         rollup.rollupSourceName,
         rollup.variant,
         rollup,
         refusalOfRollup(input, rollup.rollupSourceName),
      );
   }
   for (const [sourceID, sourceName] of basesOfRefusedMeasures(input)) {
      const table = { origin: "rollup" as const };
      add({ ...refusedState({ sourceID, table }, "rollup"), sourceName });
   }
   return out;
}

/** A declaration the plan refused to build, by its `sourceID`. */
interface Refusal {
   sourceID: string;
   table: RefusedTable;
}

/** The refusal of a stored source; an extract's queries fail and report no path. */
function refusalOf(
   input: Pick<QueryPathInput, "catalog">,
   sourceID: string,
): Refusal | undefined {
   const table = input.catalog?.refused?.get(sourceID);
   return table && table.tier !== "extract" && table.origin !== "rollup"
      ? { sourceID, table }
      : undefined;
}

/**
 * The refusal of a rollup this model synthesized, by its name, as
 * {@link planForRollup} matches its plan: this model's own, or the only one.
 */
function refusalOfRollup(
   input: Pick<QueryPathInput, "catalog" | "modelPath">,
   rollupSourceName: string,
): Refusal | undefined {
   const named = [...(input.catalog?.refused ?? [])]
      .filter(([, t]) => t.origin === "rollup" && t.name === rollupSourceName)
      .map(([sourceID, table]) => ({ sourceID, table }));
   return named.length <= 1
      ? named[0]
      : named.find(({ table }) => table.modelPath === input.modelPath);
}

/**
 * The sources on the chain with a rollup refused before it was planned
 * (`measureRefusalKey`), as `sourceID` and name: each refusal is recorded in
 * the companion of its base's file, as `<base>.<measure>`, or as the base
 * alone for all of its rollups. Such rollups have no grain to tell them
 * apart by, so a source is listed once.
 */
function basesOfRefusedMeasures(
   input: Pick<QueryPathInput, "catalog" | "chain">,
): [sourceID: string, name: string][] {
   const refused = [...(input.catalog?.refused ?? [])].filter(
      ([, t]) => t.origin === "rollup",
   );
   if (refused.length === 0) return [];
   return input.chain.flatMap((id) => {
      const base = parseSourceID(id);
      const companion = base && rollupCompanionURLOf(base.url)?.href;
      if (!companion) return [];
      return refused.some(
         ([sourceID, { name }]) =>
            (name === base.name || name.startsWith(`${base.name}.`)) &&
            parseSourceID(sourceID)?.url === companion,
      )
         ? [[id, base.name] as [string, string]]
         : [];
   });
}

function refusedState(
   {
      sourceID,
      table,
   }: { sourceID: string; table: Pick<RefusedTable, "origin"> },
   kind: TableState["kind"],
): TableState {
   return {
      key: `refused:${kind}:${sourceID}`,
      kind,
      ...originField(table),
      stale: false,
      unbuilt: true,
      refused: true,
   };
}

/**
 * The plan of a rollup this model synthesized, by its name within this model.
 * A rollup's synthesized name is unique only per model, so a name planned in
 * several models is matched to this model's entry. Several entries that share
 * one content address are one table: every model that imports an annotated
 * source (an `index.malloy` that re-exports it) synthesizes its own companion
 * entry for the same rollup. Only entries naming different tables, none of
 * them this model's, are ambiguous, and those name nothing rather than another
 * model's table.
 */
function planForRollup(
   input: Pick<QueryPathInput, "catalog" | "modelPath">,
   rollupSourceName: string,
): PlannedTable | undefined {
   const named = [...(input.catalog?.planned.values() ?? [])].filter(
      (p) => p.origin === "rollup" && p.name === rollupSourceName,
   );
   if (named.length <= 1) return named[0];
   const own = named.filter((p) => p.modelPath === input.modelPath);
   if (own.length === 1) return own[0];
   const addresses = new Set(named.map((p) => p.sourceEntityId));
   return addresses.size === 1 ? named[0] : undefined;
}

/** A served copy binding's state, named through the plan where it knows it. */
function stateOfBinding(
   input: QueryPathInput,
   binding: ServedCopyTable,
   fresh: ReadonlySet<string>,
): TableState {
   const rollup = binding.origin === "rollup";
   const plan = rollup
      ? planForRollup(input, binding.sourceName)
      : binding.sourceIDs
           ?.map((id) => input.catalog?.planned.get(id))
           .find((p) => p !== undefined);
   const named = rollup
      ? input.rollups.find((r) => r.rollupSourceName === binding.sourceName)
      : undefined;
   const sourceName = rollup ? named?.baseSourceName : binding.sourceName;
   return {
      ...storageState(binding, plan, rollup ? "rollup" : "materialized", fresh),
      ...(sourceName ? { sourceName } : {}),
      ...(named?.grain ? { grain: named.grain } : {}),
   };
}

function storageState(
   binding: ServedCopyTable,
   plan: PlannedTable | undefined,
   kind: TableState["kind"],
   fresh: ReadonlySet<string>,
): TableState {
   return {
      key: `database:${binding.tablePath}`,
      ...(plan ? { tableId: plan.sourceEntityId } : {}),
      kind,
      ...originField({ origin: plan?.origin ?? binding.origin }),
      stale: !fresh.has(binding.tablePath),
      unbuilt: false,
      ...(binding.freshAsOf ? { dataAsOf: binding.freshAsOf } : {}),
      binding,
   };
}

function databaseState(
   plan: PlannedTable,
   kind: TableState["kind"],
   input: Pick<QueryPathInput, "catalog" | "freshDatabase">,
): TableState {
   const bound = input.catalog?.bound[plan.sourceEntityId];
   return {
      key: `database:${plan.sourceEntityId}`,
      tableId: plan.sourceEntityId,
      kind,
      origin: plan.origin,
      // Bound, but left out of this query's build manifest by its window.
      stale:
         !!bound &&
         !!input.freshDatabase &&
         !input.freshDatabase.has(plan.sourceEntityId),
      unbuilt: !bound,
      ...(bound?.dataAsOf ? { dataAsOf: bound.dataAsOf } : {}),
      ...(bound ? { tableName: bound.tableName } : {}),
   };
}

/**
 * Materialized tables near the queried source that the query cannot use:
 * `below`, on a source that extends the queried one; `sibling`, on a source
 * sharing an ancestor with it, off its chain. Nearest first, at most
 * {@link MAX_NOT_CONSIDERED}.
 */
function nearbyTables(
   input: QueryPathInput,
   onChain: ReadonlySet<string>,
   /** Tables already on the chain: a source that shares one is no neighbour. */
   chainTables: ReadonlySet<string | undefined>,
): ApiNearby[] {
   const queried = input.chain[0];
   if (!queried || !input.catalog) return [];
   const builtStorage = new Set(
      input.storage.all.flatMap((b) =>
         b.origin === "rollup" ? [b.sourceName] : [...(b.sourceIDs ?? [])],
      ),
   );
   const found: (ApiNearby & { distance: number })[] = [];
   const consider = (
      tableSourceID: string,
      table: PlannedTable,
      kind: ApiNearby["kind"],
      sourceName: string,
   ) => {
      if (onChain.has(tableSourceID)) return;
      if (chainTables.has(table.sourceEntityId)) return;
      // A source hidden from this caller is never named, not even as a
      // neighbour: the report would disclose that it exists.
      if (input.isVisibleSource && !input.isVisibleSource(sourceName)) return;
      const chain = input.chains.get(tableSourceID);
      if (!chain) return;
      let relationship: ApiNearby["relationship"] | undefined;
      let distance = Infinity;
      const below = chain.indexOf(queried);
      if (below > 0) {
         relationship = "below";
         distance = below;
      } else {
         for (const [i, id] of chain.entries()) {
            const j = input.chain.indexOf(id);
            if (j >= 0 && i + j < distance) {
               relationship = "sibling";
               distance = i + j;
            }
         }
      }
      if (!relationship) return;
      found.push({
         tableId: table.sourceEntityId,
         kind,
         origin: table.origin,
         sourceName,
         relationship,
         built:
            !!input.catalog?.bound[table.sourceEntityId] ||
            builtStorage.has(
               table.origin === "rollup" ? table.name : table.sourceID,
            ),
         distance,
      });
   };
   for (const p of input.catalog.planned.values()) {
      if (p.origin !== "rollup") {
         consider(p.sourceID, p, "materialized", p.name);
      }
   }
   for (const rollup of input.rollups) {
      const plan = planForRollup(input, rollup.rollupSourceName);
      const base =
         rollup.baseSourceID ??
         [...input.chains.keys()].find(
            (id) => nameOf(id) === rollup.baseSourceName,
         );
      if (plan && base) consider(base, plan, "rollup", rollup.baseSourceName);
   }
   // Sources with one content address share one table: name it once, by its
   // nearest source.
   const byTable = new Map<string, ApiNearby & { distance: number }>();
   for (const f of found.sort(nearestFirst)) {
      if (!byTable.has(f.tableId)) byTable.set(f.tableId, f);
   }
   return [...byTable.values()]
      .sort(nearestFirst)
      .slice(0, MAX_NOT_CONSIDERED)
      .map(({ distance: _distance, ...nearby }) => nearby);
}

/** Nearest first, then by source name, so the order is stable. */
function nearestFirst(
   a: { distance: number; sourceName: string },
   b: { distance: number; sourceName: string },
): number {
   return (
      a.distance - b.distance ||
      (a.sourceName < b.sourceName ? -1 : a.sourceName > b.sourceName ? 1 : 0)
   );
}

/** A `sourceID`'s declared name (`name@<url>`). */
function nameOf(sourceID: string): string {
   return parseSourceID(sourceID)?.name ?? sourceID;
}

// --- Reading the compiled IR ---------------------------------------------

/** The IR fragments read below; everything else is walked generically. */
interface IrSource {
   type?: string;
   as?: string;
   name?: string;
   sourceID?: string;
   referenceID?: string;
   extends?: string;
   fields?: readonly IrField[];
   query?: { structRef?: unknown };
}

interface IrField {
   type?: string;
   name?: string;
   as?: string;
   join?: string;
   expressionType?: string;
   fields?: readonly IrField[];
   path?: readonly string[];
   e?: unknown;
   pipeline?: readonly IrStage[];
}

interface IrStage {
   type?: string;
   queryFields?: readonly IrField[];
   filterList?: readonly { e?: unknown }[];
   queryTimezone?: unknown;
}

/**
 * The query's shape from its compiled first stage: what it groups by (or
 * selects), filters on and aggregates, as dotted paths from the source. A
 * field the query defines inline lists the fields it reads.
 */
export function queryShapeOf(
   query: unknown,
   struct: unknown,
   names: { sourceName: string; viewName?: string },
): ApiQueryShape {
   const grouped = new Set<string>();
   const filtered = new Set<string>();
   const measures = new Set<string>();
   const source = struct as IrSource | undefined;
   const stage = (query as { pipeline?: readonly IrStage[] } | undefined)
      ?.pipeline?.[0];
   // Named views already followed, so a view nesting itself cannot loop.
   const followed = new Set<IrField>();
   /**
    * One stage, read against `root` (the source, or the join a view nested
    * through a join path lives on), with `prefix` prepended to every path so
    * each is dotted from the queried source.
    */
   const visitStage = (
      s: IrStage | undefined,
      root: { fields?: readonly IrField[] } | undefined,
      prefix: readonly string[],
   ) => {
      const at = (path: readonly string[]) => [...prefix, ...path].join(".");
      for (const f of s?.queryFields ?? []) {
         if (f.type === "fieldref" && f.path) {
            const def = fieldAt<IrField>(root, f.path);
            if (def?.type === "turtle") {
               // A nested named view (`nest: by_category`): its own groups,
               // filters and measures are part of what the query reads. (Malloy
               // refuses a view through a join; the prefix keeps paths
               // dotted from the queried source if that changes.)
               if (followed.has(def)) continue;
               followed.add(def);
               const owner = f.path.slice(0, -1);
               visitStage(def.pipeline?.[0], resolveStruct(root, owner), [
                  ...prefix,
                  ...owner,
               ]);
               continue;
            }
            (isAggregateExpression(def?.expressionType)
               ? measures
               : grouped
            ).add(at(f.path));
         } else if (f.type === "turtle") {
            visitStage(f.pipeline?.[0], root, prefix);
         } else if (f.e !== undefined) {
            const into = isAggregateExpression(f.expressionType)
               ? measures
               : grouped;
            for (const path of fieldPathsIn(f.e)) into.add(at(path.split(".")));
         }
      }
      for (const filter of s?.filterList ?? []) {
         for (const path of fieldPathsIn(filter.e)) {
            filtered.add(at(path.split(".")));
         }
      }
   };
   visitStage(stage, source, []);
   const tz = recordedTimezoneOf(stage);
   return {
      sourceName: names.sourceName,
      ...(names.viewName ? { viewName: names.viewName } : {}),
      groupedBy: [...grouped],
      filteredBy: [...filtered],
      measures: [...measures],
      ...(typeof tz === "string" && tz !== "" ? { timeZone: tz } : {}),
   };
}

/** The struct a path of joins leads to (the root itself for an empty path). */
function resolveStruct(
   root: { fields?: readonly IrField[] } | undefined,
   path: readonly string[],
): { fields?: readonly IrField[] } | undefined {
   return path.length === 0 ? root : fieldAt<IrField>(root, path);
}

/**
 * Every `{ node: "field", path }` reference in an expression, as a dotted
 * path; one inside an array query is re-rooted under its array.
 */
function fieldPathsIn(e: unknown): string[] {
   const out: string[] = [];
   forEachFieldPath(
      e,
      (path) => {
         const dotted = path.join(".");
         if (!out.includes(dotted)) out.push(dotted);
      },
      // A function's per-dialect templates, not this call's arguments.
      { skipKeys: FIELD_PATH_SKIPPED_KEYS },
   );
   return out;
}

const FIELD_PATH_SKIPPED_KEYS = new Set(["overload", "at"]);
