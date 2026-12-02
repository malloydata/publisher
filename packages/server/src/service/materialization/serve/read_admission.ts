// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The admission shell: for one query, gathers what `admitRead`
 * (`domain/admission.ts`) decides a stored answer by, and turns its verdict
 * into the router's terms. The decision itself is pure; this module reads
 * the author's compile for the gates', the row scope's, the query filters'
 * and the result's reads, the bind's stored types, and collation through
 * {@link CollationLookup}, each only when the decision needs it.
 *
 * One {@link ReadAdmission} per query: what it reads of the author's compile
 * is read once per set of stored sources an answer read, and each answer's
 * gathered facts, the probes' answers among them, are kept with the answer,
 * so asking about one answer twice (before the gate and past it) runs no
 * probe twice.
 */

import type { QueryMaterializer } from "@malloydata/malloy";
import {
   preparedQueryView,
   queryGivenUsageIds,
   readPreparedQuery,
   resolveStructRefSource,
   sqlTargetRef,
} from "../../governance/ir/prepared_query";
import { readsAGiven } from "../../governance/ir/compiled_model";
import { rowFilterOnComposite } from "../../composite_row_filter";
import { extractRunQueryCall, extractRunViewCall } from "../../query_text";
import {
   type AdmissionDecline,
   admitRead,
   type AdmissionVerdict,
   type Comparison,
   type ComparisonDecline,
   type ComparisonProbes,
   type ComparisonWhy,
   mayAttempt,
   type ProbeRequest,
   type QueryFilterFacts,
   type ReadFacts,
   type ResultOrderFacts,
} from "../domain/admission";
import type { Binding, Snapshot } from "../domain/binding";
import type { ColumnContract } from "../domain/column_contract";
import type { TableRead } from "../domain/gate_policy";
import { LegDecline } from "../domain/leg_decline";
import {
   gateColumnsExactOf,
   gateReadsOfQuery,
   queryFilterReadsOfQuery,
} from "../reads/gate_reads";
import type { GateReads, ProbedTable } from "../reads/gate_reads_types";
import { type CollationLookup, collationLookup } from "./admission_lookup";
import type { LegAnswer, LegKind, QueryFacts } from "./leg";
import { givensRenderAsDouble } from "../domain/number_given_literal";
import { type ResultReads, resultReadsOfQuery } from "../reads/result_reads";
import { type QueryWalkSite, reportQueryWalk } from "./query_walks";

import {
   carriesAGate,
   type RecordedScope,
   recordedReads,
   scopeFactsOf,
} from "./scope_facts";

export type { CollationLookup } from "./admission_lookup";
export { observeAdmission, reportQueryWalk } from "./query_walks";

/** What admission decided about one answer, in the router's terms. */
type AdmissionOutcome =
   | { readonly used: true }
   /** Past an entry-point gate, the answer does not keep the gates. */
   | { readonly used: false; readonly gateNotKept: true }
   /** The answer is declined as the leg's own decline (`does_not_answer`). */
   | { readonly used: false; readonly decline: LegDecline };

/** The facts gathered about one answer, and the reads they came from. */
interface Gathered {
   readonly tables: readonly TableRead[];
   readonly facts: ReadFacts;
   readonly scopeReads: () => Promise<GateReads | undefined>;
   readonly filterReads?: GateReads;
   readonly filterTables: readonly TableRead[];
   /** What the result orders and groups strings by, when it is judged. */
   readonly resultReads?: ResultReads;
   /** The stored tables the result is read from. */
   readonly resultTables: readonly TableRead[];
   /**
    * The stored side's warehouse reads for this answer, shared by every
    * comparison's stored probe, so the result's adds none the gates' or the
    * filters' already made.
    */
   readonly storedReads: Map<string, Promise<unknown>>;
   /** The probes' answers so far, kept across this answer's decisions. */
   probes: NonNullable<ReadFacts["probes"]>;
}

/** Read admission for one query. */
export class ReadAdmission {
   private readonly reads = new Map<string, Promise<GateReads | undefined>>();
   private composite: Promise<boolean> | undefined;
   private access: Promise<boolean> | undefined;
   private readonly gathered = new WeakMap<LegAnswer, Promise<Gathered>>();
   private readonly givens: Record<string, unknown> | undefined;
   private entry: Promise<EntryRef> | undefined;

   constructor(
      private readonly query: QueryFacts,
      /** The bind the query was pinned to (its serving snapshot). */
      private readonly bind?: object,
      private readonly collation: CollationLookup = collationLookup,
   ) {
      this.givens = query.givens as Record<string, unknown> | undefined;
   }

   /** Whether `leg` may be tried past an entry-point gate at all. */
   mayAttempt(leg: LegKind): boolean {
      return mayAttempt(leg);
   }

   /**
    * Whether the answer `leg` produced is used: before the gate (the row
    * scope, the query filters and the result only) or past it (every rule).
    */
   async admit(
      leg: LegKind,
      answer: LegAnswer,
      pastEntryPointGate: boolean,
   ): Promise<AdmissionOutcome> {
      const { verdict, filterTables, resultTables, tables } = await this.decide(
         leg,
         answer,
         pastEntryPointGate,
      );
      if (verdict.admit === true) return { used: true };
      if (verdict.reason === "row_level_gate") {
         return { used: false, gateNotKept: true };
      }
      const declined =
         verdict.reason === "query_filter_comparison"
            ? filterTables
            : verdict.reason === "result_order_comparison"
              ? resultTables
              : tables;
      return {
         used: false,
         decline: legDecline(
            leg,
            verdict.reason,
            verdict.detail,
            tableIdsOf(declined),
            verdict.comparison,
         ),
      };
   }

   /**
    * `admitRead`'s verdict on the answer, with the facts it was decided on:
    * gathered from the author's compile and the answer, and the probes'
    * answers it asked for, in the order it asked.
    */
   async decide(
      leg: LegKind,
      answer: LegAnswer,
      pastEntryPointGate: boolean,
   ): Promise<{
      verdict: Exclude<AdmissionVerdict, { admit: "needs_probe" }>;
      facts: ReadFacts;
      tables: readonly TableRead[];
      filterTables: readonly TableRead[];
      resultTables: readonly TableRead[];
   }> {
      const g = await this.gather(leg, answer);
      let facts: ReadFacts = {
         ...g.facts,
         pastEntryPointGate,
         compositeRowFilter: pastEntryPointGate && (await this.compositeOnce()),
         probes: g.probes,
      };
      for (;;) {
         const verdict = admitRead(leg, g.tables, facts);
         if (verdict.admit !== "needs_probe") {
            return {
               verdict,
               facts,
               tables: g.tables,
               filterTables: g.filterTables,
               resultTables: g.resultTables,
            };
         }
         facts = await this.withProbe(facts, verdict.probe, g, answer);
         g.probes = facts.probes ?? {};
      }
   }

   /**
    * What the gates and row scope read, given the tables an answer read and
    * the sources its compile re-rooted on their tables (see
    * `gateReadsOfQuery`). Looked up under the answer's own two sets, never
    * the served copy's lane's: an answer that re-roots what the lane does
    * may still read other stored tables, and a stored source's build
    * decides what of its scope is left to judge.
    */
   private gateReadsFor(
      tables: readonly TableRead[],
      onTables: ReadonlySet<string> = new Set(),
   ): Promise<GateReads | undefined> {
      const stored = storedSourceIDs(tables);
      const key = [[...stored].sort(), [...onTables].sort()].join("\n\n");
      let r = this.reads.get(key);
      if (r === undefined) {
         r = this.fact(
            "scope",
            async () => {
               const facts = this.scopeFacts();
               const { name } = await this.entryRef();
               if (facts === undefined || name === undefined) {
                  return "unrecorded";
               }
               return recordedReads(facts, name, stored, onTables);
            },
            () => gateReadsOfQuery(this.query.authorRunnable, stored, onTables),
         );
         this.reads.set(key, r);
      }
      return r;
   }

   /**
    * A fact a bind records: looked up, and walked only when nothing
    * recorded it (the walk counted at `site`).
    */
   private async fact<T>(
      site: QueryWalkSite,
      recorded: () => Promise<T | "unrecorded">,
      walk: () => Promise<T> | T,
   ): Promise<T> {
      const r = await recorded();
      if (r !== "unrecorded") return r;
      reportQueryWalk(site);
      return walk();
   }

   /** What the bind commit recorded for this query's model and snapshot. */
   private scopeFacts(): RecordedScope | undefined {
      const runtime = (
         this.query.authorRunnable as unknown as { runtime?: object }
      ).runtime;
      return scopeFactsOf(runtime, this.bind);
   }

   /**
    * The named source the query runs on (its compiled `structRef`), and the
    * one its SQL is generated from: undefined for a source written inline,
    * whose facts are walked.
    */
   private entryRef(): Promise<EntryRef> {
      return (this.entry ??= readPreparedQuery(this.query.authorRunnable).then(
         (p) => ({
            name: typeof p.structRef === "string" ? p.structRef : undefined,
            sqlTarget: (() => {
               const ref = sqlTargetRef(p as never);
               return typeof ref === "string" ? ref : undefined;
            })(),
         }),
         () => ({ name: undefined, sqlTarget: undefined }),
      ));
   }

   /**
    * The tables an answer read, each with what the gate policy judges its
    * gate columns by: their stored types and exactness from each table's
    * column contract, recorded at build and held at bind
    * ({@link withRecordedGateColumns}).
    */
   private gateColumnsOf(
      tables: readonly TableRead[],
      readsOf: () => Promise<GateReads | undefined>,
   ): Promise<readonly TableRead[]> {
      return withRecordedGateColumns(
         tables,
         readsOf,
         (this.bind as Snapshot | undefined)?.contracts,
      );
   }

   /** See {@link queryReadsAccess}; read once per query. */
   private readsAccessOnce(): Promise<boolean> {
      return (this.access ??= queryReadsAccess(
         this.query.authorRunnable,
         (walk) =>
            this.fact(
               "scope",
               async () => {
                  const facts = this.scopeFacts();
                  const { sqlTarget } = await this.entryRef();
                  const f =
                     sqlTarget === undefined
                        ? undefined
                        : facts?.flags.get(sqlTarget);
                  return f === undefined ? "unrecorded" : f.carriesGate;
               },
               walk,
            ),
      ));
   }

   private compositeOnce(): Promise<boolean> {
      return (this.composite ??= this.fact(
         "scope",
         async () => {
            const facts = this.scopeFacts();
            const { name } = await this.entryRef();
            const f = name === undefined ? undefined : facts?.flags.get(name);
            return f === undefined ? "unrecorded" : f.compositeRowFilter;
         },
         () => entryRowFilterOnComposite(this.query.authorRunnable),
      ));
   }

   private gather(leg: LegKind, answer: LegAnswer): Promise<Gathered> {
      let g = this.gathered.get(answer);
      if (g === undefined) {
         g = this.gatherNow(leg, answer);
         this.gathered.set(answer, g);
      }
      return g;
   }

   private async gatherNow(leg: LegKind, answer: LegAnswer): Promise<Gathered> {
      const read = answer.gateTablesRead ?? answer.tablesRead ?? [];
      // The served copy reads each source it re-rooted from its table, so a
      // join to one never re-applies that source's own query.
      const rerooted = leg === "served" ? answer.rerootedSourceIDs : undefined;
      const scopeReads = () => this.gateReadsFor(read, rerooted);
      // Only the served copy and a rollup re-apply a row scope, and only
      // past a gate is the scope's reads needed otherwise; both read through
      // the one memo.
      const judged = await this.gateColumnsOf(read, scopeReads);
      const reads =
         leg === "served" || leg === "rollup" ? await scopeReads() : undefined;
      // Only a `storage=` table compares a given as its destination writes it.
      const doubleNumberGiven =
         read.some((t) => t.tier === "storage") &&
         doubleNumberGivenOf(await scopeReads(), this.givens);
      const filters = await this.queryFilters(leg, answer);
      const result = await this.resultOrder(leg, answer);
      const readsAsOfBuild = [
         ...read,
         ...(answer.tablesRead ?? []),
         ...(answer.resultTableRead ? [answer.resultTableRead] : []),
      ].some((t) => (t as { asOfBuild?: unknown }).asOfBuild === true);
      return {
         tables: judged,
         scopeReads,
         ...(filters.reads ? { filterReads: filters.reads } : {}),
         filterTables: filters.facts.applies ? filters.facts.tables : [],
         ...(result.reads ? { resultReads: result.reads } : {}),
         resultTables: result.tables,
         storedReads: new Map(),
         probes: {},
         facts: {
            pastEntryPointGate: false,
            compositeRowFilter: false,
            reads:
               reads === undefined
                  ? undefined
                  : { scoped: reads.scoped, gated: reads.gated },
            columnsListed: judged !== read,
            ...(doubleNumberGiven ? { doubleNumberGiven } : {}),
            queryFilters: filters.facts,
            resultOrder: result.facts,
            ...(readsAsOfBuild
               ? {
                    readsAsOfBuild,
                    readsAccess: await this.readsAccessOnce(),
                 }
               : {}),
         },
      };
   }

   /**
    * The caller's own filters an answer applies to stored rows: every one on
    * the served copy and a rollup (a rollup's build applied each measure it
    * stores, so a measure's own filter is not one), and only the later
    * stages' on a persisted view or named query, whose own stages its build
    * applied.
    */
   private async queryFilters(
      leg: LegKind,
      answer: LegAnswer,
   ): Promise<{ facts: QueryFilterFacts; reads?: GateReads }> {
      const { queryString, authorRunnable } = this.query;
      let tables: readonly TableRead[];
      let fromStage = 0;
      if (leg === "view" || leg === "query") {
         const later = (
            leg === "view"
               ? extractRunViewCall(queryString)
               : extractRunQueryCall(queryString)
         )?.laterStages;
         // An exact call's result was computed by its build, as live's is.
         if (later === 0) return { facts: { applies: false } };
         const pipeline = (
            await readPreparedQuery(authorRunnable).catch(() => undefined)
         )?.pipeline;
         // Unread: every stage is judged, which only declines more.
         if (later !== undefined && Array.isArray(pipeline)) {
            fromStage = pipeline.length - later;
         }
         tables = answer.tablesRead ?? [];
         if (answer.resultTableRead)
            tables = [...tables, answer.resultTableRead];
      } else {
         tables = answer.gateTablesRead ?? answer.tablesRead ?? [];
         // A served copy or rollup that reads no stored table applies
         // nothing to one.
         if (tables.length === 0) return { facts: { applies: false } };
      }
      const reads = await queryFilterReadsOfQuery(
         authorRunnable,
         storedSourceIDs(tables),
         { fromStage, namedMeasures: leg !== "rollup" },
      );
      const what =
         reads === undefined
            ? "unread"
            : !reads.unresolved && reads.comparesNoString
              ? "no_string"
              : "string";
      return {
         facts: { applies: true, reads: what, tables },
         ...(reads ? { reads } : {}),
      };
   }

   /**
    * What the query's result orders and groups strings by, over the stored
    * tables the answer reads, when the source's dialect's collation is read
    * (Postgres per column, DuckDB per instance, BigQuery per project). A `storage=` table compares
    * bytes, so the source's collation is judged against that; a database
    * table sits in its source's warehouse, so its stored columns are judged
    * against the source's (an `ALTER` after the build changes them). Which stages count: every one on the served copy and a
    * rollup; on a persisted view or named query, the later stages, and the
    * ordering its read applies again to its own last stage's stored rows.
    */
   private async resultOrder(
      leg: LegKind,
      answer: LegAnswer,
   ): Promise<{
      facts: ResultOrderFacts;
      reads?: ResultReads;
      tables: readonly TableRead[];
   }> {
      const { queryString, authorRunnable } = this.query;
      const persisted = leg === "view" || leg === "query";
      // A database view's or query's own table is its result's table.
      const read: readonly TableRead[] = persisted
         ? [
              ...(answer.tablesRead ?? []),
              ...(answer.resultTableRead ? [answer.resultTableRead] : []),
           ]
         : (answer.gateTablesRead ?? answer.tablesRead ?? []);
      // A stored table, of either tier: what a result is judged on, as the
      // `storage=`-only rule before it was (a read naming no tier is not one).
      const tables = read.filter(
         (t) => t.tier === "storage" || t.tier === "database",
      );
      if (tables.length === 0) return { facts: { applies: false }, tables };
      let fromStage = 0;
      let orderOnly: number | undefined;
      if (persisted) {
         const later = (
            leg === "view"
               ? extractRunViewCall(queryString)
               : extractRunQueryCall(queryString)
         )?.laterStages;
         const pipeline = (
            await readPreparedQuery(authorRunnable).catch(() => undefined)
         )?.pipeline;
         // Unread: every stage is judged, which only declines more.
         if (later !== undefined && Array.isArray(pipeline)) {
            orderOnly = pipeline.length - later - 1;
            fromStage = orderOnly + 1;
         }
      }
      // The sources whose tables the answer reads, by ID, for telling a
      // read of a live source from one of a stored table: a database
      // rollup's table names its base only through the answer.
      const storedIDs = storedSourceIDs(read);
      const storedSources = new Set(storedIDs);
      if (answer.rollupBaseSourceID !== undefined) {
         storedSources.add(answer.rollupBaseSourceID);
      }
      const upstreams = builtOverSourceIDs(
         tables,
         this.bind as Snapshot | undefined,
      );
      const reads = await resultReadsOfQuery(authorRunnable, storedIDs, {
         fromStage,
         ...(orderOnly !== undefined ? { orderOnly } : {}),
         storedSources,
         ...(upstreams.size > 0 ? { upstreams } : {}),
      });
      if (reads === undefined) {
         return { facts: { applies: true, reads: "unread", tables }, tables };
      }
      const collation = reads.stringCollation;
      if (
         collation !== "column" &&
         collation !== "instance" &&
         collation !== "dataset"
      ) {
         return { facts: { applies: false }, tables };
      }
      return { facts: { applies: true, reads: "read", tables }, reads, tables };
   }

   /** `facts` with the answer to `request`, from the probe port. */
   private async withProbe(
      facts: ReadFacts,
      request: ProbeRequest,
      g: Gathered,
      answer: LegAnswer,
   ): Promise<ReadFacts> {
      const reads =
         request.comparison === "scope"
            ? await g.scopeReads()
            : request.comparison === "filters"
              ? g.filterReads
              : request.comparison === "result_ordered"
                ? g.resultReads?.ordered
                : g.resultReads?.grouped;
      const tables =
         request.comparison === "scope"
            ? g.tables
            : request.comparison === "filters"
              ? g.filterTables
              : g.resultTables.filter((t) => t.tier === "database");
      const givens = {
         ...(this.givens ? { givens: this.givens } : {}),
         ...(this.bind ? { bind: this.bind } : {}),
      };
      const answered =
         request.side === "source"
            ? await this.collation.sourceRefusal({
                 authorRunnable: this.query.authorRunnable,
                 reads,
                 ...givens,
              })
            : await this.collation.storedRefusal({
                 tables: tables as readonly ProbedTable[],
                 answerRunnable: answer.runnable,
                 virtualMap: answer.virtualMap,
                 authorRunnable: this.query.authorRunnable,
                 reads,
                 storedReads: g.storedReads,
                 ...(request.comparison === "result_ordered" ||
                 request.comparison === "result_grouped"
                    ? { unlistedPasses: true }
                    : {}),
                 ...givens,
              });
      const probes: Partial<Record<Comparison, ComparisonProbes>> = {
         ...facts.probes,
      };
      // A lookup answers text, or text with the comparison it declined on.
      probes[request.comparison] = {
         ...probes[request.comparison],
         [request.side]:
            answered === undefined || typeof answered === "string"
               ? { refusal: answered }
               : answered,
      };
      return { ...facts, probes };
   }
}

/** The query's named source, and the one its SQL is generated from. */
interface EntryRef {
   readonly name: string | undefined;
   readonly sqlTarget: string | undefined;
}

/** Each leg's decline code for each reason admission declines an answer. */
const ADMISSION_DECLINE_CODES = {
   served: {
      as_of_build_access: "served_copy_as_of_build_access",
      row_scope_inexact: "served_copy_row_scope_inexact",
      row_scope_comparison: "served_copy_row_scope_comparison",
      query_filter_comparison: "served_copy_filter_comparison",
      result_order_comparison: "served_copy_result_order_comparison",
   },
   rollup: {
      as_of_build_access: "rollup_as_of_build_access",
      row_scope_inexact: "rollup_row_scope_inexact",
      row_scope_comparison: "rollup_row_scope_comparison",
      query_filter_comparison: "rollup_filter_comparison",
      result_order_comparison: "rollup_result_order_comparison",
   },
   view: {
      as_of_build_access: "view_as_of_build_access",
      row_scope_inexact: "view_row_scope_inexact",
      row_scope_comparison: "view_row_scope_comparison",
      query_filter_comparison: "view_filter_comparison",
      result_order_comparison: "view_result_order_comparison",
   },
   query: {
      as_of_build_access: "query_as_of_build_access",
      row_scope_inexact: "query_row_scope_inexact",
      row_scope_comparison: "query_row_scope_comparison",
      query_filter_comparison: "query_filter_comparison",
      result_order_comparison: "query_result_order_comparison",
   },
} as const satisfies Record<
   LegKind,
   Record<Exclude<AdmissionDecline, "row_level_gate">, LegDecline["code"]>
>;

/**
 * What the caller is told for each reason admission declines an answer:
 * fixed text in the caller's terms ({@link admissionCallerDetail}), never a
 * column, connection, table, dataset or project name. The verdict's own
 * detail, which can quote the probes' reads (a stored column and its
 * collation, a connection), is internal and goes to the logs only.
 */
const ADMISSION_CALLER_DETAIL = {
   as_of_build_access:
      "the query carries a gate or reads a given, and reads a table stored as of its build",
   row_scope_inexact:
      "the query's source scopes its rows by a column a stored table does not hold exactly",
   row_scope_comparison:
      "the query's source scopes its rows by a column a stored table does not compare as its source does",
   query_filter_comparison:
      "the query filters on a column a stored table does not compare as its source does",
   result_order_comparison:
      "the result orders or groups by a string a stored table does not compare as its source does",
} as const satisfies Record<
   Exclude<AdmissionDecline, "row_level_gate">,
   string
>;

/**
 * The leg's own decline for an answer admission declined, by why: the
 * served copy and a rollup name the tables it declined for.
 */
function legDecline(
   leg: LegKind,
   reason: Exclude<AdmissionDecline, "row_level_gate">,
   message: string,
   tableIds: string[],
   comparison: ComparisonDecline | undefined,
): LegDecline {
   const code = ADMISSION_DECLINE_CODES[leg][reason];
   const detail = admissionCallerDetail(reason, comparison);
   const named = comparison ? { comparison } : {};
   switch (leg) {
      case "served":
         return new LegDecline(code, detail, { message, tableIds, ...named });
      case "rollup":
         return new LegDecline(code, detail, {
            message,
            shapeCheck: true,
            tableIds,
            ...named,
         });
      case "view":
      case "query":
         return new LegDecline(code, detail, { message, ...named });
   }
}

/** Where each comparison decline names the field it declined over. */
const ADMISSION_CALLER_FIELD = {
   row_scope_comparison: (f: string) =>
      `the query's source scopes its rows by ${f}, which a stored table does not compare as its source does`,
   query_filter_comparison: (f: string) =>
      `the query filters on ${f}, which a stored table does not compare as its source does`,
   result_order_comparison: (f: string) =>
      `the result orders or groups by ${f}, which a stored table does not compare as its source does`,
} as const;

/** Why a comparison declines, in the caller's terms, by its closed `why`. */
const COMPARISON_WHY_TEXT: Readonly<Record<ComparisonWhy, string>> = {
   strings_unread: "how its source compares the string could not be read",
   collation_mismatch:
      "its source compares the string under a collation the stored table does not keep",
   caller_collate: "the query's own SQL sets a collation",
};

/**
 * The caller's detail for a decline: {@link ADMISSION_CALLER_DETAIL}'s fixed
 * text, and, for a comparison its probe accounted for, the field path of the
 * queried source it compared (as the query names it, from the query's own
 * reads) and why, by its closed {@link ComparisonWhy}. Never a column,
 * connection, table, dataset or project name: the field is a model path,
 * and the rest is fixed text.
 */
export function admissionCallerDetail(
   reason: Exclude<AdmissionDecline, "row_level_gate">,
   comparison: ComparisonDecline | undefined,
): string {
   if (comparison === undefined) return ADMISSION_CALLER_DETAIL[reason];
   const why = COMPARISON_WHY_TEXT[comparison.why];
   // malloy-text: a field path quoted in a caller's sentence, not Malloy
   const field = `\`${comparison.field}\``;
   const named =
      comparison.field !== undefined && reason in ADMISSION_CALLER_FIELD
         ? ADMISSION_CALLER_FIELD[
              reason as keyof typeof ADMISSION_CALLER_FIELD
           ](field)
         : ADMISSION_CALLER_DETAIL[reason];
   return `${named}: ${why}`;
}

/**
 * Whether a query is an access decision: it reads a given (Malloy's own
 * given-usage summary of the query, or a `{node: "given"}` anywhere in it),
 * or the source it runs carries an
 * `#(authorize)` or `#(access_filter)` gate anywhere beneath it. Fails
 * closed: a query that cannot be read counts.
 */
async function queryReadsAccess(
   runnable: QueryMaterializer,
   /** The source's half, recorded at bind: `walk` reads it from the IR. */
   sourceCarriesGate: (walk: () => boolean) => Promise<boolean>,
): Promise<boolean> {
   try {
      const prepared = await runnable.getPreparedQuery();
      const usage = queryGivenUsageIds(prepared);
      if (usage === undefined || usage.length > 0) return true;
      const view = preparedQueryView(prepared);
      if (readsAGiven(view.query)) return true;
      if (carriesAGate(view.query)) return true;
      return await sourceCarriesGate(() =>
         carriesAGate(
            resolveStructRefSource<unknown>(sqlTargetRef(view), view.modelDef),
         ),
      );
   } catch {
      return true;
   }
}

/** The tables' virtual handles, so the path report names each one declined. */
function tableIdsOf(tables: readonly TableRead[]): string[] {
   return tables.flatMap((t) => {
      const handle = (t as { virtualHandle?: unknown }).virtualHandle;
      return typeof handle === "string" ? [handle] : [];
   });
}

/**
 * The sources (by `sourceID`) of the bound database tables that the database
 * tables in `tables` record their builds read (each entry's `builtFrom`):
 * the stored upstreams a column the result reads through a query-shaped
 * base's pipeline may pass through, which the stored side then judges by
 * that upstream's contract (`admission_lookup.ts`).
 */
function builtOverSourceIDs(
   tables: readonly TableRead[],
   snapshot: Snapshot | undefined,
): Set<string> {
   const addresses = new Set<string>();
   for (const t of tables) {
      if (t.tier !== "database") continue;
      const handle = (t as { virtualHandle?: unknown }).virtualHandle;
      if (typeof handle !== "string") continue;
      for (const b of snapshot?.entries[handle]?.builtFrom ?? []) {
         addresses.add(b.sourceEntityId);
      }
   }
   const ids = new Set<string>();
   if (addresses.size === 0) return ids;
   for (const b of snapshot?.bindings ?? []) {
      if (b.tier !== "database" || !addresses.has(b.virtualHandle)) continue;
      for (const id of b.sourceIDs ?? []) ids.add(id);
   }
   return ids;
}

/** The sources (by `sourceID`) whose stored tables `tables` are. */
function storedSourceIDs(tables: readonly TableRead[]): Set<string> {
   const ids = new Set<string>();
   for (const t of tables) {
      for (const id of (t as Partial<Pick<Binding, "sourceIDs">>).sourceIDs ??
         []) {
         ids.add(id);
      }
   }
   return ids;
}

/**
 * Each table an answer read, with what the gate policy judges its gate
 * columns by, from what each table's build recorded: a gate column's stored
 * type and its exactness (`gateExact`) are read from the table's column
 * contract, which the bind holds the table to. A gate column stored as a
 * float, which an exact number rounds to, admits a neighbour's rows unless
 * its build recorded it exact. Fail closed: a `storage=` table with no
 * contract, or whose gates cannot be read or name a column no table read
 * holds, keeps no gate.
 *
 * Whether a gate column holding an exact number is compared as a double is
 * admission's (`ReadFacts.doubleNumberGiven`, {@link doubleNumberGivenOf}).
 */
async function withRecordedGateColumns(
   tables: readonly TableRead[],
   readsOf: () => Promise<GateReads | undefined>,
   contracts: ReadonlyMap<string, ColumnContract> | undefined,
): Promise<readonly TableRead[]> {
   const contractOf = (t: TableRead) => {
      const handle = (t as { virtualHandle?: unknown }).virtualHandle;
      return typeof handle === "string" ? contracts?.get(handle) : undefined;
   };
   const inexact = (t: TableRead) =>
      (contractOf(t)?.columns ?? []).filter((c) => !c.gateExact);
   const storage = tables.filter((t) => t.tier === "storage");
   if (
      storage.length === 0 &&
      !tables.some((t) => t.tier === "database" && inexact(t).length > 0)
   ) {
      return tables;
   }
   const reads = await readsOf();
   const { types, exact } = gateColumnsExactOf(reads, storage.map(contractOf));
   const held = new Set((reads?.columns ?? []).flat());
   const readsNoColumn =
      reads !== undefined &&
      !reads.unresolved &&
      reads.columns.length === 0 &&
      reads.names.size === 0;
   return tables.map((t) => {
      if (t.tier === "storage") {
         const i = storage.indexOf(t);
         return {
            ...t,
            gateColumnTypes: types[i],
            ...(exact[i] !== undefined
               ? { gateColumnsExactRecorded: exact[i] }
               : {}),
            ...(readsNoColumn ? { gatesReadNoColumn: true } : {}),
         };
      }
      // A database table holds the source's own types; only a column its
      // contract records as not exact (a DuckLake double) is judged.
      const moved = inexact(t);
      if (moved.length === 0) return t;
      const judged =
         reads === undefined || reads.unresolved
            ? moved
            : moved.filter((c) => held.has(c.name));
      return {
         ...t,
         gateColumnTypes: judged.map((c) => c.nativeType),
         gateColumnsExactRecorded: judged.length === 0,
      };
   });
}

/**
 * Whether a value the gates and row scope compare would be written as a
 * literal the `storage=` destination reads as a double
 * (`ReadFacts.doubleNumberGiven`): the caller's value of a given they compare
 * (every given, when the reads do not name them: the rows are also scoped by
 * a `where:`), by `givensRenderAsDouble` (domain/number_given_literal.ts), or
 * a number literal in their text.
 */
function doubleNumberGivenOf(
   reads: GateReads | undefined,
   givens: Readonly<Record<string, unknown>> | undefined,
): boolean {
   const names = reads?.givenNames;
   const compared =
      names === undefined
         ? givens
         : Object.fromEntries(
              Object.entries(givens ?? {}).filter(([name]) => names.has(name)),
           );
   return givensRenderAsDouble(compared) || reads?.doubleLiteral === true;
}

/**
 * Whether the query's entry point reads a row filter declared on a composite
 * source ({@link rowFilterOnComposite}); a compile that cannot be read
 * reads true.
 */
async function entryRowFilterOnComposite(
   runnable: QueryMaterializer,
): Promise<boolean> {
   try {
      const prepared = await readPreparedQuery(runnable);
      const struct = resolveStructRefSource(
         prepared.structRef as never,
         prepared.modelDef as never,
      );
      return rowFilterOnComposite(struct, prepared.modelDef);
   } catch {
      return true;
   }
}
