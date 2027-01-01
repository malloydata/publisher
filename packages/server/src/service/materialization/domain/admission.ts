// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Read admission: whether an answer a leg produced from stored tables is
 * used, or declined and answered live, and why. One pure decision over the
 * tables the answer read and the facts gathered about the query, unifying
 * the rules a stored read is held to:
 *
 * - the gate policy ({@link answerKeepsGates}, which asks `legMayPassGate`
 *   first): a leg past an entry-point gate, and the tables it may read there;
 * - exactness: a column the gates or a row scope read, stored inexactly
 *   ({@link gateColumnsExact});
 * - a number of an inlined join's record that is not known to be exact there;
 * - collation: the stored-side probe's answers;
 * - row scope: an ungated `where:` re-applied to a stored table is held to
 *   the exactness and comparison rules too;
 * - the caller's own query filters, re-applied to stored rows, held to the
 *   comparison rules;
 * - the query's result: each string it orders, groups or compares by needs
 *   the stored column to keep its source's collation;
 * - a row filter declared on a composite, which live refuses every caller of.
 *
 * Pure: every fact is an input. The collation probes run
 * SQL, so their answers are asked for only when a rule needs one: a verdict
 * `needs_probe` names the probe, and the caller (the admission shell,
 * `serve/read_admission.ts`) runs it and asks again with its answer.
 */

import {
   answerKeepsGates,
   GATE_LEGS,
   gateColumnsExact,
   legMayPassGate,
   type TableRead,
} from "./gate_policy";
import type { Leg } from "./vocabulary";

/** What an answer's gates and row scope read, as admission needs it. */
interface ScopeReads {
   /** A `where:` scopes the rows the query reads. */
   readonly scoped: boolean;
   /** The entry point carries a gate. */
   readonly gated: boolean;
}

/**
 * Why a comparison of a string declines, in a closed list a client may read:
 *
 * - `strings_unread`: how the source compares the string could not be read
 *   (a catalog or dry-run read failed or could not say), or a stored table's
 *   record of it is missing, so it is not known to compare byte for byte;
 * - `collation_mismatch`: the source compares it under a collation the
 *   stored table does not keep (BigQuery's `und:ci`, a Postgres ICU or
 *   nondeterministic collation, an instance default), or two values it
 *   combines compare under different ones;
 * - `caller_collate`: the query's own text sets a collation (a `COLLATE` in
 *   a raw SQL expression or an extension it adds), which the stored copy
 *   does not apply as the warehouse does.
 */
export type ComparisonWhy =
   | "strings_unread"
   | "collation_mismatch"
   | "caller_collate";

/**
 * How a declined comparison's string compares at its source, as a
 * contract records a column's `compare`: `unread`, not known; `none`, not
 * byte for byte; `equality`, byte for byte for equality only (the query
 * orders by it).
 */
type ComparisonCompare = "unread" | "none" | "equality";

/**
 * The comparison a probe declined on, structured: the field path of the
 * queried source it compares (dotted, as the query names it), when one is
 * to blame, how that compares, and why it declines. Never a table, dataset,
 * project, connection or stored column name.
 */
export interface ComparisonDecline {
   readonly field?: string;
   readonly compare: ComparisonCompare;
   readonly why: ComparisonWhy;
}

/** A collation probe's answer: why it refuses, or undefined when it does not. */
export interface ProbeAnswer {
   readonly refusal: string | undefined;
   /** With a refusal: the comparison it declined on, when the probe says. */
   readonly comparison?: ComparisonDecline;
}

/** Which comparison a probe is asked about. */
export type Comparison =
   /** What the entry point's gates and row scope compare. */
   | "scope"
   /** What the caller's own query filters compare. */
   | "filters"
   /** The strings the query's result orders by. */
   | "result_ordered"
   /** The strings the query's result groups or compares by. */
   | "result_grouped";

/** One probe admission needs before it can decide. */
export interface ProbeRequest {
   readonly comparison: Comparison;
}

/**
 * The caller's own filters (`where:`, `having:`, a filtered measure's, a
 * view's or a nest's) that an answer re-applies to stored rows.
 */
export type QueryFilterFacts =
   /** The answer applies none to stored rows: an exact call, or no table read. */
   | { readonly applies: false }
   | {
        readonly applies: true;
        /** What they compare; `unread` fails closed. */
        readonly reads: "unread" | "no_string" | "string";
        /** The tables they are applied to. */
        readonly tables: readonly TableRead[];
     };

/**
 * Whether the query's result depends on how a stored table it reads compares
 * strings: absent or not applying when it reads no stored table or its
 * source's dialect's collation is not read; `unread` fails closed.
 */
export type ResultOrderFacts =
   | { readonly applies: false }
   | {
        readonly applies: true;
        /**
         * `recollated`: a build may have compared text in another way than its
         * source does now, and the query's answer depends on such a comparison.
         */
        readonly reads: "unread" | "recollated" | "read";
        /** The stored tables the result is read from. */
        readonly tables: readonly TableRead[];
     };

/** What is known about one query and its answer, gathered by the caller. */
export interface ReadFacts {
   /** The router vetoes the query past its entry point: the entry point carries a gate. */
   readonly pastEntryPointGate: boolean;
   /** A row filter is declared on a composite the entry point reads. */
   readonly compositeRowFilter: boolean;
   /** What the gates and row scope read; undefined when they cannot be read. */
   readonly reads: ScopeReads | undefined;
   /**
    * Whether the tables' read columns were listed (a table whose columns
    * moved since its build), so their stored types were judged.
    */
   readonly columnsListed: boolean;
   /** The caller's own filters; absent, none is judged. */
   readonly queryFilters?: QueryFilterFacts;
   /** The query's result over stored tables; absent, it is not judged. */
   readonly resultOrder?: ResultOrderFacts;
   /**
    * The conditions that read a number of an inlined join's record which the record
    * does not give exactly (`reads/record_reads.ts`). Absent: none does.
    */
   readonly inexactMembers?: {
      readonly gate: boolean;
      readonly scope: boolean;
      readonly query: boolean;
      readonly output: boolean;
      /** A stored field that it reads is over a name that is declared again. */
      readonly redeclared: boolean;
      /** It sums a stored column once per row of a join. */
      readonly byJoin?: boolean;
   };
   /** The stored-side probes' answers, by comparison, as far as they were asked. */
   readonly probes?: Partial<Record<Comparison, ProbeAnswer>>;
   /**
    * Whether the query is an access decision: it carries a gate or reads a
    * given, in the model or in the caller's own text. Asked only when an
    * answer reads a table stored as of its build; absent reads true there
    * (fail closed).
    */
   readonly readsAccess?: boolean;
   /**
    * Whether the answer reads a table stored as of its build
    * (`Binding.asOfBuild`) anywhere: its gate tables, its result's table, or
    * any other table it read. Absent reads false.
    */
   readonly readsAsOfBuild?: boolean;
}

/** Why a read is declined. */
export type AdmissionDecline =
   /** An access decision reads a table stored as of its build. */
   | "as_of_build_access"
   /** Past an entry-point gate, the answer does not keep the gates. */
   | "row_level_gate"
   /** A row scope reads a column a stored table does not hold exactly. */
   | "row_scope_inexact"
   /** A row scope reads a column a stored table does not compare as live. */
   | "row_scope_comparison"
   /** The caller's own filters compare a string a stored table does not compare as live. */
   | "query_filter_comparison"
   /** The result orders or groups by a string a stored table does not compare as live. */
   | "result_order_comparison"
   /** The query reads a joined number that a stored table does not read back exactly. */
   | "joined_number_inexact"
   /** A field that a stored table answers reads a name that is declared again where the query reads it. */
   | "field_redeclared"
   /** The query sums a stored column once per row of a join, which the table does not tell apart. */
   | "summed_by_join";

export type AdmissionVerdict =
   | { readonly admit: true; readonly pastEntryPointGate: boolean }
   | {
        readonly admit: false;
        readonly reason: AdmissionDecline;
        /** Internal: for logs and the router's detail, never the wire. */
        readonly detail: string;
        /** A comparison decline's structured account, from its probe. */
        readonly comparison?: ComparisonDecline;
        /** A table holds a field that the query reads as live does not give it. */
        readonly differsFromLive?: true;
     }
   | { readonly admit: "needs_probe"; readonly probe: ProbeRequest };

type GateLeg = (typeof GATE_LEGS)[number];

function gateLegOf(leg: Leg): GateLeg | undefined {
   return (GATE_LEGS as readonly Leg[]).includes(leg)
      ? (leg as GateLeg)
      : undefined;
}

/**
 * Whether `leg` may be tried past an entry-point gate at all (before any
 * attempt): the gate policy's row for it. A leg with no row (the query leg)
 * never is: the policy fails closed.
 */
export function mayAttempt(leg: Leg): boolean {
   const gateLeg = gateLegOf(leg);
   return gateLeg !== undefined && legMayPassGate(gateLeg);
}

/**
 * Whether an answer `leg` produced reading `tables` keeps an entry point's
 * gates, when its read compares as live does: the gate policy's part of
 * {@link admitRead} (which reads only the tables), without
 * the per-query rules (collation, row scope, the caller's filters, a
 * composite's row filter). The serve verdict asks this of a source's own
 * table, before any query.
 */
export function keepsGatesWhenReadExact(
   leg: Leg,
   tables: readonly TableRead[],
): boolean {
   const gateLeg = gateLegOf(leg);
   return gateLeg !== undefined && answerKeepsGates(gateLeg, tables);
}

/** A comparison's outcome: a refusal (or none), or the probe it needs first. */
type ComparisonOutcome =
   | {
        readonly refusal: string | undefined;
        readonly comparison?: ComparisonDecline;
     }
   | { readonly probe: ProbeRequest };

/**
 * Why the stored tables do not compare what `comparison` reads as the
 * source does, or undefined: the stored-side probe's answer.
 */
function comparisonRefusal(
   comparison: Comparison,
   tables: readonly TableRead[],
   facts: ReadFacts,
): ComparisonOutcome {
   if (tables.length === 0) return { refusal: undefined };
   const answer = facts.probes?.[comparison];
   return answer ?? { probe: { comparison } };
}

const decline = (
   reason: AdmissionDecline,
   detail: string,
   comparison?: ComparisonDecline,
): AdmissionVerdict => ({
   admit: false,
   reason,
   detail,
   ...(comparison ? { comparison } : {}),
});

/** A decline over a field that a table holds as live does not give it. */
const differs = (
   reason: AdmissionDecline,
   detail: string,
): AdmissionVerdict => ({
   admit: false,
   reason,
   detail,
   differsFromLive: true,
});

const needs = (probe: ProbeRequest): AdmissionVerdict => ({
   admit: "needs_probe",
   probe,
});

/**
 * The row-scope rule, for the served copy and the rollup leg: an ungated
 * `where:` re-applied to a stored table holds only where its columns are
 * stored exactly (the served copy's rule; the rollup leg judges its own
 * columns) and compared as live.
 */
function rowScopeVerdict(
   leg: Leg,
   tables: readonly TableRead[],
   facts: ReadFacts,
): AdmissionVerdict | undefined {
   if (leg !== "served" && leg !== "rollup") return undefined;
   const { reads } = facts;
   if (reads === undefined && !facts.columnsListed) return undefined;
   if (reads !== undefined && (!reads.scoped || reads.gated)) return undefined;
   // Only a listed table carries gateColumnTypes; an unlisted one is exact
   // (gateColumnsExact).
   if (leg === "served" && !tables.every(gateColumnsExact)) {
      return decline(
         "row_scope_inexact",
         "the query's source scopes its rows by a column a stored table does not hold exactly",
      );
   }
   const outcome = comparisonRefusal("scope", tables, facts);
   if ("probe" in outcome) return needs(outcome.probe);
   return outcome.refusal === undefined
      ? undefined
      : decline(
           "row_scope_comparison",
           "the query's source scopes its rows by a column a stored table does not compare as its source does",
           outcome.comparison,
        );
}

/**
 * The caller's own filters: each string comparison they make must compare
 * on the stored rows as live compares it. Fails closed when they cannot be
 * read, or when a persisted result's table is unread.
 */
function queryFilterVerdict(facts: ReadFacts): AdmissionVerdict | undefined {
   const filters = facts.queryFilters;
   if (filters === undefined || !filters.applies) return undefined;
   if (filters.reads === "no_string") return undefined;
   let why: string | undefined;
   let comparison: ComparisonDecline | undefined;
   if (filters.reads === "unread") {
      why = "the query's filters unread";
   } else if (filters.tables.length === 0) {
      why = "the stored result's table unread";
   } else {
      const outcome = comparisonRefusal("filters", filters.tables, facts);
      if ("probe" in outcome) return needs(outcome.probe);
      why = outcome.refusal;
      comparison = outcome.comparison;
   }
   return why === undefined
      ? undefined
      : decline(
           "query_filter_comparison",
           `the query filters on a column a stored table does not compare as its source does: ${why}`,
           comparison,
        );
}

/**
 * The result rule: every table must hold the strings the result orders,
 * groups or compares by under the collation the source compares them by (the
 * stored side, as the gates' and filters' are judged). Fails closed when the
 * result cannot be read.
 */
function resultOrderVerdict(facts: ReadFacts): AdmissionVerdict | undefined {
   const result = facts.resultOrder;
   if (result === undefined || !result.applies) return undefined;
   if (result.reads === "unread") {
      return decline("result_order_comparison", "the query's result unread");
   }
   if (result.reads === "recollated") {
      return decline(
         "result_order_comparison",
         "the query compares text, and its source may compare it in another way than when a table was built",
      );
   }
   for (const [comparison, what] of [
      ["result_ordered", "orders"],
      ["result_grouped", "groups or compares"],
   ] as const) {
      const outcome = comparisonRefusal(comparison, result.tables, facts);
      if ("probe" in outcome) return needs(outcome.probe);
      if (outcome.refusal !== undefined) {
         return decline(
            "result_order_comparison",
            `the result ${what} a string a stored table does not compare as its source does: ${outcome.refusal}`,
            outcome.comparison,
         );
      }
   }
   return undefined;
}

/**
 * Whether the answer `leg` produced, reading `tables`, is used: the row
 * scope first (judged as the leg answers), then the caller's own filters,
 * then the query's result, then, past an entry-point gate, the gate policy
 * with the composite and collation rules. A leg the gate policy has no row for (the query leg)
 * is never used past a gate.
 */
export function admitRead(
   leg: Leg,
   tables: readonly TableRead[],
   facts: ReadFacts,
): AdmissionVerdict {
   // First, whatever else holds: a table stored as of its build holds the
   // rows its build saw, so an access decision (a gate, or a given that
   // selects what a caller may see) over it would read a grant past its time.
   if (
      facts.readsAsOfBuild === true &&
      (facts.pastEntryPointGate || facts.readsAccess !== false)
   ) {
      return decline(
         "as_of_build_access",
         "the query carries a gate or reads a given, and reads a table stored as of its build",
      );
   }
   const { inexactMembers } = facts;
   if (inexactMembers?.redeclared) {
      return differs(
         "field_redeclared",
         "the query reads a stored field over a name that is declared again",
      );
   }
   if (inexactMembers?.byJoin) {
      return differs(
         "summed_by_join",
         "the query sums a stored column once per row of the join it comes from",
      );
   }
   if (facts.pastEntryPointGate && inexactMembers?.gate) {
      return decline("row_level_gate", "the answer does not keep the gates");
   }
   if (inexactMembers?.scope) {
      return differs(
         "row_scope_inexact",
         "the query's source scopes its rows by a number that its stored table's record does not give exactly",
      );
   }
   if (inexactMembers?.query) {
      return differs(
         "query_filter_comparison",
         "the query compares a number that its stored table's record does not give exactly",
      );
   }
   if (inexactMembers?.output) {
      return differs(
         "joined_number_inexact",
         "the query reads a number that its stored table's record does not give exactly",
      );
   }
   const scope = rowScopeVerdict(leg, tables, facts);
   if (scope !== undefined) return scope;
   const filters = queryFilterVerdict(facts);
   if (filters !== undefined) return filters;
   const result = resultOrderVerdict(facts);
   if (result !== undefined) return result;
   if (!facts.pastEntryPointGate) {
      return { admit: true, pastEntryPointGate: false };
   }
   const notKept = decline(
      "row_level_gate",
      "the answer does not keep the gates",
   );
   const gateLeg = gateLegOf(leg);
   if (gateLeg === undefined || facts.compositeRowFilter) return notKept;
   const outcome = comparisonRefusal("scope", tables, facts);
   if ("probe" in outcome) return needs(outcome.probe);
   if (outcome.refusal !== undefined || !answerKeepsGates(gateLeg, tables)) {
      return notKept;
   }
   return { admit: true, pastEntryPointGate: true };
}
