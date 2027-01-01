// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What an entry point's row-level gates read from a stored table, for the
 * checks that decide whether a routed answer filters the stored rows as live
 * filters the source's: a query's own time zone (a gate over a stored
 * truncation, `serve/served_copy_checks.ts`, `serve/rollup_variants.ts`) and a
 * gate column's stored type (`domain/gate_policy.ts`).
 *
 * The gate is grafted on the routed compile after the leg answers, so a check
 * that reads only the caller's query never sees the fields the gate reads.
 * Every check that judges stored values against live ones must read these too.
 * The traversal is the one engine's (`read_walk.ts`), under the gate policy.
 */

import { gateTextHasDoubleLiteral } from "../domain/number_given_literal";
import type {
   ModelDef,
   QueryMaterializer,
   SourceDef,
} from "@malloydata/malloy";
import {
   ACCESS_FILTER_ROUTE,
   canonicalAuthorizeRoute,
} from "../../governance/authorize_routes";
import {
   collectEntryPointGates,
   type GateEntry,
} from "../../governance/gate_classification";
import {
   readPreparedQuery,
   resolveStructRefSource,
} from "../../model/ir/prepared_query";
import { stripMalloyCommentsAndLiterals } from "../../core/malloy_lexer_core";
import { malloyIdentifiers } from "../../core/query_text";

import type { GateReads } from "./gate_reads_types";
import { GATE_POLICY, ReadWalk } from "./read_walk";
import { nonStringType } from "./string_uses";
import type { IdMembership } from "./stored_upstream";

/** The names a gate's text reads: each identifier it names, fields or not. */
export function gateIdentifiers(exprs: readonly string[]): string[] {
   return [...new Set(exprs.flatMap((expr) => malloyIdentifiers(expr)))];
}

/** Words a gate's text may hold that name no field. */
const GATE_KEYWORDS = new Set([
   "and",
   "or",
   "not",
   "in",
   "is",
   "true",
   "false",
   "null",
]);

/**
 * The field paths a gate's text reads (`u.acct = $ACCT` reads `u.acct`), its
 * givens, literals and keywords left out; `unresolved` when the text holds a
 * form this reader does not follow (a quoted name).
 */
export function gatePaths(exprs: readonly string[]): {
   paths: string[][];
   unresolved: boolean;
} {
   // MALLOY-GAP(unfiled): Explore.compileCondition (the condition's field
   // usage). Kept here, not on the gate record (governance/gate.ts), since
   // this layer imports no governance module but model/ir.
   const paths: string[][] = [];
   let unresolved = false;
   for (const expr of exprs) {
      if (expr.includes("`")) unresolved = true;
      const text = stripMalloyCommentsAndLiterals(expr).replace(
         /\$[A-Za-z_][A-Za-z_0-9]*/g,
         " ",
      );
      for (const m of text.matchAll(
         /(?<![\w$.])[A-Za-z_][A-Za-z_0-9]*(?:\.[A-Za-z_][A-Za-z_0-9]*)*/g,
      )) {
         const rest = text.slice((m.index ?? 0) + m[0].length);
         // A function call names no field.
         if (/^\s*\(/.test(rest)) continue;
         const path = m[0].split(".");
         if (path.length === 1 && GATE_KEYWORDS.has(path[0].toLowerCase())) {
            continue;
         }
         paths.push(path);
      }
   }
   return { paths, unresolved };
}

export type { GateReads } from "./gate_reads_types";

/**
 * {@link GateReads} for the gates (`exprs`) on `struct`, and every `where:`
 * that scopes the rows it reads. A name is followed through a rename to the
 * field it renames, through a computed field to every field its expression
 * reads, through a join to the joined source's field, and, on a query-shaped
 * source, back through each stage of its query to the fields of the source
 * the query runs on, until it reaches a column. `modelDef` resolves a
 * stage's source when it is named rather than inline. `stored` names (by
 * `sourceID`) the sources whose tables the answer reads: the query one runs
 * was applied by its build and is not a scope of the read; what is applied
 * when its table is read still is.
 *
 * The scope is every term that scopes the rows, not only one that reads a
 * given: a scope written as a literal (`acct = 9007199254740993`) merges
 * neighbours just the same.
 */
export function gateReads(
   struct: unknown,
   exprs: readonly string[],
   modelDef?: unknown,
   stored: IdMembership = new Set(),
   /**
    * The gate texts the warehouse compares (the row filters): a lock is
    * decided in Publisher. Absent, every text is taken as one.
    */
   rowFilterExprs: readonly string[] = exprs,
   /** The sources the answer's compile re-rooted on their tables, read or not. */
   rerooted: IdMembership = new Set(),
): GateReads {
   const walk = new ReadWalk(modelDef, GATE_POLICY, stored, { rerooted });
   const read = gatePaths(exprs);
   if (read.unresolved) walk.unresolved = true;
   // A row filter is `field = $GIVEN` or `field in $GIVEN`: its field and
   // its given are the comparison's leaves.
   const compared = gatePaths(rowFilterExprs);
   if (
      compared.unresolved ||
      compared.paths.some(
         (p) =>
            !nonStringType(walk.typeAt(struct, p)) ||
            !walk.joinsCompareNoString(struct, p),
      ) ||
      rowFilterExprs.some((expr) =>
         [...expr.matchAll(/\$([A-Za-z_][A-Za-z_0-9]*)/g)].some((m) => {
            const types = walk.givenTypesNamed(m[1]);
            return types.length === 0 || !types.every(nonStringType);
         }),
      )
   ) {
      walk.comparesNoString = false;
   }
   for (const p of read.paths) {
      walk.recordEntryPath(p, struct);
      walk.resolve(struct, p, [], [], true);
   }
   walk.scope(struct, 0, (p) => walk.resolve(struct, p, [], [], true), true);
   // The givens the gate texts name; a `where:` scope may read others.
   const givenNames = walk.scoped
      ? undefined
      : new Set(
           exprs.flatMap((expr) =>
              [...expr.matchAll(/\$([A-Za-z_][A-Za-z_0-9]*)/g)].map(
                 (m) => m[1],
              ),
           ),
        );
   const doubleLiteral =
      walk.doubleLiteral || exprs.some(gateTextHasDoubleLiteral);
   return {
      names: walk.names,
      ...(givenNames ? { givenNames } : {}),
      ...(doubleLiteral ? { doubleLiteral: true } : {}),
      columns: walk.columns,
      columnOrigins: walk.columnOrigins,
      columnUpstreams: walk.columnUpstreams,
      columnHeld: walk.columnHeld,
      unresolved: walk.unresolved,
      scoped: walk.scoped,
      gated: exprs.length > 0,
      equalityOnly: walk.equalityOnly,
      entryPaths: walk.entryPaths,
      entryPathsComplete: walk.entryPathsComplete,
      byteExactEntryPaths: walk.byteExactEntryPaths,
      comparesNoString: walk.comparesNoString && !walk.unresolved,
   };
}

/**
 * Every name the gates (`exprs`) and every `where:` term of `struct` read,
 * and every field each of those is computed from ({@link gateReads}), for
 * the readers that decline on a match.
 */
export function gateReadNames(
   struct: unknown,
   exprs: readonly string[],
   modelDef?: unknown,
): Set<string> {
   const names = new Set(gateReads(struct, exprs, modelDef).names);
   // Every identifier the text names too, fields or not: an extra name can
   // only send an answer live.
   for (const id of gateIdentifiers(exprs)) names.add(id);
   return names;
}

/**
 * The gates that apply to `struct` as an entry point, both routes, as the
 * governor walks them (own, inherited, a derivation's base), or `unreadable`
 * when the walk cannot read them: no struct or model to walk, a walk that
 * throws, or the walk's own fail-closed deny (an entry with no entry point to
 * graft on). Serve's one walk: every caller maps `unreadable` to a deny.
 */
export function entryGates(
   struct: unknown,
   modelDef: unknown,
): GateEntry[] | "unreadable" {
   if (struct === undefined || modelDef === undefined) return "unreadable";
   try {
      const entries = collectEntryPointGates(
         struct as SourceDef,
         modelDef as ModelDef,
         new Set(),
         true,
      );
      return entries.some((e) => e.struct === undefined)
         ? "unreadable"
         : entries;
   } catch {
      return "unreadable";
   }
}

/**
 * The gate texts that apply to `struct` as an entry point ({@link
 * entryGates}), both routes (a lock reads only givens and literals, so its
 * names never match a column), or undefined when the walk cannot read them:
 * a reader fails closed on that.
 */
export function entryPointGateExprs(
   struct: unknown,
   modelDef: unknown,
   /** Only the gates on this route; absent, both. */
   route?: string,
): string[] | undefined {
   const entries = entryGates(struct, modelDef);
   if (entries === "unreadable") return undefined;
   return entries
      .filter(
         (e) =>
            route === undefined || canonicalAuthorizeRoute(e.route) === route,
      )
      .flatMap((e) => [...e.exprs]);
}

/**
 * {@link gateReads} for the source a compiled query runs on, read from the
 * author's compile (the live one), or undefined when it cannot be read.
 */
export async function gateReadsOfQuery(
   runnable: QueryMaterializer,
   /** The sources whose tables the answer reads, by `sourceID`. */
   stored: IdMembership = new Set(),
   /**
    * The sources the answer's compile re-rooted on their tables, read or
    * not, by `sourceID`: a join to one never re-applies its own query.
    */
   rerooted: IdMembership = new Set(),
): Promise<GateReads | undefined> {
   try {
      const prepared = await readPreparedQuery(runnable);
      if (prepared.modelDef === undefined) return undefined;
      const struct = resolveStructRefSource(
         prepared.structRef as never,
         prepared.modelDef as never,
      );
      return gateReadsOfSource(struct, prepared.modelDef, stored, rerooted);
   } catch {
      return undefined;
   }
}

/**
 * {@link gateReadsOfQuery} for the source `struct` of `modelDef`: what its
 * entry point's gates and row scope read, or undefined when they cannot be
 * read. Pure: the bind records it per named source (`scope_facts.ts`).
 */
export function gateReadsOfSource(
   struct: unknown,
   modelDef: unknown,
   stored: IdMembership = new Set(),
   rerooted: IdMembership = new Set(),
): GateReads | undefined {
   try {
      const exprs = entryPointGateExprs(struct as never, modelDef as never);
      const rowFilters = entryPointGateExprs(
         struct as never,
         modelDef as never,
         ACCESS_FILTER_ROUTE,
      );
      return exprs === undefined || rowFilters === undefined
         ? undefined
         : gateReads(struct, exprs, modelDef, stored, rowFilters, rerooted);
   } catch {
      return undefined;
   }
}

/**
 * What the caller's own query compares on the rows it reads, as
 * {@link GateReads} (never gated), from the author's compile, or undefined
 * when it cannot be read: the string comparisons its `where:`, `having:`,
 * filtered measures, views' and nests' filters make from stage `fromStage`
 * on, which an answer re-applies to a stored table. Judged by the same
 * collation rules as the entry point's scope (`admission_lookup.ts`).
 */
export async function queryFilterReadsOfQuery(
   runnable: QueryMaterializer,
   /** The sources whose tables the answer reads, by `sourceID`. */
   stored: IdMembership,
   options: {
      /** The first stage the answer applies to a stored table. */
      fromStage: number;
      /** Follow the filters of the measures the query names (not on a rollup). */
      namedMeasures: boolean;
      /**
       * The stages to read in place of the query's own, on its entry point:
       * a chained build's downstream query (`chain_string_reads.ts`).
       */
      pipeline?: readonly unknown[];
      /**
       * The source to read `pipeline` on in place of the entry point: an
       * inline `extend` of it a chained build's downstream query runs on.
       */
      source?: unknown;
   },
): Promise<GateReads | undefined> {
   try {
      const prepared = await readPreparedQuery(runnable);
      const pipeline = options.pipeline ?? prepared.pipeline;
      if (!Array.isArray(pipeline)) return undefined;
      // A query with no filter needs no source to judge it by; one whose
      // source is unread reads each field it compares as unresolved.
      const struct =
         prepared.modelDef === undefined
            ? undefined
            : (options.source ??
              resolveStructRefSource(
                 prepared.structRef as never,
                 prepared.modelDef as never,
              ));
      const walk = new ReadWalk(prepared.modelDef, GATE_POLICY, stored);
      walk.queryFilters(
         struct,
         pipeline,
         Math.max(0, options.fromStage),
         options.namedMeasures,
      );
      return {
         names: walk.names,
         columns: walk.columns,
         columnOrigins: walk.columnOrigins,
         columnUpstreams: walk.columnUpstreams,
         columnHeld: walk.columnHeld,
         unresolved: walk.unresolved,
         scoped: walk.scoped,
         gated: false,
         equalityOnly: walk.equalityOnly,
         entryPaths: walk.entryPaths,
         entryPathsComplete: walk.entryPathsComplete,
         byteExactEntryPaths: walk.byteExactEntryPaths,
         comparesNoString: walk.comparesNoString && !walk.unresolved,
         comparesOnlyColumns: walk.comparesOnlyColumns && !walk.unresolved,
      };
   } catch {
      return undefined;
   }
}
