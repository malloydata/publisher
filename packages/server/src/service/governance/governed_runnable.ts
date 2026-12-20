// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The two kinds of runnable a compiled query becomes before any SQL is made
 * from it (architecture rule K-1, "policy over data":
 * docs/materialization-architecture.md, "Policy over data"). The third kind
 * of compile, an inspection, is not a runnable at all (`../model/compile_facts.ts`).
 *
 * - {@link CallerRunnable}: a caller's query, governed. Made ONLY by
 *   `QueryGovernor.govern()` (inside `authorizeAndBindRunnable`, which also
 *   holds the explicit bypass branch). The value IS the `QueryMaterializer`
 *   governance returned: for a row-level gate, the recompiled runnable
 *   carrying the graft, where the reassignment IS the enforcement. Turned
 *   into rows or SQL only by `../query/query_execution.ts`.
 * - {@link BuildRunnable}: the SQL that fills a table for every caller, from
 *   an author's declaration (`declaredBuild`, `./build_statement.ts`) or a
 *   query routed over stored tables (`QueryGovernor.governBuild()`, which
 *   fails closed on anything caller-dependent). Turned into SQL only by
 *   `./build_statement.ts`, for a build writer or a declaration's describe;
 *   every read of the table it fills is itself a CallerRunnable.
 *
 * Both are type brands over the Malloy object, not wrappers, so nothing about
 * the value changes. Neither carries a method that generates or runs SQL,
 * and neither is assignable to a `QueryMaterializer`: running the runnable
 * from before the bind, or skipping it, is a compile error, not an ungated
 * read. `governed_runnable_audit.spec.ts` pins who mints and unwraps each,
 * and `sql_generation_sites.spec.ts` pins, by type, that only those three
 * modules turn a compiled query into SQL.
 */

import type {
   BuildTarget,
   PreparedResult,
   QueryMaterializer,
} from "@malloydata/malloy";

declare const CALLER: unique symbol;
declare const CHECKED: unique symbol;
declare const BUILD: unique symbol;

/** The `QueryMaterializer` methods that generate or run SQL. */
type SqlMethod =
   | "run"
   | "runStream"
   | "getPreparedResult"
   | "getSQL"
   | "loadPreparedResult"
   | "estimateQueryCost";

/**
 * A caller's query as governance returned it; see the module doc. It has no
 * SQL method, but `getPreparedQuery()` is one hop from one
 * (`PreparedQuery.getPreparedResult`): reading SQL that way is caught by
 * `sql_generation_sites.spec.ts`, which backstops the brand.
 */
export type CallerRunnable = Omit<QueryMaterializer, SqlMethod> & {
   readonly [CALLER]: true;
};

/** The options a compile takes, as Malloy names them. */
type CompileOptions = NonNullable<
   Parameters<QueryMaterializer["getPreparedResult"]>[0]
>;

/** What gives a build's SQL text: a query materializer, a `PersistSource`. */
export interface SqlBuildSource {
   getSQL(options?: CompileOptions): Promise<string> | string;
}

/** What prepares a build's query: a query materializer, a prepared query. */
export interface PreparedBuildSource {
   getPreparedResult(
      options?: CompileOptions,
   ): Promise<PreparedResult> | PreparedResult;
}

/**
 * A caller's query that governance CHECKED but did not bind to run
 * (`QueryGovernor.check()`, `/compile`): its gates were decided, and a
 * decidable row filter admitted WITHOUT its graft, so its rows are never a
 * caller's answer. Turned into SQL text only by `compiledSQL`
 * (`../query/query_execution.ts`), never run: `prepareAndRun` and `preparedSQL`
 * take only a {@link CallerRunnable}, and the two brands are not assignable
 * to each other.
 */
export type CheckedRunnable = Omit<QueryMaterializer, SqlMethod> & {
   readonly [CHECKED]: true;
};

/** Brand a runnable governance checked. Called only by `QueryGovernor`. */
export function mintCheckedRunnable(
   runnable: QueryMaterializer,
): CheckedRunnable {
   return runnable as unknown as CheckedRunnable;
}

/** The runnable behind a check brand. Called only by `../query/query_execution.ts`. */
export function checkedMaterializer(
   checked: CheckedRunnable,
): QueryMaterializer {
   return checked as unknown as QueryMaterializer;
}

/** What a build's SQL is made from. */
export type BuildSource = SqlBuildSource | PreparedBuildSource | BuildTarget;

/** A build's query or source; see the module doc. Opaque. */
export type BuildRunnable<S extends BuildSource = BuildSource> = {
   readonly [BUILD]: S;
};

/**
 * Brand `runnable` as a caller's governed query. Call it only on the
 * runnable governance has just decided (or, on the explicit bypass,
 * deliberately skipped): the brand is the claim that this is so.
 */
export function mintCallerRunnable(
   runnable: QueryMaterializer,
): CallerRunnable {
   return runnable as unknown as CallerRunnable;
}

/**
 * The runnable behind a caller brand, with its SQL methods back. Called only
 * by `../query/query_execution.ts` and by the governor, which reads the runnable it
 * decided; the audit spec pins both.
 */
export function callerMaterializer(
   governed: CallerRunnable,
): QueryMaterializer {
   return governed as unknown as QueryMaterializer;
}

/**
 * Brand `source` as a build's. Called only by `QueryGovernor.decideBuild`
 * and by `declaredBuild` (`./build_statement.ts`); the audit spec pins both.
 */
export function mintBuildRunnable<S extends BuildSource>(
   source: S,
): BuildRunnable<S> {
   return source as unknown as BuildRunnable<S>;
}

/** The source behind a build brand. Called only by `./build_statement.ts`. */
export function buildSourceOf<S extends BuildSource>(
   build: BuildRunnable<S>,
): S {
   return build as unknown as S;
}
