// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A build's SQL (architecture rule K-1, "policy over data":
 * docs/materialization-architecture.md): the one module that turns a
 * {@link BuildRunnable} into SQL, for the writer that fills a table with it
 * or for a declaration's describe (its column types and collations, never a
 * row value). A build has no caller: the table holds every caller's rows,
 * and every read of it is a `CallerRunnable`, governed
 * (`./query_execution.ts`). The planner's refusals keep any access decision
 * out of a build (`tableKeepsGates`, `assertTierEligible`,
 * `extract-caller-dependent`); a query routed over stored tables is also
 * governed in the build context, which fails closed
 * (`QueryGovernor.governBuild`).
 *
 * Imported only by the build and declaration modules
 * (`governance/sql_generation_sites.spec.ts` pins which), so a caller's
 * request can never reach these functions.
 */

import type { PreparedResult, QueryMaterializer } from "@malloydata/malloy";
import {
   buildSourceOf,
   mintBuildRunnable,
   type BuildRunnable,
   type BuildSource,
   type PreparedBuildSource,
   type SqlBuildSource,
} from "./governance/governed_runnable";

/** The options a build's compile takes, as Malloy names them. */
export type BuildOptions = NonNullable<
   Parameters<QueryMaterializer["getPreparedResult"]>[0]
>;

/**
 * An author's declaration, for its build: a `#(materialize)` or `#@ persist`
 * source, a rollup, a persisted view or query, an extract's query, or the
 * probe a declaration's describe reads. Never a caller's text; a query
 * routed over stored tables is `QueryGovernor.governBuild`'s instead.
 */
export function declaredBuild<S extends BuildSource>(
   source: S,
): BuildRunnable<S> {
   return mintBuildRunnable(source);
}

/** `build`'s SQL. */
export async function buildSQL(
   build: BuildRunnable<SqlBuildSource>,
   options?: BuildOptions,
): Promise<string> {
   const source = buildSourceOf(build);
   return options === undefined ? source.getSQL() : source.getSQL(options);
}

/** `build` prepared: its SQL with its result's shape and connection. */
export async function buildPrepared(
   build: BuildRunnable<PreparedBuildSource>,
   options?: BuildOptions,
): Promise<PreparedResult> {
   const source = buildSourceOf(build);
   return options === undefined
      ? source.getPreparedResult()
      : source.getPreparedResult(options);
}

/**
 * {@link buildPrepared} of a query already compiled (a `PreparedQuery`),
 * synchronously.
 */
export function buildPreparedNow(
   build: BuildRunnable<{
      getPreparedResult(options?: BuildOptions): PreparedResult;
   }>,
   options?: BuildOptions,
): PreparedResult {
   const source = buildSourceOf(build);
   return options === undefined
      ? source.getPreparedResult()
      : source.getPreparedResult(options);
}
