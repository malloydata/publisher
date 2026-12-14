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

import type {
   BuildManifest,
   BuildTarget,
   BuildTargetOptions,
   BuildTargets,
   Model,
   PreparedResult,
   QueryMaterializer,
   Runtime,
} from "@malloydata/malloy";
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

/** A build's statement: its SQL, the connection it runs on, its result's shape. */
export interface BuildStatement {
   readonly sql: string;
   readonly connectionName: string;
   readonly resultExplore: PreparedResult["resultExplore"];
}

/** `build` prepared: its statement. */
export async function buildPrepared(
   build: BuildRunnable<PreparedBuildSource>,
   options?: BuildOptions,
): Promise<BuildStatement> {
   const source = buildSourceOf(build);
   const prepared = await (options === undefined
      ? source.getPreparedResult()
      : source.getPreparedResult(options));
   return {
      sql: prepared.sql,
      connectionName: prepared.connectionName,
      resultExplore: prepared.resultExplore,
   };
}

/**
 * A model's build targets (`Runtime.getBuildTargets`): what each persisted
 * source builds, on which connection, and in what order. Each target's SQL
 * is read only through {@link targetKeySQL} and {@link targetBuildSQL}.
 */
export function buildTargetsOf(
   runtime: Pick<Runtime, "getBuildTargets">,
   model: Model,
   options?: BuildTargetOptions,
): Promise<BuildTargets> {
   return options === undefined
      ? runtime.getBuildTargets(model)
      : runtime.getBuildTargets(model, options);
}

/**
 * The SQL a build target's table is keyed by (`BuildTarget.sql`): fully
 * inlined, no manifest substitution, so it addresses what the source
 * computes whatever else is built. Never executed.
 */
export function targetKeySQL(build: BuildRunnable<BuildTarget>): string {
   return buildSourceOf(build).sql;
}

/**
 * The SQL a build target's build executes (`BuildTarget.buildSQL`): the
 * dependencies `manifest` holds read from their tables.
 */
export function targetBuildSQL(
   build: BuildRunnable<BuildTarget>,
   manifest: BuildManifest,
): string {
   return buildSourceOf(build).buildSQL(manifest);
}
