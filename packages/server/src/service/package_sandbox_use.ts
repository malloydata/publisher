// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What opens a package's DuckDB sandbox, and whether it has served a query
 * since. Telemetry only: nothing here changes when a sandbox opens or closes.
 *
 * A sandbox is built on the first lookup of the connection `duckdb`, or of an
 * unnamed one, in its package's config (package.ts,
 * `buildPackageMalloyConfig`). That lookup is Malloy's
 * `lookupConnection(name)`, which carries no caller, so the callers that are
 * not a model's own lookup name themselves through
 * {@link withPackageSandboxUse}, an AsyncLocalStorage that reaches the lookup
 * through everything they await.
 */

import { AsyncLocalStorage } from "async_hooks";
import { recordPackageSandboxOpen } from "../duckdb_instance_metrics";
import { logger } from "../logger";
import {
   boundDuckDBInstanceOf,
   type DuckDBActiveInstance,
   onDuckDBCallStart,
} from "./duckdb_hard_close";
import { onDuckDBInstanceOpened } from "./duckdb_instance_sharing";

/**
 * Why a package sandbox was opened, a closed set:
 * - `read_databases`: the load's probe of the package's data files (.parquet,
 *   .csv, .xlsx), which runs whether or not a model reads them;
 * - `named_duckdb`: a lookup that names `duckdb` (a model's `duckdb.table`,
 *   `duckdb.sql`, or a manifest entry naming it);
 * - `unnamed_default`: a lookup that names no connection, which the package's
 *   default (`duckdb`) answers, in a load worker's compile or on the main
 *   thread;
 * - `connection_route`: a call on the package's `duckdb` connection through
 *   the connection routes (`…/packages/{pkg}/connections/duckdb/…`, and the
 *   MCP tools that use them);
 * - `other`: a lookup inside a scope that names none of these.
 */
export type PackageSandboxOpenTrigger =
   | "read_databases"
   | "named_duckdb"
   | "unnamed_default"
   | "connection_route"
   | "other";

/** Every {@link PackageSandboxOpenTrigger}, for specs and dashboards. */
export const PACKAGE_SANDBOX_OPEN_TRIGGERS: readonly PackageSandboxOpenTrigger[] =
   [
      "read_databases",
      "named_duckdb",
      "unnamed_default",
      "connection_route",
      "other",
   ];

interface SandboxUse {
   /** Who is looking the sandbox up, when not a model's own lookup. */
   trigger?: PackageSandboxOpenTrigger;
   /**
    * Statements run here are the package's own upkeep (its session setup, the
    * data-file probe, a load's or compile's schema reads), not a query.
    */
   upkeep?: boolean;
}

const use = new AsyncLocalStorage<SandboxUse>();

/**
 * Run `fn` with `scope` added to the current sandbox use, through everything
 * it awaits. An outer trigger is kept unless `scope` sets its own (`trigger:
 * undefined` clears it).
 */
export function withPackageSandboxUse<T>(scope: SandboxUse, fn: () => T): T {
   const outer = use.getStore();
   return use.run({ ...outer, ...scope }, fn);
}

/**
 * Run `fn` outside any sandbox use. For what outlives the caller and
 * delivers later work in its constructor's context (a Worker, on Node), which
 * would otherwise inherit the caller's trigger for good.
 */
export function outsidePackageSandboxUse<T>(fn: () => T): T {
   return use.exit(fn);
}

/**
 * The trigger to record for a sandbox a lookup of `name` is about to open:
 * the enclosing scope's, else read from the name.
 */
export function packageSandboxOpenTrigger(
   name: string | undefined,
): PackageSandboxOpenTrigger {
   const scoped = use.getStore()?.trigger;
   if (scoped !== undefined) {
      return PACKAGE_SANDBOX_OPEN_TRIGGERS.includes(scoped) ? scoped : "other";
   }
   if (!name) return "unnamed_default";
   return name === "duckdb" ? "named_duckdb" : "other";
}

/** Whether the statement starting now is the package's upkeep, not a query. */
export function inPackageSandboxUpkeep(): boolean {
   return use.getStore()?.upkeep === true;
}

/** Each sandbox built and not yet opened: its trigger and package, read when its instance opens. */
const pending = new WeakMap<
   object,
   { trigger: PackageSandboxOpenTrigger; packagePath: string }
>();
let listening = false;

/**
 * Note that a lookup of `name` just built `sandbox` for the package at
 * `packagePath`. The open is counted when the sandbox's first statement
 * opens a new DuckDB instance; a sandbox that joins an instance an earlier
 * one of the same package path still holds opens nothing and is not counted.
 * From then on, each statement it starts outside the package's upkeep marks
 * it as having served a query.
 */
export function notePackageSandboxBuilt(
   sandbox: object,
   name: string | undefined,
   packagePath: string,
): void {
   if (!listening) {
      listening = true;
      onDuckDBInstanceOpened((connection) => {
         const built = pending.get(connection);
         if (!built) return;
         pending.delete(connection);
         recordPackageSandboxOpen(built.trigger);
         logger.debug("Opened a package DuckDB sandbox", built);
      });
   }
   pending.set(sandbox, {
      trigger: packageSandboxOpenTrigger(name),
      packagePath,
   });
   onDuckDBCallStart(sandbox, () => notePackageSandboxStatement(sandbox));
}

/** Sandboxes (their db-duckdb wrappers) that have served at least one query. */
const queried = new WeakSet<object>();
/**
 * Instances any sandbox on them served a query from, latched for the life of
 * the instance: a wrapper that queried and was then released leaves the
 * instance as queried as it was, whoever still holds it.
 */
const queriedInstances = new WeakSet<DuckDBActiveInstance>();

/** Note that `sandbox` started a statement that is not its upkeep. */
export function notePackageSandboxStatement(sandbox: object): void {
   if (inPackageSandboxUpkeep()) return;
   queried.add(sandbox);
   // Bound by now: the lookup's upkeep step opened it before any query.
   const instance = boundDuckDBInstanceOf(sandbox);
   if (instance) queriedInstances.add(instance);
}

/**
 * Whether a package sandbox has served a query on `activeDB`: latched on the
 * instance, or marked on one of `wrappers` (a query that started before its
 * wrapper was bound), which latches it.
 */
export function packageInstanceHasQueried(
   activeDB: DuckDBActiveInstance,
   wrappers: readonly object[],
): boolean {
   if (queriedInstances.has(activeDB)) return true;
   if (!wrappers.some((wrapper) => queried.has(wrapper))) return false;
   queriedInstances.add(activeDB);
   return true;
}
