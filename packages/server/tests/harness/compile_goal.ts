// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One life of a server, step by step, and the models it compiled in each step
 * by reason (`publisher_model_compiles_total`). The goal it is held to: a
 * server that is ready compiles a model only for a reason it can name, and
 * never one it compiled before. Each step says which reasons it may have; any
 * other is a compile while serving.
 *
 * Over HTTP only, so the integration spec runs it against this tree and
 * `k6-tests/perf/storage/compile-goal.ts` against a built server or a release.
 */

import * as fs from "fs";
import * as path from "path";

/** The metric, and its labels as counted: `{ startup: 4, unnamed: 1 }`. */
export const COMPILES_METRIC = "publisher_model_compiles_total";
export type Compiles = Record<string, number>;

export interface GoalStep {
   name: string;
   /** The reasons this step may compile for; none for most. */
   allowed: readonly string[];
   compiled: Compiles;
}

/** The reasons of `step` that it should not have had. */
export const faultsOf = (step: GoalStep): string[] =>
   Object.keys(step.compiled)
      .filter((reason) => !step.allowed.includes(reason))
      .sort();

/** The counts by reason in a Prometheus exposition; undefined when the server has no such metric. */
export function compilesIn(exposition: string): Compiles | undefined {
   const out: Compiles = {};
   let found = false;
   for (const line of exposition.split("\n")) {
      if (!line.startsWith(`${COMPILES_METRIC}{`)) continue;
      found = true;
      const reason = /reason="([^"]*)"/.exec(line)?.[1] ?? "";
      const value = Number(
         line.slice(line.lastIndexOf("} ") + 2).split(" ")[0],
      );
      out[reason] = (out[reason] ?? 0) + value;
   }
   return found ? out : undefined;
}

/** What was compiled from `before` to `after`, without the reasons that did not move. */
export function compilesBetween(before: Compiles, after: Compiles): Compiles {
   const out: Compiles = {};
   for (const [reason, n] of Object.entries(after)) {
      const more = n - (before[reason] ?? 0);
      if (more > 0) out[reason] = more;
   }
   return out;
}

const ENV = "goal";
const PKG = "sales";
const VERSIONS = ["1.0.0", "1.1.0"] as const;
const [OLD, LATEST] = VERSIONS;

/** Two model files, one importing the other: a stored source, a rollup, and a report. */
const FILES = (version: string): Record<string, string> => ({
   "publisher.json": JSON.stringify({
      name: PKG,
      version,
      // Each version builds, and binds, tables of its own.
      materialization: { scope: "version" },
   }),
   "orders.malloy": `##! experimental { persistence }
source: orders is warehouse.table('orders') extend {
  #(rollup) grain=["status"]
  measure: revenue is amount.sum()
  measure: order_count is count()
  dimension: release is '${version}'
  view: by_status is { group_by: status; aggregate: revenue }
}

#(materialize)
source: daily is orders -> { group_by: weekday, status; aggregate: revenue, order_count }
`,
   "recent.malloy": `import "orders.malloy"
source: recent is orders extend { where: weekday > 3 }
`,
});

const SETUP =
   "CREATE TABLE IF NOT EXISTS orders AS SELECT i AS id, i % 7 AS weekday, 'status ' || (i % 3) AS status, i % 100 AS amount FROM range(1000) t(i);";

/** Asked of each version: a view, text, and the stored source. */
const QUERIES: readonly [model: string, query: string][] = [
   ["orders.malloy", "run: orders -> by_status"],
   ["recent.malloy", "run: recent -> { aggregate: revenue }"],
   ["orders.malloy", "run: daily -> { aggregate: n is order_count.sum() }"],
];

/** The variables the server must be started with. */
export const GOAL_SERVER_ENV = { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" };

/** Write the packages under `dir`, and return the config that serves the first version. */
export function goalConfig(dir: string): Record<string, unknown> {
   for (const version of VERSIONS) {
      const at = path.join(dir, version);
      fs.mkdirSync(at, { recursive: true });
      for (const [file, text] of Object.entries(FILES(version)))
         fs.writeFileSync(path.join(at, file), text);
   }
   return {
      frozenConfig: false,
      environments: [
         {
            name: ENV,
            packages: [{ name: PKG, location: path.join(dir, OLD) }],
            connections: [
               {
                  name: "warehouse",
                  type: "duckdb",
                  duckdbConnection: { setupSQL: SETUP },
               },
            ],
         },
      ],
   };
}

/** The server under test, already serving {@link goalConfig}. */
export interface GoalServer {
   baseUrl(): string;
   /** Stop it, and start it again over the same root; resolves once it serves. */
   restart(): Promise<void>;
}

/** How long the count must stand still before a step is over: work left behind belongs to it. */
const QUIET_MS = 1_500;

export async function runCompileGoal(
   server: GoalServer,
   packagesDir: string,
): Promise<GoalStep[]> {
   const api = `/api/v0/environments/${ENV}`;
   const pkg = `${api}/packages/${PKG}`;
   const call = async <T>(
      method: string,
      route: string,
      body?: unknown,
   ): Promise<T> => {
      const res = await fetch(`${server.baseUrl()}${route}`, {
         method,
         ...(body === undefined
            ? {}
            : {
                 headers: { "content-type": "application/json" },
                 body: JSON.stringify(body),
              }),
      });
      const text = await res.text();
      if (!res.ok) {
         throw new Error(`${method} ${route}: ${res.status} ${text}`);
      }
      return (text ? JSON.parse(text) : undefined) as T;
   };
   const counted = async (): Promise<Compiles> => {
      const res = await fetch(`${server.baseUrl()}/metrics`);
      const found = compilesIn(await res.text());
      if (!found) throw new Error(`the server exports no ${COMPILES_METRIC}`);
      return found;
   };
   const settled = async (): Promise<Compiles> => {
      for (let last = await counted(); ; ) {
         await new Promise((r) => setTimeout(r, QUIET_MS));
         const now = await counted();
         if (JSON.stringify(now) === JSON.stringify(last)) return now;
         last = now;
      }
   };

   const steps: GoalStep[] = [];
   /** Where the last step ended, so that no compile falls between two steps. */
   let before: Compiles = {};
   /** `fresh`: the process is new, so its counts start at zero. */
   const step = async (
      name: string,
      allowed: readonly string[],
      act: () => Promise<unknown>,
      fresh = false,
   ): Promise<void> => {
      if (fresh) before = {};
      await act();
      const after = await settled();
      steps.push({ name, allowed, compiled: compilesBetween(before, after) });
      before = after;
   };

   const askAll = async (): Promise<string[]> => {
      const from: string[] = [];
      for (const versionId of VERSIONS) {
         for (const [model, query] of QUERIES) {
            const answer = await call<{ servedFrom?: string | null }>(
               "POST",
               `${pkg}/models/${model}/query`,
               { query, versionId, compactJson: true },
            );
            from.push(answer.servedFrom ?? "live");
         }
      }
      return from;
   };
   const askStored = async (): Promise<void> => {
      const from = await askAll();
      if (!from.includes("database"))
         throw new Error(`no query read a stored table: ${from.join(", ")}`);
   };
   const build = async (): Promise<void> => {
      for (const versionId of VERSIONS) {
         const { id } = await call<{ id: string }>(
            "POST",
            `${pkg}/materializations`,
            { versionId, forceRefresh: true },
         );
         for (;;) {
            const run = await call<{ status: string; error?: unknown }>(
               "GET",
               `${pkg}/materializations/${id}`,
            );
            if (run.status === "MANIFEST_FILE_READY") break;
            if (/FAILED|CANCELLED/.test(run.status))
               throw new Error(`the build failed: ${JSON.stringify(run)}`);
            await new Promise((r) => setTimeout(r, 100));
         }
      }
   };

   await step("first start", ["startup"], async () => undefined, true);
   await step("publish a version", ["publish"], () =>
      call("POST", `${api}/packages`, {
         name: PKG,
         location: path.join(packagesDir, LATEST),
      }),
   );
   await step("first queries", [], askAll);
   await step("the same queries again", [], askAll);
   await step("first build and its bind", ["bind", "build_plan"], build);
   await step("first queries of the stored tables", [], askStored);
   // The forms are the first build's: only the tables' names are new.
   await step("a second build and its bind", ["build_plan"], build);
   await step("queries after the second bind", [], askStored);
   await step("a connection edit", [], async () => {
      await call("PATCH", `${api}/connections/warehouse`, {
         name: "warehouse",
         type: "duckdb",
         duckdbConnection: { setupSQL: `${SETUP} SELECT 1;` },
      });
      // The edit answers before each version's plan is worked out again; this read waits for that.
      for (const versionId of VERSIONS)
         await call("GET", `${pkg}/build-plan?versionId=${versionId}`);
   });
   await step("queries after the edit", [], askAll);
   // Everything is known by now, so not even the start compiles.
   await step("second start", [], () => server.restart(), true);
   await step("first queries after the second start", [], askAll);
   return steps;
}
