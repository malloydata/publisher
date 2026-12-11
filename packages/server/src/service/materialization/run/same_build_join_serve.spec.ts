// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Two `#(materialize)` sources built by the same SQL (`a` and `b`, both
 * `raw -> { select: k, v }`) share the key Malloy reads a table by, and, at
 * their default names, their content address too. A persisted view, a named
 * query and a rollup over a source joining them build over their stored
 * tables, and answer what live answers. Before, the plan's proof wrote both
 * bases into one manifest under that one key, the second overwrote the
 * first, and the proof refused each of them as `generated_build_failed` ("a
 * Publisher bug worth reporting"), answered live. A `#(materialize)` source
 * over the same join builds and answers live's rows as well.
 *
 * Each downstream's manifest entry names the stored table it was built from,
 * so an answer read from a's and b's tables is told apart from one
 * recomputed from raw.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as path from "path";
import { unrecordedAudit } from "../../access_record";
import { __setPackageLoadPoolForTests } from "../../../package_load/package_load_pool";
import type {
   Materialization,
   ResourceRepository,
} from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import { Environment } from "../../environment";
import { parsePackageName } from "../../identity";
import { MaterializationService } from "./materialization_service";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../../test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";

const ENV = "e1";
const ENV_ID = "env-1";
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SELECT 1" },
} as const;

/** `a` and `b` one build; `keys` places each apart by its `name=`, or not. */
function model(keys: { a: string; b: string }): string {
   return `##! experimental { persistence }
source: raw is warehouse.sql("""
  SELECT * FROM (VALUES ('x', 1), ('y', 2)) AS t(k, v)
""")

#(materialize)${keys.a}
source: a is raw -> { select: k, v }
#(materialize)${keys.b}
source: b is raw -> { select: k, v }

source: j is a extend {
  primary_key: k
  join_one: b on b.k = k
  measure: t is v.sum(), t2 is b.v.sum()
  #@ persist
  view: by_k is { group_by: k; aggregate: t, t2; order_by: k }
}

#@ persist
query: q is j -> { group_by: k; aggregate: t, t2; order_by: k }

source: r is a extend {
  join_one: b on b.k = k
  #(rollup) grain=["k"]
  measure: t2 is b.v.sum()
}

#(materialize)
source: jm is a extend { join_one: b on b.k = k }
`;
}

const LIVE = [
   { k: "x", t: 1, t2: 1 },
   { k: "y", t: 2, t2: 2 },
];
const ASK =
   "{ group_by: k; aggregate: t is v.sum(), t2 is b.v.sum(); order_by: k }";

for (const [label, keys] of [
   ["at one content address", { a: "", b: "" }],
   ["placed apart by name=", { a: ` name="ta"`, b: ` name="tb"` }],
] as const) {
   describe(`a join of two stored sources of one build, ${label}`, () => {
      let root: string;
      let envPath: string;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let env: Environment;
      let service: MaterializationService;
      let restoreSettings: () => void;

      beforeEach(async () => {
         restoreSettings = installSettings({
            env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
         }).restore;
         await __setPackageLoadPoolForTests(null);
         ({ root, envPath, db, repo } = await openTempStorage("same-build-", {
            id: ENV_ID,
            name: ENV,
         }));
         writePackageFiles(
            path.join(envPath, "pa"),
            { "model.malloy": model(keys) },
            { manifest: { name: "pa", description: "fixture" } },
         );
         env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
         await env.addPackage("pa");
         service = serviceOverEnvironment(
            () => repo,
            () => env,
         );
      });

      afterEach(async () => {
         await env.closeAllConnections().catch(() => undefined);
         await disposeTempStorage({ db, root });
         restoreSettings();
         await __setPackageLoadPoolForTests(null);
      });

      async function build(): Promise<Materialization> {
         const created = await service.createMaterialization(ENV, "pa", {});
         const deadline = Date.now() + 60_000;
         for (;;) {
            const m = await repo.getMaterializationById(created.id);
            if (
               m &&
               ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
            ) {
               const running = (
                  service as unknown as {
                     runningAbortControllers: Map<string, unknown>;
                  }
               ).runningAbortControllers;
               while (running.has(created.id)) {
                  await new Promise((resolve) => setTimeout(resolve, 10));
               }
               return (await repo.getMaterializationById(created.id)) ?? m;
            }
            if (Date.now() > deadline) throw new Error("run never settled");
            await new Promise((resolve) => setTimeout(resolve, 20));
         }
      }

      async function ask(
         query: string,
      ): Promise<{ rows: unknown; servedBy?: string }> {
         const pkg = await env.getPackage(parsePackageName("pa"), false);
         const r = await pkg
            .getModel("model.malloy")!
            .runQuery(unrecordedAudit(), { query });
         return {
            rows: (r as unknown as { compactResult: unknown }).compactResult,
            servedBy: r.path?.servedBy?.kind,
         };
      }

      it("plans each downstream over the stored tables, refusing none", async () => {
         const pkg = await env.getPackage(parsePackageName("pa"), false);
         const plan = pkg.getBuildPlan();
         expect(
            Object.values(plan?.refusedSources ?? {}).map(
               (r) => `${r.name}: ${r.reason}`,
            ),
         ).toEqual([]);
      });

      it("serves the view, the query, the rollup and the #(materialize) source over the join with live's answer, read from the stored tables", async () => {
         const live = {
            view: await ask("run: j -> by_k"),
            query: await ask("run: q"),
            rollup: await ask(
               "run: r -> { group_by: k; aggregate: t2; order_by: k }",
            ),
            jm: await ask(`run: jm -> ${ASK}`),
         };
         expect(live.view.rows).toEqual(LIVE);

         const built = await build();
         expect(built.status).toBe("MANIFEST_FILE_READY");
         const served = {
            view: await ask("run: j -> by_k"),
            query: await ask("run: q"),
            rollup: await ask(
               "run: r -> { group_by: k; aggregate: t2; order_by: k }",
            ),
            jm: await ask(`run: jm -> ${ASK}`),
         };
         expect(served.view).toEqual({ rows: LIVE, servedBy: "view" });
         expect(served.query).toEqual({ rows: LIVE, servedBy: "query" });
         expect(served.rollup.servedBy).toBe("rollup");
         for (const [name, answer] of Object.entries(served)) {
            expect([name, answer.rows]).toEqual([
               name,
               live[name as keyof typeof live].rows,
            ]);
         }

         // Each was built from the stored tables, never from raw: its entry
         // reads a's or b's table, which are one table at one address.
         const entries = Object.values(built.manifest?.entries ?? {});
         const stored = new Set(
            entries
               .filter((e) => e.sourceName === "a" || e.sourceName === "b")
               .map((e) => e.physicalTableName),
         );
         expect(stored.size).toBe(keys.a === "" ? 1 : 2);
         for (const name of [/^j__by_k__view$/, /^r__rollup__/, /^jm$/]) {
            const entry = entries.find((e) => name.test(e.sourceName ?? ""));
            const from = (entry?.builtFrom ?? []).map(
               (u) => u.physicalTableName,
            );
            expect([String(name), from.length > 0]).toEqual([
               String(name),
               true,
            ]);
            for (const table of from) expect(stored.has(table)).toBe(true);
         }
      }, 120_000);
   });
}
