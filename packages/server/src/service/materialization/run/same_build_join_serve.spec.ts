// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Two `#(materialize)` sources built by the same SQL (`a` and `b`, both
 * `raw -> { select: k, v }`) share the key Malloy reads a table by, and, at
 * their default names, their content address, so they are one stored table.
 * A persisted view, a named query and a rollup over a source joining them
 * build over that table, and answer what live answers. Before, the plan's
 * proof filed one proof table per base under that one key, the second
 * overwrote the first, and it refused each of them as
 * `generated_build_failed` ("a Publisher bug worth reporting"), answered
 * live. A `#(materialize)` source over the same join builds as well.
 *
 * Placed apart by `name=`, they are two tables under the one key: a build
 * can read only one of them in both places, one possibly of another age,
 * so each persisted view, query and rollup is refused as
 * `upstream_table_unusable`, naming them, and answered live. The
 * `#(materialize)` source over the join still builds in that case, reading
 * one table in both places: a known gap, which this spec does not pin.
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

for (const [label, keys, apart] of [
   ["at one content address", { a: "", b: "" }, false],
   ["placed apart by name=", { a: ` name="ta"`, b: ` name="tb"` }, true],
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

      it(
         apart
            ? "refuses each downstream, naming the two tables of one build"
            : "plans each downstream over the stored table, refusing none",
         async () => {
            const pkg = await env.getPackage(parsePackageName("pa"), false);
            const refused = Object.values(
               pkg.getBuildPlan()?.refusedSources ?? {},
            ).map((r) => ({
               name: r.name.replace(/__[0-9a-f]{8}$/, ""),
               reason: r.reason,
               names: /'a', 'b'/.test(r.message ?? ""),
            }));
            expect(
               refused.sort((x, y) => x.name.localeCompare(y.name)),
            ).toEqual(
               apart
                  ? [
                       {
                          name: "j__by_k__view",
                          reason: "upstream_table_unusable",
                          names: true,
                       },
                       {
                          name: "q__query",
                          reason: "upstream_table_unusable",
                          names: true,
                       },
                       {
                          name: "r__rollup__k",
                          reason: "upstream_table_unusable",
                          names: true,
                       },
                    ]
                  : [],
            );
         },
      );

      it(
         apart
            ? "answers the view, the query and the rollup over the join live"
            : "answers the view, the query, the rollup and the #(materialize) source over the join with live's answer",
         async () => {
            const queries = {
               view: "run: j -> by_k",
               query: "run: q",
               rollup: "run: r -> { group_by: k; aggregate: t2; order_by: k }",
            };
            // Placed apart, `jm` is the known gap above: not asked.
            const answers = async () => ({
               view: await ask(queries.view),
               query: await ask(queries.query),
               rollup: await ask(queries.rollup),
               ...(apart ? {} : { jm: await ask(`run: jm -> ${ASK}`) }),
            });
            const live = await answers();
            expect(live.view.rows).toEqual(LIVE);

            const built = await build();
            expect(built.status).toBe("MANIFEST_FILE_READY");
            const served = await answers();
            for (const [name, answer] of Object.entries(served)) {
               expect([name, answer.rows]).toEqual([
                  name,
                  live[name as keyof typeof live]?.rows,
               ]);
            }
            const entries = Object.values(built.manifest?.entries ?? {});
            const stored = new Set(
               entries
                  .filter((e) => e.sourceName === "a" || e.sourceName === "b")
                  .map((e) => e.physicalTableName),
            );
            if (apart) {
               // Two tables of one build: refused, answered live.
               expect(stored.size).toBe(2);
               expect(served.view.servedBy).not.toBe("view");
               expect(served.query.servedBy).not.toBe("query");
               expect(served.rollup.servedBy).not.toBe("rollup");
               return;
            }
            expect(stored.size).toBe(1);
            // Every entry the build wrote, a stored source's, a persisted
            // view's, a named query's and a rollup's, records the address it
            // was built at, its key: a bind declines one filed under another
            // (`address_moved`). The view and the named query compile to one
            // SQL but are two texts, so two tables.
            expect(
               entries
                  .map((e) => [
                     (e.sourceName ?? "").replace(/__[0-9a-f]{8}$/, ""),
                     e.builtAddress === e.sourceEntityId,
                  ])
                  .sort(),
            ).toEqual(
               [
                  ["a", true],
                  ["j__by_k__view", true],
                  ["jm", true],
                  ["q__query", true],
                  ["r__rollup__k", true],
               ].sort(),
            );
            expect(served.jm?.servedBy).toBe("materialized");
            expect(served.view.servedBy).toBe("view");
            expect(served.query.servedBy).toBe("query");
            expect(served.rollup.servedBy).toBe("rollup");
            // The named query has the view's SQL but its own text, so it is
            // a table of its own, at its own address.
            const pkg = await env.getPackage(parsePackageName("pa"), false);
            const planned = Object.values(pkg.getBuildPlan()?.sources ?? {});
            const addressOf = (name: string) =>
               planned.find((p) => p.name === name)?.sourceEntityId;
            expect(addressOf("q__query")).toBeDefined();
            expect(addressOf("q__query")).not.toBe(addressOf("j__by_k__view"));
            expect(
               entries.find((e) => e.sourceName === "j__by_k__view")
                  ?.sourceEntityId,
            ).toBe(addressOf("j__by_k__view"));
            // Each was built from the one stored table, never from raw: its
            // entry reads it, once.
            for (const name of [/^j__by_k__view$/, /^r__rollup__/, /^jm$/]) {
               const entry = entries.find((e) => name.test(e.sourceName ?? ""));
               const from = (entry?.builtFrom ?? []).map(
                  (u) => u.physicalTableName,
               );
               expect([String(name), from]).toEqual([
                  String(name),
                  [...stored],
               ]);
            }
         },
         120_000,
      );
   });
}
