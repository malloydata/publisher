// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored source read with an argument other than its default (#3195): its
 * table holds the rows of its defaults, so whatever is built over such a read
 * builds from the original data. The parent is built in a run of its own
 * first, so the later run finds its table there to read.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as path from "path";
import { unrecordedAudit } from "../../governance/access_record";
import { __setPackageLoadPoolForTests } from "../../package/load/package_load_pool";
import type {
   Materialization,
   ResourceRepository,
} from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../../test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";
import { Environment } from "../../environment/environment";
import { parsePackageName } from "../../core/identity";
import { relationsReached } from "../../inputs/refusal";
import type { StoredRead } from "./extract_build";
import type { MaterializationService } from "./materialization_service";
import { heldModel } from "../../../test_helpers/spec_environment";

const ENV = "e1";
const ENV_ID = "env-1";
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: {
      setupSQL:
         "CREATE TABLE IF NOT EXISTS rows_in AS SELECT * FROM (VALUES (1, 'A', 10), (2, 'A', 20), (3, 'B', 100), (4, 'B', 200), (5, 'C', 7)) AS t(id, category, amount)",
   },
} as const;

const PARENT = `##! experimental { parameters }
source: raw is warehouse.sql("""
  SELECT * FROM (VALUES
    (1, 'A', 10), (2, 'A', 20), (3, 'B', 100), (4, 'B', 200), (5, 'C', 7)
  ) AS t(id, category, amount)
""")

#(materialize)
source: by_cat(cat::string is 'A') is raw extend { where: category = cat }
source: unstored_b is by_cat(cat is 'B') -> { select: * } extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
  #(materialize)
  view: totals is { group_by: category; aggregate: t is amount.sum() }
}
`;

const OVER = `
#(materialize)
source: at_default is by_cat -> { group_by: category; aggregate: t is amount.sum() }
#(materialize)
source: at_b is by_cat(cat is 'B') -> { group_by: category; aggregate: t is amount.sum() }
#(materialize)
source: over_at_b is at_b -> { aggregate: tt is t.sum() }
#(materialize)
source: through_unstored is unstored_b -> { group_by: category; aggregate: t is amount.sum() }
#(materialize)
source: inline_b is by_cat(cat is 'B') extend { dimension: k is 1 } -> { group_by: category, k; aggregate: t is amount.sum() }
source: trimmed is raw extend { except: id }
source: own_b(cat::string is 'B') is by_cat(cat is 'B') extend { except: id }
#(materialize)
source: over_own_b is own_b -> { group_by: category; aggregate: t is amount.sum() }
source: mid is by_cat extend { dimension: m is 1 }
source: unpassed_b(cat::string is 'B') is mid extend { except: id }
#(materialize)
source: over_unpassed_b is unpassed_b -> { group_by: category; aggregate: t is amount.sum() }
#(materialize)
source: joins_b is by_cat extend { join_cross: b is by_cat(cat is 'B') } -> {
  group_by: category, other is b.category
  aggregate: n is count()
}
`;

/** In the parent's file alone: another file's cannot be built (`bound_invocation_unkeyable`). */
const NAMED = `
#(materialize)
query: named_b is by_cat(cat is 'B') -> { group_by: category; aggregate: t is amount.sum() }
`;

const QUERIES = [
   "run: at_default -> { select: * }",
   "run: at_b -> { select: * }",
   "run: over_at_b -> { select: * }",
   "run: through_unstored -> { select: * }",
   "run: joins_b -> { select: * }",
   "run: inline_b -> { select: * }",
   "run: over_own_b -> { select: * }",
   "run: over_unpassed_b -> { select: * }",
   "run: unstored_b -> totals",
   "run: unstored_b -> { group_by: category; aggregate: total }",
];

/** `text` over a table, of which the compiler records no base. */
const overATable = (text: string) =>
   text.replace(/warehouse\.sql\("""[^]*?"""\)/, "warehouse.table('rows_in')");

const SHAPES: {
   label: string;
   first: Record<string, string>;
   later: Record<string, string>;
   queries: string[];
}[] = [
   {
      label: "in its own file",
      first: { "model.malloy": PARENT },
      later: { "model.malloy": PARENT + OVER + NAMED },
      queries: [...QUERIES, "run: named_b"],
   },
   {
      label: "over a table",
      first: { "model.malloy": overATable(PARENT) },
      later: { "model.malloy": overATable(PARENT) + OVER + NAMED },
      queries: [...QUERIES, "run: named_b"],
   },
   {
      label: "in a file that imports it",
      first: {
         "base.malloy": PARENT,
         "model.malloy": 'import "base.malloy"\n',
      },
      later: {
         "model.malloy": `##! experimental { parameters }\nimport "base.malloy"\n${OVER}`,
      },
      queries: QUERIES,
   },
];

for (const shape of SHAPES) {
   describe(`a build over a stored source read with another argument, ${shape.label}`, () => {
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
         ({ root, envPath, db, repo } = await openTempStorage("oa-", {
            id: ENV_ID,
            name: ENV,
         }));
         writePackageFiles(path.join(envPath, "pa"), shape.first, {
            manifest: { name: "pa", description: "fixture" },
         });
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
         const { id } = await service.createMaterialization(ENV, "pa", {});
         const { runningAbortControllers: running } = service as unknown as {
            runningAbortControllers: Map<string, unknown>;
         };
         const deadline = Date.now() + 60_000;
         while (Date.now() < deadline) {
            const m = await repo.getMaterializationById(id);
            if (
               m &&
               !running.has(id) &&
               ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
            ) {
               return m;
            }
            await new Promise((resolve) => setTimeout(resolve, 20));
         }
         throw new Error("run never settled");
      }

      async function answers(): Promise<Record<string, unknown>> {
         const pkg = await env.getPackage(parsePackageName("pa"), false);
         const out: Record<string, unknown> = {};
         for (const query of shape.queries) {
            const r = await (await heldModel(pkg, "model.malloy"))!.runQuery(
               unrecordedAudit(),
               { query },
            );
            out[query] = (
               r as unknown as { compactResult: unknown }
            ).compactResult;
         }
         return out;
      }

      it("answers as live once a later run has built it", async () => {
         expect((await build()).status).toBe("MANIFEST_FILE_READY");
         writePackageFiles(path.join(envPath, "pa"), shape.later, {
            manifest: { name: "pa", description: "fixture" },
         });
         await env.getPackage(parsePackageName("pa"), true);
         const live = await answers();
         expect(live["run: at_b -> { select: * }"]).toEqual([
            { category: "B", t: 300 },
         ]);
         const built = await build();
         expect(built.status).toBe("MANIFEST_FILE_READY");
         expect(await answers()).toEqual(live);
         // The rollup over that read is refused alone, and its warning names it.
         const rollup = (await env.getPackage(parsePackageName("pa"), false))
            .getPackageMetadata()
            .warnings?.find((w) => w.subject?.startsWith("unstored_b__rollup"));
         expect(rollup?.code).toBe("rollup-not-built");
         expect(rollup?.message).toContain("argument other than its default");
         // An extract's build has no live answer: no stored table answers one
         // that reads the parent with another argument.
         const pkg = await env.getPackage(parsePackageName("pa"), false);
         const extract = (queryExpression: string) =>
            pkg.storedReadOf(
               { modelPath: "model.malloy", queryExpression } as never,
               built.manifest?.entries ?? {},
            );
         const routed = await extract("by_cat -> { group_by: id }");
         expect(routed).toHaveProperty("sql");
         // As compiled, it reads the stored table and nothing it was built from.
         const { query, modelDef } = (
            routed as { compiled: Required<StoredRead>["compiled"] }
         ).compiled;
         expect(
            [
               ...relationsReached(
                  query,
                  (modelDef as { contents: Record<string, unknown> }).contents,
               ),
            ].filter((key) => key.includes("rows_in") || key.includes("sql:")),
         ).toEqual([]);
         expect(
            await extract("by_cat(cat is 'B') -> { group_by: id }"),
         ).toHaveProperty("notAnswered");
         const entries = Object.values(built.manifest?.entries ?? {});
         const from = (name: string) =>
            entries
               .find((e) => e.sourceName === name)
               ?.builtFrom?.map((u) => u.physicalTableName);
         // At the default it still reads the parent's table.
         expect(from("at_default")).toHaveLength(1);
         for (const name of [
            "at_b",
            "over_at_b",
            "through_unstored",
            "inline_b",
            "over_own_b",
            "over_unpassed_b",
            "joins_b",
         ]) {
            expect(entries.map((e) => e.sourceName)).toContain(name);
            expect(from(name) ?? []).toEqual([]);
         }
      }, 120_000);
   });
}
