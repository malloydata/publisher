// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A build plan's edges name every stored table a build reads (#2650). A
 * stored parent's build copy, and a joined stored side's, declare the
 * author's sources again in generated files, so a build that reads a table
 * through one of them reaches that source only by the generated file's
 * sourceID. Until 0.26.3 the plan never mapped those back to the planned
 * source, so the reader's `dependsOn` left the table out: a host that
 * supplied exactly the listed upstreams was refused ("its persisted upstream
 * … has no table"), and the reader's freshness was bounded by the wrong
 * upstream.
 *
 * Each shape is built end to end on DuckDB. The proof is twofold: every
 * table the reader's full build read (`builtFrom`) is among its edges, and an
 * orchestrated build of the reader alone, supplied with exactly the tables
 * its edges name, succeeds with live's answer.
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
import { MaterializationService } from "./materialization_service";
import { heldModel } from "../../../test_helpers/spec_environment";

const ENV = "e1";
const ENV_ID = "env-1";
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SELECT 1" },
} as const;

const HEADER = "##! experimental { persistence }";

const ORDERS = `source: orders is warehouse.sql("""
  SELECT * FROM (VALUES
    (1, DATE '2026-01-01', 100), (2, DATE '2026-01-01', 50),
    (3, DATE '2026-01-02', 200), (4, DATE '2026-01-03', 10)
  ) AS t(order_id, order_date, amount)
""")`;

const COUNTS = `#(materialize) name="pe_counts"
source: counts is orders -> {
  group_by: order_date
  aggregate: order_count is count()
}`;

/** `counts` as a stored query over another stored source, `base_c`. */
const COUNTS_OVER_STORED = `#(materialize) name="pe_base"
source: base_c is orders -> {
  group_by: order_date, order_id
}

#(materialize) name="pe_counts"
source: counts is base_c -> {
  group_by: order_date
  aggregate: order_count is count()
}`;

function daily(ext: string): string {
   return `#(materialize) name="pe_daily"
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
} extend {
  ${ext}
}`;
}

const ROLLUP = `#(materialize) name="pe_rollup"
source: rollup is daily -> {
  aggregate:
    grand_total is total_amount.sum()
    orders is c.order_count.sum()
}`;

const JOIN = "join_one: c is counts on order_date = c.order_date";

/** Each shape: its files, the reader, and the reader's table reads. */
const SHAPES: {
   label: string;
   files: Record<string, string>;
   /** The file the reader is queried in; `model.malloy` when absent. */
   query?: string;
   reader: string;
   reads: string[];
}[] = [
   {
      label: "a join the stored parent's where: reads, to a stored query over a stored source",
      files: {
         "model.malloy": [
            HEADER,
            ORDERS,
            COUNTS_OVER_STORED,
            daily(`${JOIN}\n  where: c.order_count > 1`),
            ROLLUP,
         ].join("\n\n"),
      },
      reader: "rollup",
      reads: ["counts", "daily"],
   },
   {
      label: "a chain of three stored sources, each joining the next",
      files: {
         "model.malloy": [
            HEADER,
            ORDERS,
            COUNTS,
            daily(JOIN),
            `#(materialize) name="pe_top"
source: top is orders -> { group_by: order_date } extend {
  join_one: d is daily on order_date = d.order_date
}`,
            `#(materialize) name="pe_rollup"
source: rollup is top -> {
  aggregate:
    t is d.total_amount.sum()
    orders is d.c.order_count.sum()
}`,
         ].join("\n\n"),
      },
      reader: "rollup",
      reads: ["counts", "daily", "top"],
   },
   {
      label: "a carried join to a stored query over a stored source",
      files: {
         "model.malloy": [
            HEADER,
            ORDERS,
            COUNTS_OVER_STORED,
            daily(JOIN),
            ROLLUP,
         ].join("\n\n"),
      },
      reader: "rollup",
      reads: ["counts", "daily"],
   },
   {
      label: "a carried join to a stored source in the parent's file",
      files: {
         "model.malloy": [HEADER, ORDERS, COUNTS, daily(JOIN), ROLLUP].join(
            "\n\n",
         ),
      },
      reader: "rollup",
      reads: ["counts", "daily"],
   },
   {
      label: "an alias of the stored parent",
      files: {
         "model.malloy": [
            HEADER,
            ORDERS,
            COUNTS,
            "source: counts_alias is counts",
            `#(materialize) name="pe_total"
source: total is counts_alias -> { aggregate: orders is order_count.sum() }`,
         ].join("\n\n"),
      },
      reader: "total",
      reads: ["counts"],
   },
   {
      label: "a carried join to a stored source declared in another file",
      files: {
         "counts.malloy": [HEADER, ORDERS, COUNTS].join("\n\n"),
         "daily.malloy": [HEADER, `import "counts.malloy"`, daily(JOIN)].join(
            "\n\n",
         ),
         "model.malloy": [HEADER, `import "daily.malloy"`, ROLLUP].join("\n\n"),
      },
      reader: "rollup",
      reads: ["counts", "daily"],
   },
   {
      // `daily`'s own build reads `counts` through its input, declared in
      // counts.malloy, so its build copy re-roots that file (#2648) and the
      // plan names `counts` as its upstream.
      label: "a stored parent whose input, in another file, joins a stored source it joins too",
      files: {
         "counts.malloy": [
            HEADER,
            ORDERS,
            COUNTS,
            "source: orders2 is orders extend { join_one: cc is counts on order_date = cc.order_date }",
         ].join("\n\n"),
         "daily.malloy": [
            HEADER,
            `import "counts.malloy"`,
            `#(materialize) name="pe_daily"
source: daily is orders2 -> {
  group_by: order_date
  aggregate: total_amount is amount.sum(), cc_sum is cc.order_count.sum()
} extend {
  ${JOIN}
}`,
         ].join("\n\n"),
      },
      query: "daily.malloy",
      reader: "daily",
      reads: ["counts"],
   },
   {
      // The input is written in place, not named: its join to `counts` is
      // read by `by_count`'s build as a named input's would be.
      label: "a query source whose input, written in place, joins a stored source in its file",
      files: {
         "model.malloy": [
            HEADER,
            ORDERS,
            COUNTS,
            `#(materialize) name="pe_by_count"
source: by_count is orders extend { ${JOIN} } -> {
  group_by: c.order_count
  aggregate: total_amount is amount.sum()
}`,
         ].join("\n\n"),
      },
      reader: "by_count",
      reads: ["counts"],
   },
   {
      label: "a query source whose input, written in place, joins a stored source in another file",
      files: {
         "counts.malloy": [HEADER, ORDERS, COUNTS].join("\n\n"),
         "model.malloy": [
            HEADER,
            `import "counts.malloy"`,
            `#(materialize) name="pe_by_count"
source: by_count is orders extend { ${JOIN} } -> {
  group_by: c.order_count
  aggregate: total_amount is amount.sum()
}`,
         ].join("\n\n"),
      },
      reader: "by_count",
      reads: ["counts"],
   },
];

for (const shape of SHAPES) {
   describe(`a stored reader's edges through ${shape.label}`, () => {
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
         ({ root, envPath, db, repo } = await openTempStorage("pe-", {
            id: ENV_ID,
            name: ENV,
         }));
         writePackageFiles(path.join(envPath, "pa"), shape.files, {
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

      async function settled(id: string): Promise<Materialization> {
         const deadline = Date.now() + 60_000;
         for (;;) {
            const m = await repo.getMaterializationById(id);
            if (
               m &&
               ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
            ) {
               const running = (
                  service as unknown as {
                     runningAbortControllers: Map<string, unknown>;
                  }
               ).runningAbortControllers;
               while (running.has(id)) {
                  await new Promise((resolve) => setTimeout(resolve, 10));
               }
               return (await repo.getMaterializationById(id)) ?? m;
            }
            if (Date.now() > deadline) throw new Error("run never settled");
            await new Promise((resolve) => setTimeout(resolve, 20));
         }
      }

      async function answer(): Promise<unknown> {
         const pkg = await env.getPackage(parsePackageName("pa"), false);
         const r = await (await heldModel(
            pkg,
            shape.query ?? "model.malloy",
         ))!.runQuery(unrecordedAudit(), {
            query: `run: ${shape.reader} -> { select: * }`,
         });
         return (r as unknown as { compactResult: unknown[] }).compactResult;
      }

      async function plan() {
         const pkg = await env.getPackage(parsePackageName("pa"), false);
         const buildPlan = pkg.getBuildPlan();
         const sources = Object.values(buildPlan?.sources ?? {});
         const byID = new Map(sources.map((s) => [s.sourceID, s]));
         const reader = sources.find((s) => s.name === shape.reader);
         expect(reader).toBeDefined();
         const node = (buildPlan?.graphs ?? [])
            .flatMap((g) => g.nodes.flat())
            .find((n) => n.sourceID === reader!.sourceID);
         expect(node).toBeDefined();
         return {
            reader: reader!,
            upstreams: (node!.dependsOn ?? []).map((id) => byID.get(id)!),
         };
      }

      it("names every table the reader's build reads among its edges", async () => {
         const { upstreams } = await plan();
         const created = await service.createMaterialization(ENV, "pa", {});
         const built = await settled(created.id);
         expect(built.status).toBe("MANIFEST_FILE_READY");
         const entries = Object.values(built.manifest?.entries ?? {});
         const tableOf = (n: string): string =>
            entries.find((e) => e.sourceName === n)?.physicalTableName ?? n;
         const reader = entries.find((e) => e.sourceName === shape.reader);
         const readTables = (reader?.builtFrom ?? [])
            .map((u) => u.physicalTableName)
            .sort();
         expect(readTables).toEqual(shape.reads.map(tableOf).sort());
         expect(upstreams.map((u) => u.name).sort()).toEqual(
            [...shape.reads].sort(),
         );
      }, 120_000);

      it("builds the reader alone when a host supplies exactly its listed upstreams", async () => {
         const live = await answer();
         const full = await settled(
            (await service.createMaterialization(ENV, "pa", {})).id,
         );
         expect(full.status).toBe("MANIFEST_FILE_READY");
         const entries = Object.values(full.manifest?.entries ?? {});
         const { reader, upstreams } = await plan();
         const created = await service.createMaterialization(ENV, "pa", {
            buildInstructions: [
               {
                  sourceEntityId: reader.sourceEntityId,
                  physicalTableName: `pe_${shape.reader}__g2`,
                  materializedTableId: `mt-pe-${shape.reader}-g2`,
                  generation: 2,
                  realization: "COPY",
               },
            ],
            referenceManifest: upstreams.map((u) => ({
               sourceEntityId: u.sourceEntityId,
               physicalTableName: entries.find((e) => e.sourceName === u.name)!
                  .physicalTableName,
               connectionName: "warehouse",
            })),
         } as never);
         const run = await settled(created.id);
         expect(
            Object.values(run.manifest?.failures ?? {}).map((f) => f.reason),
         ).toEqual([]);
         expect(run.status).toBe("MANIFEST_FILE_READY");
         expect(await answer()).toEqual(live);
      }, 120_000);
   });
}
