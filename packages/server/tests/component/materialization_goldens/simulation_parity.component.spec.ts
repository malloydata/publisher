// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A simulated build decides what the real run of the same package decides.
 * Each feature package of the goldens (feature_shapes.ts) and each persist
 * fixture under `tests/fixtures/` is simulated (`simulateBuild`), then built
 * by a real auto-run on its DuckDB connection, and the two must agree on:
 *
 *  - which tables are built, by content address, and at which physical name;
 *  - which are refused or fail (the simulation leaves them out, so its
 *    source is predicted answered live);
 *  - which key checks each table's contract records, and each verdict.
 *
 * Only decisions are compared, never what only a build can know (row counts,
 * times, native types the simulation guesses where the warehouse is not
 * asked).
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { __setPackageLoadPoolForTests } from "../../../src/service/package/load/package_load_pool";
import { Environment } from "../../../src/service/environment/environment";
import { parsePackageName } from "../../../src/service/core/identity";
import {
   SimulationCache,
   simulateBuild,
} from "../../../src/service/materialization/simulated_build";
import { entryDestination } from "../../../src/service/materialization/domain/types";
import { MaterializationService } from "../../../src/service/materialization/run/materialization_service";
import type {
   Materialization,
   ResourceRepository,
} from "../../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../../src/storage/duckdb/DuckDBConnection";
import { serviceOverEnvironment } from "../../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../src/test_helpers/temp_storage";
import { DATA_FILES, RAW_MODEL } from "../r4/conformance/data";
import { FEATURE_SHAPES } from "./feature_shapes";

const ENV = "parity";
const PKG = "pkg";
const FIXTURES = path.resolve(__dirname, "../../fixtures");
const FIXTURE_PACKAGES = [
   "persist-chained-hidden",
   "persist-incremental-test",
   "persist-multi-level",
   "persist-test",
];

interface ParityCase {
   name: string;
   files: Record<string, string>;
   env?: Record<string, string>;
   /** The table steps the simulation notes, `step/code/source`, sorted. */
   refusals?: string[];
}

function readTree(dir: string): Record<string, string> {
   const out: Record<string, string> = {};
   const walk = (at: string) => {
      for (const entry of fs.readdirSync(at, { withFileTypes: true })) {
         const full = path.join(at, entry.name);
         if (entry.isDirectory()) walk(full);
         else {
            out[path.relative(dir, full).split(path.sep).join("/")] = fs
               .readFileSync(full, "utf8")
               .replace(/\r\n/g, "\n");
         }
      }
   };
   walk(dir);
   return out;
}

/**
 * Packages whose run refuses or fails a table for a reason the plan alone
 * does not show, each over the goldens' raw sources.
 */
const REFUSAL_CASES: ParityCase[] = [
   {
      // The joined key repeats (one row per order, many per region): the
      // run's inlined join_one check fails the table before it is written,
      // and the view over it is refused for its missing upstream.
      name: "an inlined join_one whose key repeats, and a view over it",
      refusals: [
         "inline_join/inlined_join_not_unique/orders_r",
         "upstream_not_built/chained_upstream_missing/orders_r__by_status__view",
      ],
      files: {
         ...DATA_FILES,
         "raw.malloy": RAW_MODEL,
         "m.malloy": `import "raw.malloy"

source: order_regions is orders_raw -> { select: region, status }

#(materialize) inline=["r"]
source: orders_r is orders_raw extend {
  join_one: r is order_regions on region = r.region
  measure: n is count()
  #(materialize)
  view: by_status is { group_by: r.status; aggregate: n }
}

#(materialize) inline=["c"]
source: orders_c is orders_raw extend {
  join_one: c is customers_raw on customer_id = c.id
  measure: n is count()
}
`,
      },
   },
   {
      // Item 102 under two orders: the pair table records its leaf key
      // check failed, and the view compiled over it, which relies on the
      // check, is refused.
      name: "a pair table whose leaf key check fails, and a view over it",
      refusals: ["pair_leaf/schema_incompatible/s__by_cust__view"],
      files: {
         "m.malloy": `##! experimental { persistence }
source: items is duckdb.sql("""
  SELECT * FROM (VALUES (100, 1, 3), (101, 1, 4), (102, 2, 6), (102, 4, 1))
    AS t(item_id, order_id, price)
""") extend { primary_key: item_id }

#(materialize) inline=["items"]
source: orders is duckdb.sql("""
  SELECT * FROM (VALUES (1, 'x'), (2, 'x'), (3, 'y'), (4, 'z')) AS t(id, cust)
""") extend {
  primary_key: id
  join_many: items is items on items.order_id = id
  measure: item_count is items.count()
}

source: s is orders extend {
  #(materialize) name="pv_v"
  view: by_cust is { group_by: cust; aggregate: item_count, price_sum is items.price.sum() }
}
`,
      },
   },
   {
      // A rollup over a stored base reads the base's table, so its build
      // skips the key checks over the base's rows.
      name: "a rollup over a stored base",
      files: {
         ...DATA_FILES,
         "raw.malloy": RAW_MODEL,
         "m.malloy": `import "raw.malloy"

#(materialize)
source: lines_stored is lines_raw extend {
  #(rollup) grain=["order_id"]
  measure: qty_total is qty.sum()
}

#(materialize)
source: orders is orders_raw extend {
  join_many: lines_stored on lines_stored.order_id = id
  measure: n is count()
}
`,
      },
   },
];

const CASES: ParityCase[] = [
   ...REFUSAL_CASES,
   ...FEATURE_SHAPES.map((shape) => ({
      name: `feature: ${shape.name}`,
      files: { ...DATA_FILES, ...shape.files },
      ...(shape.env ? { env: shape.env } : {}),
   })),
   ...FIXTURE_PACKAGES.map((dir) => ({
      name: `fixture: ${dir}`,
      files: readTree(path.join(FIXTURES, dir)),
   })),
];

/** One table's decisions: where it is written, and its key verdicts. */
interface TableDecision {
   physicalTableName: string;
   keys: Record<string, boolean | undefined>;
}

/** What a build decided, by content address: built, or not. */
interface Decisions {
   built: Record<string, TableDecision>;
}

function decisionOf(entry: {
   physicalTableName: string;
   contract?: unknown;
}): TableDecision {
   const keys = (
      entry.contract as
         | { keys?: Record<string, { unique?: boolean }> }
         | undefined
   )?.keys;
   return {
      physicalTableName: entry.physicalTableName,
      keys: Object.fromEntries(
         Object.entries(keys ?? {})
            .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
            .map(([k, v]) => [k, v?.unique]),
      ),
   };
}

async function settled(
   service: MaterializationService,
   repo: ResourceRepository,
): Promise<Materialization> {
   const created = await service.createMaterialization(ENV, PKG, {});
   const deadline = Date.now() + 120_000;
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
            await new Promise((r) => setTimeout(r, 10));
         }
         return (await repo.getMaterializationById(created.id)) ?? m;
      }
      if (Date.now() > deadline) throw new Error("the run never settled");
      await new Promise((r) => setTimeout(r, 20));
   }
}

/** Simulate, then really build, `c`; each one's decisions. */
async function bothDecisions(
   c: ParityCase,
): Promise<{ simulated: Decisions; real: Decisions; refusals: string[] }> {
   const restore = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true", ...c.env },
   }).restore;
   await __setPackageLoadPoolForTests(null);
   let root: string | undefined;
   let db: DuckDBConnection | undefined;
   let env: Environment | undefined;
   try {
      let envPath: string;
      let repo: ResourceRepository;
      ({ root, envPath, db, repo } = await openTempStorage("sim-parity-", {
         id: "env-1",
         name: ENV,
      }));
      const { "publisher.json": manifest, ...files } = c.files;
      writePackageFiles(path.join(envPath, PKG), files, {
         manifest: {
            ...(manifest ? JSON.parse(manifest) : {}),
            name: PKG,
            description: "fixture",
         },
      });
      const environment = await Environment.create(ENV, envPath, []);
      env = environment;
      await environment.addPackage(PKG);
      const pkg = await environment.getPackage(parsePackageName(PKG), false);

      const simulation = await simulateBuild({
         pkg,
         environmentName: ENV,
         packageName: PKG,
         packagePath: pkg.getPackagePath(),
         cache: new SimulationCache(),
      });
      const simulated: Decisions = {
         built: Object.fromEntries(
            Object.entries(simulation.entries).map(([a, e]) => [
               a,
               decisionOf(e),
            ]),
         ),
      };

      const service = serviceOverEnvironment(
         () => repo,
         () => environment,
      );
      const run = await settled(service, repo);
      const real: Decisions = {
         built: Object.fromEntries(
            Object.entries(run.manifest?.entries ?? {})
               // The simulation predicts the database tables; an extract's
               // generation is the extract mechanism's.
               .filter(([, e]) => entryDestination(e) === undefined)
               .map(([a, e]) => [a, decisionOf(e)]),
         ),
      };
      const TABLE_STEPS = [
         "render",
         "pair_leaf",
         "inline_join",
         "upstream_not_built",
      ];
      const refusals = simulation.notes
         .filter((n) => TABLE_STEPS.includes(n.step))
         .map((n) => `${n.step}/${n.code}/${n.sourceName}`)
         .sort();
      return { simulated, real, refusals };
   } finally {
      await env?.closeAllConnections().catch(() => undefined);
      if (db && root) await disposeTempStorage({ db, root });
      restore();
      await __setPackageLoadPoolForTests(null);
   }
}

describe("a simulated build decides what the real run decides", () => {
   beforeAll(async () => {
      await __setPackageLoadPoolForTests(null);
   });
   afterAll(async () => {
      await __setPackageLoadPoolForTests(null);
   });

   for (const c of CASES) {
      it(c.name, async () => {
         const { simulated, real, refusals } = await bothDecisions(c);
         expect(simulated).toEqual(real);
         // Why the simulation left each table out, as the run refuses it.
         expect(refusals).toEqual(c.refusals ?? []);
      });
   }
});
