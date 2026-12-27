// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A load its invalid annotations refuse fails in the load worker
 * (load_refusal.ts), before the main thread hydrates it, with the error the
 * main thread's load gates fail it with: the same class, HTTP answer and
 * message, and the same `/status` `loadErrors` entry.
 *
 * The main thread's path is the one a load takes when the worker leaves the
 * build plan to it (`mainThreadWorkBudgetMs: 0`): it hydrates the package and
 * runs the load gates, as every refused load did before.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { internalErrorToHttpError } from "../../../errors";
import { Environment } from "../../environment/environment";
import { parsePackageName } from "../../core/identity";
import { packageLoadProblems } from "../../server_root/environment_store";
import { packageFromFolder } from "../load_package";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
   getPackageLoadPool,
} from "./package_load_pool";

const RAW = `source: orders is duckdb.sql("""
  SELECT * FROM read_csv('orders.csv', header=true)
""") extend { primary_key: id }
`;
const ORDERS_CSV =
   "id,category,region,amount\n1,books,emea,10\n2,toys,apac,20\n";

/** Each refused package, as its files. */
const REFUSED: Record<string, Record<string, string>> = {
   "a retired rollup spelling": {
      "raw.malloy": RAW,
      "m.malloy": `##! experimental.persistence
import "raw.malloy"

source: rolled is orders extend {
  #(preaggregate) grain=["category"]
  measure: total is amount.sum()
  #@ preaggregate grain="category, region"
  measure: order_count is count()
}
`,
   },
   "a materialization near miss in a notebook cell": {
      "raw.malloy": RAW,
      "book.malloynb": `>>>markdown
# Orders
>>>malloy
import "raw.malloy"
>>>malloy
#@ persits
source: nb_orders is orders -> { group_by: category }
`,
   },
   "a #(rollup) namespace= and an unknown key in a notebook cell": {
      "raw.malloy": RAW,
      "book.malloynb": `>>>markdown
# Orders
>>>malloy
import "raw.malloy"
>>>malloy
source: nb_orders is orders extend {
  #(rollup) grain=["category"] Namespace="main" bogus=1
  measure: total is amount.sum()
}
`,
   },
   "an unquoted name=, a near miss and a plan finding in two files": {
      "raw.malloy": RAW,
      "a.malloy": `##! experimental.persistence
import "raw.malloy"

#(materialize) name=bare_name
source: by_category is orders -> { group_by: category }
`,
      "b.malloy": `import "raw.malloy"

#(materialise)
source: by_region is orders -> { group_by: region }

#(materialize) refresh=sometimes
source: by_amount is orders -> { group_by: amount }
`,
   },
   "an invalid annotation and a freshness key on a follower": {
      "raw.malloy": RAW,
      "m.malloy": `##! experimental.persistence
import "raw.malloy"

#@ persits
source: by_region is orders -> { group_by: region }

#(materialize) freshness.window="1h"
source: by_category is orders -> { group_by: category }
#@ freshness.window="30m"
source: ext is by_category extend { dimension: z is 1 }
`,
   },
   "an invalid annotation and an #(index) refresh=": {
      "raw.malloy": RAW,
      "m.malloy": `##! experimental.persistence
import "raw.malloy"

#@ persits
source: by_region is orders -> { group_by: region }

source: idx is orders extend {
  #(index) refresh="full"
  dimension: cat is category
}
`,
   },
   "refused author SQL, ahead of an invalid annotation": {
      "raw.malloy": RAW,
      "m.malloy": `##! experimental.sql_functions
import "raw.malloy"

#@ persits
source: by_category is orders extend {
  dimension: settings is sql_number("(SELECT count(*) FROM duckdb_settings())")
} -> { group_by: category }
`,
   },
};

let root: string;

beforeEach(async () => {
   root = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-load-refusal-"));
});

afterEach(async () => {
   await __setPackageLoadPoolForTests(null);
   await fs.rm(root, { recursive: true, force: true }).catch(() => {});
});

/** Serve the loads that follow from a fresh pool, noting whether each worker refused its load. */
async function usePool(mainThreadWorkBudgetMs?: number): Promise<boolean[]> {
   await __setPackageLoadPoolForTests(
      new PackageLoadPool(
         1,
         undefined,
         mainThreadWorkBudgetMs === undefined ? {} : { mainThreadWorkBudgetMs },
      ),
   );
   const pool = getPackageLoadPool();
   const loadPackage = pool.loadPackage.bind(pool);
   const refused: boolean[] = [];
   pool.loadPackage = async (request) => {
      const outcome = await loadPackage(request);
      refused.push(outcome.refused !== undefined);
      return outcome;
   };
   return refused;
}

/** How a load of `files` fails, as a caller and `/status` see it. */
async function refusalOf(
   files: Record<string, string>,
   envName: string,
): Promise<unknown> {
   const envPath = path.join(root, envName);
   writePackageFiles(path.join(envPath, "pkg"), {
      ...files,
      "orders.csv": ORDERS_CSV,
   });
   const env = await Environment.create(envName, envPath, []);
   try {
      env.registerConfiguredPackage("pkg");
      const error = await env.getPackage(parsePackageName("pkg")).then(
         () => undefined,
         (e: unknown) => e as Error,
      );
      expect(error).toBeInstanceOf(Error);
      const answer = internalErrorToHttpError(error!, { log: false });
      return {
         errorClass: error!.constructor.name,
         message: error!.message,
         answer,
         loadErrors: packageLoadProblems("env", env),
      };
   } finally {
      await env.closeAllConnections();
   }
}

describe("a load its invalid annotations refuse", () => {
   for (const [name, files] of Object.entries(REFUSED)) {
      it(`fails in the worker with the main thread's error: ${name}`, async () => {
         const mainThread = await usePool(0);
         const before = await refusalOf(files, "before");
         expect(mainThread).toEqual([false]);

         const worker = await usePool();
         const after = await refusalOf(files, "after");
         expect(worker).toEqual([true]);

         expect(after).toEqual(before);
         expect((after as { message: string }).message).not.toBe("");
         if (name.includes("freshness") || name.includes("#(index)")) {
            // The freshness line comes after the plan's, as on the main thread.
            expect((after as { message: string }).message).toMatch(
               /\[freshness-[a-z-]+\]/,
            );
         }
      }, 60000);
   }

   it("leaves a package with a schedule to the main thread, which reads its gaps", async () => {
      const worker = await usePool();
      const { message } = (await refusalOf(
         {
            "publisher.json": JSON.stringify({
               name: "pkg",
               scope: "version",
               materialization: { schedule: "0 0 * * *" },
            }),
            "raw.malloy": RAW,
            "m.malloy": `##! experimental.persistence
import "raw.malloy"

#@ persits
source: by_region is orders -> { group_by: region }

#(materialize) freshness.max="2h"
source: by_category is orders -> { group_by: category }
`,
         },
         "scheduled",
      )) as { message: string };
      expect(worker).toEqual([false]);
      expect(message).toContain("[materialization-near-miss]");
      expect(message).toContain("[freshness-max-below-schedule-gap]");
   }, 60000);

   it("checks a notebook cell's #(rollup) keys, which no planner reads there", async () => {
      await usePool();
      const { message } = (await refusalOf(
         REFUSED[
            "a #(rollup) namespace= and an unknown key in a notebook cell"
         ],
         "notebook-rollup",
      )) as { message: string };
      expect(message).toContain(
         'book.malloynb line 7: `#(rollup) grain=["category"] Namespace="main" bogus=1`: Namespace= is retired; write name="main.by_category" in its place.',
      );
      expect(message).toContain("[rollup-retired-key]");
      expect(message).toContain(
         "`bogus=` is not a key `#(rollup)` reads, so it does nothing",
      );
      expect(message).toContain("[rollup-unknown-key]");
   });

   it("places a retired #(rollup) key and a typed #(materialize) query_metadata value at their lines, with their rewrites", async () => {
      await usePool();
      const rollup = (await refusalOf(
         {
            "raw.malloy": RAW,
            "m.malloy": `import "raw.malloy"

source: rolled is orders extend {
  #(rollup) grain=["category"] namespace="scratch"
  measure: total is amount.sum()
}
`,
         },
         "rollup-line",
      )) as { message: string };
      expect(rollup.message).toContain(
         'm.malloy line 4: #(rollup) on measure "total" of source "rolled" has namespace="scratch", which is retired: write name="scratch.by_category" in its place.',
      );
      // At the note that declares it, not a note before it that only deletes.
      const afterDeletion = (await refusalOf(
         {
            "raw.malloy": RAW,
            "m.malloy": `import "raw.malloy"

source: rolled is orders extend {
  #(rollup) -storage
  #(rollup) grain=["category"] namespace="scratch"
  measure: total is amount.sum()
}
`,
         },
         "rollup-after-deletion",
      )) as { message: string };
      expect(afterDeletion.message).toContain(
         'm.malloy line 5: #(rollup) on measure "total" of source "rolled" has namespace="scratch"',
      );
      const materialize = (await refusalOf(
         {
            "raw.malloy": RAW,
            "m.malloy": `import "raw.malloy"

#(materialize) name="ds.x" query_metadata.cost_center=42
source: by_category is orders -> { group_by: category }
`,
         },
         "materialize-line",
      )) as { message: string };
      // One line for the one mistake, at its line, with its rewrite.
      expect(materialize.message).toBe(
         'm.malloy line 3: `query_metadata.cost_center` must be a plain name with a string value; write `query_metadata.cost_center="42"`. [query-metadata-invalid]',
      );
   }, 60000);

   it("places a typed #(materialize) query_metadata value on a view and on a named query at its line, as one line", async () => {
      await usePool();
      for (const [label, text, line] of [
         [
            "view",
            `import "raw.malloy"

source: s is orders extend {
  #(materialize) query_metadata.cost_center=42
  view: by_category is { group_by: category }
}
`,
            4,
         ],
         [
            "query",
            `import "raw.malloy"

#(materialize) query_metadata.cost_center=42
query: by_category is orders -> { group_by: category }
`,
            3,
         ],
      ] as const) {
         const refused = (await refusalOf(
            { "raw.malloy": RAW, "m.malloy": text },
            `typed-${label}`,
         )) as { message: string };
         expect([label, refused.message]).toEqual([
            label,
            `m.malloy line ${line}: \`query_metadata.cost_center\` must be a plain name with a string value; write \`query_metadata.cost_center="42"\`. [query-metadata-invalid]`,
         ]);
      }
   }, 60000);

   it("places a notebook's finding at its line in the file, and keeps author SQL first", async () => {
      await usePool();
      const notebook = (await refusalOf(
         REFUSED["a materialization near miss in a notebook cell"],
         "notebook",
      )) as { message: string };
      expect(notebook.message).toStartWith(
         "book.malloynb line 6: `#@ persits`",
      );
      const authorSql = (await refusalOf(
         REFUSED["refused author SQL, ahead of an invalid annotation"],
         "author-sql",
      )) as { message: string };
      expect(authorSql.message).toContain("which author SQL may not use");
      expect(authorSql.message).not.toContain("persits");
   }, 60000);

   it("costs the main thread a small part of what hydrating the package costs", async () => {
      await usePool();
      const storefront = path.resolve(
         import.meta.dir,
         "../../../../../../examples/storefront",
      );
      const dirs = {
         refused: path.join(root, "refused"),
         valid: path.join(root, "valid"),
      };
      await fs.cp(storefront, dirs.refused, { recursive: true });
      await fs.cp(storefront, dirs.valid, { recursive: true });
      await fs.writeFile(
         path.join(dirs.refused, "zz_refused.malloy"),
         '#@ persits\nsource: zz is duckdb.sql("SELECT 1 AS a")\n',
      );
      // Main-thread CPU from the worker's answer to the load's end: what a
      // refused load hydrates, discovers and judges there.
      const pool = getPackageLoadPool();
      const loadPackage = pool.loadPackage.bind(pool);
      let answered: NodeJS.CpuUsage | undefined;
      pool.loadPackage = async (request) => {
         const outcome = await loadPackage(request);
         answered = process.threadCpuUsage();
         return outcome;
      };
      const cpuMs = { refused: [] as number[], valid: [] as number[] };
      for (let run = 0; run < 9; run++) {
         for (const kind of ["refused", "valid"] as const) {
            answered = undefined;
            const pkg = await packageFromFolder({
               environmentName: "env",
               packageName: "storefront",
               packagePath: dirs[kind],
               connections: new Map(),
            }).catch(() => undefined);
            const used = process.threadCpuUsage(answered);
            await pkg?.releaseConnections();
            expect(pkg === undefined).toBe(kind === "refused");
            if (run >= 2) cpuMs[kind].push((used.user + used.system) / 1000);
         }
      }
      const median = (values: number[]) =>
         [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)];
      const refused = median(cpuMs.refused);
      const valid = median(cpuMs.valid);
      expect(
         refused * 3,
         `main-thread CPU after the worker answered: refused ${refused.toFixed(1)} ms, valid ${valid.toFixed(1)} ms`,
      ).toBeLessThan(valid);
   }, 120000);
});
