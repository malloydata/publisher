// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A load that a package's invalid annotations refuse: its error's class, HTTP answer
 * and message, with every finding of every file in it.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { internalErrorToHttpError } from "../../../errors";
import { Environment } from "../../environment/environment";
import { parsePackageName } from "../../core/identity";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import { __setPackageLoadPoolForTests } from "./package_load_pool";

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

/** How a load of `files` fails, as a caller sees it. */
async function refusalOf(
   files: Record<string, string>,
   envName: string,
): Promise<{
   errorClass: string;
   message: string;
   answer: ReturnType<typeof internalErrorToHttpError>;
}> {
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
      };
   } finally {
      await env.closeAllConnections();
   }
}

describe("a load its invalid annotations refuse", () => {
   it.each([
      ["a retired rollup spelling", ["preaggregate-retired"]],
      [
         "a materialization near miss in a notebook cell",
         ["materialization-near-miss"],
      ],
      [
         "a #(rollup) namespace= and an unknown key in a notebook cell",
         ["rollup-retired-key", "rollup-unknown-key"],
      ],
      [
         "an unquoted name=, a near miss and a plan finding in two files",
         ["materialize-invalid", "materialization-near-miss"],
      ],
      [
         // The freshness line comes after the plan's.
         "an invalid annotation and a freshness key on a follower",
         ["materialization-near-miss", "freshness-key-on-follower"],
      ],
      [
         "an invalid annotation and an #(index) refresh=",
         ["materialization-near-miss", "freshness-key-unknown"],
      ],
      [
         "refused author SQL, ahead of an invalid annotation",
         ["materialization-near-miss"],
      ],
   ])("fails with %s", async (name, codes) => {
      const { errorClass, message, answer } = await refusalOf(
         REFUSED[name],
         "refused",
      );
      expect(errorClass).toBe("BadRequestError");
      expect(answer.status).toBe(400);
      expect([
         ...new Set([...message.matchAll(/\[([a-z-]+)\]$/gm)].map((m) => m[1])),
      ]).toEqual(codes);
   });

   it("reads the gaps of a schedule", async () => {
      const { message } = await refusalOf(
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
      );
      expect(message).toContain("[materialization-near-miss]");
      expect(message).toContain("[freshness-max-below-schedule-gap]");
   }, 60000);

   it("checks a notebook cell's #(rollup) keys, which no planner reads there", async () => {
      const { message } = await refusalOf(
         REFUSED[
            "a #(rollup) namespace= and an unknown key in a notebook cell"
         ],
         "notebook-rollup",
      );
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
      const rollup = await refusalOf(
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
      );
      expect(rollup.message).toContain(
         'm.malloy line 4: #(rollup) on measure "total" of source "rolled" has namespace="scratch", which is retired: write name="scratch.by_category" in its place.',
      );
      // At the note that declares it, not a note before it that only deletes.
      const afterDeletion = await refusalOf(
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
      );
      expect(afterDeletion.message).toContain(
         'm.malloy line 5: #(rollup) on measure "total" of source "rolled" has namespace="scratch"',
      );
      const materialize = await refusalOf(
         {
            "raw.malloy": RAW,
            "m.malloy": `import "raw.malloy"

#(materialize) name="ds.x" query_metadata.cost_center=42
source: by_category is orders -> { group_by: category }
`,
         },
         "materialize-line",
      );
      // One line for the one mistake, at its line, with its rewrite.
      expect(materialize.message).toBe(
         'm.malloy line 3: `query_metadata.cost_center` must be a plain name with a string value; write `query_metadata.cost_center="42"`. [query-metadata-invalid]',
      );
   }, 60000);

   it("places a typed #(materialize) query_metadata value on a view and on a named query at its line, as one line", async () => {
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
         const refused = await refusalOf(
            { "raw.malloy": RAW, "m.malloy": text },
            `typed-${label}`,
         );
         expect([label, refused.message]).toEqual([
            label,
            `m.malloy line ${line}: \`query_metadata.cost_center\` must be a plain name with a string value; write \`query_metadata.cost_center="42"\`. [query-metadata-invalid]`,
         ]);
      }
   }, 60000);

   it("places a notebook's finding at its line in the file, and keeps author SQL first", async () => {
      const notebook = await refusalOf(
         REFUSED["a materialization near miss in a notebook cell"],
         "notebook",
      );
      expect(notebook.message).toStartWith(
         "book.malloynb line 6: `#@ persits`",
      );
      const authorSql = await refusalOf(
         REFUSED["refused author SQL, ahead of an invalid annotation"],
         "author-sql",
      );
      expect(authorSql.message).toMatch(
         /which author SQL may not use[^]*persits/,
      );
   }, 60000);
});
