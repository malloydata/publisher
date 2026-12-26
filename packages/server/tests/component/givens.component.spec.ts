// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { unrecordedAudit } from "../../src/service/governance/access_record";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import path from "path";
import { BadRequestError } from "../../src/errors";
import { modelFromFile } from "../../src/test_helpers/model_from_file";
import {
   seededDuckdb,
   writeTempPackage,
} from "../../src/test_helpers/temp_package";

let TEST_PKG_DIR: string;
let removePkgDir: () => void;
let duckdbConnection: DuckDBConnection;

const SEED_SQL = `
CREATE OR REPLACE TABLE orders (
   order_id INTEGER,
   region VARCHAR,
   order_date DATE
);
INSERT INTO orders VALUES
   (1, 'US', '2024-01-15'),
   (2, 'EU', '2024-02-10'),
   (3, 'APAC', '2024-03-05');
`;

const MODEL_WITH_GIVENS = `
##! experimental.givens

given: region_filter :: string is 'US'
given: cutoff_date :: date is @2024-02-01

source: orders is duckdb.table('orders') extend {
   primary_key: order_id

   measure: order_count is count()
}
`;

const MODEL_WITHOUT_GIVENS = `
source: orders is duckdb.table('orders') extend {
   primary_key: order_id

   measure: order_count is count()
}
`;

const MODEL_WITH_ANNOTATED_GIVEN = `
##! experimental.givens

#(doc) Region code, e.g. US, EU
#(label) Region
given: region_filter :: string is 'US'

source: orders is duckdb.table('orders') extend {
   primary_key: order_id
}
`;

const MODEL_WITH_FILTER_GIVENS = `
##! experimental.givens

given: BIG :: filter<boolean> is f''
given: MIN_ID :: filter<number> is f''
given: SINCE :: filter<date> is f''

source: orders is duckdb.table('orders') extend {
   primary_key: order_id
   dimension: big is order_id > 1
   measure: order_count is count()
   view: filtered is {
      where: big ~ $BIG and order_id ~ $MIN_ID and order_date ~ $SINCE
      aggregate: order_count
   }
}
`;

beforeAll(async () => {
   duckdbConnection = await seededDuckdb(SEED_SQL);
   // Each fixture lives in its own file. Tests share `beforeAll` for harness
   // setup but never edit these files at runtime, so no `beforeEach` /
   // `afterEach` cleanup is needed.
   ({ dir: TEST_PKG_DIR, cleanup: removePkgDir } = writeTempPackage(
      {
         "orders.malloy": MODEL_WITH_GIVENS,
         "orders_no_givens.malloy": MODEL_WITHOUT_GIVENS,
         "orders_annotated.malloy": MODEL_WITH_ANNOTATED_GIVEN,
         "orders_filter_givens.malloy": MODEL_WITH_FILTER_GIVENS,
         "filter_givens.malloynb": `>>>malloy\nimport "orders_filter_givens.malloy"\n>>>malloy\nrun: orders -> filtered`,
      },
      { prefix: "givens-component-" },
   ));
});

afterAll(async () => {
   await duckdbConnection.close();
   removePkgDir();
});

function getConnections(): Map<string, Connection> {
   return new Map<string, Connection>([["duckdb", duckdbConnection]]);
}

describe("givens introspection", () => {
   it("surfaces declared givens on the compiled-model response", async () => {
      const model = await modelFromFile({
         packageName: "test-pkg",
         packagePath: TEST_PKG_DIR,
         modelPath: "orders.malloy",
         connections: getConnections(),
      });

      const compiledModel = await model.getModel();

      expect(compiledModel.givens).toBeDefined();
      expect(compiledModel.givens).toHaveLength(2);

      const byName = new Map(
         (compiledModel.givens ?? []).map((g) => [g.name, g]),
      );
      const region = byName.get("region_filter");
      const cutoff = byName.get("cutoff_date");

      expect(region).toBeDefined();
      expect(region?.type).toBe("string");
      expect(region?.default).toBe("'US'");
      expect(cutoff).toBeDefined();
      expect(cutoff?.type).toBe("date");
      expect(cutoff?.default).toBe("@2024-02-01");
   });

   it("omits default for a given declared without one", async () => {
      await fs.writeFile(
         path.join(TEST_PKG_DIR, "mixed_defaults.malloy"),
         `##! experimental.givens

given: with_default :: string is 'WN'
given: no_default :: string

source: orders is duckdb.table('orders') extend {
   primary_key: order_id
}
`,
      );
      const model = await modelFromFile({
         packageName: "test-pkg",
         packagePath: TEST_PKG_DIR,
         modelPath: "mixed_defaults.malloy",
         connections: getConnections(),
      });
      const byName = new Map(
         ((await model.getModel()).givens ?? []).map((g) => [g.name, g]),
      );
      expect(byName.get("with_default")?.default).toBe("'WN'");
      expect(byName.get("no_default")?.default).toBeUndefined();
   });

   it("attaches the model-level givens list to every source", async () => {
      const model = await modelFromFile({
         packageName: "test-pkg",
         packagePath: TEST_PKG_DIR,
         modelPath: "orders.malloy",
         connections: getConnections(),
      });

      const sources = model.getSources();
      expect(sources).toBeDefined();
      expect(sources).toHaveLength(1);

      const ordersSource = sources?.[0];
      expect(ordersSource?.name).toBe("orders");
      expect(ordersSource?.givens).toBeDefined();
      expect(ordersSource?.givens).toHaveLength(2);

      const names = (ordersSource?.givens ?? []).map((g) => g.name).sort();
      expect(names).toEqual(["cutoff_date", "region_filter"]);
   });

   it("returns undefined for givens when the model declares none", async () => {
      const model = await modelFromFile({
         packageName: "test-pkg",
         packagePath: TEST_PKG_DIR,
         modelPath: "orders_no_givens.malloy",
         connections: getConnections(),
      });

      const compiledModel = await model.getModel();

      // Absent rather than empty: matches how `sources`/`queries` behave when
      // there are none, and lets OpenAPI clients distinguish "feature
      // unsupported" from "supported but no declarations."
      expect(compiledModel.givens).toBeUndefined();
      expect(model.getSources()?.[0]?.givens).toBeUndefined();
   });

   it("surfaces only `#(...)` annotations, not pragmas or doc comments", async () => {
      const model = await modelFromFile({
         packageName: "test-pkg",
         packagePath: TEST_PKG_DIR,
         modelPath: "orders_annotated.malloy",
         connections: getConnections(),
      });

      const compiledModel = await model.getModel();

      expect(compiledModel.givens).toHaveLength(1);
      const region = compiledModel.givens?.[0];
      expect(region?.name).toBe("region_filter");

      // The given declares two app-route annotations (`#(doc)`, `#(label)`).
      // Only app routes land on the wire; Malloy-reserved routes — the
      // model-level `##!` pragma, plain `#` tags, `#"` doc strings — must
      // not leak onto the given's surface.
      const annotations = region?.annotations ?? [];
      expect(annotations.length).toBeGreaterThanOrEqual(2);
      expect(annotations.some((a) => a.startsWith("##"))).toBe(false);
      expect(annotations.some((a) => a.startsWith('#"'))).toBe(false);
   });
});

describe("filter given values are checked on arrival", () => {
   const run = async (
      givens: Record<string, string>,
      shape: "full" | "compact" = "full",
   ) => {
      const model = await modelFromFile({
         packageName: "test-pkg",
         packagePath: TEST_PKG_DIR,
         modelPath: "orders_filter_givens.malloy",
         connections: getConnections(),
      });
      return model.runQuery(unrecordedAudit(), {
         query: "run: orders -> filtered",
         givens,
         responseShape: shape,
      });
   };
   const count = async (givens: Record<string, string>) =>
      (
         JSON.parse((await run(givens, "compact")).serializedResult) as {
            order_count: number;
         }[]
      )[0].order_count;

   it("refuses a value its filter type cannot read, with the parser's reason", async () => {
      await expect(run({ BIG: "asdf" })).rejects.toThrow(
         "Invalid value for given BIG (filter<boolean>): Illegal boolean " +
            "filter 'asdf'. Must be one of true,=true,false,=false,null,none. " +
            "Fix: send a filter<boolean> expression, or leave BIG unset to " +
            "use its default.",
      );
      await expect(run({ MIN_ID: "abc" })).rejects.toThrow(
         /^Invalid value for given MIN_ID \(filter<number>\): Expected /,
      );
      await expect(run({ SINCE: "notadate" })).rejects.toThrow(
         /^Invalid value for given SINCE \(filter<date>\): Expected /,
      );
   });

   it("is a 400, not a compile error", async () => {
      const error = await run({ BIG: "asdf" }).then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(error).toBeInstanceOf(BadRequestError);
   });

   it("runs every value the filter grammar accepts, and the empty filter", async () => {
      // Orders 1, 2 and 3; `big` is order_id > 1.
      expect(await count({ BIG: "true" })).toBe(2);
      expect(await count({ BIG: "=false" })).toBe(1);
      expect(await count({ BIG: "not true" })).toBe(1);
      expect(await count({ BIG: "" })).toBe(3);
      expect(await count({ MIN_ID: ">= 2" })).toBe(2);
      expect(await count({ SINCE: "2024-02" })).toBe(1);
   });

   // DEPRECATED FEATURE COVERAGE — delete together with
   // `.malloynb` notebooks (see RELEASE_NOTES deprecations).
   describe("deprecated: .malloynb notebooks", () => {
      it("checks a notebook cell's givens the same way", async () => {
         const notebook = await modelFromFile({
            packageName: "test-pkg",
            packagePath: TEST_PKG_DIR,
            modelPath: "filter_givens.malloynb",
            connections: getConnections(),
         });
         // Cell 1's query, run on the notebook's own path.
         await expect(
            notebook.runQuery(unrecordedAudit(), {
               query: "run: orders -> filtered",
               givens: { BIG: "asdf" },
            }),
         ).rejects.toThrow("Invalid value for given BIG (filter<boolean>)");
      });
   });
});
