// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * SD-P0 characterization (docs/design/server-domain.md §2.3, rule 7: no
 * identity change moves a hashed name): the names Publisher derives from an environment's and
 * a package's names, pinned by a golden over identities spelled in every
 * case the registries see. SD-P1 folds the registry keys (SD-K-D2) but keeps the
 * name as spelled as the input to every hashed name; if a phase feeds a
 * folded name or an `EnvironmentId` in instead, this golden moves and the
 * phase is not behaviour-neutral.
 *
 * An extract that reads another extract has that one's address in its own since
 * 0.33.0, which was one intended change: that entry is new there, and no other moved.
 *
 * Regenerate after an intended change (there should be none):
 *    UPDATE_GOLDEN=1 bun test src/service/extracts/domain_hashed_names_golden.spec.ts
 */

import { describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { extractPhysicalName } from "../address/extract_name";
import { readableTableName } from "../materialization/domain/table_name";

const GOLDEN = path.join(
   import.meta.dir,
   "../../testdata/domain_hashed_names.golden.json",
);

const ENVIRONMENTS = ["org", "Org", "ORG"];
const PACKAGES = ["sales", "Sales"];
const VERSIONS: Array<string | undefined> = [
   undefined,
   "1.0.0",
   "01.0.0",
   "1.0.0-RC1",
   "1.0.0-rc1",
];
const DIALECTS = ["duckdb", "postgres", "bigquery"];

function names(): Record<string, string> {
   const out: Record<string, string> = {};
   for (const environmentName of ENVIRONMENTS) {
      for (const packageName of PACKAGES) {
         for (const version of VERSIONS) {
            for (const dialect of DIALECTS) {
               const key = `table ${environmentName}/${packageName}@${version ?? "-"} ${dialect}`;
               out[key] = readableTableName({
                  identity: {
                     environmentName,
                     packageName,
                     modelPath: "models/orders.malloy",
                     sourceName: "order_summary",
                     ...(version !== undefined ? { version } : {}),
                  },
                  label: "order_summary",
                  dialect,
               });
            }
         }
         out[`table ${environmentName}/${packageName} container+prefix`] =
            readableTableName({
               identity: {
                  environmentName,
                  packageName,
                  modelPath: "orders.malloy",
                  sourceName: "orders",
                  version: "2.0.0",
               },
               label: "orders",
               container: "analytics",
               prefix: "Orders_Rollup",
               dialect: "postgres",
            });
         out[`extract ${environmentName}/${packageName}`] = extractPhysicalName(
            {
               environmentName,
               packageName,
               declaration: {
                  connection: "Lake",
                  target: "Orders_Extract",
                  queryText: "run: orders -> { group_by: status }",
                  ancestors: [
                     {
                        name: "orders",
                        modelPath: "orders.malloy",
                        text: "source: orders is pg.table('orders')",
                     },
                  ],
                  readsConnections: ["pg"],
               },
               connectionIdentities: { pg: "host=db;database=shop" },
            },
         );
         out[`extract ${environmentName}/${packageName} with files`] =
            extractPhysicalName({
               environmentName,
               packageName,
               declaration: {
                  connection: "lake",
                  target: "events",
                  queryText: "run: events -> { aggregate: n is count() }",
                  ancestors: [],
                  readsConnections: ["duckdb"],
               },
               connectionIdentities: { duckdb: undefined },
               files: ["data/b.parquet:10:ff", "data/a.parquet:5:ee"],
            });
         out[`extract ${environmentName}/${packageName} over an extract`] =
            extractPhysicalName({
               environmentName,
               packageName,
               declaration: {
                  connection: "lake",
                  target: "by_status",
                  queryText:
                     "run: lake.table('orders_extract') -> { group_by: status }",
                  ancestors: [],
                  readsConnections: ["lake"],
               },
               connectionIdentities: { lake: "ducklake:catalog" },
               upstreams: [
                  {
                     target: "lake.orders_extract",
                     address: "orders_extract__x2b8482aee02cb5f1",
                  },
               ],
            });
      }
   }
   return out;
}

describe("the hashed names", () => {
   it("match the golden, for every spelling of the environment and package", () => {
      const actual = names();
      if (process.env.UPDATE_GOLDEN) {
         fs.mkdirSync(path.dirname(GOLDEN), { recursive: true });
         fs.writeFileSync(GOLDEN, JSON.stringify(actual, null, 3) + "\n");
      }
      expect(actual).toEqual(JSON.parse(fs.readFileSync(GOLDEN, "utf8")));
   });

   it("today, a case variant of the environment or package is another name", () => {
      const actual = names();
      expect(actual["table org/sales@1.0.0 duckdb"]).not.toBe(
         actual["table Org/sales@1.0.0 duckdb"],
      );
      expect(actual["extract org/sales"]).not.toBe(actual["extract org/Sales"]);
      // ...and two spellings of one version are two names too: the version
      // is hashed as spelled, not by its spelling key.
      expect(actual["table org/sales@1.0.0-RC1 duckdb"]).not.toBe(
         actual["table org/sales@1.0.0-rc1 duckdb"],
      );
   });
});
