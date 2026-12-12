// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * N3: the shape of `modelDef.sourceRegistry` under a renamed import. An
 * exported source re-exported under a new name is a
 * `source_registry_reference` keyed by its declared name and naming the local
 * one; a hidden persisted dependency is stored whole, keyed by a declared
 * name that can equal the importer's local name. Publisher's registry filter
 * keeps entries by `key.split("@")[0]` against the local names, so it keeps
 * the hidden one and drops the exported one.
 *
 * Malloy issue: none filed yet.
 * This pins the shape Publisher's fix reads (keep a registry entry by its
 * reference `name`, drop every non-reference entry). When it fails, revisit
 * `publishedModelDef`'s registry filter and `model_projection.ts`
 * `scrubHiddenIds`; when Malloy exposes a declaration on `Explore`, delete
 * their `split("@")` reads.
 */

import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";
import { testFileURL, testSourceID } from "../test_helpers/test_file_url";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

describe("N3: a renamed import's registry entries", () => {
   it("references the export by local name and stores the hidden dependency whole", async () => {
      const runtime = new Runtime({
         urlReader: new InMemoryURLReader(
            new Map([
               [
                  testFileURL("pkg", "m2.malloy"),
                  `##! experimental.persistence
source: base_t is duckdb.sql("select 1 as id")
#@ persist
source: orders is base_t extend { where: id = 42 }
source: internal_orders is orders extend { dimension: io is 2 }
export { internal_orders }`,
               ],
               [
                  testFileURL("pkg", "index2.malloy"),
                  `##! experimental.persistence
import { orders is internal_orders } from "m2.malloy"
export { orders }`,
               ],
            ]),
         ),
         connections: new FixedConnectionMap(
            new Map([["duckdb", conn]]),
            "duckdb",
         ),
      });
      const md = (
         await runtime
            .loadModel(new URL(testFileURL("pkg", "index2.malloy")))
            .getModel()
      )._modelDef;
      expect(md.exports).toEqual(["orders"]);
      const entries = Object.fromEntries(
         Object.entries(md.sourceRegistry).map(([key, value]) => {
            const entry = (value as { entry: { type: string; name?: string } })
               .entry;
            return [
               key,
               entry.type === "source_registry_reference"
                  ? { type: entry.type, name: entry.name }
                  : { type: entry.type },
            ];
         }),
      );
      expect(entries).toEqual({
         [testSourceID("internal_orders", "pkg", "m2.malloy")]: {
            type: "source_registry_reference",
            name: "orders",
         },
         [testSourceID("orders", "pkg", "m2.malloy")]: { type: "sql_select" },
      });
   });
});
