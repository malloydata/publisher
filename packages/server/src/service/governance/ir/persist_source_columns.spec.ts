// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A persisted source's output columns, read two ways: through the compiled
 * source's explore (`outputColumnsOf`, `persistSourceDeclaredColumns`), as
 * the build and the serve-side checks read them today, and through Malloy's
 * public API (`Model.getExploreByName(name).intrinsicFields`). The public
 * read agrees on names and Malloy types, and loses three details the build
 * needs, each pinned here as the reason the explore read stays: the numeric
 * subtype, a renamed column's output name, and the source a persisted
 * dependency in no namespace resolves to by name.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   type Model,
   type PersistSource,
   SingleConnectionRuntime,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { persistSourceDeclaredColumns } from "../../materialization/stored_column_types";
import { outputColumnsOf } from "./compiled_model";
import { testFileURL, testSourceID } from "../../../test_helpers/test_file_url";

const DEP_URL = testFileURL("dep.malloy");
const MAIN_URL = testFileURL("main.malloy");

const FILES: Record<string, string> = {
   [DEP_URL]: `##! experimental.persistence
#@ persist
source: orders is duckdb.sql("select 1::INTEGER as i, 2.5::DOUBLE as f") -> { select: * }
source: top_dep is orders -> { select: i }
`,
   [MAIN_URL]: `##! experimental.persistence
import {top_dep} from 'dep.malloy'
source: base is duckdb.sql("""
  select 1::INTEGER as i, 2.5::DOUBLE as f, DATE '2024-01-01' as d,
         TIMESTAMP '2024-01-01 01:00:00' as ts, 'x' as s
""")
source: other is duckdb.sql("select 'x' as s, 'y' as label")
source: orders is duckdb.sql("select 'z' as z")

#@ persist
source: plain is base -> { select: * }
#@ persist
source: renamed is base -> { select: * } extend {
  rename: kind is s
  dimension: extra is i + 1
}
#@ persist
source: joined is base extend { join_one: o is other on s = o.s } -> {
  select: i, o.label, total is f
}
#@ persist
source: agg is base -> {
  group_by: d, ts.day
  aggregate: n is count(), sm is sum(i)
}
#@ persist
source: over_dep is top_dep -> { select: * }
`,
};

describe("a persisted source's output columns", () => {
   let connection: DuckDBConnection;
   let model: Model;
   let sources: Record<string, PersistSource>;

   beforeAll(async () => {
      connection = new DuckDBConnection("duckdb", ":memory:");
      const runtime = new SingleConnectionRuntime({
         connection,
         urlReader: { readURL: async (url: URL) => FILES[url.toString()] },
      });
      model = await runtime.loadModel(new URL(MAIN_URL)).getModel();
      sources = Object.fromEntries(
         Object.values(model.getBuildPlan().sources).map((s) => [
            s.sourceID.split("@")[0],
            s,
         ]),
      );
   });
   afterAll(async () => {
      await connection.close();
   });

   /** Name and Malloy type of each intrinsic atomic field, by the public API. */
   const publicColumns = (name: string): [string, string][] =>
      model
         .getExploreByName(name)
         .intrinsicFields.filter((f) => f.isAtomicField())
         .map((f) => [f.name, String((f as { type?: unknown }).type)]);

   const EXPLORE_COLUMNS: Record<string, [string, string, string | null][]> = {
      plain: [
         ["d", "date", null],
         ["f", "number", "float"],
         ["i", "number", "integer"],
         ["s", "string", null],
         ["ts", "timestamp", null],
      ],
      renamed: [
         ["d", "date", null],
         ["f", "number", "float"],
         ["i", "number", "integer"],
         ["ts", "timestamp", null],
         ["kind", "string", null],
         ["extra", "number", "integer"],
      ],
      joined: [
         ["i", "number", "integer"],
         ["label", "string", null],
         ["total", "number", "float"],
      ],
      agg: [
         ["d", "date", null],
         ["ts", "timestamp", null],
         ["n", "number", "integer"],
         ["sm", "number", "integer"],
      ],
   };

   for (const [name, expected] of Object.entries(EXPLORE_COLUMNS)) {
      it(`${name}: the explore read, and the public read agrees on names and types`, () => {
         const source = sources[name];
         expect(
            outputColumnsOf(source).map(([n, t, nt]) => [n, t, nt ?? null]),
         ).toEqual(expected);
         // The public read: the same names and Malloy types, minus the
         // fields an `extend` computes, and with no numeric subtype.
         const intrinsic = publicColumns(name);
         const computed = name === "renamed" ? ["extra"] : [];
         expect(intrinsic).toEqual(
            expected
               .filter(([n]) => !computed.includes(n))
               .map(([n, t]) => [n, t]),
         );
      });
   }

   it("the build declares a renamed column under the name its SELECT outputs", () => {
      expect(persistSourceDeclaredColumns(sources.renamed)).toEqual([
         { name: "d", type: "date" },
         { name: "f", type: "number" },
         { name: "i", type: "number" },
         { name: "ts", type: "timestamp" },
         { name: "s", type: "string" },
      ]);
      // The public field carries only the new name.
      expect(publicColumns("renamed").map(([n]) => n)).toContain("kind");
      expect(publicColumns("renamed").map(([n]) => n)).not.toContain("s");
   });

   it("by name, a persisted dependency in no namespace resolves to another source", () => {
      const dependency = sources.orders;
      expect(dependency.sourceID).toBe(testSourceID("orders", "dep.malloy"));
      expect(outputColumnsOf(dependency)).toEqual([
         ["f", "number", "float"],
         ["i", "number", "integer"],
      ]);
      // `orders` in this model's namespace is the local source, not it.
      expect(publicColumns(dependency.name)).toEqual([["z", "string"]]);
   });
});
