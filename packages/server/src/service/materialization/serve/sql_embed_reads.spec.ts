// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime } from "@malloydata/malloy";
import { SourceMap } from "../text/source_map";
import { materializationFixture } from "../../../test_helpers/materialization_fixture";
import {
   conflictingSqlEmbeds,
   ownSqlEmbedReach,
   sqlEmbedReads,
} from "./sql_embed_reads";

const mz = materializationFixture();

const MODEL = `##! experimental.persistence
#(materialize) name="a_rows"
source: a is duckdb.sql("select 1 as x") -> { select: x }
#(materialize) name="b_rows"
source: b is duckdb.sql("select 2 as x") -> { select: x }
#(materialize) name="c_rows"
source: c is duckdb.sql("select 3 as x") -> { select: x }
source: ab is duckdb.sql("""select * from %{ a -> { select: * } } union all select * from %{ b }""")
source: ab_ext is ab extend { dimension: y is x + 1 }
`;

describe("sqlEmbedReads", () => {
   it("names each .sql() with a %{} once, its connection and what its bare embeds read", async () => {
      const modelDef = await mz.compile(
         { "model.malloy": MODEL },
         { entry: "model.malloy" },
      );
      const map = SourceMap.of(modelDef);
      const id = (name: string) => map.sourceIDOf(name)!;
      // `ab`, and the extension carrying its SQL under its own name; the
      // model listed twice (an import's) reads each once.
      const reads = sqlEmbedReads([modelDef, modelDef, undefined]);
      expect(reads.map((r) => [r.via, r.connection]).sort()).toEqual([
         ["ab", "duckdb"],
         ["ab_ext", "duckdb"],
      ]);
      for (const r of reads) {
         expect(r.bareReaches.has(id("a"))).toBe(false);
         expect(r.bareReaches.has(id("b"))).toBe(true);
         expect(r.bareReaches.has(id("c"))).toBe(false);
      }

      const none = () => false;
      const conflicts = (sourceID: string, rerooted = none) =>
         conflictingSqlEmbeds(reads, sourceID, rerooted).map((r) => r.via);
      // A query embed reads the re-root's table.
      expect(conflicts(id("a"))).toEqual([]);
      // A bare embed cannot.
      expect(conflicts(id("b")).sort()).toEqual(["ab", "ab_ext"]);
      expect(conflicts(id("c"))).toEqual([]);
      // A `.sql()` source the copy re-roots itself is replaced by its table.
      expect(conflicts(id("b"), () => true)).toEqual([]);

      // The queried `.sql()` source's own embeds, extension included.
      for (const name of ["ab", "ab_ext"]) {
         const reach = ownSqlEmbedReach(modelDef.contents[name], modelDef);
         expect([name, reach.has(id("a")), reach.has(id("b"))]).toEqual([
            name,
            true,
            true,
         ]);
      }
      expect(ownSqlEmbedReach(modelDef.contents["c"], modelDef).size).toBe(0);
   });
});

describe("a %{} whose query is on another connection than its SQL", () => {
   it("fails the author's file at compile, so no served copy holds one", async () => {
      // A re-root reads a source's table on that source's own connection,
      // so a query embed reads the table unless the `.sql()` runs on
      // another connection, which Malloy already refuses here.
      const a = new DuckDBConnection("a", ":memory:");
      const b = new DuckDBConnection("b", ":memory:");
      try {
         const runtime = new Runtime({
            urlReader: { readURL: async () => "" },
            connections: {
               lookupConnection: async (name: string) => (name === "a" ? a : b),
            },
         });
         const model = runtime.loadModel(
            `source: s is a.sql("select 1 as x")
source: y is b.sql("""select * from %{ s -> { select: * } }""")`,
         );
         await expect(model.getModel()).rejects.toThrow(
            "Query is on connection a, but this SQL is for b",
         );
      } finally {
         await a.close();
         await b.close();
      }
   });
});
