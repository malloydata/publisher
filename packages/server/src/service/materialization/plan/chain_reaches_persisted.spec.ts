// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `chainReachesPersisted` over hand-made compiled sources: true at a
 * persisted source on the chain, false at a query hop or a source the model
 * does not hold, and true (failing closed) where the walk cannot follow a
 * refinement.
 */

import { describe, expect, it } from "bun:test";
import { materializationFixture } from "../../../test_helpers/materialization_fixture";
import { SourceMap } from "../text/source_map";
import { chainReachesPersisted } from "./materialize_plan";

const mz = materializationFixture();

/** A table source extending `extendsID`, when given. */
function table(sourceID: string, extendsID?: string): Record<string, unknown> {
   return {
      type: "table",
      name: sourceID.split("@")[0],
      sourceID,
      connection: "duckdb",
      tablePath: sourceID.split("@")[0],
      fields: [],
      ...(extendsID ? { extends: extendsID } : {}),
   };
}

/** `defs` as a model's contents, by name. */
function contentsOf(
   ...defs: Record<string, unknown>[]
): Record<string, unknown> {
   return Object.fromEntries(defs.map((d) => [d.name as string, d]));
}

describe("chainReachesPersisted", () => {
   it("is true when a source on the chain persists", async () => {
      await mz.duckdb.runSQL("CREATE OR REPLACE TABLE t AS SELECT 1 AS id");
      const modelDef = await mz.compile(
         {
            "m.malloy": `##! experimental.persistence
source: t is duckdb.table('t')
#(materialize) name="p"
source: p is t -> { group_by: id }
source: e is p extend { dimension: id2 is id + 1 }
`,
         },
         { entry: "m.malloy" },
      );
      const e = SourceMap.of(modelDef).sourceIDOf("e")!;
      expect(
         chainReachesPersisted(
            modelDef.contents as Record<string, unknown>,
            e,
            modelDef,
         ),
      ).toBe(true);
   });

   it("is false at a query hop, which starts rows of its own", () => {
      const contents = contentsOf(table("t@m"), {
         type: "query_source",
         name: "q",
         sourceID: "q@m",
         query: { structRef: "t@m", pipeline: [] },
         fields: [],
      });
      expect(chainReachesPersisted(contents, "q@m")).toBe(false);
   });

   it("is false at a source the model does not hold", () => {
      const contents = contentsOf(table("e@m", "gone@m"));
      expect(chainReachesPersisted(contents, "e@m")).toBe(false);
      expect(chainReachesPersisted(contents, "absent@m")).toBe(false);
   });

   it("fails closed where the walk cannot follow a refinement", () => {
      // A chain the walk stops on before its root (here a cycle, which the
      // walk never repeats): the refinement past its stop may persist.
      const contents = contentsOf(table("a@m", "b@m"), table("b@m", "a@m"));
      expect(chainReachesPersisted(contents, "a@m")).toBe(true);
   });

   it("fails closed past the hop limit", () => {
      const defs = Array.from({ length: 70 }, (_, i) =>
         table(`s${i}@m`, i < 69 ? `s${i + 1}@m` : undefined),
      );
      // The root, 69 hops up, is past the limit: unknown, so true.
      expect(chainReachesPersisted(contentsOf(...defs), "s0@m")).toBe(true);
      // A chain inside the limit ending at a plain table is false.
      expect(chainReachesPersisted(contentsOf(...defs), "s30@m")).toBe(false);
   });
});
