// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Which sources are only another name for one. */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime, type ModelDef } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { parseSourceID } from "../../core/source_identity";
import { modelDefOfModel } from "./compiled_model";
import { sourceRenamed } from "./source_graph";

const SOURCES = `##! experimental { givens access_modifiers parameters }
given: g :: string is 'x'
#(doc) The orders.
source: a is duckdb.sql("SELECT 1 AS x, 'q' AS s") extend { measure: n is count() }
`;
const duckdb = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => duckdb.close());

describe("sourceRenamed", () => {
   let model: ModelDef;
   const cases: Record<string, [text: string, named: string | undefined]> = {
      plain: ["source: plain is a", "a"],
      twice: ["source: twice is plain", "a"],
      documented: [
         '#(doc) Again.\n# label="Orders"\nsource: documented is a',
         "a",
      ],
      empty: ["source: empty is a extend {}", "a"],
      opened: ["source: opened is a include { public: * }", undefined],
      gated: ["#(authorize) \"$g = 'x'\"\nsource: gated is a", undefined],
      stored: ["#(materialize)\nsource: stored is a", undefined],
      over_gated: ["source: over_gated is gated", "gated"],
      filtered: ["source: filtered is a extend { where: x = 1 }", undefined],
      zoned: ["source: zoned is a extend { timezone: 'UTC' }", undefined],
      keyed: ["source: keyed is a extend { primary_key: x }", undefined],
      wider: ["source: wider is a extend { measure: m is x.sum() }", undefined],
      narrower: ["source: narrower is a extend { except: s }", undefined],
      queried: ["source: queried is a -> { group_by: x }", undefined],
      asked: [
         "source: asked(k::number is 1) is a extend { where: x = k }",
         undefined,
      ],
      called: ["source: called is asked(k is 2)", undefined],
      called_so: ["source: called_so is asked", undefined],
      a: ["", undefined],
   };
   beforeAll(async () => {
      const text =
         SOURCES +
         Object.values(cases)
            .map(([one]) => one)
            .join("\n");
      const runtime = new Runtime({ connection: duckdb });
      model = modelDefOfModel(await runtime.loadModel(text).getModel());
   });
   for (const [name, [, named]] of Object.entries(cases)) {
      it(`${name}: ${named ?? "a source of its own"}`, () => {
         const id = sourceRenamed(model.contents[name], model);
         expect(id === undefined ? undefined : parseSourceID(id)?.name).toBe(
            named,
         );
      });
   }
});
