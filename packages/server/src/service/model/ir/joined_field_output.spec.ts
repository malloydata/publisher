// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import {
   annotatedJoinedOutput,
   carryJoinedFieldAnnotations,
} from "./joined_field_output";
import { readPreparedQuery } from "./prepared_query";

const annotated = new Map([["j", new Set(["name"])]]);
const ref = (...path: string[]) => ({ type: "fieldref", path });
const stage = (...queryFields: unknown[]) => ({ type: "reduce", queryFields });

describe("annotatedJoinedOutput", () => {
   it("finds an annotated joined field returned as a column", () => {
      expect(
         annotatedJoinedOutput([stage(ref("j", "name"))], [], annotated),
      ).toEqual({ output: { path: ["j", "name"] }, unreadable: false });
   });

   it("ignores an unannotated joined field, another join, and a renamed read", () => {
      expect(
         annotatedJoinedOutput(
            [
               stage(
                  ref("j", "other"),
                  ref("k", "name"),
                  ref("j", "name", "deeper"),
                  // `x is j.name`: an expression, which carries no notes live.
                  {
                     type: "string",
                     name: "x",
                     e: { node: "field", path: ["j", "name"] },
                  },
               ),
            ],
            [],
            annotated,
         ),
      ).toEqual({ unreadable: false });
   });

   it("finds one in a nest, a later stage, and a view read by name", () => {
      const nest = {
         type: "turtle",
         name: "n",
         pipeline: [stage(ref("j", "name"))],
      };
      expect(
         annotatedJoinedOutput([stage(ref("id"), nest)], [], annotated).output,
      ).toEqual({ path: ["j", "name"] });
      expect(
         annotatedJoinedOutput(
            [stage(ref("id")), stage(ref("j", "name"))],
            [],
            annotated,
         ).output,
      ).toEqual({ path: ["j", "name"] });
      const view = {
         type: "turtle",
         name: "v",
         pipeline: [stage(ref("j", "name"))],
      };
      expect(
         annotatedJoinedOutput([stage(ref("v"))], [view], annotated).output,
      ).toEqual({ path: ["j", "name"] });
      // A view the query does not read is not its output.
      expect(
         annotatedJoinedOutput([stage(ref("id"))], [view], annotated),
      ).toEqual({ unreadable: false });
   });

   it("fails closed on what it cannot read", () => {
      expect(annotatedJoinedOutput(undefined, [], annotated).unreadable).toBe(
         true,
      );
      expect(
         annotatedJoinedOutput([{ queryFields: "x" }], [], annotated)
            .unreadable,
      ).toBe(true);
      expect(
         annotatedJoinedOutput(
            [stage({ type: "fieldref", path: [1] })],
            [],
            annotated,
         ).unreadable,
      ).toBe(true);
      // A view whose pipeline is missing.
      expect(
         annotatedJoinedOutput(
            [stage(ref("v"))],
            [{ type: "turtle", name: "v" }],
            annotated,
         ).unreadable,
      ).toBe(true);
   });

   it("passes a column that inherits its notes, as one compiled after the carry does", () => {
      const carried = {
         ...ref("j", "name"),
         annotations: { inherits: { blockNotes: [{ text: "#(doc) x\n" }] } },
      };
      expect(annotatedJoinedOutput([stage(carried)], [], annotated)).toEqual({
         unreadable: false,
      });
      // Its own notes alone are not the field's.
      const own = {
         ...ref("j", "name"),
         annotations: { blockNotes: [{ text: "# label=x\n" }] },
      };
      expect(annotatedJoinedOutput([stage(own)], [], annotated).output).toEqual(
         { path: ["j", "name"] },
      );
   });
});

/**
 * Against Malloy's own compile: `subs` joins `accounts` live; `stored` is
 * the same source over a stored table, the join declared as a record of
 * its columns, as a rollup variant and the served copy declare it.
 */
describe("carryJoinedFieldAnnotations", () => {
   const MODEL = `
source: accounts is duckdb.sql("""select 1 as account_id, 'EU' as region, 'SE' as country""") extend {
  primary_key: account_id
  #(doc) The sales region.
  # label="Region"
  dimension: sales_region is region
  dimension: plain is country
}
source: subs is duckdb.sql("""select 1 as account_id, 5 as amount""") extend {
  join_one: account is accounts with account_id
  measure: total is amount.sum()
}
source: stored is duckdb.sql("""select 'EU' as account__sales_region, 'SE' as account__plain, 5 as amount""") extend {
  dimension: account is { sales_region is account__sales_region, plain is account__plain }
  measure: total is amount.sum()
  view: by_region is { group_by: account.sales_region; aggregate: total }
}
`;
   let duckdb: DuckDBConnection;
   let materializer: ReturnType<SingleConnectionRuntime["loadModel"]>;
   let contents: Record<string, unknown>;
   beforeAll(async () => {
      duckdb = new DuckDBConnection("duckdb", ":memory:");
      const runtime = new SingleConnectionRuntime({ connection: duckdb });
      materializer = runtime.loadModel(MODEL);
      contents = (
         (await materializer.getModel()) as unknown as {
            _modelDef: { contents: Record<string, unknown> };
         }
      )._modelDef.contents;
   });
   afterAll(async () => {
      await duckdb.close();
   });

   /** The result column `name` of `query`, as Malloy compiles it now. */
   const column = async (query: string, name: string) => {
      const prepared = await materializer.loadQuery(query).getPreparedResult();
      const structs = prepared._rawQuery.structs as unknown as {
         fields: { name: string; annotations?: unknown }[];
      }[];
      return structs.at(-1)?.fields.find((f) => f.name === name);
   };

   it("gives the record's field live's notes, so a query compiled after returns live's column", async () => {
      expect(
         (
            await column(
               "run: stored -> { group_by: account.sales_region }",
               "sales_region",
            )
         )?.annotations,
      ).toBeUndefined();
      // Only the annotated field: `plain` has no notes live either.
      expect(carryJoinedFieldAnnotations(contents.stored, contents.subs)).toBe(
         1,
      );
      const live = await column(
         "run: subs -> { group_by: account.sales_region; aggregate: total }",
         "sales_region",
      );
      const served = await column(
         "run: stored -> { group_by: account.sales_region; aggregate: total }",
         "sales_region",
      );
      expect(JSON.stringify(live?.annotations)).toContain(
         "#(doc) The sales region.",
      );
      expect(served?.annotations).toEqual(live?.annotations);
      // Run again, it finds nothing left to give.
      expect(carryJoinedFieldAnnotations(contents.stored, contents.subs)).toBe(
         0,
      );
   });

   it("leaves a view compiled before the carry without them, which the check reports", async () => {
      carryJoinedFieldAnnotations(contents.stored, contents.subs);
      const { pipeline } = await readPreparedQuery(
         materializer.loadQuery("run: stored -> by_region"),
      );
      expect(
         annotatedJoinedOutput(
            pipeline,
            (contents.stored as { fields: unknown }).fields,
            new Map([["account", new Set(["sales_region"])]]),
         ).output,
      ).toEqual({ path: ["account", "sales_region"] });
   });

   it("gives nothing to a source with no join under the record's name", () => {
      expect(
         carryJoinedFieldAnnotations(contents.stored, contents.accounts),
      ).toBe(0);
   });
});
