// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A given's arity read two ways: from Malloy's public `Given.type`
 * (`givenTypeIsList`) and from the wire spelling the gate grammar has
 * always read (`renderedGivenTypeIsList` over `renderGivenType`, the text
 * `malloyGivenToApi` reports). Over every type a `given:` can declare, the
 * two agree, and the wire spelling is unchanged.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { malloyGivenToApi, type MalloyGiven } from "./given";
import {
   givenTypeIsList,
   renderGivenType,
   renderedGivenTypeIsList,
} from "./given_type";

/** Declared type → the wire spelling it has always had, and whether it is a list. */
const CASES: [string, string, boolean][] = [
   ["string", "string", false],
   ["number", "number", false],
   ["boolean", "boolean", false],
   ["date", "date", false],
   ["timestamp", "timestamp", false],
   ["timestamptz", "timestamptz", false],
   ["filter<string>", "filter<string>", false],
   ["filter<number>", "filter<number>", false],
   ["filter<date>", "filter<date>", false],
   ["filter<timestamp>", "filter<timestamp>", false],
   ["filter<boolean>", "filter<boolean>", false],
   ["string[]", "string[]", true],
   ["number[]", "number[]", true],
   ["boolean[]", "boolean[]", true],
   ["date[]", "date[]", true],
   ["timestamp[]", "timestamp[]", true],
   ["{a::string}", "record", false],
   ["{a::string}[]", "record_element[]", true],
   ["string[][]", "array[]", true],
];

describe("a given's arity, from Given.type and from its wire spelling", () => {
   let connection: DuckDBConnection;
   let runtime: SingleConnectionRuntime;
   beforeAll(() => {
      connection = new DuckDBConnection("duckdb", ":memory:");
      runtime = new SingleConnectionRuntime({ connection });
   });
   afterAll(async () => {
      await connection.close();
   });

   for (const [declared, rendered, isList] of CASES) {
      it(`given :: ${declared}`, async () => {
         const model = await runtime
            .loadModel(
               `##! experimental.givens\ngiven: G :: ${declared}\n` +
                  `source: s is duckdb.sql("select 1 as x")`,
            )
            .getModel();
         const given = [...model.givens.values()][0] as unknown as MalloyGiven;
         expect(malloyGivenToApi(given).type).toBe(rendered);
         expect(renderGivenType(given.type)).toBe(rendered);
         expect(givenTypeIsList(given.type)).toBe(isList);
         expect(renderedGivenTypeIsList(rendered)).toBe(isList);
      });
   }

   it("a bare `array` spelling, for an element type with no name, is a list", () => {
      expect(renderGivenType({ type: "array" })).toBe("array");
      expect(givenTypeIsList({ type: "array" })).toBe(true);
      expect(renderedGivenTypeIsList("array")).toBe(true);
   });
});
