// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(materialize)` result that groups by a given-reading dimension is
 * refused when the package loads: its build substitutes the given's default,
 * so its table would hold one caller's rows and serve them to every caller.
 * Whatever shape stores it (a query-shaped source, a named query, a view),
 * it is answered live.
 */

import { afterAll, describe, expect, it } from "bun:test";
import {
   ROWS,
   textAddressPackages,
} from "../../../test_helpers/text_address_packages";
import { deriveBuildPlan } from "./build_plan";
import { compilePackageBuildPlan } from "./build_plan_compile";

const packages = textAddressPackages();
afterAll(async () => {
   await packages.cleanup();
});

const GIVEN = `##! experimental.givens
given: K :: number is 2
source: base is ${ROWS} extend { dimension: k is amount * $K }
`;

async function planOf(model: string) {
   const compiled = await compilePackageBuildPlan(
      await packages.create({ "m.malloy": `${GIVEN}${model}` }),
   );
   return { compiled, wire: deriveBuildPlan(compiled) };
}

describe("a #(materialize) result grouped by a given-reading dimension", () => {
   it.each([
      ["a dimension of its input", "source: s is base -> { group_by: k }"],
      [
         "a dimension it declares",
         "source: s is base -> { group_by: j is amount * $K }",
      ],
      [
         "a where: of its query",
         "source: s is base -> { where: amount > $K; group_by: category }",
      ],
   ])("is refused as a query-shaped source reading %s", async (_, source) => {
      const { wire } = await planOf(`#(materialize)\n${source}`);
      expect(Object.keys(wire.sources)).toEqual([]);
      const refused = Object.values(wire.refusedSources ?? {});
      expect(refused).toEqual([
         expect.objectContaining({ name: "s", reason: "reads_given" }),
      ]);
   });

   it("is not built as a named query", async () => {
      const { compiled } = await planOf(
         "#(materialize)\nquery: q is base -> { group_by: k }",
      );
      expect(Object.keys(compiled.tables)).toEqual([]);
      expect(compiled.annotationFindings).toEqual([
         expect.objectContaining({
            code: "materialize-query-not-built",
            message: expect.stringContaining("reads a given"),
         }),
      ]);
   });

   it("is not built as a view", async () => {
      const { compiled } = await planOf(
         "source: v_base is base extend {\n  #(materialize)\n  view: v is { group_by: k }\n}",
      );
      expect(Object.keys(compiled.tables)).toEqual([]);
      expect(compiled.annotationFindings).toEqual([
         expect.objectContaining({
            code: "materialize-view-not-built",
            message: expect.stringContaining("reads a given"),
         }),
      ]);
   });
});
