// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { TablePlan } from "../domain/table_plans";
import { testSourceID } from "../../../test_helpers/test_file_url";
import { notBuiltOfMechanism } from "./build_plan";

const COMPANION = "b.malloy.persist-view.malloy";

/** The parts of a planned table its refusal code is read from. */
function table(
   kind: string,
   sourceID: string,
   name: string,
   materialize?: object,
): Pick<TablePlan, "kind" | "materialize" | "source"> {
   return {
      kind,
      ...(materialize ? { materialize } : {}),
      source: { sourceID, name },
   } as unknown as Pick<TablePlan, "kind" | "materialize" | "source">;
}

describe("a stored source over an extract's reader is refused under its own mechanism", () => {
   it("a #(materialize) source: materialize-not-built, on route materialize", () => {
      expect(
         notBuiltOfMechanism(
            table(
               "materialize",
               testSourceID("st_over", "p", "b.malloy"),
               "st_over",
               {
                  sourceName: "st_over",
               },
            ),
            false,
         ),
      ).toEqual({ route: "materialize", code: "materialize-not-built" });
   });
   it("a #(rollup): rollup-not-built, on route rollup", () => {
      expect(
         notBuiltOfMechanism(
            table(
               "rollup",
               testSourceID("st_rolled__r", "p", "b.malloy"),
               "st_rolled__r",
            ),
            false,
         ),
      ).toEqual({ route: "rollup", code: "rollup-not-built" });
   });
   it("a #(materialize) source: persist-not-built, on route @", () => {
      expect(
         notBuiltOfMechanism(
            table("persist", testSourceID("pbase", "p", "b.malloy"), "pbase"),
            false,
         ),
      ).toEqual({ route: "@", code: "persist-not-built" });
   });
   it("a persisted view or query: its own persist-view or persist-query code, on route @", () => {
      expect(
         notBuiltOfMechanism(
            table(
               "view",
               testSourceID("st__v__view", "p", COMPANION),
               "st__v__view",
            ),
            false,
         ),
      ).toEqual({ route: "@", code: "persist-view-not-built" });
      expect(
         notBuiltOfMechanism(
            table(
               "view",
               testSourceID("pq__query", "p", COMPANION),
               "pq__query",
            ),
            true,
         ),
      ).toEqual({ route: "@", code: "persist-query-not-built" });
   });
});
