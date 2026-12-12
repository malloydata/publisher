// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Malloy's parser rule-name table is read off a module Malloy does not
 * export, so a Malloy release can move it. When it fails to load, no
 * declaration's parent can be read: a query a rollup would answer through an
 * `include` answers live instead, with live's rows, the package carries a
 * `materialization-answer-unproven` warning, and nothing throws to the
 * caller. With the parser loaded, the same query answers from the rollup.
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { PackageLoadPool } from "../../../src/package_load/package_load_pool";
import { setMalloyParserModuleForTest } from "../../../src/service/malloy_adapter/parse_tree";
import { installSettings } from "../../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";
import { rowDifference } from "./harness";

const FILES = {
   "m.malloy": `##! experimental.access_modifiers
source: orders is duckdb.table('orders.csv') extend {
  #(rollup) grain=["region"]
  measure: total is amount.sum()
}
source: o_include is orders include { public: region, total; private: * }
`,
   "orders.csv":
      "id,amount,region\n1,10,east\n2,20,west\n3,30,east\n4,5,west\n5,7,north\n",
};

const QUERY = "run: o_include -> { group_by: region; aggregate: total }";

const UNPROVEN = "materialization-answer-unproven";

function rowsOf(o: Outcome | undefined): Record<string, unknown>[] {
   return o && "answer" in o ? o.answer.rows : [];
}

function servedBy(o: Outcome | undefined): string {
   if (!o) return "no outcome";
   return "error" in o ? `error: ${o.error}` : o.answer.servedBy;
}

for (const parser of ["loaded", "unavailable"] as const) {
   describe(`a rollup read through an include, with Malloy's parser ${parser}`, () => {
      let restore: () => void;
      let shipped: ReturnType<typeof spyOn> | undefined;
      let loader: Awaited<ReturnType<typeof loadFixture>> | undefined;
      let fixture: LoadedFixture | undefined;
      let live: Outcome | undefined;
      let served: Outcome | undefined;

      beforeAll(async () => {
         restore = installSettings({ env: {} }).restore;
         if (parser === "unavailable") {
            setMalloyParserModuleForTest(() => {
               throw new Error("Cannot find module './lang/run-malloy-parser'");
            });
            // The load worker reads each file's parents with the same
            // parser, so it ships none either.
            const load = PackageLoadPool.prototype.loadPackage;
            shipped = spyOn(
               PackageLoadPool.prototype,
               "loadPackage",
            ).mockImplementation(async function (
               this: PackageLoadPool,
               ...args: Parameters<PackageLoadPool["loadPackage"]>
            ) {
               const outcome = await load.apply(this, args);
               for (const m of outcome.models) delete m.declaredParents;
               return outcome;
            });
         }
         await freshLoadPool();
         loader = await loadFixture(FILES);
         live = await loader.run("m.malloy", QUERY);
         fixture = await loader.bind({ includeRollups: true });
         served = await fixture.run("m.malloy", QUERY);
      }, 600_000);

      afterAll(async () => {
         setMalloyParserModuleForTest();
         shipped?.mockRestore();
         await fixture?.dispose();
         await loader?.dispose().catch(() => {});
         restore?.();
         await freshLoadPool();
      });

      it(
         parser === "loaded"
            ? "answers from the rollup"
            : "answers live, without an error",
         () => {
            expect(servedBy(live)).toBe("live");
            expect(servedBy(served)).toBe(
               parser === "loaded" ? "rollup" : "live",
            );
         },
      );

      it("answers live's rows", () => {
         expect(rowsOf(served).length).toBe(3);
         expect(rowDifference(rowsOf(live), rowsOf(served))).toBeUndefined();
      });

      it(
         parser === "loaded"
            ? "carries no parser warning"
            : "carries the package-wide answer-unproven warning",
         () => {
            const warning = fixture?.warnings.find(
               (w) =>
                  w.code === UNPROVEN && w.message?.includes("Malloy's parser"),
            );
            if (parser === "loaded") {
               expect(warning).toBeUndefined();
            } else {
               expect(warning).toBeDefined();
               expect(warning?.subject).toBeUndefined();
            }
         },
      );
   });
}
