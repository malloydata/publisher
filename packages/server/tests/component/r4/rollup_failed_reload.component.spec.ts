// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A save that does not compile, while the package keeps serving its last
 * good model, through the real package path (load, build, bind, query). A
 * rollup's query variant, and a persisted view's, is compiled over the texts
 * that model compiled from (`recordCompiledTexts`), not the broken files on
 * disk, so each keeps answering from its table, equal to live, whether its
 * compile cache is warm (compiled before the save) or cold (a first query
 * after it, or after a rebind cleared the cache). On both tiers.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { DATA_FILES, RAW_MODEL } from "./conformance/data";
import {
   freshLoadPool,
   LAKE,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";
import { rowDifference } from "./harness";

const MODEL = `##! experimental { persistence }
import "raw.malloy"

source: orders_db is orders_raw extend {
  #(rollup) grain=["status"]
  measure: total is amount.sum()
}

// The same, queried first after the broken save: its variant is cold.
source: orders_db_cold is orders_raw extend {
  #(rollup) grain=["status"]
  measure: n is count()
}

source: orders_lake is orders_raw extend {
  #(rollup) grain=["region"] storage="${LAKE}"
  measure: total is amount.sum()
}

source: orders_lake_cold is orders_raw extend {
  #(rollup) grain=["region"] storage="${LAKE}"
  measure: n is count()
}

source: orders_v is orders_raw extend {
  measure: n is count()
  #@ persist name="frl_v"
  view: by_status is { group_by: status; aggregate: n; order_by: status }
}
`;

const BROKEN = `${MODEL}\nsource: broken is @@@ not valid malloy !!!\n`;

interface Case {
   label: string;
   malloy: string;
   servedBy: "rollup" | "view";
   /** Queried once before the broken save, so its variant is compiled. */
   warm: boolean;
}

const CASES: Case[] = [
   {
      label: "a database rollup, warm",
      malloy:
         "run: orders_db -> { group_by: status; aggregate: total; order_by: status }",
      servedBy: "rollup",
      warm: true,
   },
   {
      label: "a database rollup, cold",
      malloy:
         "run: orders_db_cold -> { group_by: status; aggregate: n; order_by: status }",
      servedBy: "rollup",
      warm: false,
   },
   {
      label: "a storage= rollup, warm",
      malloy:
         "run: orders_lake -> { group_by: region; aggregate: total; order_by: region }",
      servedBy: "rollup",
      warm: true,
   },
   {
      label: "a storage= rollup, cold",
      malloy:
         "run: orders_lake_cold -> { group_by: region; aggregate: n; order_by: region }",
      servedBy: "rollup",
      warm: false,
   },
   {
      label: "a persisted view, cold",
      malloy: "run: orders_v -> by_status",
      servedBy: "view",
      warm: false,
   },
];

describe("a broken save while the last good model serves", () => {
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>>;
   let fixture: LoadedFixture;
   const live = new Map<string, Outcome>();

   const answered = async (c: Case) => {
      const before = live.get(c.malloy)!;
      const after = await fixture.run("m.malloy", c.malloy);
      if ("error" in before) throw new Error(before.error);
      if ("error" in after) throw new Error(after.error);
      expect(rowDifference(before.answer.rows, after.answer.rows)).toBe(
         undefined,
      );
      return after.answer.servedBy;
   };

   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture({
         ...DATA_FILES,
         "raw.malloy": RAW_MODEL,
         "m.malloy": MODEL,
      });
      for (const c of CASES) {
         live.set(c.malloy, await loader.run("m.malloy", c.malloy));
      }
      fixture = await loader.bind({ includeRollups: true });
      for (const c of CASES.filter((c) => c.warm)) {
         expect([c.label, await answered(c)]).toEqual([c.label, c.servedBy]);
      }
      // The author saves a file that does not compile: the package keeps
      // the model it compiled last (a reload of it fails and changes nothing).
      fs.writeFileSync(
         path.join(loader.root, "env", "pkg", "m.malloy"),
         BROKEN,
      );
   }, 180_000);

   afterAll(async () => {
      await loader?.dispose();
      restore?.();
      await freshLoadPool();
   });

   it("built every table", () => {
      expect(fixture.buildErrors).toEqual({});
      expect(fixture.built.map((b) => b.tier).sort()).toEqual([
         "database",
         "database",
         "database",
         "storage",
         "storage",
      ]);
   });

   for (const c of CASES) {
      it(`${c.label}: answered from its table, equal to live`, async () => {
         expect([c.label, await answered(c)]).toEqual([c.label, c.servedBy]);
      });
   }

   it("after a rebind clears every compiled variant, each still answers from its table", async () => {
      await fixture.rebind();
      for (const c of CASES) {
         expect([c.label, await answered(c)]).toEqual([c.label, c.servedBy]);
      }
   });
});
