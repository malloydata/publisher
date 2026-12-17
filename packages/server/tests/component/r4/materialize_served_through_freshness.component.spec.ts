// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extension served through a `#(materialize)` table (it owns no table of
 * its own) follows that table and its freshness (freshness v1). For one
 * release its own `#@ freshness.*` still folds into the table, the
 * strictest fallback winning, so a `fallback="live"` over a base declaring
 * `refuse` is refused past the bound, for both sources; it warns
 * `freshness-key-on-follower`. An invalid value still fails the load.
 * Neither source reads a model file's `## freshness`, which only warns.
 */

import { afterEach, describe, expect, it } from "bun:test";
import {
   freshLoadPool,
   loadFixture,
   type LoadedFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";

const BASE = `#(materialize) name="daily" freshness.window="1s" freshness.fallback="refuse"
source: daily is duckdb.sql("SELECT 1 AS amount, 'A' AS category") -> {
  group_by: category
  aggregate: total is amount.sum()
}
`;

function servedBy(o: Outcome): string {
   if ("error" in o) throw new Error(o.error);
   return o.answer.servedBy;
}

/** Past the 1s window of every table the fixture built. */
/** Past the 1s window and its default bound, twice the window. */
const pastTheWindow = () => Bun.sleep(2500);

describe("an extension served through a #(materialize) table", () => {
   let fixture: LoadedFixture | undefined;
   afterEach(async () => {
      await fixture?.dispose();
      fixture = undefined;
      await freshLoadPool();
   });

   it('is refused past the bound though it declares #@ freshness.fallback="live": the strictest fallback on the table, refuse, wins for both sources', async () => {
      await freshLoadPool();
      const loader = await loadFixture({
         "m.malloy": `${BASE}
#@ freshness.fallback="live"
source: ext is daily extend { dimension: z is 1 }
`,
      });
      fixture = await loader.bind();
      const query =
         "run: ext -> { group_by: category; aggregate: t is total.sum() }";
      expect(servedBy(await fixture.run("m.malloy", query))).toBe(
         "materialized",
      );
      await pastTheWindow();
      for (const q of [
         query,
         "run: daily -> { group_by: category; aggregate: t is total.sum() }",
      ]) {
         const past = await fixture.run("m.malloy", q);
         expect("error" in past ? past.error : past.answer.servedBy).toMatch(
            /past its freshness bound/,
         );
      }
      // The table's freshness: the strictest of its own and the extension's.
      const daily = Object.values(
         fixture.pkg.getBuildPlan()?.sources ?? {},
      ).find((s) => s.name === "daily");
      expect(daily?.freshness).toEqual({ window: "1s", fallback: "refuse" });
   }, 120_000);

   it("keeps its base's refuse when it declares no freshness of its own", async () => {
      await freshLoadPool();
      const loader = await loadFixture({
         "m.malloy": `${BASE}
source: ext is daily extend { dimension: z is 1 }
`,
      });
      fixture = await loader.bind();
      const daily = Object.values(
         fixture.pkg.getBuildPlan()?.sources ?? {},
      ).find((s) => s.name === "daily");
      expect(daily?.freshness).toEqual({ window: "1s", fallback: "refuse" });
      // Past the bound (twice the 1s window): refused, never live.
      await pastTheWindow();
      const past = await fixture.run(
         "m.malloy",
         "run: ext -> { group_by: category; aggregate: t is total.sum() }",
      );
      expect("error" in past ? past.error : past.answer.servedBy).toMatch(
         /past its freshness bound/,
      );
   }, 120_000);

   it("does not read its model file's ## freshness layer", async () => {
      await freshLoadPool();
      const loader = await loadFixture({
         "base.malloy": `#(materialize) name="daily" freshness.fallback="refuse"
source: daily is duckdb.sql("SELECT 1 AS amount, 'A' AS category") -> {
  group_by: category
  aggregate: total is amount.sum()
}
`,
         "m.malloy": `## freshness.window="1s"
import "base.malloy"
source: ext is daily extend { dimension: z is 1 }
`,
      });
      fixture = await loader.bind();
      const daily = Object.values(
         fixture.pkg.getBuildPlan()?.sources ?? {},
      ).find((s) => s.name === "daily");
      // Its base's own declaration only: the model file's 1s is not read.
      expect(daily?.freshness).toEqual({ fallback: "refuse" });
   }, 120_000);

   it("loads, with a warning, an invalid ## freshness value in its model file, which is not read", async () => {
      await freshLoadPool();
      const loader = await loadFixture({
         "base.malloy": BASE,
         "m.malloy": `## freshness.fallback="bogus"
import "base.malloy"
source: ext is daily extend { dimension: z is 1 }
`,
      });
      fixture = await loader.bind();
      expect(
         (fixture.pkg.getPackageMetadata().warnings ?? []).some(
            (w) => w.code === "freshness-key-unknown",
         ),
      ).toBe(true);
   }, 120_000);

   it("fails the load on an invalid #@ freshness value", async () => {
      await freshLoadPool();
      await expect(
         loadFixture({
            "m.malloy": `${BASE}
#@ freshness.fallback="bogus"
source: ext is daily extend { dimension: z is 1 }
`,
         }),
      ).rejects.toThrow(/Source "ext" is invalid[\s\S]*persist-invalid/);
   }, 120_000);
});
