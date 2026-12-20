// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extension served through a `#(materialize)` table (it owns no table of
 * its own) follows that table and its freshness (freshness v1). Its own
 * `#@ freshness.*` fails the load (`freshness-key-on-follower`), as an
 * invalid value does.
 * Neither source reads a model file's `## freshness`, which only warns.
 */

import { afterEach, describe, expect, it } from "bun:test";
import {
   freshLoadPool,
   loadFixture,
   type LoadedFixture,
} from "../../../src/test_helpers/conformance/package_runner";

const BASE = `#(materialize) name="daily" freshness.window="1s" freshness.fallback="refuse"
source: daily is duckdb.sql("SELECT 1 AS amount, 'A' AS category") -> {
  group_by: category
  aggregate: total is amount.sum()
}
`;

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

   it('fails the load when it declares #@ freshness.fallback="live" of its own: a key on a follower', async () => {
      await freshLoadPool();
      await expect(
         loadFixture({
            "m.malloy": `${BASE}
#@ freshness.fallback="live"
source: ext is daily extend { dimension: z is 1 }
`,
         }),
      ).rejects.toThrow("[freshness-key-on-follower]");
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
            (w) => w.code === "annotation-retired-key",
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
      ).rejects.toThrow(/Source "ext" is invalid[\s\S]*persist-bad-value/);
   }, 120_000);
});
