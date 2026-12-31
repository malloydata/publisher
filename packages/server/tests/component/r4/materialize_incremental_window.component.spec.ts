// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An incremental `#(materialize)` source whose query computes a window
 * field (`calculate:`) is refused alone (`incremental_unsupported`) and
 * answered live, as an incremental `#(materialize)` source is: a delta
 * recomputes only the rows in its range, so a window that reaches outside
 * it would leave stored rows holding values later data changes.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   freshLoadPool,
   loadFixture,
   type LoadedFixture,
} from "../../../src/test_helpers/conformance/package_runner";

describe("an incremental #(materialize) source over a window function", () => {
   let fixture: LoadedFixture;
   beforeAll(async () => {
      await freshLoadPool();
      const loader = await loadFixture({
         "data/ev.csv": `id,ts,amt\n1,2026-12-01 00:00:00,10\n2,2026-12-02 00:00:00,20\n3,2026-12-03 00:00:00,30\n`,
         "m.malloy": `source: ev is duckdb.sql("SELECT * FROM read_csv_auto('data/ev.csv')")

#(materialize) name="lagged" refresh="incremental" watermark="ts"
source: lagged is ev -> { group_by: id, ts, amt; calculate: prev is lag(amt) }

#(materialize) name="rebuilt" refresh="full"
source: rebuilt is ev -> { group_by: id, ts, amt; calculate: prev is lag(amt) }
`,
      });
      fixture = await loader.bind();
   }, 300_000);
   afterAll(async () => {
      await fixture?.dispose();
      await freshLoadPool();
   });

   it("refuses the incremental one alone and builds the full one", () => {
      const refused = Object.values(
         fixture.pkg.getBuildPlan()?.refusedSources ?? {},
      ).map((r) => `${r.name}:${r.reason}`);
      expect(refused).toEqual(["lagged:incremental_unsupported"]);
      expect(fixture.built.map((b) => b.name)).toEqual(["rebuilt"]);
      const warned = fixture.warnings.filter(
         (w) => w.code === "materialize-not-built",
      );
      expect(warned.map((w) => w.subject)).toEqual(["lagged"]);
      expect(warned[0].message).toContain("calculate:");
   });

   it("answers the refused one live", async () => {
      const out = await fixture.run(
         "m.malloy",
         "run: lagged -> { group_by: id, prev; order_by: id }",
      );
      if ("error" in out) throw new Error(out.error);
      expect(out.answer.servedBy).toBe("live");
      expect(out.answer.rows).toHaveLength(3);
   });
});
