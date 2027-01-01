// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(materialize)` refinement refused at plan (it inherits its base's
 * `#(access_filter)`, so its own table would hold every caller's rows) has
 * no table of its own, but the served copy reads it through its base's
 * table, by name, with the base's gate applied. Its serve verdict says so,
 * rather than that its queries are answered live, its `readsThrough` names
 * the base and the table a query reports it was served from, and every
 * caller's answer equals live's. A source over the same base across a query
 * hop reads no base by name, so its verdict carries no `readsThrough`.
 *
 * Declared `refuse`, it is answered in the same way from that table, and refused
 * while the table is not there, in a package whose models are compiled in place.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { components } from "../../src/api";
import { installSettings } from "../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../src/test_helpers/conformance/package_runner";

const MODEL = `##! experimental { persistence givens }
given: ORG_ID :: number
source: raw is duckdb.table('raw.csv')

#(access_filter) org_id = $ORG_ID
#(materialize) name="base"
source: base is raw -> { select: * }

#(materialize) name="refined"
source: refined is base extend {
  measure: total is amount.sum()
}

#(materialize) name="rolled"
source: rolled is base -> {
  group_by: org_id
  aggregate: total is amount.sum()
}
`;

const RAW = "org_id,amount\n1,5.0\n1,7.0\n2,3.0\n";
const QUERY = "run: refined -> { aggregate: total }";
const CALLERS = [{ ORG_ID: 1 }, { ORG_ID: 2 }];
/** A verdict as the wire carries it, a dry run's `servePath` included. */
type ApiServeVerdict = components["schemas"]["ServeVerdict"];

describe("a refused refinement read through its base's table", () => {
   let restore: () => void = () => {};
   let loader: Awaited<ReturnType<typeof loadFixture>>;
   let fixture: LoadedFixture;
   const live: Outcome[] = [];
   const served: Outcome[] = [];
   // The dry run's verdicts, before any bind and after one.
   let previewBefore: ApiServeVerdict[] = [];
   let previewAfter: ApiServeVerdict[] = [];

   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture({
         "m.malloy": MODEL,
         "raw.csv": RAW,
      });
      for (const c of CALLERS)
         live.push(await loader.run("m.malloy", QUERY, c));
      previewBefore = await loader.pkg.materialization().previewServeVerdicts();
      fixture = await loader.bind();
      for (const c of CALLERS) {
         served.push(await fixture.run("m.malloy", QUERY, c));
      }
      previewAfter = await fixture.pkg.materialization().previewServeVerdicts();
   }, 300_000);
   afterAll(async () => {
      restore();
      await loader?.dispose();
      await freshLoadPool();
   });

   it("is refused at plan for the inherited gate, and builds no table", () => {
      const verdict = fixture.pkg
         .materialization()
         .serveVerdicts()
         .find((v) => v.sourceName === "refined");
      expect(verdict).toMatchObject({ verdict: "live", reason: "refused" });
      expect(fixture.built.map((b) => b.name)).not.toContain("refined");
   });

   it("says its queries read its base's table through the served copy", () => {
      const verdict = fixture.pkg
         .materialization()
         .serveVerdicts()
         .find((v) => v.sourceName === "refined");
      expect(verdict?.message).toContain(
         "read the table of `base`, the stored source it refines, through the served copy",
      );
      expect(verdict?.message).not.toContain(
         "Not built, so queries on it are answered live",
      );
   });

   it("names its base's table as `readsThrough`, the table each served query reports", () => {
      const verdicts = fixture.pkg.materialization().serveVerdicts();
      const verdict = verdicts.find((v) => v.sourceName === "refined");
      const base = verdicts.find((v) => v.sourceName === "base");
      expect(verdict?.readsThrough?.sourceName).toBe("base");
      expect(verdict?.readsThrough?.sourceID).toBe(base?.sourceID);
      expect(verdict?.readsThrough?.tableId).toBeString();
      expect(verdict?.readsThrough?.tableId).toBe(
         fixture.pkg.materialization().getBuildPlan()?.sources?.[
            base?.sourceID ?? ""
         ]?.sourceEntityId,
      );
      for (const s of served) {
         if ("error" in s) throw new Error(s.error);
         expect(s.answer.tableId).toBe(verdict?.readsThrough?.tableId);
      }
   });

   it("on a dry run, before a bind and after one, says it is served through its base", () => {
      const verdicts = fixture.pkg.materialization().serveVerdicts();
      const bound = verdicts.find((v) => v.sourceName === "refined");
      for (const [when, preview] of [
         ["before", previewBefore],
         ["after", previewAfter],
      ] as const) {
         const v = preview.find((p) => p.sourceName === "refined");
         expect([when, v?.verdict, v?.reason]).toEqual([
            when,
            "live",
            "refused",
         ]);
         expect([when, v?.servePath, v?.servePathReason]).toEqual([
            when,
            "served_copy",
            "through_base",
         ]);
         expect([when, v?.readsThrough]).toEqual([when, bound?.readsThrough]);
         expect([when, v?.message]).toEqual([when, bound?.message]);
         const rolled = preview.find((p) => p.sourceName === "rolled");
         expect([when, rolled?.readsThrough, rolled?.servePath]).toEqual([
            when,
            undefined,
            "live",
         ]);
      }
   });

   it("carries no `readsThrough` across a query hop", () => {
      const verdict = fixture.pkg
         .materialization()
         .serveVerdicts()
         .find((v) => v.sourceName === "rolled");
      expect(verdict).toMatchObject({ verdict: "live", reason: "refused" });
      expect(verdict?.readsThrough).toBeUndefined();
      expect(verdict?.message).toContain(
         "Not built, so queries on it are answered live",
      );
   });

   it("is answered from its base's table, each caller as live", () => {
      for (const [i, c] of CALLERS.entries()) {
         const l = live[i];
         const s = served[i];
         if ("error" in l) throw new Error(l.error);
         if ("error" in s) throw new Error(s.error);
         expect([c, s.answer.servedBy, s.answer.via]).toEqual([
            c,
            "materialized",
            "served_copy",
         ]);
         expect([c, JSON.stringify(s.answer.rows)]).toEqual([
            c,
            JSON.stringify(l.answer.rows),
         ]);
      }
   });
});

describe("a refused refinement that declares refuse, over a base that may answer live", () => {
   const STRICT = MODEL.replace(
      '#(materialize) name="refined"',
      '#(materialize) name="refined" freshness.window=1h freshness.fallback=refuse',
   );
   let restore: () => void = () => {};
   let loader: Awaited<ReturnType<typeof loadFixture>>;

   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture({ "m.malloy": STRICT, "raw.csv": RAW });
   }, 300_000);
   afterAll(async () => {
      restore();
      await loader?.dispose();
      await freshLoadPool();
   });

   it("is refused until that table is bound, then answered from it, each caller with its own rows", async () => {
      for (const c of CALLERS) {
         const before = await loader.run("m.malloy", QUERY, c);
         expect("error" in before && before.error).toContain(
            "Source refined is refused: no stored table of it is built yet.",
         );
      }
      const fixture = await loader.bind();
      const totals = [12, 3];
      for (const [i, c] of CALLERS.entries()) {
         const after = await fixture.run("m.malloy", QUERY, c);
         if ("error" in after) throw new Error(after.error);
         expect([c, after.answer.servedBy]).toEqual([c, "materialized"]);
         expect([c, JSON.stringify(after.answer.rows)]).toEqual([
            c,
            JSON.stringify([{ total: totals[i] }]),
         ]);
         // Under an access rule no stored table answers a computed condition.
         const computed = await fixture.run(
            "m.malloy",
            `${QUERY} + { where: amount + 0 > 0 }`,
            c,
         );
         expect("error" in computed && computed.error).toContain(
            "Source refined is refused: no stored table of it is built yet.",
         );
      }
      const verdict = fixture.pkg
         .materialization()
         .serveVerdicts()
         .find((v) => v.sourceName === "refined");
      expect(verdict?.readsThrough?.sourceName).toBe("base");
      expect(verdict?.message).not.toContain("answered live");
   });
});
