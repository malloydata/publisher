// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One mechanism word per table, everywhere a table is reported: the build
 * plan's `origin`, a refusal record's `origin`, a serve verdict's `origin`
 * and the path report's. Each is the annotation that declared the table:
 * `materialize`, `view`, `query` or `rollup`, so the path report's
 * `materialized` kind tells a source's table from a view's or a query's.
 * `#(materialize)` on a source is `#(materialize)`'s synonym, so its word is
 * `materialize`.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DATA_FILES, RAW_MODEL } from "./conformance/data";
import { unrecordedAudit } from "../../../src/service/governance/access_record";
import { QueryPrivileges } from "../../../src/service/query/model_query_request";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   withSwitch,
} from "../../../src/test_helpers/conformance/package_runner";
import { heldModel } from "../../../src/test_helpers/spec_environment";

const MODEL = `##! experimental { persistence givens access_modifiers }
import "raw.malloy"
given: ROLE :: string

#(materialize)
source: p_db is orders_raw extend {}

#(materialize)
source: m_db is orders_raw extend {
  dimension: twice is amount * 2
  measure: n is count()
}

source: v_base is orders_raw extend {
  #(materialize)
  view: by_region is { group_by: region; aggregate: n is count() }
}

#(materialize)
query: q_db is orders_raw -> { group_by: status; aggregate: n is count() }

source: rolled is orders_raw extend {
  #(rollup) grain=["region"]
  measure: total is amount.sum()
  #(rollup) grain=["region"]
  private measure: secret is amount.sum()
}

// Refused: a table holds one given value's rows.
#(materialize)
source: p_given is orders_raw -> { where: status = $ROLE; select: * }

#(materialize)
source: m_given is orders_raw -> { where: status = $ROLE; select: * }

source: v_given is orders_raw extend {
  #(materialize)
  view: by_role is { where: status = $ROLE; group_by: region }
}
`;

describe("the origin of every reported table", () => {
   let restore: () => void = () => {};
   let fixture: LoadedFixture | undefined;
   let dispose: () => Promise<void> = async () => {};

   beforeAll(async () => {
      restore = withSwitch();
      await freshLoadPool();
      const loader = await loadFixture({
         ...DATA_FILES,
         "raw.malloy": RAW_MODEL,
         "m.malloy": MODEL,
      });
      dispose = loader.dispose;
      fixture = await loader.bind({ includeRollups: true });
   });

   afterAll(async () => {
      await dispose();
      restore();
      await freshLoadPool();
   });

   it("names each plan entry by its mechanism", () => {
      const plan = fixture!.pkg.getBuildPlan();
      const byName = Object.fromEntries(
         Object.values(plan?.sources ?? {}).map((s) => [s.name, s.origin]),
      );
      expect(byName).toMatchObject({
         p_db: "materialize",
         m_db: "materialize",
         v_base__by_region__view: "view",
         q_db__query: "query",
      });
      const rollups = Object.values(plan?.sources ?? {}).filter(
         (s) => s.preaggregate,
      );
      expect(rollups.length).toBeGreaterThan(0);
      for (const r of rollups) expect(r.origin).toBe("rollup");
   });

   it("names each refusal record by its mechanism, a rollup's by its own tier", () => {
      const refused = Object.values(
         fixture!.pkg.getBuildPlan()?.refusedSources ?? {},
      );
      const of = (pred: (r: (typeof refused)[number]) => boolean) =>
         refused.find(pred);
      expect(of((r) => r.name === "p_given")).toMatchObject({
         origin: "materialize",
         tier: "database",
      });
      expect(of((r) => r.name === "m_given")).toMatchObject({
         origin: "materialize",
         tier: "database",
      });
      expect(of((r) => r.name === "v_given__by_role__view")).toMatchObject({
         origin: "view",
         tier: "database",
      });
      expect(of((r) => r.reason === "hidden_field")).toMatchObject({
         origin: "rollup",
         tier: "database",
      });
      for (const r of refused) expect(r.origin).toBeDefined();
   });

   it("names each serve verdict by its mechanism", () => {
      const verdicts = fixture!.pkg.materialization().serveVerdicts();
      const origins = new Set(verdicts.map((v) => v.origin));
      expect(origins).not.toContain("persist");
      expect(origins).toContain("materialize");
      expect(origins).toContain("rollup");
   });

   it("names the answering table's mechanism in the path report", async () => {
      const cases: [string, string, string][] = [
         ["run: p_db -> { group_by: region }", "materialized", "materialize"],
         ["run: m_db -> { aggregate: n }", "materialized", "materialize"],
         ["run: v_base -> by_region", "view", "view"],
         ["run: q_db", "query", "query"],
         [
            "run: rolled -> { group_by: region; aggregate: total }",
            "rollup",
            "rollup",
         ],
      ];
      const model = (await heldModel(fixture!.pkg, "m.malloy"))!;
      for (const [query, kind, origin] of cases) {
         const result = await model.runQuery(
            unrecordedAudit(),
            { query } as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         );
         expect([query, result.path?.servedBy]).toMatchObject([
            query,
            { kind, origin },
         ]);
      }
   });
});
