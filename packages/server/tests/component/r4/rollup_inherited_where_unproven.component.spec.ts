// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(rollup)` on a gated source whose base, in another file, is curated
 * (`include { internal: * }`) and filters its rows (`where: valid = 1`),
 * queried through an `index.malloy` that does not import the base's file.
 * Through the real package path: plan, build, bind, router, govern, run.
 *
 * The row-filter guard proves an inherited `where:` against the file that
 * declares it. Here the routed compile reaches the base only through
 * Publisher's own generated files, so the guard could not find the
 * declaration and every query reading the rollup answered 403
 * (`unresolved_declaration`) while live answered it. Adding a rollup made a
 * measure unqueryable.
 *
 * - a caller with the given: answered with live's rows, never refused;
 * - a caller without it: refused, with live's own refusal.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { GivenValue } from "@malloydata/malloy";
import { installSettings } from "../../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
} from "../../../src/test_helpers/conformance/package_runner";
import { unrecordedAudit } from "../../../src/service/access_record";
import { QueryPrivileges } from "../../../src/service/model_query_request";
import { rowDifference } from "./harness";

const OBSERVATIONS =
   "id,valid,region,sp,how_many,season\n" +
   "1,1,US-NY,a,3,2023\n2,1,US-NY,b,4,2023\n3,0,US-NY,a,100,2023\n" +
   "4,1,CA-ON,a,5,2023\n5,1,CA-ON,b,6,2024\n6,1,US-NY,a,7,2024\n";
const SPECIES = "code,name\na,Cardinal\nb,Jay\n";

const FILES: Record<string, string> = {
   "base.malloy": `##! experimental.access_modifiers
source: obs_base is duckdb.table('obs.csv') include { internal: * } extend {
  where: valid = 1
  primary_key: id
  dimension: state_province is region
  dimension: season_n is season
  dimension: site is sp
  measure: birds is how_many.sum()
}
`,
   "obs.malloy": `##! experimental.access_modifiers
import "base.malloy"
source: obs is obs_base extend {
  join_one: species is duckdb.table('species.csv') on sp = species.code
}
`,
   "domains.malloy": `##! experimental { access_modifiers givens }
import "obs.malloy"
#(secure)
given: STATES :: string[]
#(access_filter) state_province in $STATES
source: counts is obs extend {
  except: site
  measure:
    #(rollup) grain=["season_n", "state_province"]
    birds_total is birds
}
`,
   "index.malloy": `##! experimental { access_modifiers givens }
import "domains.malloy"
export { counts }
`,
   "obs.csv": OBSERVATIONS,
   "species.csv": SPECIES,
};

const QUERY =
   "run: counts -> { group_by: season_n, state_province; aggregate: birds_total; order_by: season_n, state_province }";

type Ran =
   | {
        rows: Record<string, unknown>[];
        servedBy: string;
        considered: Record<string, unknown>[];
     }
   | { error: string };

describe("a rollup over a curated base with a where:, through an index that does not import the base", () => {
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>> | undefined;
   let fixture: LoadedFixture | undefined;

   const run = async (givens?: Record<string, GivenValue>): Promise<Ran> => {
      const model = (fixture?.pkg ?? loader?.pkg)?.getModel("index.malloy");
      if (!model) return { error: "index.malloy did not load" };
      try {
         const r = await model.runQuery(
            unrecordedAudit(),
            { query: QUERY, ...(givens ? { givens } : {}) } as never,
            QueryPrivileges.of({}),
         );
         return {
            rows: r.compactResult as unknown as Record<string, unknown>[],
            servedBy: r.path?.servedBy?.kind ?? "live",
            considered: (r.path?.considered ?? []) as unknown as Record<
               string,
               unknown
            >[],
         };
      } catch (e) {
         return { error: e instanceof Error ? e.message : String(e) };
      }
   };

   let liveNY: Ran;
   let liveNone: Ran;

   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture(FILES);
      liveNY = await run({ STATES: ["US-NY"] });
      liveNone = await run();
      fixture = await loader.bind({ includeRollups: true });
   }, 600_000);

   afterAll(async () => {
      await fixture?.dispose();
      await loader?.dispose().catch(() => {});
      restore?.();
      await freshLoadPool();
   });

   it("builds the rollup", () => {
      expect(fixture?.buildErrors).toEqual({});
      expect(fixture?.built.map((b) => b.name)).toHaveLength(1);
   });

   it("answers live before the build, and refuses a caller without the given", () => {
      expect("rows" in liveNY && liveNY.servedBy).toBe("live");
      expect("rows" in liveNY && liveNY.rows.length).toBeGreaterThan(0);
      expect("error" in liveNone && liveNone.error).toMatch(/Access denied/);
   });

   it("answers a caller with the given, with live's rows, and records why the rollup did not answer", async () => {
      const served = await run({ STATES: ["US-NY"] });
      if ("error" in served) throw new Error(served.error);
      expect(served.servedBy).toBe("live");
      expect(
         rowDifference("rows" in liveNY ? liveNY.rows : [], served.rows),
      ).toBeUndefined();
      expect(served.considered).toContainEqual(
         expect.objectContaining({
            kind: "rollup",
            outcome: "skipped",
            reason: "ROW_LEVEL_GATE",
            declineCode: "rollup_access_unproven",
         }),
      );
      expect(
         fixture?.pkg
            .getPackageMetadata()
            .warnings?.filter(
               (w) =>
                  (w as { code?: string }).code ===
                  "materialization-answer-unproven",
            )
            .map((w) => (w as { subject?: string }).subject),
      ).toEqual(["counts"]);
   });

   it("refuses a caller without the given, with live's own refusal", async () => {
      const served = await run();
      expect("error" in served && served.error).toBe(
         "error" in liveNone ? liveNone.error : "",
      );
   });
});
