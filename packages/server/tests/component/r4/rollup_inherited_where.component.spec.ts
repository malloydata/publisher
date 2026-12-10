// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(rollup)` whose base inherits a `where:` from a source in another file,
 * through the real package path: plan, build, bind, router, govern, run.
 *
 * The row-filter guard proves an inherited `where:` against the file that
 * declares it. A rollup's answer reaches the base only through Publisher's
 * own generated files, where that declaration is not, so the guard could not
 * prove it and every query reading the rollup answered 403
 * (`unresolved_declaration`) while live answered it.
 *
 * The plan now proves the base's inherited `where:` once, in the compile of
 * the base's own file, and builds no rollup it cannot prove. A query reads the
 * rollup's table, never the build query over the base, so the guard treats
 * that table as a leaf and does not walk into the build.
 *
 * - the reported package: a gated source over a curated base
 *   (`include { internal: * }`, `where: valid = 1`), queried through an
 *   `index.malloy` that does not import the base's file. A caller with the
 *   given is answered from the rollup with live's rows; a caller without it
 *   gets live's own refusal;
 * - a base whose inherited `where:` live cannot prove (its extension
 *   redefines the field the filter reads): the rollup is not built
 *   (`rollup-not-built`, reason `access_filter`), and the query gets live's
 *   own refusal.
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

/** The curated base, with a row filter, in its own file. */
const BASE = `##! experimental.access_modifiers
source: obs_base is duckdb.table('obs.csv') include { internal: * } extend {
  where: valid = 1
  primary_key: id
  dimension: state_province is region
  dimension: season_n is season
  dimension: site is sp
  measure: birds is how_many.sum()
}
`;

const REPORTED: Record<string, string> = {
   "base.malloy": BASE,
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

/** An extension that redefines the field its inherited `where:` reads. */
const UNPROVABLE: Record<string, string> = {
   "base.malloy": `source: plain_base is duckdb.table('obs.csv') extend {
  where: valid = 1
}
`,
   "redefined.malloy": `import "base.malloy"
source: counts is plain_base extend {
  except: valid
  dimension: valid is 1
  measure:
    #(rollup) grain=["region"]
    birds_total is how_many.sum()
}
`,
   "index.malloy": `import "redefined.malloy"
export { counts }
`,
   "obs.csv": OBSERVATIONS,
};

type Ran =
   | {
        rows: Record<string, unknown>[];
        servedBy: string;
        considered: Record<string, unknown>[];
     }
   | { error: string };

/** A package loaded, its queries run live, then built and bound. */
function scenario(
   files: Record<string, string>,
   query: string,
   asked: readonly (Record<string, GivenValue> | undefined)[],
) {
   const state: {
      loader?: Awaited<ReturnType<typeof loadFixture>>;
      fixture?: LoadedFixture;
      live: Ran[];
      restore?: () => void;
   } = { live: [] };
   const run = async (givens?: Record<string, GivenValue>): Promise<Ran> => {
      const model = (state.fixture?.pkg ?? state.loader?.pkg)?.getModel(
         "index.malloy",
      );
      if (!model) return { error: "index.malloy did not load" };
      try {
         const r = await model.runQuery(
            unrecordedAudit(),
            { query, ...(givens ? { givens } : {}) } as never,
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
   beforeAll(async () => {
      state.restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      state.loader = await loadFixture(files);
      for (const givens of asked) state.live.push(await run(givens));
      state.fixture = await state.loader.bind({ includeRollups: true });
   }, 600_000);
   afterAll(async () => {
      await state.fixture?.dispose();
      await state.loader?.dispose().catch(() => {});
      state.restore?.();
      await freshLoadPool();
   });
   const warnings = (code: string) =>
      (state.fixture?.pkg.getPackageMetadata().warnings ?? []).filter(
         (w) => (w as { code?: string }).code === code,
      ) as { subject?: string; reason?: string }[];
   return { state, run, warnings };
}

describe("a rollup over a curated base with a where:, through an index that does not import the base", () => {
   const NY = { STATES: ["US-NY"] };
   const { state, run, warnings } = scenario(
      REPORTED,
      "run: counts -> { group_by: season_n, state_province; aggregate: birds_total; order_by: season_n, state_province }",
      [NY, undefined],
   );

   it("builds the rollup", () => {
      expect(state.fixture?.buildErrors).toEqual({});
      expect(state.fixture?.built.map((b) => b.name)).toHaveLength(1);
   });

   it("answers a caller with the given from the rollup, with live's rows", async () => {
      const [live] = state.live;
      if ("error" in live) throw new Error(live.error);
      expect(live.servedBy).toBe("live");
      const served = await run(NY);
      if ("error" in served) throw new Error(served.error);
      expect(served.servedBy).toBe("rollup");
      expect(served.rows.length).toBeGreaterThan(0);
      expect(rowDifference(live.rows, served.rows)).toBeUndefined();
      expect(warnings("materialization-answer-unproven")).toEqual([]);
   });

   it("refuses a caller without the given, with live's own refusal", async () => {
      const [, live] = state.live;
      expect("error" in live && live.error).toMatch(/Access denied/);
      const served = await run();
      expect("error" in served && served.error).toBe(
         "error" in live ? live.error : "",
      );
   });
});

describe("a rollup over a base whose inherited where: live cannot prove", () => {
   const { state, run, warnings } = scenario(
      UNPROVABLE,
      "run: counts -> { group_by: region; aggregate: birds_total }",
      [undefined],
   );

   it("is not built, and says why", () => {
      expect(state.fixture?.built).toEqual([]);
      expect(
         warnings("rollup-not-built").map((w) => [w.subject, w.reason]),
      ).toEqual([["counts", "inherited_where_unproven"]]);
   });

   it("is refused as live refuses it", async () => {
      const [live] = state.live;
      expect("error" in live && live.error).toMatch(/Access denied/);
      const served = await run();
      expect("error" in served && served.error).toBe(
         "error" in live ? live.error : "",
      );
   });
});
