// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Plan-time classification, in every build (standalone or a host's): a database downstream
 * that cannot be built from its upstream's table is refused when the
 * package is planned, with a reason and a message naming which upstream and
 * why, and answered live: a rollup over a persisted base it reads through a
 * build copy (a given-reading term, a private grain dimension), a downstream
 * over a refused `#(materialize)` upstream, and a downstream over an extension
 * of a `#(materialize)` source in another file whose table it cannot read
 * (which otherwise builds over that table).
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { derivePackagePlan } from "./build_plan";
import { UPSTREAM_TABLE_UNUSABLE_REASON } from "./downstream_upstreams";

const RAW = `##! experimental { persistence }
source: raw is duckdb.sql("""
  select * from (values ('a', 'x', 1.5), ('b', 'y', 2.5)) as t(cat, region, amt)
""")
`;

const packages = planPackages();

type Refused = { name: string; reason: string; message: string };

async function refusedOf(
   files: Record<string, string>,
): Promise<{ refused: Refused[]; names: string[]; kinds: string[] }> {
   const { c } = await packages.plan(files);
   const plan = derivePackagePlan(c, null).plan!;
   return {
      refused: Object.values(plan.refusedSources ?? {}) as Refused[],
      names: Object.values(c.tables).map((t) => t.source.name),
      kinds: Object.values(c.tables).map((t) => t.kind),
   };
}

describe("a database rollup over a persisted base it reads through a build copy", () => {
   it("is refused at plan when the base re-applies a given-reading term", async () => {
      const { refused } = await refusedOf({
         "m.malloy": `##! experimental { persistence givens }
given: REGION :: string is 'x'
source: raw is duckdb.sql("""
  select * from (values ('a', 'x', 1.5), ('b', 'y', 2.5)) as t(cat, region, amt)
""")

#(materialize)
source: a is raw extend {
  where: region = $REGION
  dimension: cat2 is cat
  #(rollup) grain=["cat", "region"]
  measure: total is amt.sum()
}
`,
      });
      const ours = refused.filter((r) =>
         r.message.includes("reads a given in a term it re-applies at read"),
      );
      expect(ours).toHaveLength(1);
      expect(ours[0].reason).toBe("inherited_where_with_given");
      expect(ours[0].message).toContain("upstream 'a'");
   });

   it("is refused at plan when its grain reads a private dimension", async () => {
      const { refused } = await refusedOf({
         "m.malloy": `##! experimental { persistence access_modifiers }
source: raw is duckdb.sql("""
  select * from (values ('a', 'x', 1.5), ('b', 'y', 2.5)) as t(cat, region, amt)
""")

#(materialize)
source: a is raw extend {
  private dimension: secret is region
  #(rollup) grain=["cat", "secret"]
  measure: total is amt.sum()
}
`,
      });
      const ours = refused.filter((r) => r.message.includes("keeps private"));
      expect(ours).toHaveLength(1);
      expect(ours[0].reason).toBe("hidden_field");
      expect(ours[0].message).toContain("'secret'");
   });

   it("is not refused over an unpersisted base", async () => {
      const { refused, names } = await refusedOf({
         "m.malloy": `##! experimental { persistence access_modifiers }
source: raw is duckdb.sql("""
  select * from (values ('a', 'x', 1.5), ('b', 'y', 2.5)) as t(cat, region, amt)
""")

source: a is raw extend {
  private dimension: secret is region
  #(rollup) grain=["cat", "secret"]
  measure: total is amt.sum()
}
`,
      });
      expect(
         refused.filter((r) => r.message.includes("keeps private")),
      ).toEqual([]);
      expect(names.length).toBe(1);
   });
});

describe("a database downstream over a #(materialize) upstream that is refused", () => {
   it("is refused at plan as upstream_table_unusable, naming the upstream and why", async () => {
      // The upstream joins a gated source its table could not keep, so it is
      // refused; the view over it reads no gated field.
      const { refused, names } = await refusedOf({
         "m.malloy": `##! experimental { persistence givens }
given: C :: string is 'a'
source: raw is duckdb.sql("""
  select * from (values ('a', 'x', 1.5), ('b', 'y', 2.5)) as t(cat, region, amt)
""")

#(access_filter) cat = $C
source: cats is duckdb.sql("""select 'a' as cat, 'Alpha' as label""") extend {
  primary_key: cat
}

#(materialize) name="dr_a"
source: a is raw -> { select: cat, amt } extend {
  join_one: k is cats on cat = k.cat
}

source: s is a extend {
  #(materialize) name="dr_v"
  view: by_cat is { group_by: cat; aggregate: total is amt.sum() }
}
`,
      });
      const ours = refused.filter((r) => r.name === "s__by_cat__view");
      expect(ours.map((r) => r.reason)).toEqual(["upstream_table_unusable"]);
      expect(names).not.toContain("s__by_cat__view");
      // Its upstream (`a`, or `s`, which shares `a`'s table), and why.
      expect(ours[0].message).toMatch(
         /^.*its upstream '(a|s)' declares a persisted table, but it is refused \(access_filter: /,
      );
   });
});

/**
 * Its base's table is planned in the other file's model only, so the rollup
 * has no table to group in its own: refused, and answered
 * live (docs/materialization.md, "Refused when the package is planned").
 */
describe("a downstream over an extension of a #(materialize) source in another file", () => {
   const files = (rollup: string): Record<string, string> => ({
      "a.malloy": `${RAW}
#(materialize)
source: a is raw extend { dimension: cat2 is cat }
`,
      "m.malloy": `##! experimental { persistence }
import "a.malloy"
source: rolled is a extend {
  ${rollup}
  measure: total is amt.sum()
}
`,
   });

   it("builds over that source's table", async () => {
      const { refused, kinds } = await refusedOf(
         files(`#(rollup) grain=["cat"]`),
      );
      expect(kinds).toContain("rollup");
      expect(refused.filter((r) => /^rolled__/.test(r.name))).toEqual([]);
      // Over `a`'s stored table, not rebuilt from the warehouse definition.
      const { c } = await packages.plan(files(`#(rollup) grain=["cat"]`));
      const rollup = Object.values(c.tables).find((t) => t.kind === "rollup");
      expect(
         (
            rollup as
               | { overStoredBase?: { upstreamSourceIDs?: string[] } }
               | undefined
         )?.overStoredBase?.upstreamSourceIDs?.map((id) => id.split("@")[0]),
      ).toEqual(["a"]);
   });

   it("refuses a persisted view that reads that table in another time zone, naming the base", async () => {
      const { refused, names } = await refusedOf({
         ...files(""),
         "m.malloy": `##! experimental { persistence }
import "a.malloy"
source: viewed is a extend {
  timezone: 'America/New_York'
  #(materialize) name="vv"
  view: by_cat is { group_by: cat; aggregate: n is count() }
}
`,
      });
      expect(names).not.toContain("viewed__by_cat__view");
      const ours = refused.filter((r) => r.name === "viewed__by_cat__view");
      expect(ours.map((r) => r.reason)).toEqual([
         UPSTREAM_TABLE_UNUSABLE_REASON,
      ]);
      expect(ours[0].message).toContain(
         "it reads its #(materialize) upstream 'a' in another time zone",
      );
   });
});

describe("a downstream over a stored base in a file whose name needs escaping", () => {
   it("builds over that base's table", async () => {
      const { c } = await packages.plan({
         "o'brien.malloy": `${RAW}
#(materialize)
source: a is raw extend { dimension: cat2 is cat }
`,
         "m.malloy": `##! experimental { persistence }
import "o'brien.malloy"
source: rolled is a extend {
  #(rollup) grain=["cat"]
  measure: total is amt.sum()
}
`,
      });
      const rollup = Object.values(c.tables).find((t) => t.kind === "rollup");
      expect(
         (
            rollup as
               | { overStoredBase?: { upstreamSourceIDs?: string[] } }
               | undefined
         )?.overStoredBase?.upstreamSourceIDs?.map((id) => id.split("@")[0]),
      ).toEqual(["a"]);
   });
});

describe("a persisted view over a refused #(materialize) source", () => {
   // `bad` is refused (column_name_case_collision); whether a sibling in its
   // file plans must not change the view's outcome.
   for (const sibling of [false, true]) {
      it(`is refused upstream_table_unusable${sibling ? " beside a sibling that plans" : ""}`, async () => {
         const { refused, names } = await refusedOf({
            "m.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS id, 'x' AS region")
source: unlike is raw extend {
  dimension: LOUD is upper(region)
  dimension: loud is lower(region)
}
#(materialize)
source: bad is unlike extend { primary_key: id }
${
   sibling
      ? `#(materialize)
source: good is raw extend { primary_key: id }
`
      : ""
}source: s is bad extend {
  #(materialize) name="pq_v"
  view: v is { group_by: region; aggregate: n is count() }
}
`,
         });
         expect(names).not.toContain("s__v__view");
         expect(
            refused.filter((r) => r.name === "s__v__view").map((r) => r.reason),
         ).toEqual([UPSTREAM_TABLE_UNUSABLE_REASON]);
      });
   }
});

describe("a rollup over a stored base in its own file, in a model with an escaped import", () => {
   it("builds over that base's table", async () => {
      const { c } = await packages.plan({
         "other.malloy": `source: other is duckdb.sql("SELECT 1 AS x")
`,
         "m.malloy": `##! experimental { persistence }
import "other\\u002emalloy"
source: raw is duckdb.sql("""
  select * from (values ('a', 'x', 1.5), ('b', 'y', 2.5)) as t(cat, region, amt)
""")
#(materialize)
source: a is raw extend { dimension: cat2 is cat }
source: rolled is a extend {
  #(rollup) grain=["cat"]
  measure: total is amt.sum()
}
`,
      });
      const rollup = Object.values(c.tables).find((t) => t.kind === "rollup");
      expect(
         (
            rollup as
               | { overStoredBase?: { upstreamSourceIDs?: string[] } }
               | undefined
         )?.overStoredBase?.upstreamSourceIDs?.map((id) => id.split("@")[0]),
      ).toEqual(["a"]);
   });
});

describe("a rollup over a stored base in another file, in a model with an escaped import", () => {
   it("builds over that base's table, the unrelated import left as written", async () => {
      const { c } = await packages.plan({
         "other.malloy": `source: other is duckdb.sql("SELECT 1 AS x")
`,
         "a.malloy": `${RAW}
#(materialize)
source: a is raw extend { dimension: cat2 is cat }
`,
         "m.malloy": `##! experimental { persistence }
import "a.malloy"
import "other\\u002emalloy"
source: rolled is a extend {
  #(rollup) grain=["cat"]
  measure: total is amt.sum()
}
`,
      });
      const rollup = Object.values(c.tables).find((t) => t.kind === "rollup");
      expect(
         (
            rollup as
               | { overStoredBase?: { upstreamSourceIDs?: string[] } }
               | undefined
         )?.overStoredBase?.upstreamSourceIDs?.map((id) => id.split("@")[0]),
      ).toEqual(["a"]);
   });
});
