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
 * (which otherwise builds over that table), and a downstream that reads a stored field
 * over a name that it declares again.
 */

import { afterAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { derivePackagePlan } from "./build_plan";
import { UPSTREAM_TABLE_UNUSABLE_REASON } from "./downstream_upstreams";

const RAW = `##! experimental { persistence }
source: raw is duckdb.sql("""
  select * from (values ('a', 'x', 1.5), ('b', 'y', 2.5)) as t(cat, region, amt)
""")
`;

const packages = planPackages();
const dir = fs.mkdtempSync(path.join(os.tmpdir(), "downstream-refusals-"));
afterAll(() => fs.rmSync(dir, { recursive: true, force: true }));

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

/**
 * The table of `s` holds `b` over the first `a`. Where `a` is declared again, `b` is
 * another value: a build that reads `s` from its table would save the first one.
 */
describe("a downstream that reads a stored field over a name declared again", () => {
   const STORED = `
#(materialize)
source: s is raw extend {
  primary_key: cat
  dimension: a is amt
  dimension: b is a + 1
}
`;
   const AGAIN = `extend { except: a } extend { dimension: a is 100 }`;
   const planned = async (downstream: string, before = STORED) => {
      const { refused, names } = await refusedOf({
         "m.malloy": `${RAW}${before}${downstream}`,
      });
      return { refused, names: names.sort() };
   };
   const REFUSED: Record<string, string> = {
      "a group": `source: t is s ${AGAIN} -> { group_by: b }`,
      "a filter": `source: t is s ${AGAIN} -> { where: b = 2.5; group_by: cat }`,
      "the source's own filter": `source: t is s ${AGAIN} extend { where: b = 2.5 } -> { group_by: cat }`,
      "a measure": `source: t is s ${AGAIN} -> { aggregate: x is b.sum() }`,
      "a field over it": `source: t is s ${AGAIN} -> { group_by: c is b * 2 }`,
      "a nested query": `source: t is s ${AGAIN} -> { group_by: cat; nest: n is { group_by: b } }`,
      "an extension": `source: t is s ${AGAIN}`,
      "a name given by rename": `source: t is s extend { except: a } extend { rename: a is amt2 } -> { group_by: b }`,
      "a join": `source: t is s extend { join_one: j is s ${AGAIN} on cat = j.cat } -> { group_by: cat, x is j.b }`,
   };
   for (const [what, source] of Object.entries(REFUSED)) {
      it(`is refused: ${what}`, async () => {
         const before = what.includes("rename")
            ? STORED.replace(
                 "dimension: b",
                 "dimension: amt2 is amt * 2\n  dimension: b",
              )
            : STORED;
         const { refused, names } = await planned(
            `#(materialize)\n${source}\n`,
            before,
         );
         expect(names).toEqual(["s"]);
         expect(refused.map((r) => [r.name, r.reason])).toEqual([
            ["t", UPSTREAM_TABLE_UNUSABLE_REASON],
         ]);
         expect(refused[0].message).toContain("reads `b` of 's'");
      });
   }

   it("is refused where the name is declared the same over another that changed", async () => {
      const { refused, names } = await planned(`
#(materialize)
source: t is s extend { except: a, amt } extend {
  dimension: amt is 7
  dimension: a is amt
} -> { group_by: b }
`);
      expect(names).toEqual(["s"]);
      expect(refused.map((r) => r.reason)).toEqual([
         UPSTREAM_TABLE_UNUSABLE_REASON,
      ]);
   });

   it("is refused as a view, a query and a rollup", async () => {
      const { refused, names } = await planned(`
source: t is s ${AGAIN} extend {
  #(materialize)
  view: v is { group_by: b }
  #(rollup) grain=["b"]
  measure: n is count()
}
#(materialize)
query: q is s ${AGAIN} -> { group_by: b }
`);
      expect(names).toEqual(["s"]);
      expect(new Set(refused.map((r) => r.reason))).toEqual(
         new Set([UPSTREAM_TABLE_UNUSABLE_REASON]),
      );
      expect(refused).toHaveLength(3);
   });

   it("is refused with the table over it, across files", async () => {
      const { refused, names } = await refusedOf({
         "a.malloy": `${RAW}${STORED}`,
         "b.malloy": `##! experimental { persistence }
import "a.malloy"
source: mid is s extend { dimension: q is 1 }
`,
         "m.malloy": `##! experimental { persistence }
import "b.malloy"
#(materialize)
source: t is mid ${AGAIN} -> { group_by: b }
#(materialize)
source: u is t -> { aggregate: n is count() }
`,
      });
      expect(names).toEqual(["s"]);
      expect(refused.map((r) => r.name).sort()).toEqual(["t", "u"]);
   });

   it("is refused over a table of the database where its build reads the other source's table", async () => {
      const csv = path.join(dir, "t.csv").replaceAll("\\", "/");
      fs.writeFileSync(csv, "cat,amt\na,1.5\nb,2.5\n");
      const { refused, names } = await refusedOf({
         "m.malloy": `##! experimental { persistence }
source: raw is duckdb.table('${csv}')
${STORED}
source: j is s ${AGAIN}
source: ren is s extend { rename: old is a } extend { dimension: a is 100 }
source: over is s extend { join_one: j on cat = j.cat dimension: c is j.b }
#(materialize)
source: joined is over -> { group_by: c }
#(materialize)
source: extended is over extend { dimension: d is c * 2 }
#(materialize)
source: renamed is ren -> { group_by: b }
#(materialize)
source: fromRaw is j -> { group_by: b }
`,
      });
      expect(names.sort()).toEqual(["fromRaw", "s"]);
      expect(refused.map((r) => [r.name, r.reason]).sort()).toEqual([
         ["extended", UPSTREAM_TABLE_UNUSABLE_REASON],
         ["joined", UPSTREAM_TABLE_UNUSABLE_REASON],
         ["renamed", UPSTREAM_TABLE_UNUSABLE_REASON],
      ]);
      for (const { message } of refused)
         expect(message).toContain("reads `b` of 's'");
   });

   it("is built where no stored field is read so", async () => {
      const { refused, names } = await planned(`
#(materialize)
source: unread is s ${AGAIN} -> { group_by: region }
#(materialize)
source: again is s ${AGAIN} -> { group_by: a }
#(materialize)
source: both is s extend { except: a, b } extend {
  dimension: a is 100
  dimension: b is a + 1
} -> { group_by: b }
#(materialize)
source: same is s extend { except: a } extend { dimension: a is amt } -> { group_by: b }
`);
      expect(refused).toEqual([]);
      expect(names).toEqual(["again", "both", "s", "same", "unread"]);
   });
});

describe("a table whose build would sum a stored column once per row of a join", () => {
   const model = (inline: string) => `##! experimental { persistence }
source: d is duckdb.sql("SELECT 1 AS k, 10 AS v") extend { primary_key: k }
#(materialize) ${inline}
source: s is duckdb.sql("SELECT 1 AS id, 1 AS k, 0 AS o") extend {
  primary_key: id
  join_one: d with k
  dimension: own is d.v
  measure: n is count()
  #(materialize)
  view: by_o is { group_by: o; aggregate: z is own.avg() }
}
#(materialize)
source: w is s -> { group_by: o; aggregate: z is own.sum() }
#(materialize)
source: over_w is w -> { aggregate: y is sum(z) }
#(materialize)
query: q is s -> { group_by: o; aggregate: z is own.sum() }
#(materialize)
source: by_join is s -> { group_by: o; aggregate: z is d.v.sum() }
#(materialize)
source: by_row is s -> { group_by: o; aggregate: z is sum(own), n }
`;

   it("is refused, and named for the extracts that read it", async () => {
      const { c } = await packages.plan({ "m.malloy": model('inline=["d"]') });
      const outcome = derivePackagePlan(c, null);
      const refused = Object.entries(outcome.plan!.refusedSources ?? {});
      expect(refused.map(([, r]) => r.reason)).toEqual(
         refused.map(() => UPSTREAM_TABLE_UNUSABLE_REASON),
      );
      expect(
         Object.values(outcome.plan!.sources).map((s) => s.name),
      ).toHaveLength(3);
      expect(refused).toHaveLength(4);
      expect(
         refused.filter(([, r]) =>
            r.message.includes("sums or averages `own`"),
         ),
      ).toHaveLength(3);
      expect(outcome.misreading).toEqual(refused.map(([id]) => id).sort());
   });

   it("is refused as a view of an extension of that source", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${model('inline=["d"]')}
source: x is s extend {
  #(materialize)
  view: of_x is { group_by: o; aggregate: z is own.sum() }
}
`,
      });
      const refused = Object.values(
         derivePackagePlan(c, null).plan!.refusedSources ?? {},
      ).filter((r) => r.message.includes("of_x"));
      expect(refused.map((r) => r.reason)).toEqual([
         UPSTREAM_TABLE_UNUSABLE_REASON,
      ]);
      expect(refused[0].message).toContain("sums or averages `own`");
   });

   it("is built where the source stores no join", async () => {
      const { c } = await packages.plan({ "m.malloy": model("") });
      const outcome = derivePackagePlan(c, null);
      expect(outcome.plan!.refusedSources ?? {}).toEqual({});
      expect(outcome.misreading).toBeUndefined();
   });
});
