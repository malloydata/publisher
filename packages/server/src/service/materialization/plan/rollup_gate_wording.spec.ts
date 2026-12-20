// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Why a rollup of a gated source is not built, worded by the gate's case: a
 * gate the source inherits, and a gate the source declares itself that
 * reads through a join, are told apart, so neither is described as the
 * other.
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { derivePackagePlan } from "./build_plan";

const HEAD = `##! experimental.givens
##! experimental.persistence
given: SEG :: string
source: cust is duckdb.sql("""select 1 as cid, 'a' as segment""") extend { primary_key: cid }
source: raw is duckdb.sql("""select 1 as cid, 'x' as region, 10.0 as amount""")
`;

/** The `rollup-not-built` messages a package's plan raises. */
const notBuilt = (findings: { code: string; message: string }[] | undefined) =>
   (findings ?? [])
      .filter((f) => f.code === "rollup-not-built")
      .map((f) => f.message);

describe("a gated source's rollup, refused in the words of its gate's case", () => {
   const packages = planPackages({});

   it("a gate the source declares itself, reading through a join", async () => {
      const { c } = await packages.plan(
         `${HEAD}#(access_filter) cust.segment = $SEG
source: orders is raw extend {
  join_one: cust with cid
  #(rollup) grain=["region"]
  measure: total is amount.sum()
}
`,
      );
      const messages = notBuilt(c.annotationFindings);
      expect(messages).toHaveLength(1);
      expect(messages[0]).toContain(
         "is the source's own but reads `cust`, through a join",
      );
      expect(messages[0]).not.toContain("inherited");
   });

   it("a gate the source inherits from a source it extends", async () => {
      const { c } = await packages.plan(
         `${HEAD}#(access_filter) region = $SEG
source: gated is raw extend { dimension: r is region }
source: orders is gated extend {
  #(rollup) grain=["region"]
  measure: total is amount.sum()
}
`,
      );
      const messages = notBuilt(c.annotationFindings);
      expect(messages).toHaveLength(1);
      expect(messages[0]).toContain("is inherited from a source it extends");
   });
});

describe("a rollup on an extension that only inherits #(materialize) and declares its own gate", () => {
   const MODEL = `##! experimental.givens
##! experimental.persistence
#(secure)
given: TENANTS :: string[]
given: ROLE :: string
source: raw is duckdb.sql("""select 1 as id, 'acme' as tenant, 'east' as region, 10.0 as amount""")

#(materialize) name="sb_tbl"
source: sbase is raw -> { select: * }

source: s1 is sbase extend {
  where: region = 'east'
  measure:
    #(rollup) grain=["tenant"]
    total is amount.sum()
}

#(access_filter) tenant in $TENANTS
source: s2 is sbase extend {
  measure:
    #(rollup) grain=["tenant"]
    total is amount.sum()
}

#(authorize) 'admin' = $ROLE
source: s3 is sbase extend {
  measure:
    #(rollup) grain=["tenant"]
    total is amount.sum()
}

#(access_filter) tenant in $TENANTS
source: s4 is sbase extend {
  where: region = 'west'
  measure:
    #(rollup) grain=["tenant", "region"]
    total is amount.sum()
}

#(materialize) name="db_tbl"
source: dbase is raw -> { select: * }

#(access_filter) tenant in $TENANTS
source: d2 is dbase extend {
  measure:
    #(rollup) grain=["tenant"]
    total is amount.sum()
}
`;
   {
      const packages = planPackages({});
      it("is planned over the base's table, its gate kept at read, as over any #(materialize) base", async () => {
         // `#(materialize)` on sbase and dbase is `#(materialize)`'s synonym: each
         // rollup is planned over its base's table and its gate classified,
         // as a rollup over a `#(materialize)` base's extension is.
         const { c } = await packages.plan(MODEL);
         const derived = derivePackagePlan(c, null);
         const plan = derived.plan;
         const baseOf = (name: string) => name.split("__rollup__")[0];
         expect(
            Object.values(plan?.sources ?? {})
               .filter((s) => s.origin === "rollup")
               .map((s) => baseOf(s.name))
               .sort(),
         ).toEqual(["d2", "s1", "s2", "s3", "s4"]);
         expect(
            Object.values(plan?.refusedSources ?? {}).filter((r) =>
               /__rollup__/.test(r.name),
            ),
         ).toEqual([]);
         // Each over its base's table, and each gated one keeping its gate
         // at read (the ungated s1 has none to keep).
         const nameOf = (id: string) => id.split("@")[0] as string;
         expect(
            Object.values(c.tables)
               .filter((t) => t.kind === "rollup")
               .map((t) => [
                  baseOf(t.source.name),
                  (
                     t as { overStoredBase?: { upstreamSourceIDs?: string[] } }
                  ).overStoredBase?.upstreamSourceIDs?.map(nameOf),
               ])
               .sort(),
         ).toEqual([
            ["d2", ["dbase"]],
            ["s1", ["sbase"]],
            ["s2", ["sbase"]],
            ["s3", ["sbase"]],
            ["s4", ["sbase"]],
         ]);
         expect(
            derived.rollupsKeepingGates.map((id) => baseOf(nameOf(id))).sort(),
         ).toEqual(["d2", "s2", "s3", "s4"]);
      });
   }
});
