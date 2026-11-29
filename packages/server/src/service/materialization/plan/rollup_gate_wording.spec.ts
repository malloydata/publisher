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
   const packages = planPackages({ PERSIST_STORAGE_MODE: "on" });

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

describe("a rollup on an extension that only inherits #@ persist and declares its own gate", () => {
   const MODEL = `##! experimental.givens
##! experimental.persistence
#(secure)
given: TENANTS :: string[]
given: ROLE :: string
source: raw is duckdb.sql("""select 1 as id, 'acme' as tenant, 'east' as region, 10.0 as amount""")

#@ persist name="sb_tbl" storage=lake
source: sbase is raw -> { select: * }

source: s1 is sbase extend {
  where: region = 'east'
  measure:
    #(rollup) grain=["tenant"] storage="lake"
    total is amount.sum()
}

#(access_filter) tenant in $TENANTS
source: s2 is sbase extend {
  measure:
    #(rollup) grain=["tenant"] storage="lake"
    total is amount.sum()
}

#(authorize) 'admin' = $ROLE
source: s3 is sbase extend {
  measure:
    #(rollup) grain=["tenant"] storage="lake"
    total is amount.sum()
}

#(access_filter) tenant in $TENANTS
source: s4 is sbase extend {
  where: region = 'west'
  measure:
    #(rollup) grain=["tenant", "region"] storage="lake"
    total is amount.sum()
}

#@ persist name="db_tbl"
source: dbase is raw -> { select: * }

#(access_filter) tenant in $TENANTS
source: d2 is dbase extend {
  measure:
    #(rollup) grain=["tenant"]
    total is amount.sum()
}
`;
   for (const gated of ["false", "true"]) {
      // One describe per mode: two planPackages in one block would restore
      // each other's settings out of order and leak one past the file.
      describe(`gated sources ${gated}`, () => {
         const packages = planPackages({
            PERSIST_STORAGE_MODE: "on",
            PUBLISHER_MATERIALIZE_GATED_SOURCES: gated,
         });
         it(`is refused at plan, upstream_table_unusable, as v1 refused it (gated sources ${gated})`, async () => {
            const { c } = await packages.plan(MODEL);
            const plan = derivePackagePlan(c, null).plan;
            const baseOf = (name: string) => name.split("__rollup__")[0];
            // The ungated extension with only its own where: still plans.
            expect(
               Object.values(plan?.sources ?? {})
                  .filter((s) => s.origin === "rollup")
                  .map((s) => baseOf(s.name)),
            ).toEqual(["s1"]);
            const refused = Object.values(plan?.refusedSources ?? {}).filter(
               (r) => /__rollup__/.test(r.name),
            );
            expect(
               refused.map((r) => [baseOf(r.name), r.reason]).sort(),
            ).toEqual([
               ["d2", "upstream_table_unusable"],
               ["s2", "upstream_table_unusable"],
               ["s3", "upstream_table_unusable"],
               ["s4", "upstream_table_unusable"],
            ]);
            for (const r of refused) {
               expect(r.message).toContain(
                  "its base reads a persisted upstream, and no build over its upstream",
               );
            }
            // The warning v1 gave, once per refused rollup.
            expect(
               (c.annotationFindings ?? [])
                  .filter(
                     (f) =>
                        f.code === "rollup-not-built" &&
                        f.refused?.reason === "upstream_table_unusable",
                  )
                  .map((f) => baseOf(f.subject ?? ""))
                  .sort(),
            ).toEqual(["d2", "s2", "s3", "s4"]);
         });
      });
   }
});
