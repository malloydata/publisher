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
