// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { contentsOf } from "../../../test_helpers/materialize_spec_models";
import { planModelMaterialize } from "./materialize_plan";

/**
 * What `inline=` accepts of a join's keys, beyond its shape
 * (`materialize_plan.spec.ts` has the shapes): the uniqueness check of an
 * inlined join_one groups the joined source's key column, read by its
 * declaration, so it proves one row per parent only when the join reads
 * that same declaration (no arguments of its own), and compares the key in
 * that column's own type (no conversion between the two sides). Anything
 * else is refused as `inline_unsupported`, and the source answers live.
 */

const packages = planPackages({}, { keepIncrementalUnbuildable: true });

/** A refusal's reason code. */
const refusedReason = (r: { outcome: unknown }) =>
   (r.outcome as { refused?: { reason?: string } }).refused?.reason;

/** The plans and refusals of `orders`, one `inline=` entry per case. */
async function planOf(model: string) {
   const pkg = await packages.create(model);
   return planModelMaterialize(await contentsOf(pkg));
}

/** `orders` inlining `name`, the joins written in `body`. */
const inlining = (name: string, body: string) => `
${ARGS_AND_TYPES}
#(materialize) storage="lake" inline=["${name}"]
source: orders is base extend {
  primary_key: id
${body}
}
`;

const ARGS_AND_TYPES = `##! experimental.parameters
source: adsp(p::number is 5) is duckdb.sql("""
  select * from (values (1, 'a', 5), (1, 'a', 6), (1, 'a', 6)) as t(id, c, cost)
""") extend { where: cost = p }
source: adsp6 is adsp(p is 6) -> { select: * }
source: lines(p::number is 5) is duckdb.sql("""
  select * from (values (1, 1, 5), (2, 1, 6)) as t(line_id, order_id, cost)
""") extend { primary_key: line_id; where: cost = p }
source: big is duckdb.sql("""
  select * from (values
    (9007199254740992::bigint, 1, 'c', date '2026-01-01', 1.5::double),
    (9007199254740993::bigint, 2, 'd', date '2026-01-02', 2.5::double)
  ) as t(k, i, c, d, f)
""") extend { primary_key: k }
source: base is duckdb.sql("""
  select * from (values
    (1, 9007199254740992::double, 9007199254740992::bigint, 1, 'c', timestamp '2026-01-01 10:00', date '2026-01-01', 1.5::double, gen_random_uuid())
  ) as t(id, kf, kb, ki, s, ts, d, f, u)
""")
`;

describe("inline= over a joined source invoked with arguments", () => {
   it(
      "refuses a join_one whose arguments differ from the declaration's defaults, which its check would read",
      async () => {
         const { plans, refused } = await planOf(
            inlining("j", "  join_one: j is adsp(p is 6) on j.id = id"),
         );
         expect(plans).toEqual([]);
         expect(refused.map((r) => [r.sourceName, refusedReason(r)])).toEqual([
            ["orders", "inline_unsupported"],
         ]);
         expect(refused[0].reason).toBe(
            "inline= names `j`, which joins `adsp` with arguments (`p`), and " +
               "the build checks the uniqueness of its key on `adsp` as declared, " +
               "at its default arguments, so the check could pass while the rows " +
               "the join reads repeat a key; the join answers live. Remove the " +
               "arguments, or join a query source over the invocation " +
               "(`source: adsp_bound is adsp(p is …) -> { select: * }`) to inline it",
         );
      },
      { timeout: 30000 },
   );

   it(
      "refuses a join_many (a pair table) whose arguments differ from the defaults, whose key check reads them too",
      async () => {
         const { plans, refused } = await planOf(
            inlining(
               "lines",
               "  join_many: lines(p is 6) on lines.order_id = id",
            ),
         );
         expect(plans).toEqual([]);
         expect(refused[0].reason).toMatch(
            /^inline= names `lines`, which joins `lines` with arguments \(`p`\)/,
         );
      },
      { timeout: 30000 },
   );

   for (const [label, join] of [
      ["no arguments, its defaults", "join_one: j is adsp on j.id = id"],
      ["its defaults written out", "join_one: j is adsp(p is 5) on j.id = id"],
      [
         "a query source over the invocation",
         "join_one: j is adsp6 on j.id = id",
      ],
   ] as const) {
      it(
         `plans a join_one to a parameterized source with ${label}`,
         async () => {
            const { plans, refused } = await planOf(inlining("j", `  ${join}`));
            expect(refused).toEqual([]);
            expect(plans[0].uniquenessChecks?.map((c) => c.keyColumn)).toEqual([
               "id",
            ]);
         },
         { timeout: 30000 },
      );
   }
});
