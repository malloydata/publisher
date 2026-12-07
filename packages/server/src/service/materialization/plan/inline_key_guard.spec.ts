// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { contentsOf } from "../../../test_helpers/materialize_spec_models";
import { planModelMaterialize } from "./materialize_plan";
import { singleKeyColumn } from "../domain/table_plans";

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
#(materialize) inline=["${name}"]
source: orders is base extend {
  primary_key: id
${body}
}
`;

const ARGS_AND_TYPES = `##! experimental.parameters
source: adsp(p::number is 5) is duckdb.sql("""
  select * from (values (1, 'a', 5), (1, 'a', 6), (1, 'a', 6)) as t(id, c, cost)
""") extend { where: cost = p }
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
               "arguments to inline it",
         );
      },
      { timeout: 30000 },
   );

   it(
      "refuses the default written another way (`p is 5.0` against `5`): only the declaration's own text is the default",
      async () => {
         const { plans, refused } = await planOf(
            inlining("j", "  join_one: j is adsp(p is 5.0) on j.id = id"),
         );
         expect(plans).toEqual([]);
         expect(refused[0].reason).toMatch(
            /^inline= names `j`, which joins `adsp` with arguments \(`p`\)/,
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
   ] as const) {
      it(
         `plans a join_one to a parameterized source with ${label}`,
         async () => {
            const { plans, refused } = await planOf(inlining("j", `  ${join}`));
            expect(refused).toEqual([]);
            expect(
               plans[0].uniquenessChecks?.map((c) => singleKeyColumn(c)),
            ).toEqual(["id"]);
         },
         { timeout: 30000 },
      );
   }
});

describe("inline= join_one key types", () => {
   const refusedCases = [
      [
         "a bigint key against a double",
         "join_one: j is big on j.k = kf",
         "inline= names `j`, whose condition compares `j.k` (number, bigint) " +
            "to `kf` (number, float or decimal), so the warehouse converts one to the " +
            "other's type before comparing, and two rows of `j` its uniqueness " +
            "check tells apart can match one source row; the join answers " +
            "live. Compare `j.k` to a field of exactly its type, such as a " +
            "dimension of this source that casts to it, to inline it",
      ],
      [
         "an integer key against a float",
         "join_one: j is big on j.i = f",
         /compares `j\.i` \(number, integer\) to `f` \(number, float or decimal\)/,
      ],
      [
         "a string key against a number",
         "join_one: j is big on j.c = ki",
         /compares `j\.c` \(string\) to `ki` \(number, integer\)/,
      ],
      [
         "a key against a function of the source's fields",
         "join_one: j is big on j.c = coalesce(s, 'x')",
         "inline= names `j`, whose condition compares `j.c` (string) to an " +
            "expression whose type the model does not record, so its " +
            "uniqueness check cannot prove the two compare in one type; the " +
            "join answers live. Compare `j.c` to a field of exactly its type, " +
            "such as a dimension of this source that casts to it, to inline it",
      ],
      [
         "a key against a literal",
         "join_one: j is big on j.i = 1",
         /compares `j\.i` \(number, integer\) to an expression whose type the model does not record/,
      ],
      [
         "a key against a native-type cast, whose type the condition does not record",
         'join_one: j is big on j.k = kf::"BIGINT"',
         /compares `j\.k` \(number, bigint\) to an expression whose type the model does not record/,
      ],
      [
         "a number key against a cast to number, of no recorded width",
         "join_one: j is big on j.f = kf::number",
         /compares `j\.f` \(number, float or decimal\) to a cast to number, of a width the model does not record/,
      ],
      [
         // DuckDB records DOUBLE and DECIMAL alike (`float`, no native type),
         // so even two doubles are not proven to compare without a conversion.
         "a float key against a float, whose native types are not recorded",
         "join_one: j is big on j.f = f",
         /compares `j\.f` \(number, float or decimal\) to `f` \(number, float or decimal\), so its uniqueness check cannot prove/,
      ],
      [
         "a key of a type outside the scalar key types",
         "join_one: j is base on j.u = u",
         "inline= names `j`, whose key `j.u` (sql native, UUID) is not a " +
            "string, number, boolean, date, timestamp or timestamptz, the " +
            "types its uniqueness check is proven for, so the join answers " +
            "live. Key it on a column of one of those types to inline it",
      ],
   ] as const;
   for (const [label, join, why] of refusedCases) {
      it(
         `refuses ${label}`,
         async () => {
            const { plans, refused } = await planOf(inlining("j", `  ${join}`));
            expect(plans).toEqual([]);
            expect(
               refused.map((r) => [r.sourceName, refusedReason(r)]),
            ).toEqual([["orders", "inline_unsupported"]]);
            if (typeof why === "string") expect(refused[0].reason).toBe(why);
            else expect(refused[0].reason).toMatch(why);
         },
         { timeout: 30000 },
      );
   }

   // Every single-key shape that still builds: each compares the key in its
   // own type.
   const plannedCases = [
      [
         "a key against a field of its type",
         "join_one: j is big on j.k = kb",
         "k",
      ],
      ["the sides reversed", "join_one: j is big on kb = j.k", "k"],
      ["`with` on the primary key", "join_one: j is big with kb", "k"],
      ["a string key", "join_one: j is big on j.c = s", "c"],
      [
         "a date key against a cast to date",
         "join_one: j is big on j.d = ts::date",
         "d",
      ],
      ["a date key against a date field", "join_one: j is big on j.d = d", "d"],
      [
         "a key against a dimension that casts to its type",
         'join_one: j is big on j.k = kf_big\n  dimension: kf_big is kf::"BIGINT"',
         "k",
      ],
      // An exact widening: every integer equals one bigint.
      [
         "a bigint key against an integer",
         "join_one: j is big on j.k = ki",
         "k",
      ],
      [
         "an integer key against a bigint",
         "join_one: j is big on j.i = kb",
         "i",
      ],
   ] as const;
   for (const [label, join, key] of plannedCases) {
      it(
         `plans ${label}`,
         async () => {
            const { plans, refused } = await planOf(inlining("j", `  ${join}`));
            expect(refused).toEqual([]);
            expect(
               plans[0].uniquenessChecks?.map((c) => singleKeyColumn(c)),
            ).toEqual([key]);
         },
         { timeout: 30000 },
      );
   }

   // A Malloy `::number` cast records no width, so a key it reads cannot be
   // proven to compare in one type: the advice names the side that records
   // none, and a native cast in the dialect's own type name, never
   // `::number`.
   const widthCases = [
      [
         "both sides cast to number",
         "join_one: j is big_n on j.kn = kb_n\n  dimension: kb_n is kb::number",
         "inline= names `j`, whose condition compares `j.kn` (number, of a " +
            "width the model does not record) to `kb_n` (number, of a width " +
            "the model does not record), so its uniqueness check cannot " +
            "prove the two compare in one type; the join answers live. " +
            "Neither side records a number width, which a `::number` cast " +
            "never does: declare `kn` in `big_n`, and compare `j.kn` to a " +
            "dimension of this source, each through the same native cast, " +
            'such as `::"BIGINT"`, to inline it',
      ],
      [
         "the joined side cast to number",
         "join_one: j is big_n on j.kn = kb",
         "inline= names `j`, whose condition compares `j.kn` (number, of a " +
            "width the model does not record) to `kb` (number, bigint), so " +
            "its uniqueness check cannot prove the two compare in one type; " +
            "the join answers live. The joined side `j.kn` records no number " +
            "width, which a `::number` cast never does: declare `kn` in " +
            '`big_n` through a native integer cast, `::"BIGINT"`, to ' +
            "inline it",
      ],
      [
         // The wider of the two: `::"INTEGER"` would narrow the joined
         // bigint-valued key.
         "the joined side cast to number, against an integer",
         "join_one: j is big_n on j.kn = ki",
         "inline= names `j`, whose condition compares `j.kn` (number, of a " +
            "width the model does not record) to `ki` (number, integer), so " +
            "its uniqueness check cannot prove the two compare in one type; " +
            "the join answers live. The joined side `j.kn` records no number " +
            "width, which a `::number` cast never does: declare `kn` in " +
            '`big_n` through a native integer cast, `::"BIGINT"`, to ' +
            "inline it",
      ],
      [
         "the joined side cast to number, against a string",
         "join_one: j is big_n on j.kn = s",
         "inline= names `j`, whose condition compares `j.kn` (number, of a " +
            "width the model does not record) to `s` (string), so its " +
            "uniqueness check cannot prove the two compare in one type; the " +
            "join answers live. The joined side `j.kn` records no number " +
            "width, which a `::number` cast never does, and `s` is a string: " +
            "compare it to a number instead, declaring `kn` in `big_n` and a " +
            "dimension of this source each through the same native integer " +
            'cast, such as `::"BIGINT"`, to inline it',
      ],
      [
         "the joined side cast to number, against a fractional field",
         "join_one: j is big_n on j.kn = f",
         "inline= names `j`, whose condition compares `j.kn` (number, of a " +
            "width the model does not record) to `f` (number, float or " +
            "decimal), so its uniqueness check cannot prove the two compare " +
            "in one type; the join answers live. The joined side `j.kn` " +
            "records no number width, which a `::number` cast never does, " +
            "and `f` is fractional (number, float or decimal), which no key " +
            "is proven on: key the join on integer or string columns, to " +
            "inline it",
      ],
      [
         "this source's side cast to number",
         "join_one: j is big on j.k = kb_n\n  dimension: kb_n is kb::number",
         "inline= names `j`, whose condition compares `j.k` (number, bigint) " +
            "to `kb_n` (number, of a width the model does not record), so " +
            "its uniqueness check cannot prove the two compare in one type; " +
            "the join answers live. `kb_n` records no number width, which a " +
            "`::number` cast never does: compare `j.k` to a dimension of this " +
            'source through a native integer cast, `::"BIGINT"`, to ' +
            "inline it",
      ],
      [
         "this source's side cast to number, against a joined integer",
         "join_one: j is big on j.i = kb_n\n  dimension: kb_n is kb::number",
         "inline= names `j`, whose condition compares `j.i` (number, integer) " +
            "to `kb_n` (number, of a width the model does not record), so " +
            "its uniqueness check cannot prove the two compare in one type; " +
            "the join answers live. `kb_n` records no number width, which a " +
            "`::number` cast never does: compare `j.i` to a dimension of this " +
            'source through a native integer cast, `::"BIGINT"`, to ' +
            "inline it",
      ],
      [
         "this source's side cast to number, against a joined string",
         "join_one: j is big on j.c = kb_n\n  dimension: kb_n is kb::number",
         "inline= names `j`, whose condition compares `j.c` (string) to " +
            "`kb_n` (number, of a width the model does not record), so its " +
            "uniqueness check cannot prove the two compare in one type; the " +
            "join answers live. `kb_n` records no number width, which a " +
            "`::number` cast never does, and `j.c` is a string: compare " +
            "`j.c` to a string dimension of this source, to inline it",
      ],
      [
         "this source's side cast to number, against a joined fractional key",
         "join_one: j is big on j.f = kb_n\n  dimension: kb_n is kb::number",
         "inline= names `j`, whose condition compares `j.f` (number, float " +
            "or decimal) to `kb_n` (number, of a width the model does not " +
            "record), so its uniqueness check cannot prove the two compare " +
            "in one type; the join answers live. `kb_n` records no number " +
            "width, which a `::number` cast never does, and `j.f` is " +
            "fractional (number, float or decimal), which no key is proven " +
            "on: key the join on integer or string columns, to inline it",
      ],
   ] as const;
   for (const [label, join, why] of widthCases) {
      it(
         `refuses ${label}, naming the side with no width and a native cast`,
         async () => {
            const { plans, refused } = await planOf(`
${ARGS_AND_TYPES}
source: big_n is big extend { dimension: kn is k::number }
#(materialize) inline=["j"]
source: orders is base extend {
  primary_key: id
  ${join}
}
`);
            expect(plans).toEqual([]);
            expect(refused[0].reason).toBe(why);
            expect(refused[0].reason).not.toMatch(/casts to it, to inline/);
         },
         { timeout: 30000 },
      );
   }

   it(
      "refuses a join_many keyed across types, whose pair table takes each row of it to meet one parent key",
      async () => {
         const { plans, refused } = await planOf(`
${ARGS_AND_TYPES}
#(materialize) inline=["j"]
source: orders is base extend {
  primary_key: id
  join_many: j is big on j.k = kf
}
`);
         expect(plans).toEqual([]);
         expect(refused[0].reason).toBe(
            "inline= names `j`, whose condition compares `j.k` (number, " +
               "bigint) to `kf` (number, float or decimal), so the warehouse " +
               "converts one to the other's type before comparing, and one " +
               "row of `j` can match two rows its pair table keeps apart; the " +
               "join answers live. Compare `j.k` to a field of exactly its " +
               "type, such as a dimension of this source that casts to it, to " +
               "inline it",
         );
      },
      { timeout: 30000 },
   );

   it(
      "refuses a path whose join past the first is keyed across types",
      async () => {
         const { plans, refused } = await planOf(`
${ARGS_AND_TYPES}
source: big_lines is big extend {
  join_many: lines is base on lines.kf = k
}
#(materialize) inline=["j.lines"]
source: orders is base extend {
  primary_key: id
  join_many: j is big_lines on j.k = kb
}
`);
         expect(plans).toEqual([]);
         expect(refused[0].reason).toMatch(
            /^inline= names `j\.lines`, whose `lines` has a condition that compares `lines\.kf` \(number, float or decimal\) to `k` \(number, bigint\)/,
         );
      },
      { timeout: 30000 },
   );
});

// Malloy records DuckDB's HUGEINT and UHUGEINT alike (a bigint number), and
// DuckDB compares the two as DOUBLE, so a bigint key is planned with a probe
// whose native types a build describes (inline_uniqueness.ts).
describe("inline= bigint keys on DuckDB", () => {
   it(
      "plans a key type probe of each bigint key, and none for an integer key against a bigint",
      async () => {
         const { plans } = await planOf(`
${ARGS_AND_TYPES}
#(materialize) inline=["j", "m"]
source: orders is base extend {
  primary_key: id
  join_one: j is big on j.k = kb
  join_one: m is big on m.k = ki
}
`);
         expect(plans.map((p) => p.keyTypeProbe)).toEqual([
            {
               queryName: "orders__mat__key_types",
               keys: [
                  {
                     join: "j",
                     column: "k",
                     joined: ["j", "k"],
                     joining: ["kb"],
                  },
               ],
               sql: undefined,
            },
         ]);
      },
      { timeout: 30000 },
   );

   it(
      "plans each join of an inlined path, its other side read on the joined source before it",
      async () => {
         const { plans } = await planOf(`
${ARGS_AND_TYPES}
source: keyed_lines is base extend { primary_key: id }
source: big_lines is big extend {
  join_many: lines is keyed_lines on lines.kb = k
}
#(materialize) inline=["j.lines"]
source: orders is base extend {
  primary_key: id
  join_many: j is big_lines on j.k = kb
}
`);
         expect(plans[0]?.keyTypeProbe?.keys).toEqual([
            { join: "j", column: "k", joined: ["j", "k"], joining: ["kb"] },
            {
               join: "j.lines",
               column: "kb",
               joined: ["j", "lines", "kb"],
               joining: ["j", "k"],
            },
         ]);
      },
      { timeout: 30000 },
   );
});
