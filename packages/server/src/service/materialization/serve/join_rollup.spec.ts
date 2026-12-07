// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { SourceJoin } from "../text/source_map";
import type { RollupVariantPlan } from "../domain/table_plans";
import type { QueryLevelFacts } from "../../governance/ir/prepared_query";
import type { KeyType } from "../../governance/ir/key_type";
import {
   checkJoinCoverage,
   joinedKeyProblem,
   joinRollupBranches,
   parentKeyProblem,
   unmatchedRowProblem,
   wideIntegerKeyDetail,
} from "./join_rollup";

const CHILD = "segments@file:///p/m.malloy";

function join(over: Partial<SourceJoin> = {}): SourceJoin {
   return {
      name: "segments",
      relationship: "many",
      connection: "duckdb",
      sourceID: CHILD,
      primaryKey: "seg_id",
      arguments: {},
      keyColumn: "flight_id",
      keySides: undefined,
      keyComponents: { problem: { shape: "term", reads: [] } },
      baseKey: "id",
      condition: { joins: new Set(["segments"]), nested: false },
      fields: [],
      ...over,
   };
}

const leaf = (
   aggregate: "sum" | "count" | "min" | "max" | "distinct",
   expr: unknown,
) => ({
   column: "x__partial",
   leaf: { aggregate, expr, reads: [], joinPath: [] },
});
const method = (col: string, fn: string) => ({
   kind: "method",
   path: [col],
   fn,
   args: [],
});

function plan(over: Partial<RollupVariantPlan> = {}): RollupVariantPlan {
   return {
      variant: true,
      baseSourceName: "segments",
      baseDeclaredName: "segments",
      baseSourceID: CHILD,
      rollupSourceName: "segments__rollup__flight_id__00000000",
      grainDimensions: ["flight_id"],
      measures: [],
      rollupMeasures: [
         {
            name: "seg_miles",
            partials: [leaf("sum", method("miles", "sum"))],
            merged: { kind: "number", text: "0" },
            fanOutDimensions: [],
         },
         {
            name: "seg_count",
            partials: [
               leaf("count", { kind: "call", name: "count", args: [] }),
            ],
            merged: { kind: "number", text: "0" },
            fanOutDimensions: [],
         },
         {
            name: "padded",
            partials: [
               leaf("sum", {
                  kind: "call",
                  name: "sum",
                  args: [
                     {
                        kind: "binary",
                        op: "+",
                        left: { kind: "path", path: ["miles"] },
                        right: { kind: "number", text: "1" },
                     },
                  ],
               }),
            ],
            merged: { kind: "number", text: "0" },
            fanOutDimensions: [],
         },
         {
            name: "p_miles",
            partials: [
               leaf("sum", {
                  kind: "filtered",
                  expr: method("miles", "sum"),
                  where: [],
               }),
            ],
            merged: { kind: "number", text: "0" },
            fanOutDimensions: [],
         },
      ],
      fanOutDimensions: [],
      baseGated: false,
      ...over,
   } as RollupVariantPlan;
}

describe("joinRollupBranches", () => {
   const legsOf = (j: SourceJoin, p = plan(), filters = new Set<string>()) =>
      joinRollupBranches([j], new Map([[CHILD, [p]]]), filters, "id");

   it("offers a join keyed on one field each side, join_one at the key alone", () => {
      const [only] = legsOf(join());
      expect(only?.refusal).toBeUndefined();
      expect(only?.branch.relationship).toBe("one");
      const [finer] = legsOf(
         join(),
         plan({ grainDimensions: ["flight_id", "kind"] }),
      );
      expect(finer?.branch.relationship).toBe("many");
   });

   it("offers nothing for a join defined in place, a join_cross, or a source without rollups", () => {
      expect(legsOf(join({ sourceID: undefined }))).toEqual([]);
      expect(legsOf(join({ relationship: "cross" }))).toEqual([]);
      expect(joinRollupBranches([join()], new Map(), new Set(), "id")).toEqual(
         [],
      );
   });

   it("refuses, with reasons, what the rollup's rows cannot stand in for", () => {
      const code = (j: SourceJoin, p?: RollupVariantPlan, f?: Set<string>) =>
         legsOf(j, p, f)[0]?.refusal?.code;
      expect(code(join(), plan({ baseGated: true }))).toBe(
         "rollup_row_level_gate",
      );
      expect(code(join({ keyColumn: undefined }))).toBe(
         "rollup_count_semantics",
      );
      expect(code(join({ baseKey: undefined }))).toBe("rollup_count_semantics");
      expect(
         code(
            join({
               condition: { joins: new Set(["segments", "x"]), nested: false },
            }),
         ),
      ).toBe("rollup_count_semantics");
      expect(code(join(), plan({ grainDimensions: ["kind"] }))).toBe(
         "rollup_grain_too_coarse",
      );
      expect(code(join(), plan(), new Set(["segments"]))).toBe(
         "rollup_count_semantics",
      );
      // A join key reached through the joined source's own join_many.
      expect(code(join(), plan({ fanOutDimensions: ["flight_id"] }))).toBe(
         "rollup_grain_too_coarse",
      );
   });

   it("refuses a join invoking its source with arguments other than its defaults (#2160's rule)", () => {
      const lit = (literal: string) => ({
         value: { node: "stringLiteral", literal },
      });
      const declared = { parameters: { k: lit("p") } };
      const refusal = (j: SourceJoin, declaration: unknown) =>
         joinRollupBranches(
            [j],
            new Map([[CHILD, [plan()]]]),
            new Set(),
            "id",
            () => declaration,
         )[0]?.refusal;
      // The defaults, written out or filled in by the compiler.
      expect(refusal(join({ arguments: { k: lit("p") } }), declared)).toBe(
         undefined,
      );
      const bound = refusal(join({ arguments: { k: lit("q") } }), declared);
      expect(bound?.code).toBe("rollup_count_semantics");
      expect(bound?.callerDetail).toBe(
         "`segments` joins `segments` with arguments (`k`), and the rollup " +
            "of `segments` was built over it as declared, at its default " +
            "arguments, so its rows are not the rows the join reads; the join " +
            "answers live. Remove the arguments to read the join from its rollup",
      );
      // Fail closed: a declaration that cannot be read.
      expect(
         refusal(join({ arguments: { k: lit("p") } }), undefined)?.code,
      ).toBe("rollup_count_semantics");
      // A join whose compiled field records no `arguments` at all (a source
      // with no parameters), or an empty record: nothing bound.
      const { arguments: _none, ...bare } = join();
      expect(refusal(bare as SourceJoin, undefined)).toBeUndefined();
      expect(refusal(join({ arguments: {} }), declared)).toBeUndefined();
   });

   it("refuses a join whose key sides may not compare in one type (#2160's rule)", () => {
      const sides = (
         joined: KeyType | undefined,
         joining: KeyType | undefined,
      ): SourceJoin["keySides"] => ({
         joined,
         joining: { label: { field: "id" }, type: joining },
      });
      const detail = (keySides: SourceJoin["keySides"]) =>
         legsOf(join({ keySides }))[0]?.refusal;
      const bigint = { type: "number", numberType: "bigint" };
      const double = { type: "number", numberType: "float" };
      expect(detail(sides(bigint, bigint))).toBeUndefined();
      // An integer against a bigint widens exactly.
      expect(
         detail(sides(bigint, { type: "number", numberType: "integer" })),
      ).toBeUndefined();
      const across = detail(sides(double, bigint));
      expect(across?.code).toBe("rollup_count_semantics");
      expect(across?.callerDetail).toBe(
         "`segments` compares `segments.flight_id` (number, float or decimal) " +
            "to `id` (number, bigint), so the warehouse converts one to the " +
            "other's type before comparing, and a row of its rollup, grouped " +
            "in its key's own type, can meet source rows the join does not; " +
            "the join answers live. Join on fields of exactly one type, such " +
            "as a dimension that casts one side to the other's type, to read " +
            "the join from its rollup",
      );
      expect(detail(sides(bigint, { type: "number" }))?.callerDetail).toContain(
         "to `id` (number, of a width the model does not record), so its rollup cannot be shown to meet the rows the join does;",
      );
      expect(
         detail(sides({ type: "sql native", rawType: "UUID" }, undefined))
            ?.callerDetail,
      ).toBe(
         "`segments` is keyed on `segments.flight_id` (sql native, UUID), " +
            "which is not a string, number, boolean, date, timestamp or " +
            "timestamptz, the types a rollup's key is proven for, so the join " +
            "answers live. Key it on a column of one of those types to read " +
            "the join from its rollup",
      );
   });

   it("leaves a fan-out dimension or a join-level measure to the per-query check (row 27)", () => {
      const [fanned] = legsOf(
         join(),
         plan({
            grainDimensions: ["flight_id", "line_kind"],
            fanOutDimensions: ["line_kind"],
         }),
      );
      expect(fanned?.refusal).toBeUndefined();
      const p = plan({ grainDimensions: ["flight_id", "kind"] });
      p.rollupMeasures[0]!.fanOutDimensions = ["flight_id"];
      expect(legsOf(join(), p)[0]?.refusal).toBeUndefined();
   });

   it("refuses a join read as a join_many keyed on a field the query source does not keep unique", () => {
      const fine = plan({ grainDimensions: ["flight_id", "kind"] });
      const keyed = (j: SourceJoin, p: RollupVariantPlan, pk?: string) =>
         joinRollupBranches([j], new Map([[CHILD, [p]]]), new Set(), pk)[0]
            ?.refusal;
      // A declared join_many keyed on the query source's primary key.
      expect(keyed(join(), plan(), "id")).toBeUndefined();
      expect(keyed(join(), fine, "id")).toBeUndefined();
      // A declared join_many from a source without one, or keyed elsewhere.
      expect(keyed(join(), plan(), undefined)?.code).toBe(
         "rollup_count_semantics",
      );
      expect(keyed(join(), plan(), "seg_id")?.callerDetail).toContain(
         "not the query source's primary key",
      );
      // A declared join_one at its key: many parents to one key is a join_one.
      const one = join({ relationship: "one" });
      expect(keyed(one, plan(), undefined)).toBeUndefined();
      // A declared join_one re-pointed as a join_many at a finer grain.
      expect(keyed(one, fine, undefined)?.code).toBe("rollup_count_semantics");
      expect(keyed(one, fine, "id")).toBeUndefined();
   });

   it("refuses a join another join's condition reads", () => {
      const other = join({
         name: "branches",
         sourceID: "branches@file:///p/m.malloy",
         condition: { joins: new Set(["branches", "segments"]), nested: false },
      });
      const branches = joinRollupBranches(
         [join(), other],
         new Map([[CHILD, [plan()]]]),
         new Set(),
         "id",
      );
      expect(branches[0]?.refusal?.code).toBe("rollup_count_semantics");
   });
});

describe("parentKeyProblem", () => {
   const branchOf = (
      relationship: "one" | "many",
      declared: "one" | "many",
   ) => ({
      join: join({ relationship: declared }) as never,
      plan: plan(),
      relationship,
   });

   it("serves a join read as a join_many only over a key known unique and never NULL", () => {
      for (const branch of [
         branchOf("one", "many"),
         branchOf("many", "many"),
         branchOf("many", "one"),
      ]) {
         expect(parentKeyProblem(branch, "unique")).toBeUndefined();
         expect(parentKeyProblem(branch, "repeated")).toContain(
            "more than once or NULL",
         );
         expect(parentKeyProblem(branch, "unknown")).toContain(
            "was not checked",
         );
      }
   });

   it("asks nothing of a join_one read at its key", () => {
      expect(
         parentKeyProblem(branchOf("one", "one"), "unknown"),
      ).toBeUndefined();
   });
});

describe("unmatchedRowProblem", () => {
   const isColumn = (p: readonly string[]) =>
      p.length === 1 && p[0] === "miles";
   const many = joinRollupBranches(
      [join()],
      new Map([[CHILD, [plan()]]]),
      new Set(),
      "id",
   )[0]!.branch;
   const one = joinRollupBranches(
      [join({ relationship: "one" })],
      new Map([[CHILD, [plan()]]]),
      new Set(),
      "id",
   )[0]!.branch;

   const noJoin = () => false;

   it("serves the joined source's own counts and sums, whatever their operand (malloydata/malloy#3208)", () => {
      for (const branch of [many, one]) {
         for (const m of ["seg_miles", "seg_count", "padded", "p_miles"]) {
            expect(
               unmatchedRowProblem(branch, new Set([m]), isColumn, noJoin),
            ).toBeUndefined();
         }
      }
   });

   const withPartials = (
      partials: ReturnType<typeof leaf>[],
   ): Parameters<typeof unmatchedRowProblem>[0] => {
      const p = plan();
      p.rollupMeasures[0]!.partials =
         partials as RollupVariantPlan["rollupMeasures"][number]["partials"];
      return joinRollupBranches(
         [join()],
         new Map([[CHILD, [p]]]),
         new Set(),
         "id",
      )[0]!.branch;
   };
   const read = new Set(["seg_miles"]);

   it("declines a distinct count, which a rollup answers only on its own source", () => {
      const distinct = withPartials([
         leaf("distinct", {
            kind: "call",
            name: "count",
            args: [{ kind: "path", path: ["miles"] }],
         }),
      ]);
      expect(unmatchedRowProblem(distinct, read, isColumn, noJoin)).toBe(
         "`segments.seg_miles` is a distinct count, which a rollup answers only on its own source, not through a join",
      );
   });

   it("declines a min or max of a value that is not NULL on an unmatched parent", () => {
      const constant = withPartials([
         leaf("max", {
            kind: "call",
            name: "max",
            args: [{ kind: "number", text: "1" }],
         }),
      ]);
      expect(unmatchedRowProblem(constant, read, isColumn, noJoin)).toContain(
         "max of a value that is not NULL",
      );
      const column = withPartials([leaf("min", method("miles", "min"))]);
      expect(
         unmatchedRowProblem(column, read, isColumn, noJoin),
      ).toBeUndefined();
      // Only what the query reads is held to it.
      expect(
         unmatchedRowProblem(
            constant,
            new Set(["seg_count"]),
            isColumn,
            noJoin,
         ),
      ).toBeUndefined();
   });

   it("reads a column of the joined source's own keyed join as NULL on an unmatched parent", () => {
      const branch = withPartials([
         leaf("max", {
            kind: "method",
            path: ["kinds", "weight"],
            fn: "max",
            args: [],
         }),
      ]);
      const seen: (readonly string[])[] = [];
      const yes = (path: readonly string[]) => (seen.push(path), true);
      expect(unmatchedRowProblem(branch, read, yes, noJoin)).toBeUndefined();
      expect(seen).toEqual([["kinds", "weight"]]);
      expect(unmatchedRowProblem(branch, read, () => false, noJoin)).toContain(
         "not NULL",
      );
   });

   it("declines a sum or count at a join of the joined source that can match an unmatched parent's row", () => {
      const at = (aggregate: "sum" | "count") => {
         const l = leaf(aggregate, {
            kind: "method",
            path: aggregate === "sum" ? ["kinds", "weight"] : ["kinds"],
            fn: aggregate,
            args: [],
         });
         l.leaf.joinPath = ["kinds"] as never;
         return withPartials([l]);
      };
      for (const aggregate of ["sum", "count"] as const) {
         expect(
            unmatchedRowProblem(at(aggregate), read, isColumn, noJoin),
         ).toContain("is not keyed on a column of `segments`");
         const asked: string[] = [];
         expect(
            unmatchedRowProblem(at(aggregate), read, isColumn, (j) => {
               asked.push(j);
               return true;
            }),
         ).toBeUndefined();
         expect(asked).toEqual(["kinds"]);
      }
   });
});

describe("checkJoinCoverage (row 27)", () => {
   type Field = QueryLevelFacts["fields"][number];
   const level = (
      fields: Partial<Field>[],
      over: Partial<QueryLevelFacts> = {},
   ): QueryLevelFacts => ({
      kind: "reduce",
      fields: fields.map((f) => ({
         name: f.name ?? "f",
         computesAggregate: false,
         ungrouped: false,
         isNest: false,
         ...f,
      })),
      fixedByWhere: new Set(),
      fixedPathsByWhere: [],
      havings: [],
      ...over,
   });
   const fanned = plan({
      grainDimensions: ["flight_id", "line_kind"],
      fanOutDimensions: ["line_kind"],
   });
   const branchOf = (p: RollupVariantPlan) =>
      joinRollupBranches([join()], new Map([[CHILD, [p]]]), new Set(), "id")[0]!
         .branch;
   const none = () => "none" as const;
   const miles = { name: "seg_miles", ref: ["segments", "seg_miles"] };
   const kind = { name: "line_kind", ref: ["segments", "line_kind"] };

   it("serves a fan-out dimension grouped or fixed, and declines it dropped (A6)", () => {
      const branch = branchOf(fanned);
      expect(
         checkJoinCoverage(branch, level([kind, miles]), none),
      ).toBeUndefined();
      expect(
         checkJoinCoverage(
            branch,
            level([miles], { fixedPathsByWhere: [["segments", "line_kind"]] }),
            none,
         ),
      ).toBeUndefined();
      expect(checkJoinCoverage(branch, level([miles]), none)?.code).toBe(
         "rollup_grain_too_coarse",
      );
      // Another join's field of the same name does not fix it.
      expect(
         checkJoinCoverage(
            branch,
            level([miles], { fixedPathsByWhere: [["crew", "line_kind"]] }),
            none,
         )?.code,
      ).toBe("rollup_grain_too_coarse");
   });

   it("reads a level that aggregates only the parent's own rows as aggregating nothing through the join", () => {
      const branch = branchOf(fanned);
      const count = { name: "flight_count", ref: ["flight_count"] };
      const nest = level([kind, miles]);
      expect(
         checkJoinCoverage(
            branch,
            level([count, { name: "k", isNest: true, nest }]),
            none,
         ),
      ).toBeUndefined();
      // A parent measure that reads the join is held to every requirement.
      expect(
         checkJoinCoverage(branch, level([count]), () => "aggregate")?.code,
      ).toBe("rollup_grain_too_coarse");
      // So is an expression the query writes over a joined measure.
      expect(
         checkJoinCoverage(
            branch,
            level([
               {
                  name: "m",
                  expressionType: "aggregate",
                  reads: [["segments", "seg_miles"]],
               },
            ]),
            none,
         )?.code,
      ).toBe("rollup_grain_too_coarse");
      // And a field whose reads were not recorded.
      expect(
         checkJoinCoverage(
            branch,
            level([{ name: "m", expressionType: "aggregate" }]),
            none,
         )?.code,
      ).toBe("rollup_grain_too_coarse");
   });

   it("carries a grouped or fixed dimension into nests, and checks each nest", () => {
      const branch = branchOf(fanned);
      expect(
         checkJoinCoverage(
            branch,
            level([kind, { name: "n", isNest: true, nest: level([miles]) }]),
            none,
         ),
      ).toBeUndefined();
      expect(
         checkJoinCoverage(
            branch,
            level([{ name: "n", isNest: true, nest: level([miles]) }]),
            none,
         )?.code,
      ).toBe("rollup_grain_too_coarse");
      expect(
         checkJoinCoverage(branch, level([{ name: "n", isNest: true }]), none)
            ?.code,
      ).toBe("rollup_count_semantics");
   });

   it("declines an ungrouped aggregate and holds a having: to every requirement", () => {
      const branch = branchOf(fanned);
      expect(
         checkJoinCoverage(
            branch,
            level([kind, { name: "t", ungrouped: true }]),
            none,
         )?.code,
      ).toBe("rollup_grain_too_coarse");
      expect(
         checkJoinCoverage(
            branch,
            level([], { havings: [{ computesAggregate: false }] }),
            none,
         )?.code,
      ).toBe("rollup_grain_too_coarse");
   });

   it("serves a join-level sum with its other grain dimensions fixed, the parent's key fixing the join's (A2)", () => {
      const p = plan({ grainDimensions: ["flight_id", "kind"] });
      p.rollupMeasures[0]!.fanOutDimensions = ["flight_id"];
      const branch = branchOf(p);
      expect(checkJoinCoverage(branch, level([miles]), none)?.code).toBe(
         "rollup_grain_too_coarse",
      );
      expect(
         checkJoinCoverage(
            branch,
            level([
               { name: "flight_id", ref: ["segments", "flight_id"] },
               miles,
            ]),
            none,
         ),
      ).toBeUndefined();
      expect(
         checkJoinCoverage(
            branch,
            level([{ name: "id", ref: ["id"] }, miles]),
            none,
         ),
      ).toBeUndefined();
      expect(
         checkJoinCoverage(
            branch,
            level([miles], { fixedPathsByWhere: [["id"]] }),
            none,
         ),
      ).toBeUndefined();
      // A measure with no fan-out of its own, beside it, asks nothing.
      expect(
         checkJoinCoverage(
            branch,
            level([{ name: "seg_count", ref: ["segments", "seg_count"] }]),
            none,
         ),
      ).toBeUndefined();
   });

   it("asks nothing of a rollup with no fan-out", () => {
      expect(
         checkJoinCoverage(branchOf(plan()), level([miles]), () => "aggregate"),
      ).toBeUndefined();
   });
});

describe("joinedKeyProblem", () => {
   const branchOf = (p: RollupVariantPlan = plan()) =>
      joinRollupBranches([join()], new Map([[CHILD, [p]]]), new Set(), "id")[0]!
         .branch;

   it("declines a count or sum of the joined source's own rows unless its key was checked unique and never NULL", () => {
      for (const m of ["seg_miles", "seg_count"]) {
         const read = new Set([m]);
         expect(
            joinedKeyProblem(branchOf(), read, "seg_id", "repeated"),
         ).toContain("more than once or NULL");
         expect(
            joinedKeyProblem(branchOf(), read, "seg_id", "unknown"),
         ).toContain("was not checked unique and never NULL");
         expect(
            joinedKeyProblem(branchOf(), read, "seg_id", "unique"),
         ).toBeUndefined();
      }
   });

   it("asks nothing of a join keyed on the joined source's primary key, or of one with none", () => {
      const read = new Set(["seg_miles"]);
      expect(
         joinedKeyProblem(branchOf(), read, "flight_id", "unknown"),
      ).toBeUndefined();
      expect(
         joinedKeyProblem(branchOf(), read, undefined, "unknown"),
      ).toBeUndefined();
   });

   it("asks nothing of a min, a max, or a partial taken at a join of the joined source", () => {
      const p = plan();
      p.rollupMeasures[0]!.partials = [
         leaf("max", method("miles", "max")),
         leaf("min", method("miles", "min")),
         {
            column: "q__partial",
            leaf: {
               aggregate: "sum",
               expr: method("qty", "sum"),
               reads: [],
               joinPath: ["lines"],
            },
         },
      ] as RollupVariantPlan["rollupMeasures"][number]["partials"];
      expect(
         joinedKeyProblem(
            branchOf(p),
            new Set(["seg_miles"]),
            "seg_id",
            "repeated",
         ),
      ).toBeUndefined();
   });
});

describe("wideIntegerKeyDetail", () => {
   const bigint = { type: "number", numberType: "bigint" };
   const keyed = (joining: KeyType) =>
      join({
         keySides: {
            joined: bigint,
            joining: { label: { field: "id" }, type: joining },
         },
      });
   const typed = (t: string | undefined) => () => t;

   it("reads the rollup of a bigint key its build stored as a narrower integer", () => {
      expect(
         wideIntegerKeyDetail(keyed(bigint), "duckdb", typed("BIGINT")),
      ).toBeUndefined();
   });

   it("answers live when the rollup's key is a 128-bit integer and the query's key type is not recorded, or its type is unknown", () => {
      expect(
         wideIntegerKeyDetail(keyed(bigint), "duckdb", typed("HUGEINT")),
      ).toBe(
         "the rollup's key `segments.flight_id` is a 128-bit integer " +
            "(HUGEINT), and the query's key type was not recorded by its " +
            "build, so their comparison can't be checked (DuckDB compares a " +
            "HUGEINT with a UHUGEINT as DOUBLE); the join answers live",
      );
      expect(
         wideIntegerKeyDetail(keyed(bigint), "duckdb", typed(undefined)),
      ).toMatch(/whose native type its rollup did not record/);
   });

   it("reads the rollup when the query's key is the same 128-bit integer, and answers a mixed pair live", () => {
      expect(
         wideIntegerKeyDetail(
            keyed(bigint),
            "duckdb",
            typed("HUGEINT"),
            "HUGEINT",
         ),
      ).toBeUndefined();
      expect(
         wideIntegerKeyDetail(
            keyed(bigint),
            "duckdb",
            typed("uhugeint"),
            "UHUGEINT",
         ),
      ).toBeUndefined();
      expect(
         wideIntegerKeyDetail(
            keyed(bigint),
            "duckdb",
            typed("HUGEINT"),
            "UHUGEINT",
         ),
      ).toBe(
         "the rollup's key `segments.flight_id` is a 128-bit integer " +
            "(HUGEINT) and the query's key is UHUGEINT, which DuckDB " +
            "compares as DOUBLE; the join answers live",
      );
      expect(
         wideIntegerKeyDetail(
            keyed(bigint),
            "duckdb",
            typed(undefined),
            "HUGEINT",
         ),
      ).toMatch(/whose native type its rollup did not record/);
   });

   it("answers live when the joined source records no dialect", () => {
      expect(
         wideIntegerKeyDetail(keyed(bigint), undefined, typed("BIGINT")),
      ).toMatch(/whose dialect is not recorded/);
   });

   it("needs nothing for an integer side, or on a dialect with no unsigned 128-bit integer", () => {
      const integer = { type: "number", numberType: "integer" };
      expect(
         wideIntegerKeyDetail(keyed(integer), "duckdb", typed("UHUGEINT")),
      ).toBeUndefined();
      expect(
         wideIntegerKeyDetail(keyed(bigint), "postgres", typed(undefined)),
      ).toBeUndefined();
   });
});
