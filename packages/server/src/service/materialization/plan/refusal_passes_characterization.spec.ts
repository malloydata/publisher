// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Characterization of the build plan's refusal passes over a chained
 * `storage=` `#@ persist` build (`finishBuildPlan`): the compared strings a
 * chained build reads (`chainedStringReads`), judged against its upstream's
 * bound contract (`refuseUncomparableStrings`, gated on the persist edges and
 * the build-SQL probe `buildReadsTable`), and a downstream of a refused
 * upstream (`refuseOverMissingUpstreams`, to a fixpoint). None of these is
 * exported, so each row plans a package and reads what the plan kept, the
 * edges it recorded, and every refusal's reason and message, as they are
 * today.
 *
 * The rows include the shapes recent fixes touched: a value a downstream
 * names after another column of its upstream's table (judged by the name the
 * table holds it under), a persisted source joined in by a stage's SQL
 * source (the edge recorded, and the join the build prunes refusing
 * nothing), and the plan's edges beside what its refusals decide.
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { parseContract } from "../domain/column_contract";
import { derivePackagePlan } from "./build_plan";

const packages = planPackages();

const RAW = `##! experimental { persistence }
source: raw is duckdb.sql("""
  select * from (values ('a', 'x', 1.5), ('b', 'y', 2.5)) as t(cat, region, amt)
""")

#@ persist storage="lake"
source: a is raw -> { select: cat, region, amt }
`;

const B = `${RAW}
#@ persist storage="lake"
source: b is a -> { group_by: cat; aggregate: total is amt.sum() }
`;

/** `b` groups `a`'s `cat` under the name of `a`'s other column, `region`. */
const ALIAS = `${RAW}
#@ persist storage="lake"
source: b is a -> { group_by: region is cat; aggregate: total is amt.sum() }
`;

const CHAIN = `${B}
#@ persist storage="lake"
source: c is b -> { group_by: cat }
`;

/** A stored upstream joined in by a SQL source a `->` stage reads. */
const CRM = (placement: string) => `##! experimental { persistence }
source: crm_raw is duckdb.sql("""
  select * from (values ('a', 'east', 1.5)) as t(category, region, amount)
""")

#@ persist ${placement}
source: crm_current is crm_raw -> {
  group_by: category, region
  aggregate: amt is amount.sum()
}

source: d_raw is duckdb.sql("""
  select * from (values ('a', 'east', 3.0)) as t(category, region, amount)
""") extend {
  join_one: cur is crm_current on category = cur.category and region = cur.region
}
`;
const STAGE_USES_JOIN = `
source: d11_incl is d_raw -> {
  group_by: category, region, cur_amt is cur.amt
  aggregate: amt is amount.sum()
}
`;
const STAGE_PRUNES_JOIN = `
source: d11_incl is d_raw -> {
  group_by: category, region
  aggregate: amt is amount.sum()
}
`;
const DEALS = (placement: string) => `
#@ persist ${placement}
source: deals11 is d11_incl extend { where: amt > 0 }
`;

/** A contract for `a`'s table, each named column compared as given. */
function contractOf(compare: Record<string, "exact" | "equality" | "none">) {
   return parseContract({
      v: 1,
      dialect: "duckdb",
      columns: Object.entries(compare).map(([name, c]) => ({
         name,
         nativeType: name === "amt" ? "DOUBLE" : "VARCHAR",
         collation: "binary",
         compare: c,
         gateExact: true,
      })),
   })!;
}

const NOT_BUILT = (name: string) =>
   `#@ persist source "${name}" is not built, so it is answered live: `;
const NEVER_RAW =
   "a downstream is never built by recomputing its upstreams from raw, and ";
const BYTE_EXACT = "its storage= destination compares strings byte-exact: ";
const unlikeLive = (column: string) =>
   `it groups or compares '${column}', which the table of its upstream 'a' ` +
   `records as compared unlike byte order (a case-insensitive or unknown ` +
   `collation), so the destination would hold other groups or rows than ` +
   `live computes; compare it as bytes in DuckDB (no default_collation on ` +
   `the instance and no COLLATE in any table, view or macro it holds, 'a''s ` +
   `build included) and rebuild 'a', or ` +
   `drop storage= here and on the upstreams it reads so the chain builds in ` +
   `the warehouse.`;

interface Row {
   label: string;
   model: string;
   /** `a`'s bound contract, when the package binds `a`'s table. */
   bound?: Record<string, "exact" | "equality" | "none">;
   planned: string[];
   edges: Record<string, string[]>;
   refused: { name: string; reason: string; message: string }[];
}

const ROWS: Row[] = [
   {
      label: "a chained build over an unbound upstream is planned (judged at build)",
      model: B,
      planned: ["a", "b"],
      edges: { a: [], b: ["a"] },
      refused: [],
   },
   {
      label: "a chained build whose strings its upstream compares exactly is planned",
      model: B,
      bound: { cat: "exact", region: "exact", amt: "exact" },
      planned: ["a", "b"],
      edges: { a: [], b: ["a"] },
      refused: [],
   },
   {
      label: "a chained build grouping a string its upstream compares unlike live is refused",
      model: B,
      bound: { cat: "none", region: "exact", amt: "exact" },
      planned: ["a"],
      edges: { a: [] },
      refused: [
         {
            name: "b",
            reason: "upstream_table_unusable",
            message: `${NOT_BUILT("b")}${NEVER_RAW}${BYTE_EXACT}${unlikeLive("cat")}`,
         },
      ],
   },
   {
      label: "an alias named after another stored column is judged by the column it reads (exact)",
      model: ALIAS,
      bound: { cat: "exact", region: "none", amt: "exact" },
      planned: ["a", "b"],
      edges: { a: [], b: ["a"] },
      refused: [],
   },
   {
      // Judged by `cat`, the name `a`'s table holds the value under; the
      // message names the value by its downstream name, `region`.
      label: "an alias named after another stored column is judged by the column it reads (unlike live)",
      model: ALIAS,
      bound: { cat: "none", region: "exact", amt: "exact" },
      planned: ["a"],
      edges: { a: [] },
      refused: [
         {
            name: "b",
            reason: "upstream_table_unusable",
            message: `${NOT_BUILT("b")}${NEVER_RAW}${BYTE_EXACT}${unlikeLive("region")}`,
         },
      ],
   },
   {
      label: "a downstream of a refused chained build is refused in turn",
      model: CHAIN,
      bound: { cat: "none", region: "exact", amt: "exact" },
      planned: ["a"],
      edges: { a: [] },
      refused: [
         {
            name: "b",
            reason: "upstream_table_unusable",
            message: `${NOT_BUILT("b")}${NEVER_RAW}${BYTE_EXACT}${unlikeLive("cat")}`,
         },
         {
            name: "c",
            reason: "upstream_table_unusable",
            message:
               `${NOT_BUILT("c")}its upstream 'b' declares a persisted table, ` +
               "but it is refused (upstream_table_unusable), and a downstream " +
               "is never built by recomputing its upstream from raw.",
         },
      ],
   },
   {
      label: "a storage= stage that reads a stored join through a SQL source is refused: it reads the warehouse",
      model: `${CRM('storage="lake"')}${STAGE_USES_JOIN}${DEALS('storage="lake"')}`,
      planned: ["crm_current"],
      edges: { crm_current: [] },
      refused: [
         {
            name: "deals11",
            reason: "upstream_table_unusable",
            message:
               `${NOT_BUILT("deals11")}${NEVER_RAW}it reads 'd_raw' from the ` +
               `warehouse through 'd11_incl', which nothing stores in its ` +
               `storage= destination, so no stored table can stand in for ` +
               `it; materialize 'd_raw' in the same storage= destination, or ` +
               `drop storage= here and on the upstreams it reads so the chain ` +
               `builds in the warehouse.`,
         },
      ],
   },
   {
      // The edge is structural: it is recorded though the build prunes the
      // join, and the build-SQL probe, which the refusal asks, finds no read.
      label: "a storage= stage whose join to a stored source the build prunes keeps the edge and refuses nothing",
      model: `${CRM('storage="lake"')}${STAGE_PRUNES_JOIN}${DEALS('storage="lake"')}`,
      planned: ["crm_current", "deals11"],
      edges: { crm_current: [], deals11: ["crm_current"] },
      refused: [],
   },
   {
      label: "a database stage that reads a stored join through a SQL source keeps its edge and is planned",
      model: `${CRM('name="rp_crm"')}${STAGE_USES_JOIN}${DEALS('name="rp_deals"')}`,
      planned: ["crm_current", "deals11"],
      edges: { crm_current: [], deals11: ["crm_current"] },
      refused: [],
   },
];

describe("the build plan's refusal passes over chained builds", () => {
   for (const row of ROWS) {
      it(row.label, async () => {
         const bound = row.bound;
         const { c } = await packages.plan(
            { "m.malloy": row.model },
            bound
               ? {
                    boundStorageContract: (id: string) =>
                       id.startsWith("a@") ? contractOf(bound) : undefined,
                 }
               : {},
         );
         const plan = derivePackagePlan(c, null).plan!;
         const nameOf = (id: string) =>
            c.tables[id]?.source.name ?? id.slice(0, id.indexOf("@"));
         const edges: Record<string, string[]> = {};
         for (const build of c.builds) {
            for (const [id, reads] of Object.entries(build.dependsOn)) {
               edges[nameOf(id)] = reads.map(nameOf).sort();
            }
         }
         expect(Object.values(c.tables).map((t) => t.source.name)).toEqual(
            row.planned,
         );
         expect(edges).toEqual(row.edges);
         expect(
            Object.values(plan.refusedSources ?? {}).map((r) => ({
               name: r.name,
               reason: r.reason as string,
               message: r.message,
            })),
         ).toEqual(row.refused);
      });
   }
});
