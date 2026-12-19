// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// R-13: a table read by a source's build that has no reading (a failed read,
// such as `catalog_query_failed`) refuses that source alone as
// `upstream_unread`, rather than addressing it by an unknown schema; a table
// the dialect gives no catalog to read (`unparseable`) is a stable fold and
// refuses nothing.

import { afterEach, describe, expect, it } from "bun:test";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import { sourcesIn } from "../../../test_helpers/materialization_test_fixtures";
import {
   type UpstreamSchemaReading,
   type UpstreamTable,
   upstreamTableKey,
} from "../domain/upstream_schemas";
import { plannedAddressOf } from "./addressing";
import { derivePackagePlan, heldMessage } from "./build_plan";
import { compilePackageBuildPlan } from "./build_plan_compile";

const MODEL = `##! experimental.persistence
source: t is duckdb.table('t')

#(materialize) name="by_cat"
source: by_cat is t -> { group_by: cat; aggregate: s is amt.sum() }

#(materialize) name="plain"
source: plain is duckdb.sql("SELECT 1 AS one") -> { group_by: one }
`;

const packages = tempBuildPlanPackages();
afterEach(() => packages.cleanup());

/** The compiled plan, with every table the plan reads read as `reading`. */
async function planWith(reading: UpstreamSchemaReading) {
   const pkg = await packages.create(MODEL, {
      readUpstreamSchemas: async (tables: UpstreamTable[]) =>
         Object.fromEntries(tables.map((t) => [upstreamTableKey(t), reading])),
   });
   const duckdb = await pkg.getMalloyConnection("duckdb");
   await duckdb.runSQL(
      "CREATE OR REPLACE TABLE t AS SELECT 'a' AS cat, 1 AS amt",
   );
   return compilePackageBuildPlan(pkg);
}

const names = (plan: Awaited<ReturnType<typeof planWith>>) =>
   Object.values(sourcesIn(plan))
      .map((s) => s.name)
      .sort();

describe("R-13: a source whose upstream table has no reading", () => {
   it("is refused alone as upstream_unread, its warning naming the table", async () => {
      const plan = await planWith({ unread: "catalog_query_failed" });
      expect(names(plan)).toEqual(["plain"]);
      const refusals = (plan.annotationFindings ?? []).filter(
         (f) => f.refused?.reason === "upstream_unread",
      );
      expect(refusals.map((f) => [f.code, f.subject])).toEqual([
         ["materialize-not-built", "by_cat"],
      ]);
      expect(refusals[0].message).toContain('"t" on connection "duckdb"');
   });

   it("F-61: names the catalog read's error in its refusal", async () => {
      const detail =
         "SQL access control error: Insufficient privileges to operate on schema 'ANALYTICS'";
      const plan = await planWith({ unread: "catalog_query_failed", detail });
      const [refusal] = (plan.annotationFindings ?? []).filter(
         (f) => f.refused?.reason === "upstream_unread",
      );
      expect(refusal.message).toContain(`("t": ${detail})`);
   });

   it("F-61: redacts credentials and storage URLs from the catalog error it names", async () => {
      const plan = await planWith({
         unread: "catalog_query_failed",
         detail:
            "postgres://admin:hunter2pg@h/db; password=hunter2kw; gs://bucket/org/x?token=tokzzz",
      });
      const [refusal] = (plan.annotationFindings ?? []).filter(
         (f) => f.refused?.reason === "upstream_unread",
      );
      for (const leak of ["hunter2pg", "hunter2kw", "tokzzz", "gs://bucket"]) {
         expect(refusal.message).not.toContain(leak);
      }
   });

   for (const unread of ["unparseable", "not_found", "ambiguous"] as const)
      it(`is planned, at a stable address, for a ${unread} reading of what the catalog holds`, async () => {
         const first = await planWith({ unread });
         const second = await planWith({ unread });
         expect(names(first)).toEqual(["by_cat", "plain"]);
         const addressOf = (plan: typeof first) => {
            const source = Object.values(sourcesIn(plan)).find(
               (s) => s.name === "by_cat",
            )!;
            return plannedAddressOf(plan, source.sourceID, source);
         };
         expect(addressOf(first)).toBe(addressOf(second));
      });
});

describe("a source whose upstream read this server's session broker turned away", () => {
   // A full metadata lane (sessions/lanes.ts) refuses the catalog read with
   // ConnectionPoolExhaustedError; the read is marked brokerRefused
   // (upstream_schema_read.ts). It says nothing of the table, so the check
   // is incomplete: never an upstream_unread refusal a host records.
   const refused: UpstreamSchemaReading = {
      unread: "catalog_query_failed",
      brokerRefused: true,
   };

   it("is left out unrefused, as upstream_check_incomplete, for a re-check to plan", async () => {
      const plan = await planWith(refused);
      expect(names(plan)).toEqual(["plain"]);
      expect(
         (plan.annotationFindings ?? []).filter((f) => f.refused !== undefined),
      ).toEqual([]);
      expect(
         (plan.omittedSources ?? []).map((o) =>
            "sourceID" in o ? [o.sourceID.split("@")[0], o.reason] : [],
         ),
      ).toEqual([["by_cat", "upstream_check_incomplete"]]);
   });

   it("leaves a downstream of it out the same way, never refused", async () => {
      const pkg = await packages.create(
         `##! experimental.persistence
source: t is duckdb.table('t')

#(materialize) name="by_cat"
source: by_cat is t -> { group_by: cat; aggregate: s is amt.sum() }

#(materialize) name="top"
source: top is by_cat -> { group_by: cat; aggregate: n is count() }
`,
         {
            readUpstreamSchemas: async (tables: UpstreamTable[]) =>
               Object.fromEntries(
                  tables.map((t) => [upstreamTableKey(t), refused]),
               ),
         },
      );
      const duckdb = await pkg.getMalloyConnection("duckdb");
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE t AS SELECT 'a' AS cat, 1 AS amt",
      );
      const plan = await compilePackageBuildPlan(pkg);
      expect(names(plan)).toEqual([]);
      expect(
         (plan.annotationFindings ?? []).filter((f) => f.refused !== undefined),
      ).toEqual([]);
      expect(
         (plan.omittedSources ?? [])
            .map((o) => ("sourceID" in o ? o.sourceID.split("@")[0] : ""))
            .sort(),
      ).toEqual(["by_cat", "top"]);
   });
});

describe("a stored source over an extract's table, with no reading of it", () => {
   it("says it is answered from the extract, never live, and never built: no reload plans it", async () => {
      const pkg = await packages.create(
         `##! experimental.persistence
#(materialize) name="over_extract"
source: over_extract is duckdb.table('orders__xaaaaaaaaaaaaaaaa') -> { group_by: cat }
`,
         {
            readUpstreamSchemas: async (tables: UpstreamTable[]) =>
               Object.fromEntries(
                  tables.map((t) => [
                     upstreamTableKey(t),
                     {
                        unread: "catalog_query_failed",
                     } as UpstreamSchemaReading,
                  ]),
               ),
         },
      );
      const duckdb = await pkg.getMalloyConnection("duckdb");
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE orders__xaaaaaaaaaaaaaaaa AS SELECT 'a' AS cat",
      );
      const plan = await compilePackageBuildPlan(pkg);
      const [refusal] = (plan.annotationFindings ?? []).filter(
         (f) => f.refused?.reason === "upstream_unread",
      );
      // Said in full: what answers it (never live), and that no reload
      // plans it, since its address is never a table.
      expect(refusal.message).toBe(
         `#(materialize) on source "over_extract" is not built, so it is answered from the extract it reads (never from the extract's origin), and fails until that extract is built: its build reads "orders__xaaaaaaaaaaaaaaaa" on connection "duckdb", an extract's address, which no build writes (a reader reads the extract's bound generation), so its table is never built: read it without storing it, or store over the extract query's own source.`,
      );
   });
});

describe("a refuse-declared source whose upstream has no reading", () => {
   /** Its refusal, each of `unread` failing its catalog read and every other table read. */
   const refusedOf = async (
      from: string,
      tables: string[],
      unread: string[],
   ) => {
      const pkg = await packages.create(
         `##! experimental.persistence
#(materialize) name="r" freshness.window="1d" freshness.fallback="refuse"
source: r is ${from}
`,
         {
            readUpstreamSchemas: async (read: UpstreamTable[]) =>
               Object.fromEntries(
                  read.map((t) => [
                     upstreamTableKey(t),
                     (unread.includes(t.table)
                        ? { unread: "catalog_query_failed" }
                        : {
                             columns: [{ name: "cat", type: "VARCHAR" }],
                          }) as UpstreamSchemaReading,
                  ]),
               ),
         },
      );
      const duckdb = await pkg.getMalloyConnection("duckdb");
      for (const table of tables) {
         await duckdb.runSQL(
            `CREATE OR REPLACE TABLE ${table} AS SELECT 'a' AS cat`,
         );
      }
      const compiled = await compilePackageBuildPlan(pkg);
      const [refused] = Object.values(
         derivePackagePlan(compiled, null).plan!.refusedSources ?? {},
      );
      return refused;
   };
   const X = "orders__xaaaaaaaaaaaaaaaa";

   it("is held never live until a read addresses it", async () => {
      const refused = await refusedOf(
         "duckdb.table('t') -> { group_by: cat }",
         ["t"],
         ["t"],
      );
      expect(refused).toMatchObject({
         reason: "upstream_unread",
         neverLive: true,
      });
      expect(refused.message).toContain(
         "so queries on it are refused until a plan addresses it",
      );
      expect(refused.message).not.toContain(" live:");
   });

   it("is not held when the unread table is an extract's address, which no read resolves", async () => {
      const refused = await refusedOf(
         `duckdb.table('${X}') -> { group_by: cat }`,
         [X],
         [X],
      );
      expect(refused.reason).toBe("upstream_unread");
      expect(refused.message).toContain("an extract's address");
      expect(refused.neverLive).toBeUndefined();
      expect(refused.freshness).toBeUndefined();
   });

   it("is held when an extract-named table was read and another is unread", async () => {
      const refused = await refusedOf(
         `duckdb.table('t') extend { join_one: x is duckdb.table('${X}') on cat = x.cat } -> { group_by: cat; aggregate: n is x.count() }`,
         ["t", X],
         ["t"],
      );
      expect(refused.reason).toBe("upstream_unread");
      expect(refused.message).not.toContain("an extract's address");
      expect(refused.neverLive).toBe(true);
   });
});

describe("a held refusal's message", () => {
   for (const clause of [
      "so the source is served live",
      "so the view is served live",
      "so the query is answered live",
      "so it is served live",
      "so it is answered live",
      "so its measures are answered live",
   ]) {
      it(`says it is refused in place of "${clause}"`, () => {
         const held = heldMessage(`X is not built, ${clause}: why.`);
         expect(held).toBe(
            "X is not built, so queries on it are refused until a plan addresses it (its freshness.fallback is refuse): why.",
         );
      });
   }
});
