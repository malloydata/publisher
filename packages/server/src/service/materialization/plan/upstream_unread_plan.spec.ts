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
import { heldMessage } from "../domain/never_live";
import { derivePackagePlan } from "./build_plan";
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

   it("is refused the same way where nobody read the table, but for a file of the package", async () => {
      for (const [isFile, isOld] of [
         [false, false],
         [false, true],
         [true, false],
      ]) {
         const pkg = await packages.create(MODEL, {
            readUpstreamSchemas: async () => ({}),
         });
         const duckdb = await pkg.getMalloyConnection("duckdb");
         await duckdb.runSQL(
            "CREATE OR REPLACE TABLE t AS SELECT 'a' AS cat, 1 AS amt",
         );
         const packageFiles = async () => (isFile ? [{ path: "t" }] : []);
         const plan = await compilePackageBuildPlan({
            ...pkg,
            storedAddressPort: async (models) => ({
               ...(await pkg.storedAddressPort!(models))!,
               packageFiles,
               // Also for a version published before 0.31.0.
               ...(isOld ? { keepsUntyped: true as const } : {}),
            }),
         });
         expect(names(plan)).toEqual(isFile ? ["by_cat", "plain"] : ["plain"]);
         expect(
            (plan.annotationFindings ?? []).flatMap((f) =>
               f.refused ? [[f.code, f.subject, f.refused.reason]] : [],
            ),
         ).toEqual(
            isFile
               ? []
               : [["materialize-not-built", "by_cat", "upstream_unread"]],
         );
      }
   });

   describe("a source that joins a table to a SQL text, or holds a SQL expression", () => {
      const MIXED = `##! experimental { persistence sql_functions }
source: s is duckdb.sql("""SELECT 'a' AS cat, 1 AS one""")
source: t is duckdb.table('t')
#(materialize) name="joined"
source: joined is s extend { join_one: j is t on cat = j.cat } -> { group_by: cat, amt is j.amt }
#(materialize) name="expression"
source: expression is t -> { group_by: cat, x is sql_number("amt + 1") }
`;
      /** What is asked for and what is built, where `amt` reads as `amt`, or no read answers. */
      const planOf = async (isOld: boolean, amt?: string) => {
         const asked: string[] = [];
         const pkg = await packages.create(MIXED, {
            readUpstreamSchemas: async (tables: UpstreamTable[]) => {
               asked.push(...tables.map((t) => t.table));
               return Object.fromEntries(
                  tables.map((t) => [
                     upstreamTableKey(t),
                     amt === undefined
                        ? { unread: "catalog_query_failed" }
                        : {
                             columns: [
                                { name: "cat", nativeType: "VARCHAR" },
                                { name: "amt", nativeType: amt },
                             ],
                          },
                  ]),
               );
            },
         });
         const duckdb = await pkg.getMalloyConnection("duckdb");
         await duckdb.runSQL(
            "CREATE OR REPLACE TABLE t AS SELECT 'a' AS cat, 1 AS amt",
         );
         const plan = await compilePackageBuildPlan({
            ...pkg,
            storedAddressPort: async (models) => ({
               ...(await pkg.storedAddressPort!(models))!,
               // No table here is a file of the package.
               packageFiles: async () => [],
               ...(isOld ? { keepsUntyped: true as const } : {}),
            }),
         });
         // By name: an id holds the package's folder.
         const addresses = Object.fromEntries(
            Object.entries(plan.textAddresses ?? {}).map(([id, address]) => [
               id.split("@")[0],
               address,
            ]),
         );
         return { asked, built: names(plan), addresses };
      };
      const both = ["expression", "joined"];

      it("is built at an address that holds the table's types, from its next publish on", async () => {
         const integer = await planOf(false, "INTEGER");
         expect(integer).toMatchObject({ asked: ["t"], built: both });
         const text = await planOf(false, "VARCHAR");
         expect(text.built).toEqual(both);
         for (const name of both) {
            expect(integer.addresses[name]).toMatch(/^[0-9a-f]{64}$/);
            expect(text.addresses[name]).toMatch(/^[0-9a-f]{64}$/);
            expect(text.addresses[name]).not.toBe(integer.addresses[name]);
         }
         expect((await planOf(false)).built).toEqual([]);
      });

      it("keeps its address until then", async () => {
         const integer = await planOf(true, "INTEGER");
         expect(integer).toMatchObject({ asked: [], built: both });
         expect((await planOf(true, "VARCHAR")).addresses).toEqual(
            integer.addresses,
         );
         expect((await planOf(true)).built).toEqual(both);
      });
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
         const held = heldMessage({
            reason: "upstream_unread",
            message: `X is not built, ${clause}: why.`,
         });
         expect(held).toBe(
            "X is not built, so queries on it are refused until a plan addresses it (its freshness.fallback is refuse): why.",
         );
      });
   }
});
