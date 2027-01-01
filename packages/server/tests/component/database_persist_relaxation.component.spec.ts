// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// End-to-end proof for the database `#(materialize)` authorize relaxation
// (`assertDatabasePersistNotAuthorizeGated`'s `row_level` + `attributed`
// branch, `materialization_eligibility.ts`). `materialization_eligibility.spec.ts`
// and `build_plan_gate_classification.spec.ts` already pin the compile-time
// DECISION (classify, then admit/refuse); this file proves the thing that
// decision is a proxy FOR — that a query served from a bound database
// artifact enforces the same row filter a live query would, over a REAL
// compiled package with a REAL bound manifest, not a mock.
//
// A database `#(materialize)` source with an unproven or rejected `#(authorize)`
// gate never builds at all; only the proven row_level + attributed shape
// does. Every scenario below binds a manifest entry pointing at a
// table that is NOT what the live query would read from (deliberately
// distinguishable data), so a passing assertion proves BOTH that the
// same-connection substitution took effect AND that the row filter still
// applied on top of it.
//
// Every persist source here is a `query_source` (`X is <sql_select> -> {...}`)
// rather than a bare `#(materialize)` directly on a `sql_select`/`table`-typed
// source. That is not an arbitrary style choice: an experiment against a bare
// `duckdb.sql(...)` persisted directly (ungated, to isolate the variable) found
// its database `buildManifest` substitution never engages at query time
// either — a pre-existing property of how `run:` resolves a raw source type,
// unrelated to this relaxation. Every persist fixture elsewhere in this
// codebase already uses the query_source shape for exactly this reason.
import { contractFor } from "../../src/test_helpers/contract_fixture";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";

import { AccessDeniedError } from "../../src/errors";
import { Environment } from "../../src/service/environment/environment";
import type { Package } from "../../src/service/package/package";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { parsePackageName } from "../../src/service/core/identity";
import { bindTables, heldModel } from "../../src/test_helpers/spec_environment";

let rootDir: string;
let envPath: string;

beforeEach(async () => {
   rootDir = await fs.mkdtemp(
      path.join(os.tmpdir(), "publisher-database-relax-"),
   );
   envPath = path.join(rootDir, "env");
   await fs.mkdir(envPath, { recursive: true });
});

afterEach(async () => {
   await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
});

async function loadPackageFiles(
   files: Record<string, string>,
   /** The rows of a data file `base.parquet`: a rule over SQL is not answered from a table. */
   base?: string,
): Promise<Package> {
   const dir = path.join(envPath, "pkg");
   writePackageFiles(
      dir,
      {
         ...files,
      },
      { manifest: { name: "pkg", description: "fixture" } },
   );
   if (base) {
      const writer = new DuckDBConnection("writer", ":memory:", dir);
      await writer.runSQL(
         `COPY (${base}) TO '${path.join(dir, "base.parquet")}'`,
      );
      await writer.close();
   }
   const env = await Environment.create("testEnv", envPath, []);
   await env.addPackage("pkg");
   return env.getPackage(parsePackageName("pkg"), false);
}

/**
 * Whether the plan refuses `sourceName`, for the gate it reads from a source
 * it derives from (an inherited row filter: never built, as the served copy
 * cannot graft it onto a table and would decline every query).
 */
function refusedForInheritedGate(pkg: Package, sourceName: string): boolean {
   const plan = pkg.getBuildPlan() as unknown as {
      sources?: Record<string, { name: string }>;
      refusedSources?: Record<
         string,
         { name: string; reason: string; message: string }
      >;
   };
   const planned = Object.values(plan?.sources ?? {}).some(
      (s) => s.name === sourceName,
   );
   const refusal = Object.values(plan?.refusedSources ?? {}).find(
      (r) => r.name === sourceName,
   );
   return (
      !planned &&
      // An inherited row filter is a row filter: named `access_filter`.
      refusal?.reason === "access_filter" &&
      refusal.message.includes("reads an #(access_filter) row-level gate")
   );
}

/** Run `query` against `model.malloy` with the given `givens` and return rows. */
async function run(
   pkg: Package,
   query: string,
   givens: Record<string, unknown> = {},
) {
   const model = await heldModel(pkg, "model.malloy");
   if (!model) throw new Error("model.malloy did not load");
   const { compactResult } = await model.runQuery(unrecordedAudit(), {
      query,
      givens: givens as never,
   });
   return (compactResult as Record<string, unknown>[]).map((row) =>
      Object.fromEntries(
         Object.entries(row).map(([k, v]) => [
            k,
            typeof v === "bigint" ? Number(v) : v,
         ]),
      ),
   );
}

/**
 * Create a physical table in the package's own duckdb connection carrying
 * DIFFERENT data than the source's live SQL would compute, and bind it as
 * `sourceName`'s database artifact. Distinguishable data is the point: a
 * query that still answered from the LIVE relation would silently pass a
 * weaker test.
 */
async function buildAndBindDatabase(
   pkg: Package,
   sourceName: string,
   physicalTableName: string,
   rows: string,
): Promise<void> {
   const connection = (await pkg.getMalloyConnection(
      "duckdb",
   )) as DuckDBConnection;
   await connection.runSQL(
      `CREATE OR REPLACE TABLE ${physicalTableName} AS ${rows};`,
   );
   const plan = pkg.getBuildPlan();
   const source = Object.values(plan?.sources ?? {}).find(
      (s) => s.name === sourceName,
   );
   if (!source) {
      throw new Error(`persist source '${sourceName}' not in build plan`);
   }
   // As every server bind commits: the served copy compiled over the new
   // table, and what read admission looks up (each source's string
   // capability) read with it.
   await bindTables(pkg, {
      [source.sourceEntityId]: {
         tableName: physicalTableName,
         connectionName: "duckdb",
         contract: contractFor(),
      },
   });
}

describe("database persist + row-level #(access_filter): compose end to end", () => {
   it(
      "a direct entry-point gate: two principals see DIFFERENT rows from the SAME bound artifact",
      async () => {
         const pkg = await loadPackageFiles(
            {
               "model.malloy": `##! experimental.persistence
##! experimental.givens

#(secure)
given: ORG :: number

source: base is duckdb.table('base.parquet')

#(access_filter) org_id = $ORG
#(materialize) name="orders"
source: orders is base -> { select: org_id, amount } extend {}
`,
            },
            "SELECT * FROM (VALUES (1, 10), (1, 20), (2, 30), (2, 40)) AS t(org_id, amount)",
         );
         // Materialized data is DISTINCT from the live SQL above, so a
         // correct answer proves the FROM substitution took effect.
         await buildAndBindDatabase(
            pkg,
            "orders",
            "orders_materialized",
            `SELECT * FROM (VALUES (1, 1000), (1, 2000), (2, 3000), (2, 4000)) AS t(org_id, amount)`,
         );

         const org1 = await run(
            pkg,
            "run: orders -> { select: org_id, amount; order_by: amount }",
            { ORG: 1 },
         );
         const org2 = await run(
            pkg,
            "run: orders -> { select: org_id, amount; order_by: amount }",
            { ORG: 2 },
         );

         expect(org1).toEqual([
            { org_id: 1, amount: 1000 },
            { org_id: 1, amount: 2000 },
         ]);
         expect(org2).toEqual([
            { org_id: 2, amount: 3000 },
            { org_id: 2, amount: 4000 },
         ]);
      },
      { timeout: 60000 },
   );

   it(
      "a gate inherited (not re-declared) through a projecting query-source derivation: refused at plan, and live filters correctly",
      async () => {
         // Under the DIMENSION form this shape used to fail closed: the graft
         // there names the gate FIELD, and `derived`'s own query-source
         // projection (`-> { select: org_id, amount }`) did not carry
         // `locked`'s "authorized" field forward, so no name existed on
         // `derived`'s own struct to graft onto — `derived` was excluded from
         // the build plan and a live query against it denied. The
         // source-line form's note lives on `locked` itself, not on a
         // droppable field, so it survives the projection by the same
         // by-reference note-copy mechanism the STRING form always relied
         // on: `derived` inherits the gate, builds normally, and a live
         // query is filtered exactly as a direct gate on `locked` would be.
         const pkg = await loadPackageFiles({
            "model.malloy": `##! experimental.persistence
##! experimental.givens

#(secure)
given: ORG :: number

#(access_filter) org_id = $ORG
source: locked is duckdb.sql("""
  SELECT * FROM (VALUES (1, 10), (2, 20)) AS t(org_id, amount)
""") extend {}

#(materialize) name="derived"
source: derived is locked extend {} -> { select: org_id, amount }
`,
         });

         // `derived` inherits the gate (the source-line form's note lives on
         // `locked` itself), and so is refused at plan: a table of it would
         // hold every org's rows, and the served copy, which re-roots
         // `derived` and so replaces `locked`, cannot graft the gate onto it.
         expect(refusedForInheritedGate(pkg, "derived")).toBe(true);

         const org1 = await run(
            pkg,
            "run: derived -> { select: org_id, amount }",
            { ORG: 1 },
         );
         // Live, filtered by the gate: no table holds every org's rows.
         expect(org1).toEqual([{ org_id: 1, amount: 10 }]);
      },
      { timeout: 60000 },
   );

   it(
      "an empty-array given filters the bound artifact to zero rows, not just the live source",
      async () => {
         // `GROUPS: []` is a SUPPLIED value, not an unbound given — `in`
         // against an empty array compiles to a live `WHERE FALSE`, which
         // must run against whichever tier actually serves the read. This
         // proves the graft reaches the bound PERSISTED artifact, not only
         // a live recompute: `locked_out_materialized` seeds rows for both
         // org_id 1 and 2, so a result of `[]` can only come from the gate's
         // filter actually applying to that bound table, never from a
         // coincidentally-empty seed.
         const pkg = await loadPackageFiles(
            {
               "model.malloy": `##! experimental.persistence
##! experimental.givens

#(secure)
given: GROUPS :: number[]

source: base is duckdb.table('base.parquet')

#(access_filter) org_id in $GROUPS
#(materialize) name="locked_out"
source: locked_out is base -> { select: org_id, amount } extend {}
`,
            },
            "SELECT * FROM (VALUES (1, 10), (2, 20)) AS t(org_id, amount)",
         );
         await buildAndBindDatabase(
            pkg,
            "locked_out",
            "locked_out_materialized",
            `SELECT * FROM (VALUES (1, 999), (2, 888)) AS t(org_id, amount)`,
         );

         const rows = await run(
            pkg,
            "run: locked_out -> { select: org_id, amount }",
            { GROUPS: [] },
         );
         expect(rows).toEqual([]);
      },
      { timeout: 60000 },
   );

   it(
      "a gate referencing a given: filters when the caller supplies a value, and fails closed (never leaks unfiltered) when the caller supplies none",
      async () => {
         const pkg = await loadPackageFiles(
            {
               "model.malloy": `##! experimental.persistence
##! experimental.givens

#(secure)
given: ORG :: number

source: base is duckdb.table('base.parquet')

#(access_filter) org_id = $ORG
#(materialize) name="orders"
source: orders is base -> { select: org_id, amount } extend {}
`,
            },
            "SELECT * FROM (VALUES (1, 10), (2, 20)) AS t(org_id, amount)",
         );
         await buildAndBindDatabase(
            pkg,
            "orders",
            "orders_materialized",
            `SELECT * FROM (VALUES (1, 111), (2, 222)) AS t(org_id, amount)`,
         );

         const supplied = await run(
            pkg,
            "run: orders -> { select: org_id, amount }",
            { ORG: 1 },
         );
         expect(supplied).toEqual([{ org_id: 1, amount: 111 }]);

         // A given declared with no default: an unsupplied required given must
         // not fall through to serving every row unfiltered. It refuses
         // OPAQUELY — Malloy's own binding failure names the gate's given
         // ("Given 'ORG' has no value and no default"), which a denied caller
         // must never learn (`docs/authorize.md`), so `runQuery` maps
         // it back to the same 403 a whole-source gate always returned.
         const denial = await run(
            pkg,
            "run: orders -> { select: org_id, amount }",
         ).catch((e) => e);
         expect(denial).toBeInstanceOf(AccessDeniedError);
         expect(String(denial.message)).not.toContain("ORG");
      },
      { timeout: 60000 },
   );

   it(
      "a chained persist over a gated persist: the upstream builds, the downstream that inherits its gate is refused at plan, and live filters correctly",
      async () => {
         // `base_orders` declares its OWN gate. `rollup`, one hop further,
         // does NOT re-declare it — it only inherits `base_orders`'s gate via
         // the query-source derivation. Under the DIMENSION form this used to
         // fail closed (the by-name graft found no "authorized" field on
         // `rollup`'s own projection); the source-line form's note lives on
         // `base_orders` itself, so `rollup` inherits it by the same
         // by-reference note-copy mechanism the STRING form always relied on
         // (see the "projecting query-source derivation" test above), and
         // both `base_orders` and `rollup` build and filter normally.
         const pkg = await loadPackageFiles({
            "model.malloy": `##! experimental.persistence
##! experimental.givens

#(secure)
given: ORG :: number

source: raw is duckdb.sql("""
  SELECT * FROM (VALUES (1, 10), (2, 20)) AS t(org_id, amount)
""")

#(access_filter) org_id = $ORG
#(materialize) name="base_orders"
source: base_orders is raw -> { select: org_id, amount }

#(materialize) name="rollup"
source: rollup is base_orders -> { select: org_id, amount }
`,
         });
         // `base_orders` declares its own gate and builds; `rollup` inherits
         // it, so it is refused at plan (see the test above).
         expect(
            Object.values(pkg.getBuildPlan()?.sources ?? {}).some(
               (s) => s.name === "base_orders",
            ),
         ).toBe(true);
         expect(refusedForInheritedGate(pkg, "rollup")).toBe(true);

         const org1 = await run(
            pkg,
            "run: rollup -> { select: org_id, amount }",
            { ORG: 1 },
         );
         // Live, filtered by the gate: no table holds every org's rows.
         expect(org1).toEqual([{ org_id: 1, amount: 10 }]);
      },
      { timeout: 60000 },
   );

   it(
      "a persist source over a composite entry point, gated on one member: refused at plan, and live filters correctly",
      async () => {
         // `comp` is a query_source over `compose(member_a, member_b)`. Only
         // `member_a` carries the gate. Malloy resolves the composite to ONE
         // concrete member per query and copies that member's own gate note
         // onto `comp`'s entry point (see
         // `build_plan_gate_classification.spec.ts`'s unit-level pin of this
         // classification), so `comp` reads as `row_level` + `attributed`
         // with no join or deep walk involved. Under the DIMENSION form this
         // used to fail closed instead — the same by-name-graft gap the two
         // tests above document: `comp`'s own projection
         // (`-> { select: org_id, amount }`) did not carry `member_a`'s
         // "authorized" field forward. The source-line form's note is a
         // struct-level copy, not a droppable field, so it survives the
         // composite resolution and the projection intact.
         const pkg = await loadPackageFiles({
            "model.malloy": `##! experimental { persistence composite_sources givens }

#(secure)
given:
  GROUPS :: number[]

// Members carry DISTINGUISHABLE amounts so the assertion can tell WHICH
// member the composite resolved to; identical member data would pass even
// if the ungated member_b won.
#(access_filter) org_id in $GROUPS
source: member_a is duckdb.sql("""
  SELECT * FROM (VALUES (7, 1), (8, 2)) AS t(org_id, amount)
""") extend {}

source: member_b is duckdb.sql("""
  SELECT * FROM (VALUES (7, 51), (8, 52)) AS t(org_id, amount)
""")

source: combo is compose(member_a, member_b)

#(materialize) name="comp"
source: comp is combo -> { select: org_id, amount }
`,
         });
         // `comp` reads `member_a`'s gate, and so is refused at plan (see
         // the first test above).
         expect(refusedForInheritedGate(pkg, "comp")).toBe(true);

         const rows = await run(
            pkg,
            "run: comp -> { select: org_id, amount; order_by: org_id }",
            { GROUPS: [7] },
         );
         // Live, filtered by the gate: no table holds every org's rows.
         // The composite resolves to the gated member_a (1, not 51).
         expect(rows).toEqual([{ org_id: 7, amount: 1 }]);
      },
      { timeout: 60000 },
   );

   it(
      "a fixed-value gate composes over a database persist the same way a $GROUPS gate does",
      async () => {
         // Every gate references a given now (a givenless fixed predicate is
         // not expressible in the grammar), so this exercises the SAME
         // caller-supplied value on every call, rather than a truly
         // givenless one. The graft must still be applied per query against
         // the BOUND ARTIFACT rather than folded into the build — a
         // predicate that happens to be constant across this test's calls is
         // exactly the shape an optimizer would be tempted to push into the
         // CREATE-TABLE-AS, which would bake one caller's view into the
         // shared artifact. The row set below proves it filtered the
         // artifact's rows (amount 1000, not the defining query's 10).
         const pkg = await loadPackageFiles(
            {
               "model.malloy": `##! experimental { persistence givens }

#(secure)
given: ORG :: string

source: base is duckdb.table('base.parquet')

#(materialize) name="orders"
#(access_filter) org_id = $ORG
source: orders is base -> { select: id, org_id, amount } extend {
}
`,
            },
            "SELECT * FROM (VALUES (1, 'org1', 10), (2, 'org2', 20)) AS t(id, org_id, amount)",
         );
         await buildAndBindDatabase(
            pkg,
            "orders",
            "orders_materialized",
            `SELECT * FROM (VALUES (1, 'org1', 1000), (2, 'org2', 2000)) AS t(id, org_id, amount)`,
         );

         const rows = await run(
            pkg,
            "run: orders -> { select: org_id, amount }",
            { ORG: "org1" },
         );
         expect(rows).toEqual([{ org_id: "org1", amount: 1000 }]);
      },
      { timeout: 60000 },
   );

   it(
      "$GROUPS-based: two different callers reading the SAME bound artifact get two DIFFERENT row sets — the gate is re-evaluated per query, never baked into the shared build",
      async () => {
         // The test above proves the classification/graft machinery with a
         // givenless static predicate — itself a W1 shape, which cannot
         // distinguish "the gate re-runs per caller" from "one caller's rows
         // got baked into the shared artifact at build time" (they'd look
         // identical for a fixed predicate). This test is the one that
         // actually exercises that distinction: the SAME bound artifact,
         // queried by two different principals, must filter differently for
         // each — proving `materialization_eligibility.ts`'s design
         // principle (persistence changes only WHERE rows come from, never
         // WHETHER the filter is appended) rather than merely asserting it.
         const pkg = await loadPackageFiles(
            {
               "model.malloy": `##! experimental { persistence givens }

#(secure)
given: GROUPS :: string[]

source: base is duckdb.table('base.parquet')

#(access_filter) org_id in $GROUPS
#(materialize) name="orders"
source: orders is base -> { select: id, org_id, amount }
`,
            },
            "SELECT * FROM (VALUES (1, 'org1', 10), (2, 'org2', 20)) AS t(id, org_id, amount)",
         );
         // Materialized data is DISTINCT from the live SQL above, so a
         // correct answer proves the FROM substitution took effect AND that
         // the gate still ran on top of it.
         await buildAndBindDatabase(
            pkg,
            "orders",
            "orders_materialized",
            `SELECT * FROM (VALUES (1, 'org1', 1000), (2, 'org2', 2000)) AS t(id, org_id, amount)`,
         );

         const asOrg1 = await run(
            pkg,
            "run: orders -> { select: org_id, amount }",
            { GROUPS: ["org1"] },
         );
         const asOrg2 = await run(
            pkg,
            "run: orders -> { select: org_id, amount }",
            { GROUPS: ["org2"] },
         );
         expect(asOrg1).toEqual([{ org_id: "org1", amount: 1000 }]);
         expect(asOrg2).toEqual([{ org_id: "org2", amount: 2000 }]);
      },
      { timeout: 60000 },
   );

   it(
      "a derived query_source whose OWN projection drops the gate column: the whole package fails to load, never silently unfiltered",
      async () => {
         // `orders` authors its OWN `#(authorize)`, and its own projection
         // drops `org_id` — the field the gate needs. `validateAuthorizeProbes`
         // runs the same row-level probe at LOAD time; with no annotation to
         // blame on an ancestor, an unexpressible gate aborts the whole
         // package load rather than degrading to a silent, unfiltered persist.
         // The database relaxation never even gets a chance to consider this
         // source: it is unqueryable, gated or not.
         await expect(
            loadPackageFiles(
               {
                  "model.malloy": `##! experimental.persistence
##! experimental.givens

#(secure)
given: ORG :: number

source: base is duckdb.table('base.parquet')

#(access_filter) org_id = $ORG
#(materialize) name="orders"
source: orders is base -> { select: amount }
`,
               },
               "SELECT * FROM (VALUES (1, 10), (2, 20)) AS t(org_id, amount)",
            ),
         ).rejects.toThrow(/org_id/);
      },
      { timeout: 60000 },
   );
});
