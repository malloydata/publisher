// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";

import { Environment } from "./environment";
import type { Package } from "./package";
import { BadRequestError } from "../errors";
import { writePackageFiles } from "../test_helpers/temp_package";
import { parsePackageName } from "./identity";

/**
 * The publish gate for the package's Malloy Persistence policy (persistence.md
 * §3.1, §9.2–§9.5). Scope is a single package-level mode (`Package.scope`) and a
 * materialization cron is package-root-only:
 *
 *  - per-source `#@ persist ... sharing=`/`schedule=` are retired keys
 *    (`persist-retired-key`, which fails the load);
 *  - `materialization.schedule` holds in either scope;
 *  - `materialization.schedule` and a freshness window (package or source)
 *    are mutually exclusive; a fallback or max beside a schedule is allowed.
 *
 * These tests run a real `Environment` + `Package.create` over temp dirs, so
 * they also prove end-to-end that the pinned compiler still ACCEPTS the
 * `#@ persist` annotation keys (`sharing`/`schedule`/`freshness.*`) at compile
 * — the rejection is the publisher's manifest-level gate, not a compile error —
 * and that `scope` is parsed from the manifest root and surfaced on the package.
 */
describe("persistence policy gate", () => {
   let rootDir: string;
   let envPath: string;

   async function loadPackage(
      model: string,
      manifest: Record<string, unknown> = {},
   ): Promise<Package> {
      const dir = path.join(envPath, "pkg");
      writePackageFiles(
         dir,
         {
            "model.malloy": model,
         },
         { manifest: { name: "pkg", description: "fixture", ...manifest } },
      );
      const env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
      return env.getPackage(parsePackageName("pkg"), false);
   }

   function sourceByName(pkg: Package, name: string) {
      const sources = pkg.getBuildPlan()?.sources ?? {};
      const found = Object.values(sources).find((s) => s.name === name);
      if (!found) throw new Error(`persist source '${name}' not in build plan`);
      return found;
   }

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-policy-"));
      envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   const PLAIN_MODEL = `##! experimental.persistence

#(materialize) name="a_table"
source: a is duckdb.sql("SELECT 1 as x")

#(materialize) name="b_table" refresh=full
source: b is duckdb.sql("SELECT 2 as x")
`;

   const SHARING_SOURCE_MODEL = `##! experimental.persistence

#@ persist name="s_table" sharing=private
source: s is duckdb.sql("SELECT 1 as x")
`;

   const SCHEDULE_SOURCE_MODEL = `##! experimental.persistence

#@ persist name="s_table" schedule="0 */6 * * *"
source: s is duckdb.sql("SELECT 1 as x")
`;

   const FRESHNESS_SOURCE_MODEL = `##! experimental.persistence

#(materialize) name="f_table" freshness.window="1h"
source: f is duckdb.sql("SELECT 1 as x")
`;

   // ── scope parsing + surfacing ─────────────────────────────────────────

   it(
      "defaults scope to 'package' when the manifest omits it",
      async () => {
         const pkg = await loadPackage(PLAIN_MODEL);
         expect(pkg.getPackageMetadata().scope).toBe("package");
      },
      { timeout: 30000 },
   );

   it(
      "surfaces an explicit scope: version from the manifest root",
      async () => {
         const pkg = await loadPackage(PLAIN_MODEL, { scope: "version" });
         expect(pkg.getPackageMetadata().scope).toBe("version");
      },
      { timeout: 30000 },
   );

   it(
      "fails the load on an invalid scope value",
      async () => {
         await expect(
            loadPackage(PLAIN_MODEL, { scope: "shared" }),
         ).rejects.toThrow(/scope/i);
      },
      { timeout: 30000 },
   );

   // ── Rule 1: per-source sharing/schedule retired ───────────────────────

   it.each([
      ["sharing=", SHARING_SOURCE_MODEL, "materialization.scope"],
      ["schedule=", SCHEDULE_SOURCE_MODEL, "materialization.schedule"],
   ])(
      "fails the load on a per-source %s annotation, pointing at the root setting",
      async (_key, model, root) => {
         let error: unknown;
         try {
            await loadPackage(model, { scope: "version" });
         } catch (e) {
            error = e;
         }
         expect(error).toBeInstanceOf(BadRequestError);
         const message = (error as Error).message;
         expect(message).toContain('#@ persist source "s"');
         expect(message).toContain(root);
         expect(message).toContain("[persist-retired-key]");
      },
      { timeout: 30000 },
   );

   // ── A schedule holds in either scope (freshness design v1) ────────────

   it(
      "accepts a package schedule when scope is package (the default)",
      async () => {
         const pkg = await loadPackage(PLAIN_MODEL, {
            materialization: { schedule: "0 6 * * *" },
         });
         expect(pkg.persistencePolicyWarnings()).toEqual([]);
      },
      { timeout: 30000 },
   );

   it(
      "accepts a package schedule when scope is version and no freshness is set",
      async () => {
         const pkg = await loadPackage(PLAIN_MODEL, {
            scope: "version",
            materialization: { schedule: "0 6 * * *" },
         });
         expect(pkg.persistencePolicyWarnings()).toEqual([]);
      },
      { timeout: 30000 },
   );

   // ── Under a schedule, fallback and max are allowed, max with no default ─

   it(
      "accepts a schedule beside a source's freshness.max and freshness.fallback, with no window",
      async () => {
         const pkg = await loadPackage(
            `##! experimental.persistence

#(materialize) name="m_table" freshness.max="3d" freshness.fallback="refuse"
source: m is duckdb.sql("SELECT 1 as x")
`,
            { materialization: { schedule: "0 6 * * *" } },
         );
         expect(pkg.persistencePolicyWarnings()).toEqual([]);
         const m = sourceByName(pkg, "m");
         // `max` is the table's own, and nothing defaults it: no window,
         // so no twice-the-window bound.
         expect(m.freshnessMaxSeconds).toBe(3 * 24 * 3600);
         expect(m.freshness?.window).toBeUndefined();
      },
      { timeout: 30000 },
   );

   it(
      "accepts a schedule beside a package-level freshness.fallback with no window",
      async () => {
         const pkg = await loadPackage(PLAIN_MODEL, {
            materialization: {
               schedule: "0 6 * * *",
               freshness: { fallback: "refuse" },
            },
         });
         expect(pkg.persistencePolicyWarnings()).toEqual([]);
      },
      { timeout: 30000 },
   );

   // ── Rule 3: schedule XOR freshness ────────────────────────────────────

   it(
      "rejects a schedule declared alongside package-level freshness",
      async () => {
         const pkg = await loadPackage(PLAIN_MODEL, {
            scope: "version",
            materialization: {
               schedule: "0 6 * * *",
               freshness: { window: "24h" },
            },
         });
         const joined = pkg.formatInvalidPersistencePolicy();
         expect(joined).toContain("mutually exclusive");
      },
      { timeout: 30000 },
   );

   it(
      "rejects a schedule declared alongside a source-level freshness",
      async () => {
         const pkg = await loadPackage(FRESHNESS_SOURCE_MODEL, {
            scope: "version",
            materialization: { schedule: "0 6 * * *" },
         });
         const joined = pkg.formatInvalidPersistencePolicy();
         expect(joined).toContain("mutually exclusive");
         expect(joined).toContain(
            "source 'f' in model.malloy declares freshness",
         );
         expect(joined).not.toContain("mutually exclusive in publisher.json");
      },
      { timeout: 30000 },
   );

   it(
      "rejects a schedule declared alongside a REFUSED source's freshness (R-06)",
      async () => {
         // Refused at plan (a persisted query that reads a given), so the
         // source is absent from the plan's `sources`; its window still
         // counts, as it would for a planned source.
         const model = `##! experimental.persistence
##! experimental.givens

given: tenant :: string is 'acme'
source: base is duckdb.sql("SELECT 1 AS x, 'acme' AS tenant")

#(materialize) name="p_table" freshness.window="1h"
source: p is base -> { where: tenant = $tenant; aggregate: c is count() }
`;
         const pkg = await loadPackage(model, {
            scope: "version",
            materialization: { schedule: "0 6 * * *" },
         });
         const plan = pkg.getBuildPlan();
         expect(
            Object.values(plan?.sources ?? {}).some((s) => s.name === "p"),
         ).toBe(false);
         const refused = Object.values(plan?.refusedSources ?? {}).find(
            (r) => r.name === "p",
         );
         expect(refused?.freshness).toEqual({ window: "1h" });
         const joined = pkg.formatInvalidPersistencePolicy();
         expect(joined).toContain("mutually exclusive");
         // Names the source and its model file, not publisher.json.
         expect(joined).toContain(
            "source 'p' in model.malloy declares freshness",
         );
      },
      { timeout: 30000 },
   );

   it(
      "accepts a schedule beside a refused source that declares no freshness",
      async () => {
         const pkg = await loadPackage(GIVEN_IN_QUERY_MODEL, {
            scope: "version",
            materialization: { schedule: "0 6 * * *" },
         });
         expect(pkg.formatInvalidPersistencePolicy() ?? "").not.toContain(
            "mutually exclusive",
         );
      },
      { timeout: 30000 },
   );

   // ── Rule 4: the cron must be a valid 5-field UNIX expression ──────────

   it(
      "rejects an unparseable schedule cron",
      async () => {
         const pkg = await loadPackage(PLAIN_MODEL, {
            scope: "version",
            materialization: { schedule: "not a cron" },
         });
         const joined = pkg.formatInvalidPersistencePolicy();
         expect(joined).toContain("valid");
         expect(joined).toContain("UNIX cron");
      },
      { timeout: 30000 },
   );

   it(
      "rejects an empty schedule, which would never fire (#917)",
      async () => {
         const pkg = await loadPackage(PLAIN_MODEL, {
            scope: "version",
            materialization: { schedule: "" },
         });
         const joined = pkg.formatInvalidPersistencePolicy();
         expect(joined).toContain("UNIX cron");
         expect(joined).toContain('""');
      },
      { timeout: 30000 },
   );

   it(
      "rejects a cron-parser extension the UNIX grammar lacks (L)",
      async () => {
         // Guards config-parity: cron-parser accepts `0 6 L * *` but the control
         // plane's UNIX parser does not, so publish must reject it too rather
         // than let it silently never arm in production.
         const pkg = await loadPackage(PLAIN_MODEL, {
            scope: "version",
            materialization: { schedule: "0 6 L * *" },
         });
         expect(pkg.formatInvalidPersistencePolicy()).toContain("UNIX cron");
      },
      { timeout: 30000 },
   );

   // ── inert when nothing is declared ────────────────────────────────────

   it(
      "is inert for a plain package with no schedule and no forbidden knobs",
      async () => {
         const pkg = await loadPackage(PLAIN_MODEL, { scope: "package" });
         expect(pkg.persistencePolicyWarnings()).toEqual([]);
      },
      { timeout: 30000 },
   );

   it(
      "accepts source-level freshness without a schedule in either scope",
      async () => {
         const pkg = await loadPackage(FRESHNESS_SOURCE_MODEL, {
            scope: "package",
         });
         expect(pkg.persistencePolicyWarnings()).toEqual([]);
         expect(sourceByName(pkg, "f").freshness).toEqual({ window: "1h" });
      },
      { timeout: 30000 },
   );

   // ── refused persist sources reach the author ──────────────────────────

   // A given in the persisted query: refused by the database gate, which is
   // the gate a plain `#@ persist` is evaluated against.
   const GIVEN_IN_QUERY_MODEL = `##! experimental.persistence
##! experimental.givens

given: tenant :: string is 'acme'
source: base is duckdb.sql("SELECT 1 AS x, 'acme' AS tenant")

#(materialize) name="p_table"
source: p is base -> { where: tenant = $tenant; aggregate: c is count() }
`;

   it(
      "surfaces a refused persist source on the package warnings",
      async () => {
         const pkg = await loadPackage(GIVEN_IN_QUERY_MODEL);
         const warnings = pkg.getPackageMetadata().warnings ?? [];
         const refusal = warnings.find((w) =>
            w.message?.includes("persisted query references a given"),
         );
         expect(refusal).toBeDefined();
         // The source the author named, so the finding is attributable to a line
         // they can open — not the refusal's map key.
         expect(refusal!.subject).toBe("p");
         expect(refusal!.model).toBe("model.malloy");
         // The remedy the gate authored, carried rather than re-worded.
         expect(refusal!.message).toContain("Keep the given OUT");
      },
      { timeout: 30000 },
   );

   it(
      "warns about a refused source even though the build plan omits it",
      async () => {
         const pkg = await loadPackage(GIVEN_IN_QUERY_MODEL);
         const plan = pkg.getBuildPlan();
         // A refusal means ABSENCE from `sources` — so the plan
         // itself carries no trace of the annotation, and the warning is the only
         // thing standing between the author and a silent no-op.
         expect(
            Object.values(plan?.sources ?? {}).some((s) => s.name === "p"),
         ).toBe(false);
         expect(
            Object.values(plan?.refusedSources ?? {}).some(
               (r) => r.name === "p",
            ),
         ).toBe(true);
         expect(
            (pkg.getPackageMetadata().warnings ?? []).some((w) =>
               w.message?.includes("persisted query references a given"),
            ),
         ).toBe(true);
      },
      { timeout: 30000 },
   );

   it(
      "raises no refusal warning for a package whose persist sources are eligible",
      async () => {
         const pkg = await loadPackage(PLAIN_MODEL);
         expect(pkg.getBuildPlan()?.refusedSources ?? {}).toEqual({});
         expect(
            (pkg.getPackageMetadata().warnings ?? []).some((w) =>
               w.message?.includes("cannot be materialized"),
            ),
         ).toBe(false);
      },
      { timeout: 30000 },
   );

   // ── within-package persist-target collisions ──────────────────────────

   // Two DISTINCT sources both resolving to name="dup" in the same destination
   // (here their own duckdb warehouse — database) — a self-assign clobber.
   const COLLIDING_MODEL = `##! experimental.persistence

#(materialize) name="dup"
source: a is duckdb.sql("SELECT 1 as x")

#(materialize) name="dup"
source: b is duckdb.sql("SELECT 2 as y")
`;

   /** The load's failure message for `model`, which must not load. */
   async function loadError(model: string): Promise<string> {
      let error: unknown;
      try {
         await loadPackage(model);
      } catch (e) {
         error = e;
      }
      expect(error).toBeInstanceOf(BadRequestError);
      return (error as Error).message;
   }

   it(
      "fails the load when two distinct sources resolve to the same name= + destination",
      async () => {
         const message = await loadError(COLLIDING_MODEL);
         expect(message).toContain('"a"');
         expect(message).toContain('"b"');
         expect(message).toContain("`dup`");
         expect(message).toContain("[materialization-table-collision]");
         expect(message).not.toContain("PERSIST_COLLISION_ENFORCE");
      },
      { timeout: 30000 },
   );

   it.each([
      ["main.t, then t", "main.t", "t"],
      ["t, then main.t", "t", "main.t"],
   ])(
      "fails the load when a name= with the default schema and one without it are one table: %s",
      async (_order, first, second) => {
         const message = await loadError(`##! experimental.persistence

#(materialize) name="${first}"
source: a is duckdb.sql("SELECT 1 as x")

#(materialize) name="${second}"
source: b is duckdb.sql("SELECT 2 as y")
`);
         expect(message).toContain("[materialization-table-collision]");
      },
      { timeout: 30000 },
   );

   it(
      "fails the load on a collision even when one of the two is an incremental source DuckDB cannot build",
      async () => {
         const message = await loadError(`##! experimental.persistence

source: raw is duckdb.sql("SELECT 1 as x, DATE '2024-01-01' as d")

#(materialize) name="t" refresh="incremental" watermark="d"
source: a is raw -> { group_by: x, d }

#(materialize) name="t"
source: b is raw -> { group_by: x }
`);
         expect(message).toContain("[materialization-table-collision]");
      },
      { timeout: 30000 },
   );

   it(
      'fails the load on name="t" beside name="other.t": a bare name may land in that schema, so it is judged one table',
      async () => {
         // A known false positive when the connection's default schema is
         // not `other`: a bare name's schema cannot be told at load, and a
         // missed collision would serve one source the other's rows.
         const message = await loadError(`##! experimental.persistence

#(materialize) name="t"
source: a is duckdb.sql("SELECT 1 as x")

#(materialize) name="other.t"
source: b is duckdb.sql("SELECT 2 as y")
`);
         expect(message).toContain("[materialization-table-collision]");
      },
      { timeout: 30000 },
   );

   it(
      "does not collide two name=s in two named schemas",
      async () => {
         const pkg = await loadPackage(`##! experimental.persistence

#(materialize) name="s1.t"
source: a is duckdb.sql("SELECT 1 as x")

#(materialize) name="s2.t"
source: b is duckdb.sql("SELECT 2 as y")
`);
         expect(pkg.materialization().persistenceCollisionWarnings()).toEqual(
            [],
         );
      },
      { timeout: 30000 },
   );

   it(
      "does not warn for a plain package with distinct persist names",
      async () => {
         const pkg = await loadPackage(PLAIN_MODEL);
         expect(pkg.materialization().persistenceCollisionWarnings()).toEqual(
            [],
         );
      },
      { timeout: 30000 },
   );
});
