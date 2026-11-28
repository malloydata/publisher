// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The plan-diff classifier: no difference between equal plans, each expected
 * class recognised from the shape the persist-v2 design describes, and
 * everything else `unexpected`. Plus the runner's refusal to run against a
 * base checkout that cannot snapshot its plan.
 */

import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   DIFF_CLASSES,
   diffPlans as diffAny,
   onlyExpected,
   onlyExpectedOrAccepted,
   withAccepted,
} from "./plan_diff";
import { PlanDiffCannotRun, runPlanDiff } from "./plan_diff_runner";
import {
   parseProfile,
   type PlanSnapshot,
   type SnapshotSource,
} from "./plan_snapshot";

const dirs: string[] = [];
afterAll(() => {
   for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
});

const ADDR = "a".repeat(64);

function source(over: Partial<SnapshotSource> = {}): SnapshotSource {
   return {
      name: "s",
      origin: "persist",
      kind: "persist",
      modelPath: "m.malloy",
      sourceEntityId: ADDR,
      compilerKey: ADDR,
      sql: "SELECT 1",
      annotationFields: { name: "t" },
      freshness: null,
      refresh: null,
      gate: "row_level",
      sqlSelect: false,
      tableName: "t",
      dependsOn: [],
      ...over,
   };
}

function snapshot(over: Partial<PlanSnapshot> = {}): PlanSnapshot {
   return {
      publisherVersion: "0.0.0",
      persistLeg: "v1",
      loadFailed: false,
      planUnavailable: false,
      sources: { "base@<pkg>/m.malloy": source({ name: "base" }) },
      refused: {},
      omittedSources: [],
      omittedFiles: [],
      findings: [],
      // `ext` extends `base`; `s2` extends `s`.
      declarations: { "m.malloy#ext": "base", "m.malloy#s2": "s" },
      ...over,
   };
}

const classes = (rows: { class: string }[]) => rows.map((r) => r.class);

/** A diff across the planner change: a v1 base against a v2 candidate. */
const diffPlans = (base: PlanSnapshot, candidate: PlanSnapshot) =>
   diffAny({ ...base, persistLeg: "v1" }, { ...candidate, persistLeg: "v2" });

describe("diffPlans", () => {
   it("finds nothing between equal plans", () => {
      expect(diffPlans(snapshot(), snapshot())).toEqual([]);
   });

   it("uses the design's slugs, each E-class once, and unexpected", () => {
      expect(DIFF_CLASSES).toEqual([
         "E1_inherited_only_left_plan",
         "E2_materialize_on_inherited_planned",
         "E3_shared_address_advisory_gone",
         "E4_omission_code_renamed",
         "E5_not_materializable_on_declarer_only",
         "E6_base_unrefused",
         "E7_persist_over_materialize_planned",
         "E8_sql_upstream_stored",
         "E9_preaggregate_warning_text",
         "E10_declaring_file_layers",
         "unexpected",
      ]);
   });

   it("E1: an extension that left the plan, at a retained source's address", () => {
      const base = snapshot({
         sources: {
            "base@<pkg>/m.malloy": source({ name: "base" }),
            "ext@<pkg>/m.malloy": source({ name: "ext" }),
         },
      });
      const rows = diffPlans(base, snapshot());
      expect(classes(rows)).toEqual(["E1_inherited_only_left_plan"]);
      expect(onlyExpected(rows)).toBe(true);
   });

   it("a source that left the plan with an address of its own is unexpected", () => {
      const base = snapshot({
         sources: {
            "base@<pkg>/m.malloy": source({ name: "base" }),
            "ext@<pkg>/m.malloy": source({
               name: "ext",
               sourceEntityId: "b".repeat(64),
            }),
         },
      });
      expect(classes(diffPlans(base, snapshot()))).toEqual(["unexpected"]);
   });

   it("E2: an inherited_persist refusal now planned as a #(materialize) chain", () => {
      const base = snapshot({
         refused: {
            "deals@<pkg>/m.malloy": {
               name: "deals",
               reason: "inherited_persist",
            },
         },
      });
      const candidate = snapshot({
         sources: {
            ...snapshot().sources,
            "deals@<pkg>/m.malloy": source({
               name: "deals",
               origin: "materialize",
               kind: "materialize",
               sourceEntityId: "c".repeat(64),
            }),
         },
      });
      expect(classes(diffPlans(base, candidate))).toEqual([
         "E2_materialize_on_inherited_planned",
      ]);
   });

   it("E3: the shared-address advisory gone with the inherited-only sharer", () => {
      const advisory = {
         code: "persist-incremental-shared-address",
         subject: "base",
         message: "shares its table",
         tier: "warn",
      };
      const base = snapshot({
         sources: {
            "base@<pkg>/m.malloy": source({ name: "base" }),
            "ext@<pkg>/m.malloy": source({ name: "ext" }),
         },
         findings: [advisory],
      });
      expect(classes(diffPlans(base, snapshot())).sort()).toEqual([
         "E1_inherited_only_left_plan",
         "E3_shared_address_advisory_gone",
      ]);
   });

   it("E4: the build-copy omission reported under the persist leg's code", () => {
      const base = snapshot({
         omittedSources: [
            {
               sourceID: "p@<pkg>/m.malloy",
               reason: "v1_build_companion_failed",
            },
         ],
      });
      const candidate = snapshot({
         omittedSources: [
            {
               sourceID: "p@<pkg>/m.malloy",
               reason: "persist_companion_failed",
            },
         ],
      });
      expect(classes(diffPlans(base, candidate))).toEqual([
         "E4_omission_code_renamed",
      ]);
   });

   it("E5: persist-not-materializable gone from an inherited-only extension, the load failing either way", () => {
      const finding = (subject: string) => ({
         code: "persist-not-materializable",
         message: `m.malloy: #@ persist source "${subject}" is not a source Malloy can materialize.`,
         tier: "malformed",
      });
      const base = snapshot({
         loadFailed: true,
         sources: {},
         findings: [finding("s"), finding("s2")],
      });
      const candidate = snapshot({
         loadFailed: true,
         sources: {},
         findings: [finding("s")],
      });
      const rows = diffPlans(base, candidate);
      expect(rows).toEqual([
         {
            sourceID: "s2",
            class: "E5_not_materializable_on_declarer_only",
            detail: expect.any(String),
         },
      ]);
   });

   it("E6: a base refused only through a source sharing its table, now planned", () => {
      const base = snapshot({
         sources: {},
         refused: {
            "base@<pkg>/m.malloy": {
               name: "base",
               reason: "authorize",
               tier: "database",
               sharedWith: ["ext@<pkg>/m.malloy"],
            },
            "ext@<pkg>/m.malloy": {
               name: "ext",
               reason: "authorize",
               tier: "database",
               sharedWith: ["base@<pkg>/m.malloy"],
            },
         },
      });
      // `ext` left the plan; its refusal is reported on its own.
      expect(classes(diffPlans(base, snapshot()))).toEqual([
         "E6_base_unrefused",
         "unexpected",
      ]);
   });

   it("E6: matched on the refusal's fields, never on its message", () => {
      const base = snapshot({
         sources: {},
         refused: {
            "base@<pkg>/m.malloy": {
               name: "base",
               reason: "authorize",
               message: "'base' is not built: it shares its table with 'ext'",
            },
         },
      });
      expect(classes(diffPlans(base, snapshot()))).toEqual(["unexpected"]);
   });

   it("E10: an imported source's freshness, queryMetadata or gate moved to its declaring file's layers", () => {
      const moved = (over: Partial<SnapshotSource>, importedFiles: string[]) =>
         classes(
            diffPlans(
               snapshot({ importedFiles }),
               snapshot({
                  importedFiles,
                  sources: {
                     "base@<pkg>/m.malloy": source({ name: "base", ...over }),
                  },
               }),
            ),
         );
      expect(moved({ freshness: { maxAge: "1d" } }, ["m.malloy"])).toEqual([
         "E10_declaring_file_layers",
      ]);
      expect(moved({ queryMetadata: { team: "x" } }, ["m.malloy"])).toEqual([
         "E10_declaring_file_layers",
      ]);
      expect(
         moved({ gate: { classification: "rejected", attributed: false } }, [
            "m.malloy",
         ]),
      ).toEqual(["E10_declaring_file_layers"]);
      // Not imported anywhere: the same move is unexpected.
      expect(moved({ freshness: { maxAge: "1d" } }, [])).toEqual([
         "unexpected",
      ]);
      // An address is never a layer.
      expect(moved({ sourceEntityId: "9".repeat(64) }, ["m.malloy"])).toEqual([
         "unexpected",
      ]);
   });

   it("E7: a storage= persist over a #(materialize) table, now planned", () => {
      const base = snapshot({
         refused: {
            "p@<pkg>/m.malloy": {
               name: "p",
               reason: "upstream_table_unusable",
            },
         },
      });
      const candidate = snapshot({
         sources: {
            ...snapshot().sources,
            "p@<pkg>/m.malloy": source({
               name: "p",
               annotationFields: { storage: "lake" },
               sourceEntityId: "d".repeat(64),
            }),
         },
      });
      expect(classes(diffPlans(base, candidate))).toEqual([
         "E7_persist_over_materialize_planned",
      ]);
   });

   it("E8: a new edge to a persisted .sql() source", () => {
      const sql = source({
         name: "raw",
         sqlSelect: true,
         sourceEntityId: "e".repeat(64),
      });
      const view = source({
         name: "v",
         origin: "view",
         kind: "view",
         sourceEntityId: "f".repeat(64),
      });
      const base = snapshot({
         sources: { "raw@<pkg>/m.malloy": sql, "v@<pkg>/m.malloy": view },
      });
      const candidate = snapshot({
         sources: {
            "raw@<pkg>/m.malloy": sql,
            "v@<pkg>/m.malloy": { ...view, dependsOn: ["raw@<pkg>/m.malloy"] },
         },
      });
      expect(classes(diffPlans(base, candidate))).toEqual([
         "E8_sql_upstream_stored",
      ]);
   });

   it("E9: the preaggregate deprecation warning reworded", () => {
      const warning = (message: string) => ({
         code: "deprecated-preaggregate-annotation",
         subject: "orders",
         message,
         tier: "warn",
      });
      expect(
         classes(
            diffPlans(
               snapshot({ findings: [warning("old text")] }),
               snapshot({ findings: [warning("new text")] }),
            ),
         ),
      ).toEqual(["E9_preaggregate_warning_text"]);
   });

   it("a moved address, SQL, key or table name is unexpected, fact by fact", () => {
      const candidate = snapshot({
         sources: {
            "base@<pkg>/m.malloy": source({
               name: "base",
               sourceEntityId: "1".repeat(64),
               compilerKey: "1".repeat(64),
               sql: "SELECT 2",
               tableName: "u",
            }),
         },
      });
      const rows = diffPlans(snapshot(), candidate);
      expect(classes(rows)).toEqual([
         "unexpected",
         "unexpected",
         "unexpected",
         "unexpected",
      ]);
      expect(onlyExpected(rows)).toBe(false);
   });

   it("a changed refusal reason, a new finding, and a load failing on one side are unexpected", () => {
      const rows = diffPlans(
         snapshot({
            refused: { "r@<pkg>/m.malloy": { name: "r", reason: "authorize" } },
         }),
         snapshot({
            loadFailed: true,
            refused: {
               "r@<pkg>/m.malloy": { name: "r", reason: "reads_given" },
            },
            findings: [
               { code: "persist-invalid", message: "x", tier: "malformed" },
            ],
         }),
      );
      expect(classes(rows)).toEqual(["unexpected", "unexpected", "unexpected"]);
   });
});

describe("each expected class holds to its definition", () => {
   const B = "b".repeat(64);

   it("E8 refusal: only over a persisted .sql() source the candidate plans and the refusal names", () => {
      const refusedOver = (message: string, sqlSelect: boolean) =>
         diffPlans(
            snapshot({
               sources: {
                  ...snapshot().sources,
                  "raw@<pkg>/m.malloy": source({
                     name: "raw",
                     sqlSelect,
                     sourceEntityId: B,
                  }),
                  "v@<pkg>/m.malloy": source({ name: "v", origin: "view" }),
               },
            }),
            snapshot({
               sources: {
                  ...snapshot().sources,
                  "raw@<pkg>/m.malloy": source({
                     name: "raw",
                     sqlSelect,
                     sourceEntityId: B,
                  }),
               },
               refused: {
                  "v@<pkg>/m.malloy": {
                     name: "v",
                     reason: "upstream_table_unusable",
                     message,
                  },
               },
            }),
         );
      expect(
         classes(
            refusedOver("its upstream 'raw' declares a persisted table", true),
         ),
      ).toEqual(["E8_sql_upstream_stored"]);
      expect(
         classes(
            refusedOver("its upstream 'raw' declares a persisted table", false),
         ),
      ).toEqual(["unexpected"]);
      expect(classes(refusedOver("it could not be planned", true))).toEqual([
         "unexpected",
      ]);
   });

   it("E8 refusal: a plain #(materialize) source or a rollup newly refused is unexpected", () => {
      for (const [id, origin, reason] of [
         ["orders_mat@<pkg>/m.malloy", "materialize", "generated_build_failed"],
         [
            "r@<pkg>/m.malloy.preaggregate.malloy",
            "rollup",
            "upstream_table_unusable",
         ],
      ] as const) {
         const rows = diffPlans(
            snapshot({
               sources: { [id]: source({ name: "x", origin, kind: origin }) },
            }),
            snapshot({ sources: {}, refused: { [id]: { name: "x", reason } } }),
         );
         expect(onlyExpected(rows)).toBe(false);
      }
   });

   it("E1: two unrelated sources that share an address do not qualify", () => {
      const rows = diffPlans(
         snapshot({
            sources: {
               "x@<pkg>/a.malloy": source({ name: "x", modelPath: "a.malloy" }),
               "y@<pkg>/b.malloy": source({ name: "y", modelPath: "b.malloy" }),
            },
         }),
         snapshot({
            sources: {
               "x@<pkg>/a.malloy": source({ name: "x", modelPath: "a.malloy" }),
            },
         }),
      );
      expect(classes(rows)).toEqual(["unexpected"]);
   });

   it("E5: losing a finding on a source that extends no kept declarer is unexpected", () => {
      const f = (s: string) => ({
         code: "persist-not-materializable",
         message: `m.malloy: #@ persist source "${s}" is not a source Malloy can materialize.`,
         tier: "malformed",
      });
      const rows = diffPlans(
         snapshot({
            loadFailed: true,
            sources: {},
            findings: [f("s1"), f("s2")],
         }),
         snapshot({ loadFailed: true, sources: {}, findings: [f("s1")] }),
      );
      expect(classes(rows)).toEqual(["unexpected"]);
   });

   it("a finding whose tier changed is a difference", () => {
      const rows = diffPlans(
         snapshot({
            findings: [
               { code: "c", subject: "s", message: "m", tier: "error" },
            ],
         }),
         snapshot({
            findings: [{ code: "c", subject: "s", message: "m", tier: "info" }],
         }),
      );
      expect(classes(rows)).toEqual(["unexpected", "unexpected"]);
   });

   it("E3: an advisory about another address is not explained by an E1", () => {
      const z = source({ name: "z", sourceEntityId: B, compilerKey: B });
      const rows = diffPlans(
         snapshot({
            sources: {
               ...snapshot().sources,
               "ext@<pkg>/m.malloy": source({ name: "ext" }),
               "z@<pkg>/m.malloy": z,
            },
            findings: [
               {
                  code: "persist-incremental-shared-address",
                  subject: "z",
                  message: "unrelated",
                  tier: "warn",
               },
            ],
         }),
         snapshot({
            sources: { ...snapshot().sources, "z@<pkg>/m.malloy": z },
         }),
      );
      expect(classes(rows).sort()).toEqual([
         "E1_inherited_only_left_plan",
         "unexpected",
      ]);
   });

   it("E1 and a downstream's edge: expected only when the edge moved to the retained source", () => {
      const d = (dependsOn: string[]) =>
         source({ name: "d", sourceEntityId: B, compilerKey: B, dependsOn });
      const base = snapshot({
         sources: {
            ...snapshot().sources,
            "ext@<pkg>/m.malloy": source({ name: "ext" }),
            "d@<pkg>/m.malloy": d(["ext@<pkg>/m.malloy"]),
         },
      });
      const moved = diffPlans(
         base,
         snapshot({
            sources: {
               ...snapshot().sources,
               "d@<pkg>/m.malloy": d(["base@<pkg>/m.malloy"]),
            },
         }),
      );
      expect(onlyExpected(moved)).toBe(true);
      expect(classes(moved)).toEqual([
         "E1_inherited_only_left_plan",
         "E1_inherited_only_left_plan",
      ]);
      const lost = diffPlans(
         base,
         snapshot({
            sources: { ...snapshot().sources, "d@<pkg>/m.malloy": d([]) },
         }),
      );
      expect(onlyExpected(lost)).toBe(false);
   });
});

describe("the planner pairing", () => {
   const e1Shape = () => ({
      base: snapshot({
         sources: {
            "base@<pkg>/m.malloy": source({ name: "base" }),
            "ext@<pkg>/m.malloy": source({ name: "ext" }),
         },
      }),
      candidate: snapshot(),
   });

   it("accepts the expected classes only from a v1 base to a v2 candidate", () => {
      const { base, candidate } = e1Shape();
      expect(
         classes(
            diffAny(
               { ...base, persistLeg: "v1" },
               { ...candidate, persistLeg: "v2" },
            ),
         ),
      ).toEqual(["E1_inherited_only_left_plan"]);
      for (const [b, c] of [
         ["v1", "v1"],
         ["v2", "v2"],
         ["v2", "v1"],
      ] as const) {
         const rows = diffAny(
            { ...base, persistLeg: b },
            { ...candidate, persistLeg: c },
         );
         expect(classes(rows)).toEqual(["unexpected"]);
         expect(rows[0].detail).toContain("E1_inherited_only_left_plan");
      }
   });

   it("reads a snapshot with no persistLeg as v1", () => {
      const { base, candidate } = e1Shape();
      const { persistLeg: _omitted, ...older } = base;
      expect(
         classes(
            diffAny(older as PlanSnapshot, { ...candidate, persistLeg: "v2" }),
         ),
      ).toEqual(["E1_inherited_only_left_plan"]);
   });

   it("still finds nothing between equal plans from one planner", () => {
      expect(diffAny(snapshot(), snapshot())).toEqual([]);
   });
});

describe("hand-accepted rows", () => {
   it("marks a row an entry matches exactly as accepted, and only that row", () => {
      const rows = [
         {
            sourceID: "a",
            class: "unexpected" as const,
            detail: "reason moved",
         },
         {
            sourceID: "b",
            class: "unexpected" as const,
            detail: "reason moved",
         },
      ];
      const marked = withAccepted(rows, [
         { sourceID: "a", class: "unexpected", detail: "reason moved" },
         { sourceID: "b", class: "unexpected", detail: "another text" },
      ]);
      expect(marked.map((r) => r.accepted ?? false)).toEqual([true, false]);
      expect(onlyExpectedOrAccepted(marked)).toBe(false);
      expect(onlyExpectedOrAccepted(marked.slice(0, 1))).toBe(true);
   });
});

describe("settings profiles", () => {
   it("parses storage= and address-dest=, each optional", () => {
      expect(parseProfile("storage=off,address-dest=true")).toEqual({
         storageMode: "off",
         addressIncludesDestination: true,
      });
      expect(parseProfile("storage=write-only")).toEqual({
         storageMode: "write-only",
      });
      expect(parseProfile("")).toEqual({});
      expect(() => parseProfile("storage=maybe")).toThrow();
      expect(() => parseProfile("tier=on")).toThrow();
   });
});

describe("runPlanDiff", () => {
   it("cannot run against a base checkout whose runner has no --plan-snapshot", async () => {
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "plan-diff-base-"));
      dirs.push(root);
      const scripts = path.join(root, "packages", "server", "scripts");
      fs.mkdirSync(scripts, { recursive: true });
      fs.writeFileSync(
         path.join(scripts, "v1-cutover-conformance.ts"),
         'console.log("usage: --package <dir> --queries <file.json>");\n',
      );
      const pkg = fs.mkdtempSync(path.join(os.tmpdir(), "plan-diff-pkg-"));
      dirs.push(pkg);
      await expect(
         runPlanDiff({ baseRoot: root, candidateRoot: root, packageDir: pkg }),
      ).rejects.toBeInstanceOf(PlanDiffCannotRun);
   });

   it(
      "plans a package with this checkout on both sides and finds nothing",
      async () => {
         const pkg = fs.mkdtempSync(path.join(os.tmpdir(), "plan-diff-self-"));
         dirs.push(pkg);
         fs.writeFileSync(
            path.join(pkg, "publisher.json"),
            JSON.stringify({ name: "pd", description: "fixture" }),
         );
         fs.writeFileSync(
            path.join(pkg, "orders.csv"),
            "id,amount,category\n1,10,A\n2,20,B\n",
         );
         fs.writeFileSync(
            path.join(pkg, "m.malloy"),
            [
               "source: orders is duckdb.table('orders.csv')",
               '#@ persist name="pd_by_category"',
               "source: by_category is orders -> { group_by: category; aggregate: total is amount.sum() }",
               "source: by_category_ext is by_category extend { dimension: big is total > 10 }",
               '#(materialize) name="pd_orders"',
               "source: kept is orders extend { where: amount > 0 }",
               "",
            ].join("\n"),
         );
         const root = path.resolve(import.meta.dir, "../../../../..");
         const result = await runPlanDiff({
            profile: "storage=write-only,address-dest=true",
            baseRoot: root,
            candidateRoot: root,
            packageDir: pkg,
         });
         expect(result.rows).toEqual([]);
         expect(result.exitCode).toBe(0);
         expect(result.base.version).toBe(result.candidate.version);
         // Not vacuous: both sides planned the package's sources.
         expect(result.base.sources).toBeGreaterThanOrEqual(3);
         expect(result.candidate.sources).toBe(result.base.sources);
      },
      { timeout: 120000 },
   );

   it("cannot run without a package or a checkout", async () => {
      await expect(
         runPlanDiff({
            baseRoot: "/nonexistent-publisher",
            candidateRoot: "/nonexistent-publisher",
            packageDir: os.tmpdir(),
         }),
      ).rejects.toBeInstanceOf(PlanDiffCannotRun);
      await expect(
         runPlanDiff({
            baseRoot: os.tmpdir(),
            candidateRoot: os.tmpdir(),
            packageDir: "/nonexistent-package",
         }),
      ).rejects.toBeInstanceOf(PlanDiffCannotRun);
   });
});
