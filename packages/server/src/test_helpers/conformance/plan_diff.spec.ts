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
import { testFileURL } from "../test_file_url";
import {
   parseProfile,
   type PlanSnapshot,
   type SnapshotFinding,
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
      // The extensions these cases drop own no table of their own.
      tableOwners: Object.fromEntries(
         [
            "ext@<pkg>/m.malloy",
            "ext@<pkg>/b.malloy",
            "s2@<pkg>/m.malloy",
            "v@<pkg>/m.malloy",
            "x@<pkg>/a.malloy",
            "y@<pkg>/b.malloy",
            "z@<pkg>/m.malloy",
         ].map((id) => [id, "none"]),
      ),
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
         "E11_preaggregate_judged_as_rollup",
         "E12_incremental_judged_on_refused",
         "E13_unbound_parameter_refused",
         "E14_unkeyable_refused_by_name",
         "E15_storage_over_pair_table_planned",
         "unexpected",
      ]);
   });

   describe("E14: a source dropped silently as unkeyable, now refused by name", () => {
      const ID = "e@<pkg>/m.malloy";
      const message =
         '#(materialize) on source "e" is not built, so the source is served live: it extends a bound invocation of a source that reads the parameter it binds';
      const candidate = snapshot({
         persistLeg: "v2",
         refused: {
            [ID]: {
               name: "e",
               reason: "bound_invocation_unkeyable",
               tier: "database",
               message,
            },
         },
         findings: [
            {
               code: "materialize-not-built",
               subject: "e",
               message,
               tier: "warn",
            } as SnapshotFinding,
         ],
      });

      it("its omission, its refusal and its warning, from a v2 base", () => {
         const rows = diffAny(
            snapshot({
               persistLeg: "v2",
               omittedSources: [{ sourceID: ID, reason: "unkeyable" }],
            }),
            candidate,
         );
         expect(classes(rows)).toEqual([
            "E14_unkeyable_refused_by_name",
            "E14_unkeyable_refused_by_name",
            "E14_unkeyable_refused_by_name",
         ]);
         expect(onlyExpected(rows)).toBe(true);
      });

      it("a rollup the base left out as its companion failed, and the table names a base that could derive none now derives", () => {
         const rollup =
            "r__rollup__b__12345678@<pkg>/m.malloy.preaggregate.malloy";
         const rows = diffAny(
            snapshot({
               persistLeg: "v2",
               sources: {
                  "base@<pkg>/m.malloy": source({
                     name: "base",
                     tableName: undefined,
                  }),
               },
               omittedSources: [
                  { sourceID: ID, reason: "unkeyable" },
                  { sourceID: rollup, reason: "rollup_companion_failed" },
               ],
            }),
            snapshot({
               ...candidate,
               refused: {
                  ...candidate.refused,
                  "r.total@<pkg>/m.malloy": {
                     name: "r.total",
                     reason: "bound_invocation_unkeyable",
                     message,
                  },
               },
            }),
         );
         expect(onlyExpected(rows)).toBe(true);
         expect(
            rows.filter((r) => r.sourceID === "base@<pkg>/m.malloy"),
         ).toEqual([
            expect.objectContaining({
               class: "E14_unkeyable_refused_by_name",
               detail: expect.stringContaining("tableName moved"),
            }),
         ]);
      });

      it("a table name that moves while the base derived others is unexpected", () => {
         const rows = diffAny(
            snapshot({
               persistLeg: "v2",
               sources: {
                  "base@<pkg>/m.malloy": source({ name: "base" }),
                  "o@<pkg>/m.malloy": source({
                     name: "o",
                     tableName: undefined,
                  }),
               },
               omittedSources: [{ sourceID: ID, reason: "unkeyable" }],
            }),
            snapshot({
               ...candidate,
               sources: {
                  "base@<pkg>/m.malloy": source({ name: "base" }),
                  "o@<pkg>/m.malloy": source({ name: "o" }),
               },
            }),
         );
         expect(
            rows
               .filter((r) => r.sourceID === "o@<pkg>/m.malloy")
               .map((r) => r.class),
         ).toEqual(["unexpected"]);
      });

      it("a persisted view's and a persisted query's warnings, named by their own subjects", () => {
         const view = "v@<pkg>/m.malloy.persist-view.malloy";
         const query = "q__query@<pkg>/m.malloy.persist-view.malloy";
         const refusalOf = (name: string) => ({
            name,
            reason: "bound_invocation_unkeyable",
            tier: "database",
            message,
         });
         const rows = diffAny(
            snapshot({
               persistLeg: "v2",
               omittedSources: [
                  {
                     sourceID: view.replace("v@", "s__by__view@"),
                     reason: "unkeyable",
                  },
                  { sourceID: query, reason: "unkeyable" },
               ],
            }),
            snapshot({
               persistLeg: "v2",
               refused: {
                  [view.replace("v@", "s__by__view@")]:
                     refusalOf("s__by__view"),
                  [query]: refusalOf("q__query"),
               },
               findings: [
                  {
                     code: "persist-view-not-built",
                     subject: "s -> by",
                     message,
                     tier: "warn",
                  },
                  {
                     code: "persist-query-not-built",
                     subject: "q",
                     message,
                     tier: "warn",
                  },
               ] as SnapshotFinding[],
            }),
         );
         expect(onlyExpected(rows)).toBe(true);
         expect(new Set(classes(rows))).toEqual(
            new Set(["E14_unkeyable_refused_by_name"]),
         );
      });

      it("a source the base planned, or omitted for another reason, refused so is unexpected", () => {
         for (const base of [
            snapshot({
               persistLeg: "v2",
               sources: {
                  "base@<pkg>/m.malloy": source({ name: "base" }),
                  [ID]: source({ name: "e" }),
               },
            }),
            snapshot({
               persistLeg: "v2",
               omittedSources: [{ sourceID: ID, reason: "projection_failed" }],
            }),
         ]) {
            const rows = diffAny(base, candidate);
            expect(rows.every((r) => r.class === "unexpected")).toBe(true);
         }
      });
   });

   describe("E13: a source with an unbound parameter, now refused free_parameter", () => {
      const ID = "p@<pkg>/m.malloy";
      const refusal = {
         name: "p",
         reason: "free_parameter",
         tier: "database",
         message:
            "'p' cannot be materialized: it declares unbound parameter(s) 'x'; a source with an unbound parameter is not stored. Bind it (`p(x is …)`) to store it. It serves live.",
      };
      const finding = {
         code: "persist-not-built",
         subject: "p",
         message: refusal.message,
         tier: "warn",
      } as SnapshotFinding;
      const unboundParameters = { [ID]: ["x"] };
      const base = snapshot({
         sources: {
            "base@<pkg>/m.malloy": source({ name: "base" }),
            [ID]: source({ name: "p" }),
         },
      });
      const candidate = snapshot({
         refused: { [ID]: refusal },
         findings: [finding],
         unboundParameters,
      });

      it("a database #@ persist source the base planned: its refusal and its warning, from a v1 or a v2 base", () => {
         for (const rows of [
            diffPlans(base, candidate),
            diffAny(
               { ...base, persistLeg: "v2" },
               { ...candidate, persistLeg: "v2" },
            ),
         ]) {
            expect(classes(rows)).toEqual([
               "E13_unbound_parameter_refused",
               "E13_unbound_parameter_refused",
            ]);
            expect(onlyExpected(rows)).toBe(true);
         }
      });

      it("a rollup the base left out when its companion failed, now refused", () => {
         const rows = diffAny(
            snapshot({
               persistLeg: "v2",
               omittedSources: [
                  {
                     sourceID:
                        "p__rollup__status__039c82df@<pkg>/m.malloy.preaggregate.malloy",
                     reason: "rollup_companion_failed",
                  },
               ],
            }),
            snapshot({
               persistLeg: "v2",
               refused: {
                  "p.total@<pkg>/m.malloy.preaggregate.malloy": {
                     ...refusal,
                     name: "p.total",
                  },
               },
               unboundParameters,
            }),
         );
         expect(classes(rows)).toEqual([
            "E13_unbound_parameter_refused",
            "E13_unbound_parameter_refused",
         ]);
      });

      it("a bound source newly refused free_parameter is unexpected: no side records an unbound parameter on it", () => {
         const bound = snapshot({
            refused: { [ID]: refusal },
            findings: [finding],
            // Another source's unbound parameter is no evidence for this
            // one, nor is a same-named source's in another file.
            unboundParameters: {
               "other@<pkg>/m.malloy": ["x"],
               "p@<pkg>/other.malloy": ["x"],
            },
         });
         for (const rows of [
            diffPlans(base, bound),
            diffAny(
               { ...base, persistLeg: "v2" },
               { ...bound, persistLeg: "v2" },
            ),
         ]) {
            expect(classes(rows)).toEqual(["unexpected", "unexpected"]);
            expect(onlyExpected(rows)).toBe(false);
         }
      });

      it("a refusal of another reason, and a free_parameter finding with no refusal, stay unexpected", () => {
         expect(
            classes(
               diffPlans(
                  base,
                  snapshot({
                     refused: { [ID]: { ...refusal, reason: "authorize" } },
                  }),
               ),
            ),
         ).toEqual(["unexpected"]);
         expect(
            classes(diffPlans(snapshot(), snapshot({ findings: [finding] }))),
         ).toEqual(["unexpected"]);
      });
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

   it("E2: an extension planned at its base's address, its #(materialize) unbuilt, now its own table over the base's", () => {
      const notBuilt = {
         code: "materialize-not-built",
         subject: "ext",
         message:
            '#(materialize) on source "ext" is not built: it inherits #@ persist',
         tier: "unservable",
      };
      const base = snapshot({
         sources: {
            "base@<pkg>/m.malloy": source({ name: "base" }),
            "ext@<pkg>/m.malloy": source({ name: "ext" }),
         },
         findings: [notBuilt],
      });
      const candidate = snapshot({
         sources: {
            "base@<pkg>/m.malloy": source({ name: "base" }),
            "ext@<pkg>/m.malloy": source({
               name: "ext",
               origin: "materialize",
               kind: "materialize",
               sourceEntityId: "c".repeat(64),
               dependsOn: ["base@<pkg>/m.malloy"],
            }),
         },
      });
      expect(classes(diffPlans(base, candidate))).toEqual([
         "E2_materialize_on_inherited_planned",
         "E2_materialize_on_inherited_planned",
      ]);
      // Over a source it does not extend, it is not E2.
      const unrelated = {
         ...candidate,
         declarations: {},
      };
      expect(
         classes(diffPlans({ ...base, declarations: {} }, unrelated)),
      ).toContain("unexpected");
   });

   it("E7: a storage= persist source's refusal finding and its new storage advisories, once planned over a #(materialize) table", () => {
      const p = "p@<pkg>/m.malloy";
      const m = "m@<pkg>/m.malloy";
      const mat = source({
         name: "m",
         origin: "materialize",
         kind: "materialize",
         sourceEntityId: "d".repeat(64),
      });
      const base = snapshot({
         sources: { [m]: mat },
         refused: { [p]: { name: "p", reason: "upstream_table_unusable" } },
         findings: [
            {
               code: "persist-not-built",
               subject: "p",
               message: "p is not built",
               tier: "unservable",
            },
         ],
      });
      const candidate = snapshot({
         sources: {
            [m]: mat,
            [p]: source({
               name: "p",
               annotationFields: { storage: "lake" },
               dependsOn: [m],
            }),
         },
         findings: [
            {
               code: "materialization-storage-mode",
               subject: "p",
               message: "p storage mode",
               tier: "warn",
            },
         ],
      });
      expect(
         classes(diffPlans(base, candidate)).filter((c) => c === "unexpected"),
      ).toEqual([]);
   });

   it("E8: string reads newly recorded over a persisted .sql() upstream", () => {
      const s2 = "s@<pkg>/m.malloy";
      const v = "v@<pkg>/m.malloy";
      const reads = {
         reads: [
            { upstream: `s@${testFileURL("x", "env", "pkg", "m.malloy")}` },
         ],
      };
      const base = snapshot({
         sources: {
            [s2]: source({ name: "s", sqlSelect: true }),
            [v]: source({
               name: "v",
               kind: "view",
               origin: "view",
               sourceEntityId: "e".repeat(64),
            }),
         },
      });
      const candidate = snapshot({
         sources: {
            [s2]: source({ name: "s", sqlSelect: true }),
            [v]: source({
               name: "v",
               kind: "view",
               origin: "view",
               sourceEntityId: "e".repeat(64),
               stringReads: reads,
            }),
         },
      });
      expect(classes(diffPlans(base, candidate))).toEqual([
         "E8_sql_upstream_stored",
      ]);
      // Over an upstream that is not a .sql() source, it is unexpected.
      const notSql = snapshot({
         sources: {
            [s2]: source({ name: "s" }),
            [v]: source({
               name: "v",
               kind: "view",
               origin: "view",
               sourceEntityId: "e".repeat(64),
               stringReads: reads,
            }),
         },
      });
      expect(classes(diffPlans(base, notSql))).toContain("unexpected");
   });

   it("E1: an inherited-only source's own copy of its base's advisory leaves with it", () => {
      const advisory = (subject: string) => ({
         code: "materialization-storage-mode",
         subject,
         message: `${subject} declares storage="lake"`,
         tier: "warn",
      });
      const base = snapshot({
         sources: {
            "base@<pkg>/m.malloy": source({ name: "base" }),
            "ext@<pkg>/m.malloy": source({ name: "ext" }),
         },
         findings: [advisory("base"), advisory("ext")],
      });
      const candidate = snapshot({ findings: [advisory("base")] });
      expect(classes(diffPlans(base, candidate))).toEqual([
         "E1_inherited_only_left_plan",
         "E1_inherited_only_left_plan",
      ]);
      // Gone from the base too: not E1.
      expect(classes(diffPlans(base, snapshot({ findings: [] })))).toContain(
         "unexpected",
      );
   });

   it("E1: string reads that named an inherited-only upstream now name its base", () => {
      const reads = (upstream: string) => ({
         reads: [
            {
               upstream: `${upstream}@${testFileURL("x", "m.malloy")}`,
               column: "c",
            },
         ],
      });
      const base = snapshot({
         sources: {
            "base@<pkg>/m.malloy": source({ name: "base" }),
            "ext@<pkg>/m.malloy": source({ name: "ext" }),
            "down@<pkg>/m.malloy": source({
               name: "down",
               sourceEntityId: "d".repeat(64),
               stringReads: reads("ext"),
            }),
         },
      });
      const candidate = snapshot({
         sources: {
            "base@<pkg>/m.malloy": source({ name: "base" }),
            "down@<pkg>/m.malloy": source({
               name: "down",
               sourceEntityId: "d".repeat(64),
               stringReads: reads("base"),
            }),
         },
      });
      expect(classes(diffPlans(base, candidate))).toEqual([
         "E1_inherited_only_left_plan",
         "E1_inherited_only_left_plan",
      ]);
      const other = snapshot({
         sources: {
            ...candidate.sources,
            "down@<pkg>/m.malloy": source({
               name: "down",
               sourceEntityId: "d".repeat(64),
               stringReads: reads("elsewhere"),
            }),
         },
      });
      expect(classes(diffPlans(base, other))).toContain("unexpected");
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
            digest: expect.stringMatching(/^[0-9a-f]{64}$/),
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

   describe("E10", () => {
      // `m.malloy` declares `base`; `i.malloy` imports it. Their `##` layers
      // for a fact are equal unless a case says otherwise.
      const moved = (
         over: Partial<SnapshotSource>,
         layers: Partial<Record<"freshness" | "queryMetadata", string>> = {},
         imports: Record<string, string[]> = { "i.malloy": ["m.malloy"] },
         before: Partial<SnapshotSource> = {},
      ) => {
         const files = {
            imports,
            layers: {
               "m.malloy": { freshness: "", queryMetadata: "" },
               "i.malloy": {
                  freshness: layers.freshness ?? "",
                  queryMetadata: layers.queryMetadata ?? "",
               },
            },
         };
         return classes(
            diffPlans(
               snapshot({
                  ...files,
                  sources: {
                     "base@<pkg>/m.malloy": source({ name: "base", ...before }),
                  },
               }),
               snapshot({
                  ...files,
                  sources: {
                     "base@<pkg>/m.malloy": source({
                        name: "base",
                        ...before,
                        ...over,
                     }),
                  },
               }),
            ),
         );
      };
      const IMPORTER_FRESHNESS = { freshness: '## freshness.window="1h"' };

      it("a freshness or queryMetadata move where an importer's layer differs from the declaring file's", () => {
         expect(
            moved(
               { freshness: { window: "1h" } },
               IMPORTER_FRESHNESS,
               undefined,
               { freshness: { window: "24h" } },
            ),
         ).toEqual(["E10_declaring_file_layers"]);
         expect(
            moved(
               { queryMetadata: { team: "x" } },
               { queryMetadata: "## query_metadata.team=y" },
            ),
         ).toEqual(["E10_declaring_file_layers"]);
      });

      it("not when no importer's layer text differs, or nothing imports the file", () => {
         expect(
            moved({ freshness: { window: "1h" } }, {}, undefined, {
               freshness: { window: "24h" },
            }),
         ).toEqual(["unexpected"]);
         expect(
            moved(
               { freshness: { window: "1h" } },
               IMPORTER_FRESHNESS,
               {},
               {
                  freshness: { window: "24h" },
               },
            ),
         ).toEqual(["unexpected"]);
      });

      it("never a loosening: a longer or dropped window, or a staler fallback", () => {
         for (const [before, after] of [
            [{ window: "1h" }, { window: "24h" }],
            [{ window: "1h" }, null],
            [
               { window: "1h", fallback: "live" },
               { window: "1h", fallback: "stale_ok" },
            ],
            [{ window: "1h", fallback: "fail" }, { window: "1h" }],
            [{ window: "soon" }, { window: "1h" }],
         ]) {
            expect(
               moved({ freshness: after }, IMPORTER_FRESHNESS, undefined, {
                  freshness: before,
               }),
            ).toEqual(["unexpected"]);
         }
      });

      it("never a gate move, however the layers differ", () => {
         expect(
            moved(
               {
                  gate: {
                     classification: "ungated",
                     attributed: false,
                     inheritedRowFilter: false,
                  },
               },
               { freshness: "x", queryMetadata: "y" },
               undefined,
               {
                  gate: {
                     classification: "row_level",
                     attributed: true,
                     inheritedRowFilter: true,
                  },
               },
            ),
         ).toEqual(["unexpected"]);
      });

      it("never an address", () => {
         expect(
            moved({ sourceEntityId: "9".repeat(64) }, IMPORTER_FRESHNESS),
         ).toEqual(["unexpected"]);
      });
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

   describe("E15: a storage= result over a pair table in its destination, now planned", () => {
      const PAIR = "orders@<pkg>/m.malloy";
      const VIEW = "s__by_id__view@<pkg>/m.malloy.persist-view.malloy";
      const pair = (storage: string | undefined) =>
         source({
            name: "orders",
            origin: "materialize",
            kind: "pair",
            annotationFields: storage ? { storage } : {},
            sourceEntityId: "b".repeat(64),
         });
      const view = source({
         name: "s__by_id__view",
         origin: "view",
         kind: "view",
         annotationFields: { storage: "lake" },
         sourceEntityId: "c".repeat(64),
         dependsOn: [PAIR],
      });
      const notBuilt = {
         code: "persist-view-not-built",
         subject: "s -> by_id",
         message:
            '#@ persist on view "by_id" of source "s" is not built, so the view is served live',
         tier: "warn",
      };
      const advisory = {
         code: "materialization-destination-missing",
         subject: "s__by_id__view",
         message:
            'declares storage="lake", but this environment configures no storage destination of that name',
         tier: "warn",
      };
      const base = (over: Partial<PlanSnapshot> = {}) =>
         snapshot({
            persistLeg: "v2",
            sources: { [PAIR]: pair("lake") },
            refused: {
               [VIEW]: {
                  name: "s__by_id__view",
                  reason: "upstream_table_unusable",
               },
            },
            findings: [notBuilt],
            ...over,
         });
      const candidate = (upstream = pair("lake"), v = view) =>
         snapshot({
            persistLeg: "v2",
            sources: { [PAIR]: upstream, [VIEW]: v },
            findings: [advisory],
         });

      it("the source, its warning gone and its table's advisory, from a v2 base", () => {
         const rows = diffAny(base(), candidate());
         expect(classes(rows)).toEqual([
            "E15_storage_over_pair_table_planned",
            "E15_storage_over_pair_table_planned",
            "E15_storage_over_pair_table_planned",
         ]);
         expect(onlyExpected(rows)).toBe(true);
      });

      it("not over a plain #(materialize) table, nor one in another destination, nor a source the base did not refuse", () => {
         const plain = { ...pair("lake"), kind: "materialize" };
         for (const rows of [
            diffAny(base(), candidate(plain)),
            diffAny(base(), candidate(pair("other"))),
            diffAny(base({ refused: {} }), candidate()),
         ]) {
            expect(classes(rows)).toContain("unexpected");
            expect(classes(rows)).not.toContain(
               "E15_storage_over_pair_table_planned",
            );
         }
      });

      it("not a database view over a pair table", () => {
         const rows = diffAny(
            base(),
            candidate(pair("lake"), { ...view, annotationFields: {} }),
         );
         expect(classes(rows)).not.toContain(
            "E15_storage_over_pair_table_planned",
         );
      });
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

   it("E9: one deprecation warning per line where the base had one per measure", () => {
      const warning = (message: string) => ({
         code: "deprecated-preaggregate-annotation",
         subject: "orders",
         message,
         tier: "warn",
      });
      const rows = diffPlans(
         snapshot({ findings: [warning("old text")] }),
         snapshot({ findings: [warning("line one"), warning("line two")] }),
      );
      expect(classes(rows)).toEqual(["E9_preaggregate_warning_text"]);
      expect(rows[0].detail).toContain("1 -> 2");
   });

   it("E9: a #@ preaggregate refusal reworded as #(rollup)'s, the load failing either way", () => {
      const line = (message: string) => ({
         code: "rollup-unknown-grain",
         message,
         tier: "malformed",
      });
      expect(
         classes(
            diffPlans(
               snapshot({
                  loadFailed: true,
                  sources: {},
                  preaggregateMeasures: ["orders.total"],
                  findings: [
                     line(
                        "m.malloy: Measure `total` declares a grain of `nope`, which is not a dimension of `orders`.",
                     ),
                  ],
               }),
               snapshot({
                  loadFailed: true,
                  sources: {},
                  findings: [
                     line(
                        'm.malloy: #(rollup) on measure "total" of source "orders": the grain names `nope`, which is not a dimension of the source.',
                     ),
                  ],
               }),
            ),
         ),
      ).toEqual(["E9_preaggregate_warning_text"]);
   });

   it("not E9: a changed subject, tier or code, or a load outcome that moved", () => {
      const warning = (over: Partial<SnapshotFinding>) => ({
         code: "rollup-not-built",
         subject: "total",
         message: "old text",
         tier: "unservable",
         ...over,
      });
      for (const changed of [
         { subject: "orders.total", message: "new text" },
         { tier: "warn", message: "new text" },
         { code: "rollup-invalid", message: "new text" },
      ]) {
         expect(
            classes(
               diffPlans(
                  snapshot({ findings: [warning({})] }),
                  snapshot({ findings: [warning(changed)] }),
               ),
            ),
         ).toEqual(["unexpected", "unexpected"]);
      }
      const malformed = (message: string) => ({
         code: "rollup-invalid",
         subject: "orders",
         message,
         tier: "malformed",
      });
      expect(
         classes(
            diffPlans(
               snapshot({
                  loadFailed: true,
                  sources: {},
                  findings: [malformed("old text")],
               }),
               snapshot({ findings: [malformed("new text")] }),
            ),
         ),
      ).not.toContain("E9_preaggregate_warning_text");
   });

   it("not E9: a reworded rollup-* finding a #(rollup) line raised, not a #@ preaggregate one", () => {
      const finding = (message: string) => ({
         code: "rollup-not-built",
         subject: "orders.total",
         message,
         tier: "unservable",
      });
      const pair = (measures: string[]) =>
         classes(
            diffPlans(
               snapshot({
                  preaggregateMeasures: measures,
                  findings: [finding("old text")],
               }),
               snapshot({
                  preaggregateMeasures: measures,
                  findings: [finding("new text")],
               }),
            ),
         );
      expect(pair(["orders.total"])).toEqual(["E9_preaggregate_warning_text"]);
      expect(pair([])).toEqual(["unexpected", "unexpected"]);
      expect(pair(["orders.other"])).toEqual(["unexpected", "unexpected"]);
   });

   describe("E11: a #@ preaggregate line judged by #(rollup)'s rules alone", () => {
      const rollup = (name: string, base = "orders", grain = ["region"]) =>
         source({
            name,
            origin: "rollup",
            kind: "rollup",
            sourceEntityId: "r".repeat(64),
            compilerKey: "r".repeat(64),
            rollupOf: { base, grain },
         });
      // The grains the package's `#@ preaggregate` lines declare.
      const preaggregateGrains = { orders: [["region"]] };
      const advisory = (subject: string) => ({
         code: "materialization-destination-missing",
         subject,
         message: `The rollup of \`orders\` declares storage="lake"`,
         tier: "warn",
      });

      it("a fan-out source's rollups, refused by v1, now planned", () => {
         const base = snapshot({
            preaggregateMeasures: ["orders.total"],
            preaggregateGrains,
            refused: {
               "orders@<pkg>/m.malloy.preaggregate.malloy": {
                  name: "orders",
                  reason: "join_not_in_grain",
               },
            },
            findings: [
               {
                  code: "rollup-not-built",
                  subject: "orders",
                  message:
                     "Source `orders` declares `#@ preaggregate` but joins `c` with a fan-out join. A rollup over a fan-out join can return a wrong total.",
                  tier: "unservable",
               },
            ],
         });
         const candidate = snapshot({
            preaggregateMeasures: ["orders.total"],
            preaggregateGrains,
            sources: {
               "base@<pkg>/m.malloy": source({ name: "base" }),
               "orders__rollup__region__1@<pkg>/m.malloy.preaggregate.malloy":
                  rollup("orders__rollup__region__1"),
            },
            findings: [advisory("orders__rollup__region__1")],
         });
         const rows = diffPlans(base, candidate);
         expect(classes(rows)).toEqual([
            "E11_preaggregate_judged_as_rollup",
            "E11_preaggregate_judged_as_rollup",
            "E11_preaggregate_judged_as_rollup",
            "E11_preaggregate_judged_as_rollup",
         ]);
         // A rollup of a source no finding names stays unexpected.
         const other = snapshot({
            ...candidate,
            sources: {
               ...candidate.sources,
               "items__rollup__a__2@<pkg>/m.malloy.preaggregate.malloy": rollup(
                  "items__rollup__a__2",
                  "items",
               ),
            },
         });
         expect(classes(diffPlans(base, other))).toContain("unexpected");
         // Nor does a rollup of the named source at a grain no
         // `#@ preaggregate` line declares.
         const extraGrain = snapshot({
            ...candidate,
            sources: {
               ...candidate.sources,
               "orders__rollup__category__3@<pkg>/m.malloy.preaggregate.malloy":
                  rollup("orders__rollup__category__3", "orders", ["category"]),
            },
            findings: [
               ...candidate.findings,
               advisory("orders__rollup__category__3"),
            ],
         });
         const extra = diffPlans(base, extraGrain).filter((r) =>
            r.sourceID.startsWith("orders__rollup__category__3"),
         );
         expect(extra.map((r) => r.class)).toEqual([
            "unexpected",
            "unexpected",
         ]);
      });

      it("a load v1 failed for a grain through a join, conflicting placements or a quoted storage=, now loading", () => {
         for (const [code, message] of [
            [
               "rollup-unknown-grain",
               "m.malloy: Measure `total` declares a grain of `cust.segment`, which reaches through the join `cust`. Pre-aggregating across a join is not supported.",
            ],
            [
               "rollup-invalid",
               "m.malloy: Measures on `orders` declare `#@ preaggregate` at the grain `region` with different storage destinations: `lake`, `other`.",
            ],
            [
               "rollup-invalid",
               "m.malloy: Measures on `orders` declare `#@ preaggregate` at the grain `region` with different containers (`name=` or `namespace=`): `a`, `b`.",
            ],
            [
               "rollup-invalid",
               "m.malloy: Measure `total` declares `#@ preaggregate storage=` naming a destination that contains a quote or backslash. Rename the destination.",
            ],
         ]) {
            const base = snapshot({
               loadFailed: true,
               sources: {},
               preaggregateMeasures: ["orders.total"],
               preaggregateGrains,
               findings: [{ code, message, tier: "malformed" }],
            });
            const candidate = snapshot({
               preaggregateMeasures: ["orders.total"],
               preaggregateGrains,
               sources: {
                  "base@<pkg>/m.malloy": source({ name: "base" }),
                  "orders__rollup__region__1@<pkg>/m.malloy.preaggregate.malloy":
                     rollup("orders__rollup__region__1"),
               },
               findings: [
                  {
                     code: "deprecated-preaggregate-annotation",
                     subject: "orders",
                     message: "Measure `total` uses `#@ preaggregate`",
                     tier: "deprecated",
                  },
               ],
            });
            const rows = diffPlans(base, candidate);
            expect(rows.length, message).toBeGreaterThan(2);
            expect(onlyExpected(rows), message).toBe(true);
            expect(new Set(classes(rows)), message).toEqual(
               new Set(["E11_preaggregate_judged_as_rollup"]),
            );
            const extraGrain = diffPlans(base, {
               ...candidate,
               sources: {
                  ...candidate.sources,
                  "orders__rollup__category__3@<pkg>/m.malloy.preaggregate.malloy":
                     rollup("orders__rollup__category__3", "orders", [
                        "category",
                     ]),
               },
            });
            expect(
               extraGrain
                  .filter((r) =>
                     r.sourceID.startsWith("orders__rollup__category"),
                  )
                  .map((r) => r.class),
               message,
            ).toEqual(["unexpected"]);
         }
      });

      it("never when the base also failed for another reason, or for a #@ preaggregate finding of another rule", () => {
         const grain = {
            code: "rollup-unknown-grain",
            message:
               "m.malloy: Measure `total` declares a grain of `cust.segment`, which reaches through the join `cust`.",
            tier: "malformed",
         };
         const candidate = snapshot({ preaggregateMeasures: ["orders.total"] });
         const alsoBroken = snapshot({
            loadFailed: true,
            sources: {},
            preaggregateMeasures: ["orders.total"],
            preaggregateGrains,
            findings: [
               grain,
               {
                  code: "persist-invalid",
                  message: '#@ persist source "q" is broken',
                  tier: "malformed",
               },
            ],
         });
         expect(classes(diffPlans(alsoBroken, candidate))).toContain(
            "unexpected",
         );
         const otherRule = snapshot({
            loadFailed: true,
            sources: {},
            preaggregateMeasures: ["orders.total"],
            preaggregateGrains,
            findings: [
               {
                  code: "rollup-unknown-grain",
                  message:
                     "m.malloy: Measure `total` declares a grain of `nope`, which is not a dimension of `orders`.",
                  tier: "malformed",
               },
            ],
         });
         expect(classes(diffPlans(otherRule, candidate))).not.toContain(
            "E11_preaggregate_judged_as_rollup",
         );
      });
   });

   describe("E12: an incremental declaration judged on a source the plan refuses", () => {
      const refusedBase = () =>
         snapshot({
            sources: {},
            refused: {
               "q@<pkg>/m.malloy": { name: "q", reason: "free_parameter" },
            },
            findings: [
               {
                  code: "persist-not-built",
                  subject: "q",
                  message:
                     "Source 'q' cannot be materialized into a storage destination: it has unbound parameter(s) 'p'.",
                  tier: "unservable",
               },
            ],
         });
      const failing = (message: string) =>
         snapshot({
            loadFailed: true,
            sources: {},
            findings: [{ code: "persist-invalid", message, tier: "malformed" }],
         });

      it('the load now failing on refresh="incremental" with no watermark=, on a source refused free_parameter', () => {
         const rows = diffPlans(
            refusedBase(),
            failing(
               '#@ persist source "q" declares refresh="incremental" but no watermark=. An incremental refresh derives its range from a monotone non-decreasing output dimension.',
            ),
         );
         expect(rows.length).toBe(4);
         expect(new Set(classes(rows))).toEqual(
            new Set(["E12_incremental_judged_on_refused"]),
         );
      });

      it("never for a rejection of another source, or another failure", () => {
         expect(
            classes(
               diffPlans(
                  refusedBase(),
                  failing(
                     '#@ persist source "other" declares refresh="incremental" but no watermark=.',
                  ),
               ),
            ),
         ).not.toContain("E12_incremental_judged_on_refused");
         expect(
            classes(
               diffPlans(
                  refusedBase(),
                  failing('#@ persist source "q" reads the environment'),
               ),
            ),
         ).not.toContain("E12_incremental_judged_on_refused");
      });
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

   describe("a string read's held names", () => {
      const read = (held?: string[]) => ({
         upstream: "up@<pkg>/m.malloy",
         names: ["region"],
         ...(held ? { held } : {}),
         need: "equality",
      });
      const withReads = (...reads: object[]) =>
         snapshot({
            sources: {
               "base@<pkg>/m.malloy": source({
                  name: "base",
                  stringReads: { reads },
               }),
            },
         });

      it("absent on one side and equal to names on the other is no move", () => {
         expect(
            diffPlans(withReads(read()), withReads(read(["region"]))),
         ).toEqual([]);
         expect(
            diffPlans(withReads(read(["region"])), withReads(read())),
         ).toEqual([]);
      });

      it("differing from names, or from the other side's, is unexpected", () => {
         for (const [b, c] of [
            [read(), read(["region", "r"])],
            [read(["region"]), read(["r"])],
            [read(["region", "r"]), read()],
         ]) {
            const rows = diffPlans(withReads(b), withReads(c));
            expect(classes(rows)).toEqual(["unexpected"]);
            expect(rows[0].detail).toContain("stringReads moved");
         }
      });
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

   it("E1: the retained source's freshness narrowed to an inherited-only source's that left the plan", () => {
      const base = snapshot({
         sources: {
            "base@<pkg>/m.malloy": source({
               name: "base",
               freshness: { window: "24h" },
            }),
            "ext@<pkg>/m.malloy": source({
               name: "ext",
               freshness: { window: "1h", fallback: "live" },
            }),
         },
      });
      const folded = (freshness: unknown) =>
         snapshot({
            sources: {
               "base@<pkg>/m.malloy": source({ name: "base", freshness }),
            },
         });
      expect(
         classes(diffPlans(base, folded({ window: "1h", fallback: "live" }))),
      ).toEqual(["E1_inherited_only_left_plan", "E1_inherited_only_left_plan"]);
      // Any other move of the retained source's freshness is unexpected.
      expect(
         classes(diffPlans(base, folded({ window: "2h", fallback: "live" }))),
      ).toContain("unexpected");
   });

   it("E1: planned sources at one address both carrying their table's folded freshness", () => {
      const at = (freshness: unknown, name: string) =>
         source({ name, freshness });
      const base = snapshot({
         sources: {
            "base@<pkg>/m.malloy": at(
               { window: "5s", fallback: "stale_ok" },
               "base",
            ),
            "twin@<pkg>/m.malloy": at(null, "twin"),
         },
      });
      const folded = { window: "5s", fallback: "live" };
      const candidate = snapshot({
         sources: {
            "base@<pkg>/m.malloy": at(folded, "base"),
            "twin@<pkg>/m.malloy": at(folded, "twin"),
         },
      });
      expect(classes(diffPlans(base, candidate))).toEqual([
         "E1_inherited_only_left_plan",
         "E1_inherited_only_left_plan",
      ]);
      // A different fallback is not the fold.
      const other = snapshot({
         sources: {
            "base@<pkg>/m.malloy": at(
               { window: "5s", fallback: "stale_ok" },
               "base",
            ),
            "twin@<pkg>/m.malloy": at(
               { window: "5s", fallback: "stale_ok" },
               "twin",
            ),
         },
      });
      expect(classes(diffPlans(base, other))).toContain("unexpected");
   });

   it("E1: never an extension the ownership rule counts as owning a table, or one no owner was recorded for", () => {
      const base = snapshot({
         sources: {
            "base@<pkg>/m.malloy": source({ name: "base" }),
            "ext@<pkg>/m.malloy": source({ name: "ext" }),
         },
      });
      for (const tableOwners of <Record<string, string>[]>[
         { "ext@<pkg>/m.malloy": "persist" },
         { "ext@<pkg>/m.malloy": "ambiguous" },
         {},
      ]) {
         expect(
            classes(diffPlans(base, snapshot({ tableOwners }))),
            JSON.stringify(tableOwners),
         ).toEqual(["unexpected"]);
      }
      expect(
         classes(diffPlans(base, snapshot({ tableOwners: undefined }))),
      ).toEqual(["unexpected"]);
   });

   it("E1: a string read is mapped by the source's exact name, whatever characters it holds", () => {
      const reads = (upstream: string) => ({
         reads: [
            {
               upstream: `${upstream}@${testFileURL("x", "m.malloy")}`,
               column: "c",
            },
         ],
      });
      const plan = (sources: Record<string, SnapshotSource>) =>
         snapshot({
            declarations: { "m.malloy#a.b": "base" },
            tableOwners: { "a.b@<pkg>/m.malloy": "none" },
            sources: {
               "base@<pkg>/m.malloy": source({ name: "base" }),
               ...sources,
            },
         });
      const down = (upstream: string) => ({
         "down@<pkg>/m.malloy": source({
            name: "down",
            sourceEntityId: "d".repeat(64),
            stringReads: reads(upstream),
         }),
      });
      const base = plan({
         "a.b@<pkg>/m.malloy": source({ name: "a.b" }),
         ...down("a.b"),
      });
      expect(classes(diffPlans(base, plan(down("base"))))).toEqual([
         "E1_inherited_only_left_plan",
         "E1_inherited_only_left_plan",
      ]);
      // `a.b` as a pattern would match `aXb`: a read of `aXb` is not E1.
      const decoy = plan({
         "a.b@<pkg>/m.malloy": source({ name: "a.b" }),
         ...down("aXb"),
      });
      expect(classes(diffPlans(decoy, plan(down("base"))))).toContain(
         "unexpected",
      );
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

   it("E1: an extension declared in another file it does not import does not count", () => {
      const sources = {
         "base@<pkg>/a.malloy": source({ name: "base", modelPath: "a.malloy" }),
         "ext@<pkg>/b.malloy": source({ name: "ext", modelPath: "b.malloy" }),
      };
      const kept = { "base@<pkg>/a.malloy": sources["base@<pkg>/a.malloy"] };
      // `ext is base` is declared in c.malloy; b.malloy imports nothing.
      const unrelated = { "c.malloy#ext": "base" };
      expect(
         classes(
            diffPlans(
               snapshot({ sources, declarations: unrelated, imports: {} }),
               snapshot({
                  sources: kept,
                  declarations: unrelated,
                  imports: {},
               }),
            ),
         ),
      ).toEqual(["unexpected"]);
      // Declared in b.malloy, extending a.malloy's `base`, which it imports.
      const own = { "b.malloy#ext": "base" };
      const imports = { "b.malloy": ["a.malloy"] };
      expect(
         classes(
            diffPlans(
               snapshot({ sources, declarations: own, imports }),
               snapshot({ sources: kept, declarations: own, imports }),
            ),
         ),
      ).toEqual(["E1_inherited_only_left_plan"]);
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
   const moved = (sql: string) =>
      diffPlans(
         snapshot(),
         snapshot({
            sources: { "base@<pkg>/m.malloy": source({ name: "base", sql }) },
         }),
      );

   it("matches the package, sourceID, class and digest exactly, and only that row", () => {
      const rows = moved("SELECT 2");
      const [row] = rows;
      const accept = {
         package: "pd",
         sourceID: row.sourceID,
         class: row.class,
         digest: row.digest!,
      };
      expect(withAccepted(rows, [accept], "pd")[0].accepted).toBe(true);
      expect(onlyExpectedOrAccepted(withAccepted(rows, [accept], "pd"))).toBe(
         true,
      );
      // Another fixture's row of the same `<pkg>` sourceID.
      expect(withAccepted(rows, [accept], "other")[0].accepted).toBeUndefined();
      expect(
         onlyExpectedOrAccepted(withAccepted(rows, [accept], "other")),
      ).toBe(false);
   });

   it("a different change whose cut detail is the same does not match", () => {
      const prefix = `SELECT ${"x, ".repeat(60)}`;
      const one = moved(`${prefix} 1`);
      const two = moved(`${prefix} 2`);
      expect(one[0].detail).toBe(two[0].detail);
      expect(one[0].digest).not.toBe(two[0].digest);
      const accept = {
         package: "pd",
         sourceID: one[0].sourceID,
         class: one[0].class,
         digest: one[0].digest!,
      };
      expect(withAccepted(two, [accept], "pd")[0].accepted).toBeUndefined();
   });
});

describe("settings profiles", () => {
   it("parses address-dest=, optional", () => {
      expect(parseProfile("address-dest=true")).toEqual({
         addressIncludesDestination: true,
      });
      expect(parseProfile("")).toEqual({});
      expect(() => parseProfile("address-dest=maybe")).toThrow();
      expect(() => parseProfile("storage=on")).toThrow();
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
            profile: "address-dest=true",
            baseRoot: root,
            candidateRoot: root,
            packageDir: pkg,
         });
         expect(result.rows).toEqual([]);
         expect(result.exitCode).toBe(0);
         expect(result.base.version).toBe(result.candidate.version);
         // Not vacuous: both sides planned the package's sources (the
         // persisted source and the materialized one; the extension that
         // only inherits #@ persist has no table of its own).
         expect(result.base.sources).toBeGreaterThanOrEqual(2);
         expect(result.candidate.sources).toBe(result.base.sources);
      },
      { timeout: 120000 },
   );

   it("reads an older base's string read, upstream at the staged path and no held names, as the candidate's", async () => {
      // Each side's runner prints a fixed snapshot: the base names the read's
      // upstream by the stage's file URL, as releases before the snapshot
      // normalized string reads did, and has no `held`.
      const side = (upstream: string, held: boolean) => {
         const root = fs.mkdtempSync(path.join(os.tmpdir(), "plan-diff-side-"));
         dirs.push(root);
         const scripts = path.join(root, "packages", "server", "scripts");
         fs.mkdirSync(scripts, { recursive: true });
         const read = {
            upstream: "UPSTREAM",
            names: ["region"],
            ...(held ? { held: ["region"] } : {}),
            need: "equality",
         };
         const snap = snapshot({
            sources: {
               "base@<pkg>/m.malloy": source({
                  name: "base",
                  stringReads: { reads: [read] },
               }),
            },
         });
         fs.writeFileSync(
            path.join(scripts, "v1-cutover-conformance.ts"),
            [
               'import { pathToFileURL } from "url";',
               'if (process.argv.includes("--help")) { console.log("--plan-snapshot"); process.exit(0); }',
               'const stage = process.argv[process.argv.indexOf("--stage") + 1];',
               'const pkg = pathToFileURL(stage + "/env/pkg").href;',
               `const upstream = ${JSON.stringify(upstream)}.replace("PKG", pkg);`,
               `console.log(JSON.stringify(${JSON.stringify(snap)}).replace("UPSTREAM", upstream));`,
               "",
            ].join("\n"),
         );
         return root;
      };
      const pkg = fs.mkdtempSync(path.join(os.tmpdir(), "plan-diff-pkg-"));
      dirs.push(pkg);
      const result = await runPlanDiff({
         baseRoot: side("up@PKG/m.malloy", false),
         candidateRoot: side("up@<pkg>/m.malloy", true),
         packageDir: pkg,
      });
      expect(result.rows).toEqual([]);
      expect(result.exitCode).toBe(0);
   });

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
