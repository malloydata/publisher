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
         "E10_declaring_file_layers",
         "E12_incremental_judged_on_refused",
         "E13_unbound_parameter_refused",
         "E14_unkeyable_refused_by_name",
         "E15_storage_over_pair_table_planned",
         "F1_address_scheme_changed",
         "F2_parent_edge_added",
         "F3_shared_address_split",
         "F4_build_reads_parent",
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

      it("a database #(materialize) source the base planned: its refusal and its warning, from a v1 or a v2 base", () => {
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
            '#(materialize) on source "ext" is not built: it inherits #(materialize)',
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
         code: "incremental-shared-address",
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
         message: `m.malloy: #(materialize) source "${subject}" is not a source Malloy can materialize.`,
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
            [
               { window: "1h", fallback: "refuse" },
               { window: "1h", fallback: "live" },
            ],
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
            '#(materialize) on view "by_id" of source "s" is not built, so the view is served live',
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
               '#(materialize) source "q" declares refresh="incremental" but no watermark=. An incremental refresh derives its range from a monotone non-decreasing output dimension.',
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
                     '#(materialize) source "other" declares refresh="incremental" but no watermark=.',
                  ),
               ),
            ),
         ).not.toContain("E12_incremental_judged_on_refused");
         expect(
            classes(
               diffPlans(
                  refusedBase(),
                  failing('#(materialize) source "q" reads the environment'),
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
               { window: "5s", fallback: "live" },
               "base",
            ),
            "twin@<pkg>/m.malloy": at(
               { window: "10s", fallback: "refuse" },
               "twin",
            ),
         },
      });
      // The narrowest window and the strictest fallback.
      const folded = { window: "5s", fallback: "refuse" };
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
               { window: "5s", fallback: "live" },
               "base",
            ),
            "twin@<pkg>/m.malloy": at(
               { window: "5s", fallback: "live" },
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
         message: `m.malloy: #(materialize) source "${s}" is not a source Malloy can materialize.`,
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
                  code: "incremental-shared-address",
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
               '#(materialize) name="pd_by_category"',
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
         // only inherits #(materialize) has no table of its own).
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

describe("F1: across the address flip", () => {
   const TEXT = "b".repeat(64);
   const ID = "base@<pkg>/m.malloy";
   const flip = (candidate: Partial<SnapshotSource>) =>
      diffAny(
         snapshot({ persistLeg: "v2" }),
         snapshot({
            persistLeg: "v2",
            sources: { [ID]: source({ name: "base", ...candidate }) },
         }),
         { flip: true },
      );

   it("accepts the address moving to the text address, and nothing else", () => {
      const rows = flip({ textAddress: TEXT });
      expect(classes(rows)).toEqual(["F1_address_scheme_changed"]);
      expect(onlyExpected(rows)).toBe(true);
   });

   it("takes no row when the text address equals the base's address", () => {
      expect(flip({ textAddress: ADDR })).toEqual([]);
   });

   it("reads a flipped candidate's address from its sourceEntityId", () => {
      expect(
         classes(flip({ sourceEntityId: TEXT, addressScheme: "stored/1" })),
      ).toEqual(["F1_address_scheme_changed"]);
      expect(
         classes(
            flip({
               sourceEntityId: TEXT,
               textAddress: TEXT,
               addressScheme: "stored/1",
            }),
         ),
      ).toEqual(["F1_address_scheme_changed"]);
   });

   it("is unexpected for a flipped candidate whose wire address is not its text address", () => {
      const rows = flip({
         sourceEntityId: "c".repeat(64),
         textAddress: TEXT,
         addressScheme: "stored/1",
      });
      expect(classes(rows)).toEqual(["unexpected"]);
      expect(rows[0].detail).toContain("is not its text address");
   });

   it("is unexpected for a source with no text address, saying why", () => {
      expect(classes(flip({}))).toEqual(["unexpected"]);
      const rows = flip({
         textAddressMissing: "the plan that computes it failed: boom",
      });
      expect(classes(rows)).toEqual(["unexpected"]);
      expect(rows[0].detail).toContain("boom");
      // Its own sourceEntityId, equal to the base's, is no pass.
      expect(classes(flip({ sourceEntityId: TEXT }))).toEqual(["unexpected"]);
   });

   it("leaves a diff without --flip unaffected by a missing text address", () => {
      const rows = diffAny(
         snapshot({ persistLeg: "v2" }),
         snapshot({
            persistLeg: "v2",
            sources: {
               [ID]: source({
                  name: "base",
                  textAddressMissing: "the plan that computes it failed",
               }),
            },
         }),
      );
      expect(rows).toEqual([]);
   });

   it("compares no table name with a base whose release could not look it up", () => {
      const named = (over: Partial<SnapshotSource>) => ({
         persistLeg: "v2" as const,
         sources: {
            [ID]: source({
               name: "base",
               addressScheme: "publisher-stored/1",
               textAddress: ADDR,
               ...over,
            }),
         },
      });
      const to = (base: Partial<SnapshotSource>, now = {}) =>
         diffAny(snapshot(named(base)), snapshot(named(now)));
      // Its plan compiled again gave another address than the wire's.
      expect(to({ tableName: undefined, textAddress: TEXT })).toEqual([]);
      // Any other base records names, so an absent one is a fact.
      for (const [base, now] of [
         [{ tableName: undefined }, {}],
         [{ tableName: undefined, textAddress: undefined }, {}],
         [{}, { tableName: undefined }],
         [{ tableName: "t2", textAddress: TEXT }, {}],
      ]) {
         const rows = to(base, now);
         expect(classes(rows)).toEqual(["unexpected"]);
         expect(rows[0].detail).toContain("tableName moved");
      }
   });

   it("requires every other fact byte-identical", () => {
      for (const moved of [
         { compilerKey: "c".repeat(64) },
         { sql: "SELECT 2" },
         { tableName: "t2" },
         { refresh: "incremental" },
         { incremental: { watermark: "at" } },
      ] as Partial<SnapshotSource>[]) {
         const rows = flip({ textAddress: TEXT, ...moved });
         expect(classes(rows)).toContain("unexpected");
         expect(classes(rows)).toContain("F1_address_scheme_changed");
      }
   });

   /** The flip's diff of `base` gaining an edge to `edge`, with `extra` on the candidate. */
   const added = (
      edge: string,
      extra: Partial<SnapshotSource>,
      parent: Partial<SnapshotSource> = {},
   ) => {
      const other = "other@<pkg>/m.malloy";
      return diffAny(
         snapshot({
            persistLeg: "v2",
            sources: {
               [ID]: source({ name: "base" }),
               [other]: source({ name: "other", ...parent }),
            },
         }),
         snapshot({
            persistLeg: "v2",
            sources: {
               [ID]: source({
                  name: "base",
                  textAddress: TEXT,
                  dependsOn: [edge],
                  ...extra,
               }),
               [other]: source({ name: "other", textAddress: TEXT, ...parent }),
            },
         }),
         { flip: true },
      );
   };

   it("expects an edge the candidate adds to the parent its query reads", () => {
      const rows = added("other@<pkg>/m.malloy", { inputName: "other" });
      expect(classes(rows).sort()).toEqual([
         "F1_address_scheme_changed",
         "F1_address_scheme_changed",
         "F2_parent_edge_added",
      ]);
      expect(onlyExpected(rows)).toBe(true);
      // A persisted .sql() parent too, before the class it takes without the flip.
      const sql = added(
         "other@<pkg>/m.malloy",
         { inputName: "other" },
         { sqlSelect: true },
      );
      expect(classes(sql)).toContain("F2_parent_edge_added");
      expect(onlyExpected(sql)).toBe(true);
   });

   it("refuses an added edge to a source its query does not read, or to itself", () => {
      for (const rows of [
         added("other@<pkg>/m.malloy", {}),
         added("other@<pkg>/m.malloy", { inputName: "elsewhere" }),
         added(ID, { inputName: "base" }),
      ]) {
         expect(classes(rows)).toContain("unexpected");
         expect(classes(rows)).not.toContain("F2_parent_edge_added");
      }
   });

   const columns = (names: string[], indent: string) =>
      `${indent}SELECT \n${names.map((n) => `${indent}   base."${n}" as "${n}"`).join(",\n")}`;
   /** DuckDB SQL as Malloy writes it: `stages`, and a last select of `names` from the last one. */
   const sqlOf = (names: string[], ...stages: string[]) =>
      stages
         .map((body, i) => `${i ? "," : "WITH"} __stage${i} AS (\n${body}\n)\n`)
         .join("") +
      `${columns(names, "")}\nFROM __stage${stages.length - 1} as base\n`;
   const PARENT = `${columns(["id", "c"], "  ")}\n  FROM (SELECT 1 AS id, 'A' AS c) as base\n  GROUP BY 1,2`;
   const copyOf = (stage: number, names = ["id", "c"]) =>
      `${columns(names, "  ")}\n  FROM __stage${stage} as base`;
   const countOf = (stage: number, where = "") =>
      `  SELECT \n     base."c" as "c",\n     COUNT(1) as "n"\n  FROM __stage${stage} as base${where}\n  GROUP BY 1`;
   const childOf = (...stages: string[]) => sqlOf(["c", "n"], ...stages);
   const PARENT_SQL = sqlOf(["id", "c"], PARENT);
   const FROM_WAREHOUSE = childOf(PARENT, countOf(0));
   const READS_PARENT = childOf(PARENT, copyOf(0), countOf(1));
   /**
    * The rows of a source whose SQL was `was` and is `sql`, with a new edge to
    * its parent, whose SQL is `parent` on each side, and what `extra` says.
    */
   const overParent = (
      sql: string,
      extra: Partial<SnapshotSource> = {},
      was = FROM_WAREHOUSE,
      parent = { base: PARENT_SQL, candidate: PARENT_SQL },
   ) => {
      const other = "other@<pkg>/m.malloy";
      return diffAny(
         snapshot({
            persistLeg: "v2",
            sources: {
               [ID]: source({ name: "base", sql: was }),
               [other]: source({ name: "other", sql: parent.base }),
            },
         }),
         snapshot({
            persistLeg: "v2",
            sources: {
               [ID]: source({
                  name: "base",
                  textAddress: TEXT,
                  sql,
                  compilerKey: "c".repeat(64),
                  dependsOn: [other],
                  inputName: "other",
                  ...extra,
               }),
               [other]: source({
                  name: "other",
                  textAddress: TEXT,
                  sql: parent.candidate,
               }),
            },
         }),
         { flip: true },
      ).filter((r) => r.sourceID === ID);
   };

   it("expects the SQL and key of a source that now reads its parent's table", () => {
      const rows = overParent(READS_PARENT);
      expect(classes(rows).sort()).toEqual([
         "F1_address_scheme_changed",
         "F2_parent_edge_added",
         "F4_build_reads_parent",
         "F4_build_reads_parent",
      ]);
      expect(rows.map((r) => r.detail.split(" ")[0])).toEqual(
         expect.arrayContaining(["sql", "compilerKey"]),
      );
   });

   it("refuses that SQL without the new edge to the parent it reads", () => {
      for (const extra of [
         { dependsOn: [] },
         { inputName: undefined },
         { inputName: "elsewhere" },
      ]) {
         const rows = overParent(READS_PARENT, extra);
         expect(classes(rows)).toContain("unexpected");
         expect(classes(rows)).not.toContain("F4_build_reads_parent");
      }
   });

   it("expects it of a source whose parent reads its own parent's table too", () => {
      const last = `  SELECT \n     base."n" as "n"\n  FROM __stage`;
      const rows = overParent(
         sqlOf(
            ["n"],
            PARENT,
            copyOf(0),
            countOf(1),
            copyOf(2, ["c", "n"]),
            `${last}3 as base`,
         ),
         {},
         sqlOf(["n"], PARENT, countOf(0), `${last}1 as base`),
         { base: FROM_WAREHOUSE, candidate: READS_PARENT },
      );
      expect(classes(rows)).not.toContain("unexpected");
      expect(classes(rows)).toContain("F4_build_reads_parent");
   });

   it.each<{
      what: string;
      sql: string;
      was?: string;
      parent?: { base: string; candidate: string };
   }>([
      {
         what: "a filter",
         sql: childOf(PARENT, copyOf(0), countOf(1, ' WHERE base."id">1')),
      },
      {
         what: "a renamed column",
         sql: childOf(
            PARENT,
            copyOf(0).replace('as "c"', 'as "d"'),
            countOf(1),
         ),
      },
      {
         what: "a filter in the copy",
         sql: childOf(PARENT, `${copyOf(0)}\n  WHERE base."id">1`, countOf(1)),
      },
      {
         what: "another parent",
         sql: childOf(PARENT.replace("'A'", "'B'"), copyOf(0), countOf(1)),
      },
      {
         what: "a copy without a column that the next stage reads",
         sql: childOf(PARENT, copyOf(0, ["id"]), countOf(1)),
      },
      {
         what: "a copy without a column that nothing reads",
         sql: childOf(PARENT, copyOf(0, ["c"]), countOf(1)),
      },
      { what: "a copy lost", sql: FROM_WAREHOUSE, was: READS_PARENT },
      {
         what: "a copy of the source's own last stage",
         sql: childOf(PARENT, countOf(0), copyOf(1, ["c", "n"])),
      },
      {
         what: "a copy that nothing reads",
         sql: childOf(PARENT, copyOf(0), countOf(0)),
      },
      {
         what: "a second copy",
         sql: childOf(PARENT, copyOf(0), copyOf(1), countOf(2)),
      },
      {
         what: "a read of a stage inside the parent",
         sql: childOf(PARENT, countOf(0), copyOf(1, ["c", "n"]), countOf(0)),
         was: childOf(PARENT, countOf(0), countOf(0)),
         parent: { base: FROM_WAREHOUSE, candidate: FROM_WAREHOUSE },
      },
      // The parent stores its column "c" as "d".
      ...[
         { what: "a renamed column of the parent's", reads: "d" },
         { what: "its old name read past the rename", reads: "c" },
      ].map(({ what, reads }) => {
         const renamed = PARENT_SQL.replace(
            'base."c" as "c"\nFROM __',
            'base."c" as "d"\nFROM __',
         );
         return {
            what,
            sql: childOf(
               PARENT,
               copyOf(0).replace('as "c"', 'as "d"'),
               countOf(1).replace('base."c"', `base."${reads}"`),
            ),
            parent: { base: renamed, candidate: renamed },
         };
      }),
   ])("refuses $what beside the new edge", ({ sql, was, parent }) => {
      const rows = overParent(sql, {}, was, parent);
      expect(classes(rows)).toContain("F2_parent_edge_added");
      expect(rows.filter((r) => r.class === "unexpected")).toHaveLength(2);
      expect(classes(rows)).not.toContain("F4_build_reads_parent");
   });

   it("refuses a key that moves with the SQL unchanged, and any other fact", () => {
      const rows = overParent(FROM_WAREHOUSE);
      expect(classes(rows)).toContain("unexpected");
      expect(classes(rows)).not.toContain("F4_build_reads_parent");
      const named = overParent(READS_PARENT, { tableName: "t2" });
      expect(
         named.filter((r) => r.class === "unexpected").map((r) => r.detail),
      ).toEqual([expect.stringContaining("tableName moved")]);
   });

   it("still refuses an edge the candidate loses", () => {
      const other = "other@<pkg>/m.malloy";
      const rows = diffAny(
         snapshot({
            persistLeg: "v2",
            sources: {
               [ID]: source({ name: "base", dependsOn: [other] }),
               [other]: source({ name: "other" }),
            },
         }),
         snapshot({
            persistLeg: "v2",
            sources: {
               [ID]: source({ name: "base", textAddress: TEXT }),
               [other]: source({ name: "other", textAddress: TEXT }),
            },
         }),
         { flip: true },
      );
      expect(classes(rows)).toContain("unexpected");
   });

   const OLD = "pkg__m__other__p11111111";
   const OWN = "pkg__m__base__p22222222";
   /**
    * Two sources at one base address, `other` naming the shared table; on
    * the candidate `base` moves to `moved`, `other` to its own fields.
    */
   const split = (candidateOther: Partial<SnapshotSource>, moved = OWN) => {
      const other = "other@<pkg>/m.malloy";
      return diffAny(
         snapshot({
            persistLeg: "v2",
            sources: {
               [ID]: source({ name: "base", tableName: OLD }),
               [other]: source({ name: "other", tableName: OLD }),
            },
         }),
         snapshot({
            persistLeg: "v2",
            sources: {
               [ID]: source({
                  name: "base",
                  textAddress: TEXT,
                  tableName: moved,
               }),
               [other]: source({
                  name: "other",
                  tableName: OLD,
                  ...candidateOther,
               }),
            },
         }),
         { flip: true },
      );
   };
   const APART = { textAddress: "c".repeat(64) };

   it("expects a split source's own readable name, with a sharer keeping the old one", () => {
      const rows = split(APART);
      expect(classes(rows).sort()).toEqual([
         "F1_address_scheme_changed",
         "F1_address_scheme_changed",
         "F3_shared_address_split",
      ]);
      expect(onlyExpected(rows)).toBe(true);
   });

   it("refuses a table name that moves while the address is still shared", () => {
      const rows = split({ textAddress: TEXT });
      expect(classes(rows)).toContain("unexpected");
      expect(classes(rows)).not.toContain("F3_shared_address_split");
   });

   it("refuses a move to any name but the source's own readable one", () => {
      for (const moved of [
         "pkg__m__other__p33333333",
         "author_table",
         "pkg__m__base_x__p22222222",
         "pkg__m__x_base__p22222222",
      ]) {
         const rows = split(APART, moved);
         expect([moved, classes(rows)]).toContainEqual(
            expect.arrayContaining(["unexpected"]),
         );
         expect(classes(rows)).not.toContain("F3_shared_address_split");
      }
   });

   it("refuses a move when no sharer keeps the old name", () => {
      for (const other of [
         { ...APART, tableName: "pkg__m__other__p44444444" },
         { ...APART, tableName: undefined },
      ]) {
         const rows = split(other);
         expect(classes(rows)).not.toContain("F3_shared_address_split");
         expect(classes(rows)).toContain("unexpected");
      }
   });

   it("refuses a table name that moves with no address shared on the base", () => {
      const rows = flip({ textAddress: TEXT, tableName: "t2" });
      expect(classes(rows)).toContain("unexpected");
      expect(classes(rows)).not.toContain("F3_shared_address_split");
   });

   it("is not claimed without the flip's comparison", () => {
      const rows = diffAny(
         snapshot({ persistLeg: "v2" }),
         snapshot({
            persistLeg: "v2",
            sources: {
               [ID]: source({ name: "base", sourceEntityId: TEXT }),
            },
         }),
      );
      expect(classes(rows)).toEqual(["unexpected"]);
   });
});
