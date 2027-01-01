// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import {
   BASE,
   examplePlan,
   generatedPlans,
   PAIRED,
} from "../../../test_helpers/materialize_spec_models";
import {
   chainVerdict,
   sameComputedDefinition,
   storedParentOf,
} from "./materialize_plan";
import { derivePackagePlan } from "./build_plan";
import type { MaterializePlan, StoredParent } from "../domain/table_plans";
import { buildCopyText } from "./materialize_build_copy";

/**
 * An extension table of a `#(materialize)` parent is built over the parent's
 * table or refused at plan (`upstream_table_unusable`): `chainVerdict` has
 * no "build over the raw chain" outcome, and no planned extension is left
 * with neither a `buildsOver` nor a refusal.
 */

const packages = planPackages({}, { keepIncrementalUnbuildable: true });

const NOTES = `source: notes is duckdb.sql("""
  select * from (values (7, 1, 'late'), (8, 2, 'gift')) as t(note_id, order_id, topic)
""") extend { primary_key: note_id }`;

const DATED = `source: ev is duckdb.sql("select 1 as id, 'east' as region, timestamp '2026-01-01' as ts, 2.0 as amount")
`;

/** Each shape, and the extensions in it. */
const SHAPES: { label: string; files: string; extensions: string[] }[] = [
   {
      label: "one tier",
      files: `${BASE}
#(materialize)
source: orders is orders_raw
#(materialize)
source: ext is orders extend { dimension: big is amount > 10 }
`,
      extensions: ["ext"],
   },
   {
      label: "incremental",
      files: `${BASE}
#(materialize) refresh="incremental" watermark="order_date"
source: orders is orders_raw
#(materialize)
source: full_over_inc is orders extend { dimension: big is amount > 10 }
#(materialize) refresh="incremental" watermark="order_date"
source: inc_over_inc is orders extend { dimension: big is amount > 10 }
#(materialize)
source: o2 is orders_raw
#(materialize) refresh="incremental" watermark="order_date"
source: inc_over_full is o2 extend { dimension: big is amount > 10 }
`,
      extensions: ["full_over_inc", "inc_over_inc", "inc_over_full"],
   },
   {
      label: "incremental on different or renamed watermarks",
      files: `${DATED}
#(materialize) refresh="incremental" watermark="ts"
source: p is ev
#(materialize) refresh="incremental" watermark="id"
source: other_wm is p extend { dimension: big is amount > 1 }
#(materialize) refresh="incremental" watermark="t2"
source: renamed_wm is p extend { rename: t2 is ts }
`,
      extensions: ["other_wm", "renamed_wm"],
   },
   {
      label: "incremental and full extensions of an incremental parent",
      files: `${BASE}
#(materialize) refresh="incremental" watermark="order_date"
source: orders is orders_raw
#(materialize) refresh="incremental" watermark="order_date"
source: sinc is orders extend { dimension: big is amount > 10 }
#(materialize)
source: sfull is orders extend { dimension: big is amount > 10 }
`,
      extensions: ["sinc", "sfull"],
   },
   {
      label: "incremental over a pair-table parent",
      files: `${PAIRED}
#(materialize) inline=["lines"]
source: orders is orders_raw extend {
  primary_key: id
  join_many: lines on lines.order_id = id
}
#(materialize) refresh="incremental" watermark="order_date"
source: inc_ext is orders extend { dimension: big is amount > 10 }
`,
      extensions: ["inc_ext"],
   },
   {
      label: "pair-table parent",
      files: `${PAIRED}
#(materialize) inline=["lines"]
source: orders is orders_raw extend {
  primary_key: id
  join_many: lines on lines.order_id = id
}
#(materialize)
source: ext is orders extend { dimension: big is amount > 10 }
`,
      extensions: ["ext"],
   },
   {
      label: "pair-table parent through a path of two joins",
      files: `${PAIRED}
source: picks is duckdb.sql("""
  select * from (values (10, 1), (11, 3)) as t(pick_id, line_id)
""") extend { primary_key: pick_id }
source: lines_picked is lines extend {
  join_many: picks on picks.line_id = line_id
}
#(materialize) inline=["lp.picks"]
source: orders is orders_raw extend {
  primary_key: id
  join_many: lp is lines_picked on lp.order_id = id
}
#(materialize)
source: ext is orders extend { dimension: big is amount > 10 }
`,
      extensions: ["ext"],
   },
   {
      label: "parent and extension of several inlined paths (blocks)",
      files: `${PAIRED}
${NOTES}
#(materialize) inline=["lines", "notes"]
source: orders is orders_raw extend {
  primary_key: id
  join_many: lines on lines.order_id = id
  join_many: notes on notes.order_id = id
}
#(materialize)
source: ext is orders extend { dimension: big is amount > 10 }
#(materialize)
source: plain is orders_raw extend { primary_key: id }
#(materialize) inline=["lines", "notes"]
source: blocks_ext is plain extend {
  join_many: lines on lines.order_id = id
  join_many: notes on notes.order_id = id
}
`,
      extensions: ["ext", "blocks_ext"],
   },
   {
      label: "pair-table parent and an incremental side",
      files: `${PAIRED}
#(materialize) inline=["lines"] refresh="incremental" watermark="order_date"
source: orders is orders_raw extend {
  primary_key: id
  join_many: lines on lines.order_id = id
}
#(materialize)
source: ext is orders extend { dimension: big is amount > 10 }
#(materialize) inline=["lines"]
source: o2 is orders_raw extend {
  primary_key: id
  join_many: lines on lines.order_id = id
}
#(materialize) refresh="incremental" watermark="order_date"
source: inc_ext is o2 extend { dimension: big is amount > 10 }
`,
      extensions: ["ext", "inc_ext"],
   },
   {
      label: "upper-bound window on the parent",
      files: `${DATED}
#(materialize)
source: older is ev extend { where: ts < now - 30 days }
#(materialize)
source: ext is older extend { dimension: big is amount > 1 }
source: windowed is ev extend { where: ts < now - 30 days }
#(materialize)
source: on_base is windowed extend { dimension: tag is 'x' }
#(materialize)
source: ext_of_base is on_base extend { dimension: big is amount > 1 }
`,
      extensions: ["ext", "ext_of_base"],
   },
   {
      label: "given-reading parent",
      files: `##! experimental { persistence givens }
given: REGION :: string
${BASE}
#(materialize)
source: orders is orders_raw extend { where: region = $REGION }
#(materialize)
source: ext is orders extend { dimension: big is amount > 10 }
`,
      extensions: ["ext"],
   },
];

describe("every extension table links to its parent's table or is refused", () => {
   for (const shape of SHAPES) {
      it(
         `leaves no extension over the raw chain (${shape.label})`,
         async () => {
            const { c } = await packages.plan(shape.files);
            const plans = new Map(
               generatedPlans(c).map((p) => [p.sourceName, p]),
            );
            const refused = new Set(
               (c.annotationFindings ?? [])
                  .filter((f) => f.code === "materialize-not-built")
                  .map((f) => f.subject),
            );
            for (const name of shape.extensions) {
               const plan = plans.get(name);
               expect([
                  name,
                  plan?.buildsOver !== undefined || refused.has(name),
               ]).toEqual([name, true]);
               // Not both: a refused extension is not planned.
               expect([name, plan !== undefined && refused.has(name)]).toEqual([
                  name,
                  false,
               ]);
            }
         },
         { timeout: 60000 },
      );
   }
});

describe("an extension's build copy over a pair-table parent", () => {
   it(
      "re-roots the parent on its join put back, one row per parent, its join_many's own definition taken out",
      async () => {
         const files = `${PAIRED}
#(materialize) inline=["lines"]
source: orders is orders_raw extend {
  primary_key: id
  join_many: lines on lines.order_id = id
  measure: total is amount.sum()
}
#(materialize)
source: ext is orders extend { dimension: big is amount > 10 }
`;
         const { c } = await packages.plan(files);
         const plans = generatedPlans(c);
         const ext = plans.find((p) => p.sourceName === "ext")!;
         const parent = plans.find((p) => p.sourceName === "orders")!;
         const copy = buildCopyText(files, ext, {
            parent,
            importFrom: "lvl.malloy",
         });
         expect("copy" in copy && copy.copy).toContain(
            `source: orders is orders__mat -> {
  where: __parent_row
  select: id, region, amount, order_date
} extend {
  primary_key: id
  join_many: lines is orders__mat -> {
    where: lines__line_id is not null
    select: __pair_parent_key is id, line_id is lines__line_id, order_id is lines__order_id, qty is lines__qty, big_line is lines__big_line
  } extend {
    primary_key: line_id
  } on lines.__pair_parent_key = id
} extend {
  primary_key: id

  measure: total is amount.sum()
}
#(materialize)
source: ext is orders extend { dimension: big is amount > 10 }`,
         );
      },
      { timeout: 60000 },
   );
});

describe("an extension's build copy over a parent whose build leaves a term out", () => {
   it(
      "re-roots the parent with its upper-bound window left out, and keeps the extension's own text",
      async () => {
         const files = `${DATED}
#(materialize)
source: older is ev extend { where: ts < now - 30 days }
#(materialize)
source: ext is older extend { dimension: big is amount > 1 }
`;
         const { c } = await packages.plan(files);
         const plans = generatedPlans(c);
         const ext = plans.find((p) => p.sourceName === "ext")!;
         const parent = plans.find((p) => p.sourceName === "older")!;
         expect(ext.buildsOver?.mode).toEqual({
            leftOutParentTerms: [
               { code: "ts < now - 30 days", at: expect.any(Array) },
            ],
         });
         const copy = buildCopyText(files, ext, {
            parent,
            importFrom: "lvl.malloy",
         });
         expect("copy" in copy && copy.copy).toContain(
            `source: older is older__mat extend { where: true }
#(materialize)
source: ext is older extend { dimension: big is amount > 1 }`,
         );
      },
      { timeout: 60000 },
   );
});

describe("an extension of a given-reading parent", () => {
   for (const [label, text] of [
      [
         "the parent's own term",
         `#(materialize)
source: orders is orders_raw extend { where: region = $REGION }
#(materialize)
source: ext is orders extend { dimension: big is amount > 10 }`,
      ],
      [
         "a term on a source between them",
         `#(materialize)
source: orders is orders_raw extend { dimension: x is 1 }
source: mid is orders extend { where: region = $REGION }
#(materialize)
source: ext is mid extend { dimension: big is amount > 10 }`,
      ],
   ] as const) {
      it(
         `is refused at plan as upstream_table_unusable: ${label}`,
         async () => {
            const { c } =
               await packages.plan(`##! experimental { persistence givens }
given: REGION :: string
${BASE}
${text}
`);
            expect(generatedPlans(c).map((p) => p.sourceName)).toEqual([
               "orders",
            ]);
            const refusal = (c.annotationFindings ?? []).find(
               (f) => f.code === "materialize-not-built" && f.subject === "ext",
            );
            expect(refusal?.refused?.reason).toBe("upstream_table_unusable");
            expect(refusal?.message).toContain(
               "one shared table cannot serve every caller",
            );
         },
         { timeout: 60000 },
      );
   }

   it(
      "keeps inherited_where_with_given for a source with no materialized parent",
      async () => {
         const { c } =
            await packages.plan(`##! experimental { persistence givens }
given: REGION :: string
${BASE}
source: b is orders_raw extend { where: region = $REGION }
#(materialize)
source: ext is b extend { dimension: big is amount > 10 }
`);
         const refusal = (c.annotationFindings ?? []).find(
            (f) => f.code === "materialize-not-built" && f.subject === "ext",
         );
         expect(refusal?.refused?.reason).toBe("inherited_where_with_given");
      },
      { timeout: 60000 },
   );
});

describe("an incremental extension's plan", () => {
   it(
      "records its coordination, and warns when it rebuilds on a parent change",
      async () => {
         const byLabel = (label: string) =>
            SHAPES.find((s) => s.label === label)!.files;
         const wm = await packages.plan(
            byLabel("incremental on different or renamed watermarks"),
         );
         const plans = new Map(
            generatedPlans(wm.c).map((p) => [p.sourceName, p]),
         );
         for (const name of ["other_wm", "renamed_wm"]) {
            expect([name, plans.get(name)?.buildsOver?.mode]).toEqual([
               name,
               {
                  incremental: {
                     coordinate: "reseed_on_parent_change",
                     parentWatermark: "ts",
                  },
               },
            ]);
         }
         const warned = (wm.c.annotationFindings ?? []).filter(
            (f) => f.code === "materialize-extension-full-refresh",
         );
         expect(warned.map((f) => f.subject).sort()).toEqual([
            "other_wm",
            "renamed_wm",
         ]);
         expect(warned[0].message).toContain('"ts"');
         const both = await packages.plan(
            byLabel("incremental and full extensions of an incremental parent"),
         );
         const sinc = generatedPlans(both.c).find(
            (p) => p.sourceName === "sinc",
         );
         expect(sinc?.buildsOver?.mode).toEqual({
            incremental: {
               coordinate: "delta",
               parentWatermark: "order_date",
            },
         });
      },
      { timeout: 60000 },
   );
});

/**
 * Two timestamps, so a computed watermark can be declared over either: an
 * extension that redeclares the parent's computed watermark over the other
 * one has a column of the parent's name holding other values.
 */
const TWO_TIMES = `source: ev2 is duckdb.sql("select 1 as id, timestamp '2026-01-02' as ingest_time, timestamp '2026-01-01' as event_time, 2.0 as amount")
`;

const PARENT_COMPUTED = `#(materialize) refresh="incremental" watermark="loaded_at"
source: p is ev2 extend { dimension: loaded_at is ingest_time }
`;

describe("an incremental extension on a computed watermark of its parent's name", () => {
   const modeOf = (c: Awaited<ReturnType<typeof packages.plan>>["c"]) =>
      new Map(generatedPlans(c).map((p) => [p.sourceName, p.buildsOver?.mode]));
   const DELTA = {
      incremental: { coordinate: "delta", parentWatermark: "loaded_at" },
   } as const;
   const RESEED = {
      incremental: {
         coordinate: "reseed_on_parent_change",
         parentWatermark: "loaded_at",
      },
   } as const;
   /** Rebuilt for a watermark of the parent's name defined differently. */
   const REDEFINED = RESEED;
   /**
    * The sources not built, as they read a field that their parent's table holds over
    * what they declare again: a full build over that table would save it too.
    */
   const notBuilt = (c: Awaited<ReturnType<typeof packages.plan>>["c"]) =>
      Object.values(derivePackagePlan(c, null).plan!.refusedSources ?? {})
         .filter(
            (r) =>
               r.reason === "upstream_table_unusable" &&
               r.message.includes("reads `loaded_at` of 'p'"),
         )
         .map((r) => r.name);
   /** The sources warned that their watermark is redefined. */
   const redefinedWarnings = (
      c: Awaited<ReturnType<typeof packages.plan>>["c"],
   ) =>
      (c.annotationFindings ?? [])
         .filter(
            (f) =>
               f.code === "materialize-extension-full-refresh" &&
               (f.message ?? "").includes("but not its definition"),
         )
         .map((f) => f.subject);

   it(
      "deltas only when the extension computes it as the parent does",
      async () => {
         const { c } = await packages.plan(`${TWO_TIMES}
${PARENT_COMPUTED}
#(materialize) refresh="incremental" watermark="loaded_at"
source: other_expr is p extend {
  rename: parent_loaded_at is loaded_at
  dimension: loaded_at is event_time
}
#(materialize) refresh="incremental" watermark="loaded_at"
source: same_expr is p extend {
  rename: parent_loaded_at is loaded_at
  dimension: loaded_at is ingest_time
}
#(materialize) refresh="incremental" watermark="loaded_at"
source: inherited is p extend { dimension: big is amount > 1 }
`);
         const modes = modeOf(c);
         // A delta here would start at the parent's start, an ingest_time,
         // over a column of event_times: a late event a refresh ingested
         // would be missed.
         expect(modes.get("other_expr")).toEqual(REDEFINED);
         expect(modes.get("same_expr")).toEqual(DELTA);
         expect(modes.get("inherited")).toEqual(DELTA);
         const warned = (c.annotationFindings ?? []).filter(
            (f) => f.code === "materialize-extension-full-refresh",
         );
         expect(warned.map((f) => f.subject)).toEqual(["other_expr"]);
         expect(warned[0].message).toContain(
            `its watermark "loaded_at" has the name of the parent's watermark but not its definition`,
         );
      },
      { timeout: 60000 },
   );

   it(
      "reseeds when a field the watermark reads is redefined",
      async () => {
         const { c } = await packages.plan(`${TWO_TIMES}
#(materialize) refresh="incremental" watermark="loaded_at"
source: p is ev2 extend {
  dimension: stamp is ingest_time
  dimension: loaded_at is stamp
}
#(materialize) refresh="incremental" watermark="loaded_at"
source: other_input is p extend {
  rename: parent_stamp is stamp
  rename: parent_loaded_at is loaded_at
  dimension: stamp is event_time
  dimension: loaded_at is stamp
}
`);
         expect(modeOf(c).get("other_input")).toEqual(REDEFINED);
      },
      { timeout: 60000 },
   );

   it("compares each field once, however often a definition reads it", () => {
      // Each field reads the one before twice: unfolded, the watermark's
      // definition would be 2^40 leaves.
      const ref = (name: string) => ({ node: "field", path: [name] });
      const defOf = (input: string) => ({
         fields: [
            { name: "ingest_time", type: "timestamp" },
            { name: "event_time", type: "timestamp" },
            { name: "s0", type: "number", e: ref(input) },
            ...Array.from({ length: 40 }, (_, i) => ({
               name: `s${i + 1}`,
               type: "number",
               e: {
                  node: "+",
                  kids: { left: ref(`s${i}`), right: ref(`s${i}`) },
               },
            })),
            { name: "loaded_at", type: "number", e: ref("s40") },
         ],
      });
      const started = performance.now();
      expect(
         sameComputedDefinition(
            defOf("ingest_time"),
            defOf("ingest_time"),
            "loaded_at",
         ),
      ).toBe(true);
      // The input at the bottom of the diamond differs.
      expect(
         sameComputedDefinition(
            defOf("ingest_time"),
            defOf("event_time"),
            "loaded_at",
         ),
      ).toBe(false);
      expect(performance.now() - started).toBeLessThan(1000);
   });

   it(
      "reseeds, or is not built, when an inlined join the watermark reads is redefined",
      async () => {
         const { c } =
            await packages.plan(`source: base is duckdb.sql("select 1 as id, 1 as k, 2.0 as amount")
source: dim1 is duckdb.sql("select 1 as k, timestamp '2026-01-02' as ts") extend { primary_key: k }
source: dim2 is duckdb.sql("select 1 as k, timestamp '2025-01-01' as ts") extend { primary_key: k }
#(materialize) refresh="incremental" watermark="loaded_at" inline=["j"]
source: p is base extend {
  primary_key: id
  join_one: j is dim1 with k
  dimension: loaded_at is j.ts
}
#(materialize) refresh="incremental" watermark="loaded_at" inline=["j"]
source: redeclared is p extend {
  rename: parent_j is j
  rename: parent_loaded_at is loaded_at
  join_one: j is dim2 with k
  dimension: loaded_at is j.ts
}
#(materialize) refresh="incremental" watermark="loaded_at" inline=["j"]
source: inherited_over_other_join is p extend {
  rename: parent_j is j
  join_one: j is dim2 with k
}
#(materialize) refresh="incremental" watermark="loaded_at" inline=["j"]
source: same_join is p extend { dimension: big is amount > 1 }
`);
         const modes = modeOf(c);
         expect([
            modes.get("redeclared"),
            modes.get("inherited_over_other_join"),
            modes.get("same_join"),
         ]).toEqual([REDEFINED, undefined, DELTA]);
         expect(notBuilt(c)).toEqual(["inherited_over_other_join"]);
         expect(redefinedWarnings(c).sort()).toEqual([
            "inherited_over_other_join",
            "redeclared",
         ]);
      },
      { timeout: 60000 },
   );

   it(
      "is not built when a computed key the join's condition reads is redefined",
      async () => {
         const { c } =
            await packages.plan(`source: base is duckdb.sql("select 1 as id, 'a' as code, 2.0 as amount")
source: dim is duckdb.sql("select 'a' as k, timestamp '2026-01-02' as ts") extend { primary_key: k }
#(materialize) refresh="incremental" watermark="loaded_at" inline=["j"]
source: p is base extend {
  primary_key: id
  dimension: key_dim is lower(code)
  join_one: j is dim on j.k = key_dim
  dimension: loaded_at is j.ts
}
#(materialize) refresh="incremental" watermark="loaded_at" inline=["j"]
source: other_key is p extend {
  rename: parent_key_dim is key_dim
  dimension: key_dim is upper(code)
}
#(materialize) refresh="incremental" watermark="loaded_at" inline=["j"]
source: same_key is p extend { dimension: big is amount > 1 }
`);
         const modes = modeOf(c);
         expect([modes.get("other_key"), modes.get("same_key")]).toEqual([
            undefined,
            DELTA,
         ]);
         expect(notBuilt(c)).toEqual(["other_key"]);
      },
      { timeout: 60000 },
   );

   it(
      "is not built when a column the join's condition reads is remapped",
      async () => {
         const { c } =
            await packages.plan(`source: base is duckdb.sql("select 1 as id, 'a' as k, 'b' as other_k, 2.0 as amount")
source: dim is duckdb.sql("select 'a' as k, timestamp '2026-01-02' as ts") extend { primary_key: k }
#(materialize) refresh="incremental" watermark="loaded_at" inline=["j"]
source: p is base extend {
  primary_key: id
  join_one: j is dim on j.k = k
  dimension: loaded_at is j.ts
}
#(materialize) refresh="incremental" watermark="loaded_at" inline=["j"]
source: remapped is p extend {
  rename: old_k is k
  rename: k is other_k
}
#(materialize) refresh="incremental" watermark="loaded_at" inline=["j"]
source: same_column is p extend { dimension: big is amount > 1 }
`);
         const modes = modeOf(c);
         expect([modes.get("remapped"), modes.get("same_column")]).toEqual([
            undefined,
            DELTA,
         ]);
         expect(notBuilt(c)).toEqual(["remapped"]);
      },
      { timeout: 60000 },
   );

   it(
      "keeps the generic warning when the extension does not store the watermark",
      async () => {
         // Without inline=, the extension's `loaded_at` reads a reference
         // join and is computed at read, not stored: not a redefinition.
         const { c } =
            await packages.plan(`source: base is duckdb.sql("select 1 as id, 1 as k, 2.0 as amount")
source: dim1 is duckdb.sql("select 1 as k, timestamp '2026-01-02' as ts") extend { primary_key: k }
#(materialize) refresh="incremental" watermark="loaded_at" inline=["j"]
source: p is base extend {
  primary_key: id
  join_one: j is dim1 with k
  dimension: loaded_at is j.ts
}
#(materialize) refresh="incremental" watermark="loaded_at"
source: unstored is p extend { dimension: big is amount > 1 }
`);
         const plan = generatedPlans(c).find(
            (p) => p.sourceName === "unstored",
         );
         if (plan?.buildsOver) {
            expect(plan.buildsOver.mode).toEqual(RESEED);
            const warned = (c.annotationFindings ?? []).find(
               (f) =>
                  f.code === "materialize-extension-full-refresh" &&
                  f.subject === "unstored",
            );
            expect(warned?.message).toContain(
               `is not the same stored column as the parent's watermark "loaded_at"`,
            );
            expect(warned?.message).not.toContain("but not its definition");
         } else {
            throw new Error(
               `unstored was not chained: ${JSON.stringify(
                  (c.annotationFindings ?? []).map((f) => [
                     f.code,
                     f.subject,
                     f.message,
                  ]),
               )}`,
            );
         }
      },
      { timeout: 60000 },
   );

   it(
      "deltas a query over a #(materialize) source on the watermark its query computes",
      async () => {
         // Both tables hold the watermark as a column of a query's output,
         // so nothing about how the parent computed it is compared again.
         const { c } = await packages.plan(`${TWO_TIMES}
#(materialize) refresh="incremental" watermark="loaded_at"
source: a is ev2 -> { group_by: id, loaded_at is ingest_time }
#(materialize) refresh="incremental" watermark="loaded_at"
source: b is a -> { group_by: loaded_at, id }
`);
         expect(modeOf(c).get("b")).toEqual(DELTA);
      },
      { timeout: 60000 },
   );

   it(
      "compares across files too",
      async () => {
         const { c } = await packages.plan({
            "p.malloy": `${TWO_TIMES}
${PARENT_COMPUTED}`,
            "m.malloy": `import "p.malloy"
#(materialize) refresh="incremental" watermark="loaded_at"
source: other_expr is p extend {
  rename: parent_loaded_at is loaded_at
  dimension: loaded_at is event_time
}
#(materialize) refresh="incremental" watermark="loaded_at"
source: inherited is p extend { dimension: big is amount > 1 }
`,
         });
         const modes = modeOf(c);
         expect(modes.get("other_expr")).toEqual(REDEFINED);
         expect(modes.get("inherited")).toEqual(DELTA);
         // The warning finds the imported parent's definition too.
         expect(redefinedWarnings(c)).toEqual(["other_expr"]);
      },
      { timeout: 60000 },
   );
});

describe("an extension of a parent whose incremental refresh is not built here", () => {
   const strict = planPackages({});
   it(
      "is refused with it, never built over a parent with no table",
      async () => {
         // The parent's window field is what an incremental refresh cannot
         // honour.
         const { c } = await strict.plan(`${BASE}
#(materialize) refresh="incremental" watermark="order_date"
source: orders is orders_raw -> {
  group_by: id, order_date, amount
  calculate: prev is lag(amount)
}
#(materialize)
source: ext is orders extend { dimension: big is amount > 10 }
`);
         const refused = (c.annotationFindings ?? [])
            .filter((f) => /-not-built$/.test(f.code ?? ""))
            .map((f) => [f.subject, f.refused?.reason]);
         expect(refused.sort()).toEqual([
            ["ext", "upstream_table_unusable"],
            ["orders", "incremental_unsupported"],
         ]);
      },
      { timeout: 60000 },
   );
});

describe("every persisted downstream of a given-reading #(materialize) parent is refused at plan", () => {
   const head = `##! experimental { persistence givens }
given: REGION :: string
${BASE}
#(materialize)
source: orders is orders_raw extend { where: region = $REGION }
`;
   for (const [label, text, subject, code, reason] of [
      [
         "a persisted view",
         `source: s is orders extend {
  #(materialize) name="v"
  view: by_region is { group_by: region; aggregate: n is count() }
}`,
         "s -> by_region",
         "materialize-view-not-built",
         "upstream_table_unusable",
      ],
      [
         "a persisted query",
         `#(materialize) name="q"
query: q is orders -> { group_by: region; aggregate: n is count() }`,
         "q",
         "materialize-query-not-built",
         "reads_given",
      ],
      [
         "a rollup",
         `source: rolled is orders extend {
  #(rollup) grain=["region"]
  measure: n is count()
}`,
         "rolled.n",
         "rollup-not-built",
         "inherited_where_with_given",
      ],
   ] as const) {
      it(
         `${label}, with no companion failure and the parent still planned`,
         async () => {
            const { c } = await packages.plan(`${head}\n${text}\n`);
            expect(c.omittedSources).toEqual([]);
            expect(generatedPlans(c).map((p) => p.sourceName)).toEqual([
               "orders",
            ]);
            const finding = (c.annotationFindings ?? []).find(
               (f) => f.code === code && f.subject === subject,
            );
            expect(finding?.refused?.reason).toBe(reason);
         },
         { timeout: 60000 },
      );
   }
});

describe("chainVerdict", () => {
   // Each parent is a #(materialize) plan, read as the chain rules read it.
   const verdictOf = (e: MaterializePlan, p: MaterializePlan) =>
      chainVerdict(e, storedParentOf(p));
   const parent = examplePlan({ sourceID: "p@file:///pkg/m.malloy" });
   const ext = examplePlan({
      sourceName: "ext",
      sourceID: "ext@file:///pkg/m.malloy",
   });

   it("links an extension of a parent, with nothing to record", () => {
      expect(verdictOf(ext, parent)).toEqual({ link: {} });
   });

   const pair = {
      join: "lines",
      childKey: "line_id",
      parentKey: "id",
      parentRowColumn: "__parent_row",
   } as unknown as NonNullable<MaterializePlan["pair"]>;

   it("links an extension of a pair table, naming the leaf checks its build relies on", () => {
      expect(verdictOf(ext, { ...parent, pair })).toEqual({
         link: { pair: { leafKeys: ["leaf:lines.line_id"] } },
      });
   });

   it("refuses an extension of a pair table when either side is incremental", () => {
      for (const [e, p] of [
         [
            { ...ext, persist: { refresh: "incremental" } },
            { ...parent, pair },
         ],
         [ext, { ...parent, pair, persist: { refresh: "incremental" } }],
      ] as const) {
         const verdict = verdictOf(e, p);
         expect("refuse" in verdict && verdict.refuse).toContain(
            "neither may be incremental",
         );
      }
   });

   const window = {
      kind: "current_time",
      code: "ts < now - 30 days",
      columns: ["ts"],
      window: {
         field: "ts",
         op: "<",
         offset: { sign: -1, amount: 30, unit: "day" },
      },
      leftOut: [
         {
            url: "file:///pkg/m.malloy",
            range: {
               start: { line: 3, character: 30 },
               end: { line: 3, character: 32 },
            },
         },
      ],
   } as const;

   it("links an extension of a parent whose build leaves a window out, naming the term its re-root leaves out", () => {
      expect(
         verdictOf(ext, {
            ...parent,
            readTimeTerms: [
               { ...window, window: { ...window.window } } as never,
            ],
         }),
      ).toEqual({
         link: {
            leftOutParentTerms: [
               { code: window.code, at: window.leftOut as never },
            ],
         },
      });
   });

   it("refuses an extension of a parent whose where: reads a given", () => {
      const verdict = verdictOf(ext, {
         ...parent,
         readTimeTerms: [
            {
               kind: "given",
               code: "region = $R",
               givens: ["R"],
               columns: ["region"],
               at: [],
            },
         ],
      });
      expect("refuse" in verdict && verdict.refuse).toContain(
         "one shared table cannot serve every caller",
      );
   });

   it("records how an incremental extension follows its parent", () => {
      const wm = (name: string) => ({
         columns: [
            { dimension: "id", column: "id", computed: false },
            { dimension: name, column: name, computed: false },
         ],
      });
      const inc = (watermark: string) => ({
         persist: { refresh: "incremental", watermark },
      });
      // Full parent: the extension deltas over its table.
      expect(verdictOf({ ...ext, ...wm("ts"), ...inc("ts") }, parent)).toEqual({
         link: { incremental: { coordinate: "delta" } },
      });
      // Both incremental on one stored column: a coordinated delta.
      expect(
         verdictOf(
            { ...ext, ...wm("ts"), ...inc("ts") },
            { ...parent, ...wm("ts"), ...inc("ts") },
         ),
      ).toEqual({
         link: {
            incremental: { coordinate: "delta", parentWatermark: "ts" },
         },
      });
      // Different watermarks: reseeded whenever the parent changed.
      expect(
         verdictOf(
            { ...ext, ...wm("id"), ...inc("id") },
            { ...parent, ...wm("ts"), ...inc("ts") },
         ),
      ).toEqual({
         link: {
            incremental: {
               coordinate: "reseed_on_parent_change",
               parentWatermark: "ts",
            },
         },
      });
      // A full extension of an incremental parent records nothing: the run
      // rebuilds a reader whenever its parent's table moves.
      expect(verdictOf(ext, { ...parent, ...wm("ts"), ...inc("ts") })).toEqual({
         link: {},
      });
   });

   it("refuses an incremental side with a pair table", () => {
      const inc = { persist: { refresh: "incremental", watermark: "id" } };
      const pairParent = verdictOf(
         { ...ext, ...inc },
         {
            ...parent,
            pair: {} as NonNullable<typeof parent.pair>,
         },
      );
      expect("refuse" in pairParent && pairParent.refuse).toContain(
         "pair table",
      );
   });

   // A parent of either leg is read through its StoredParent: one whose
   // query is built whole leaves no term out, reads no given and has no pair
   // layout, so only the incremental rules decide.
   const persistParent: StoredParent = {
      sourceID: "p@file:///pkg/m.malloy",
      sourceName: "p",
      columns: [{ dimension: "ts", column: "ts", computed: false }],
      givenTerms: [],
      leftOutTerms: [],
   };

   it("links an extension of a parent stored whole", () => {
      expect(chainVerdict(ext, persistParent)).toEqual({ link: {} });
   });

   it("coordinates an incremental extension with an incremental parent stored whole", () => {
      expect(
         chainVerdict(
            {
               ...ext,
               columns: [{ dimension: "ts", column: "ts", computed: false }],
               persist: { refresh: "incremental", watermark: "ts" },
            },
            { ...persistParent, incremental: { watermark: "ts" } },
         ),
      ).toEqual({
         link: {
            incremental: { coordinate: "delta", parentWatermark: "ts" },
         },
      });
   });
});

describe("an extension whose parent is in another file", () => {
   const findings = (c: Awaited<ReturnType<typeof packages.plan>>["c"]) =>
      (c.annotationFindings ?? [])
         .filter((f) => f.code === "materialize-not-built")
         .map((f) => [f.subject, f.refused?.reason, f.message]);

   it(
      "refuses an extension of a parent refused for an unbound parameter, never building it from raw",
      async () => {
         const { c } = await packages.plan({
            "a.malloy": `##! experimental.parameters
${BASE}
#(materialize)
source: orders(min_amount::number) is orders_raw extend { where: amount > min_amount }
`,
            "m.malloy": `##! experimental.parameters
import "a.malloy"
#(materialize)
source: ext is orders(min_amount is 1) extend { dimension: big is amount > 10 }
`,
         });
         expect(generatedPlans(c).map((p) => p.sourceName)).toEqual([]);
         const refusals = (c.annotationFindings ?? [])
            .filter((f) => f.code === "materialize-not-built")
            .map((f) => [f.subject, f.refused?.reason]);
         expect(refusals).toEqual(
            expect.arrayContaining([
               ["orders", "free_parameter"],
               ["ext", "upstream_table_unusable"],
            ]),
         );
      },
      { timeout: 60000 },
   );

   it(
      "links through a file that declares nothing on the chain",
      async () => {
         const { c } = await packages.plan({
            "a.malloy": `${BASE}
#(materialize)
source: orders is orders_raw
`,
            "b.malloy": `import "a.malloy"
source: mid is orders extend { dimension: x is 1 }
`,
            "m.malloy": `import "b.malloy"
#(materialize)
source: ext is mid extend { dimension: big is amount > 10 }
`,
         });
         const ext = generatedPlans(c).find((p) => p.sourceName === "ext");
         expect(ext?.buildsOver?.sourceName).toBe("orders");
         expect(ext?.buildsOver?.crossFile?.via).toEqual([
            expect.stringMatching(/b\.malloy$/),
         ]);
         expect(findings(c)).toEqual([]);
      },
      { timeout: 60000 },
   );

   it(
      "passes through a source its own file refuses, to a parent beyond it",
      async () => {
         const { c } = await packages.plan({
            "a.malloy": `${BASE}
#(materialize)
source: orders is orders_raw
`,
            // Refused in its own file: its inlined join reads the current
            // time, which a stored copy would freeze.
            "b.malloy": `import "a.malloy"
source: regions is orders_raw -> { group_by: region } extend {
  primary_key: region
  where: year(now()) > 2000
}
#(materialize) inline=["k"]
source: mid is orders extend {
  join_one: k is regions on region = k.region
  dimension: x is 1
}
`,
            "m.malloy": `import "b.malloy"
#(materialize)
source: ext is mid extend { dimension: big is amount > 10 }
`,
         });
         const ext = generatedPlans(c).find((p) => p.sourceName === "ext");
         expect(findings(c).map(([subject]) => subject)).toEqual(["mid"]);
         expect(ext?.buildsOver?.sourceName).toBe("orders");
      },
      { timeout: 60000 },
   );

   it(
      "builds, with no parent, an extension whose chain into another file reaches no persisted source",
      async () => {
         const { c } = await packages.plan({
            "b.malloy": `${BASE}
source: mid is orders_raw extend { dimension: x is 1 }
`,
            "m.malloy": `import "b.malloy"
#(materialize)
source: ext is mid extend { dimension: big is amount > 10 }
`,
         });
         const ext = generatedPlans(c).find((p) => p.sourceName === "ext");
         expect(ext).toBeDefined();
         expect(ext?.buildsOver).toBeUndefined();
         expect(findings(c)).toEqual([]);
      },
      { timeout: 60000 },
   );
});
