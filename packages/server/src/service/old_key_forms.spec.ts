// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   ANNOTATION_OLD_KEY_FORM_CODE,
   oldKeyForms,
   type OldFormPlacement,
} from "./old_key_forms";
import { annotationNearMisses } from "./annotation_near_miss";
import { testFileURL } from "../test_helpers/test_file_url";

type Case = [
   route: string,
   payload: string,
   placement: OldFormPlacement | undefined,
   expected: [written: string, rewrite: string][],
];

const OLD: Case[] = [
   // K1: a comma string where a list goes.
   [
      "@",
      'persist merge_key="a, b"',
      undefined,
      [['merge_key="a, b"', 'write `#(materialize) merge_key=["a","b"]`']],
   ],
   [
      "materialize",
      'merge_key="a,b"',
      undefined,
      [['merge_key="a,b"', 'write `merge_key=["a","b"]`']],
   ],
   [
      "extract",
      'into="t" merge_key="a,b"',
      undefined,
      [['merge_key="a,b"', 'write `merge_key=["a","b"]`']],
   ],
   // camelCase.
   [
      "@",
      'persist queryMetadata.team="ops"',
      undefined,
      [
         [
            'queryMetadata.team="ops"',
            'write `#(materialize) query_metadata.team="ops"`',
         ],
      ],
   ],
   [
      "@",
      'queryMetadata.team="ops"',
      undefined,
      [
         [
            'queryMetadata.team="ops"',
            'write `#(materialize) query_metadata.team="ops"`',
         ],
      ],
   ],
   [
      "materialize",
      'queryMetadata { team="ops" }',
      undefined,
      [['queryMetadata.team="ops"', 'write `query_metadata.team="ops"`']],
   ],
   [
      "",
      'queryMetadata.team="ops"',
      "model",
      [['queryMetadata.team="ops"', 'write `query_metadata.team="ops"`']],
   ],
   [
      "",
      'materialization.queryMetadata.team="ops"',
      "model",
      [
         [
            'materialization.queryMetadata.team="ops"',
            'write `query_metadata.team="ops"`',
         ],
      ],
   ],
   // K3: a deprecated preaggregate's comma grain.
   [
      "@",
      'preaggregate grain="a, b"',
      undefined,
      [['grain="a, b"', 'write `#(rollup) grain=["a","b"]`']],
   ],
   // K4: one home for a persist key.
   [
      "@",
      'persist { name="t" }',
      undefined,
      [['persist { name="t" }', 'write `#(materialize) name="t"`']],
   ],
   [
      "@",
      'persist.name="t"',
      undefined,
      [['persist { name="t" }', 'write `#(materialize) name="t"`']],
   ],
   [
      "@",
      'persist { merge_key="a,b" }',
      undefined,
      [
         [
            'persist { merge_key="a,b" }',
            'write `#(materialize) merge_key=["a","b"]`',
         ],
      ],
   ],
   // K5: a number written as a string.
   [
      "extract",
      'into="t" lookback="100"',
      undefined,
      [['lookback="100"', "write `lookback=100`"]],
   ],
   [
      "",
      'artifact { tiles=["a -> b" { colspan="6" }] } dashboard { columns="12" }',
      "model",
      [
         ['tiles=[… { colspan="6" } …]', "write `colspan=6`"],
         ['columns="12"', "write `columns=12`"],
      ],
   ],
   [
      "",
      'control="select" range_min="0" range_max="100"',
      "given",
      [
         ['range_min="0"', "write `range_min=0`"],
         ['range_max="100"', "write `range_max=100`"],
      ],
   ],
   // K6: word units.
   [
      "@",
      'persist lookback="2 days"',
      undefined,
      [['lookback="2 days"', 'write `#(materialize) lookback="2d"`']],
   ],
   [
      "materialize",
      'lookback="90 minutes"',
      undefined,
      [['lookback="90 minutes"', 'write `lookback="90m"`']],
   ],
   // K7: bare report, given and drill values.
   [
      "",
      "artifact { layout=grid title=Sales }",
      "model",
      [
         ["layout=grid", 'write `layout="grid"`'],
         ["title=Sales", 'write `title="Sales"`'],
      ],
   ],
   [
      "",
      'artifact { layout="linear" tiles=[intro { kind=text }] }',
      "model",
      [
         ["tiles=[… intro …]", 'write the entry as `"intro"`'],
         ["tiles=[… { kind=text } …]", 'write `kind="text"`'],
      ],
   ],
   [
      "",
      "label=Category control=select suggest { source=products dimension=category }",
      "given",
      [
         ["label=Category", 'write `label="Category"`'],
         ["control=select", 'write `control="select"`'],
         ["source=products", 'write `source="products"`'],
         ["dimension=category", 'write `dimension="category"`'],
      ],
   ],
   [
      "",
      "drill { to=self given=CATEGORY }",
      "field",
      [
         ["to=self", 'write `to="self"`'],
         ["given=CATEGORY", 'write `given="CATEGORY"`'],
      ],
   ],
   [
      "",
      'drill { to=["self", overview] }',
      "field",
      [['to=["self", overview]', 'write `to=["self","overview"]`']],
   ],
   // K8: boolean off is @false.
   [
      "",
      'artifact { layout="grid" autorun=false }',
      "model",
      [["autorun=false", "write `autorun=@false`"]],
   ],
   [
      "",
      "autorun=false",
      "model",
      [["autorun=false", "write `autorun=@false`"]],
   ],
   // `break`: an entry turns it off by leaving it out; a renderer `# break` is read by presence.
   [
      "",
      'artifact { layout="grid" tiles=["a -> b" { break=false }] }',
      "model",
      [
         [
            "tiles=[… { break=false } …]",
            "remove `break`: an entry with no `break` starts no new row",
         ],
      ],
   ],
   [
      "",
      "break=false",
      "field",
      [["break=false", "remove `# break`; the renderer reads it as on"]],
   ],
   [
      "",
      "break=@false",
      "field",
      [["break=@false", "remove `# break`; the renderer reads it as on"]],
   ],
];

const NEW: [string, string, OldFormPlacement | undefined][] = [
   [
      "@",
      'persist name="t" merge_key=["a","b"] lookback="2d" query_metadata.team="ops"',
      undefined,
   ],
   ["@", 'persist merge_key="id" lookback="48h"', undefined],
   ["@", 'preaggregate grain="category"', undefined],
   [
      "materialize",
      'merge_key=["a"] query_metadata { team="ops" } lookback="1h"',
      undefined,
   ],
   ["extract", 'into="t" merge_key=["id"] lookback=100', undefined],
   ["", 'query_metadata.team="ops"', "model"],
   // A lookback on #@ persist and #(materialize) is a duration: a quoted
   // number there is not a quoted-number old form (`lookback=100` would be
   // no duration either).
   ["@", 'persist lookback="100"', undefined],
   ["materialize", 'lookback="100"', undefined],
   ["", "range_min=0 range_max=@2026-01-01", "given"],
   // K9: the author's names are exempt from snake_case.
   ["", 'query_metadata.TeamName="ops"', "model"],
   [
      "",
      `artifact { layout="grid" title="Sales" tiles=["intro" { kind="text" colspan=6 break }, "a -> b" { break=@false }] givens { REGION=f'West' MyGiven="x" } autorun=@false } dashboard { columns=12 }`,
      "model",
   ],
   [
      "",
      'label="Category" control="select" suggest { source="products" dimension="category" }',
      "given",
   ],
   ["", 'drill { to=["self"] given="CATEGORY" }', "field"],
   ["", 'drill { to="self" }', "field"],
   ["", "break colspan=6", "field"],
   // A field's label is the renderer's, not a given's.
   ["", "label=Revenue", "field"],
   // Routes the rule does not read.
   ["rollup", 'grain="a, b"', undefined],
];

describe("oldKeyForms", () => {
   for (const [route, payload, placement, expected] of OLD) {
      it(`refuses \`${payload}\` on route "${route}"`, () => {
         const found = oldKeyForms({ route, payload, placement }).map((f) => [
            f.written,
            f.rewrite,
         ]);
         expect(found).toEqual(expected);
      });
   }
   for (const [route, payload, placement] of NEW) {
      it(`accepts \`${payload}\` on route "${route}"`, () => {
         expect(oldKeyForms({ route, payload, placement })).toEqual([]);
      });
   }

   it("reads nothing from a note that does not parse", () => {
      expect(
         oldKeyForms({
            route: "",
            payload: "layout=grid {",
            placement: "model",
         }),
      ).toEqual([]);
   });

   it("names the line within a block note", () => {
      const [form] = oldKeyForms({
         route: "",
         payload: 'artifact {\n  title="x"\n  layout=grid\n}',
         placement: "model",
      });
      expect(form?.line).toBe(2);
   });

   it("checks an unplaced `#` note's control keys only when it declares a control", () => {
      expect(oldKeyForms({ route: "", payload: "label=Revenue" })).toEqual([]);
      expect(
         oldKeyForms({ route: "", payload: "label=Region control=select" }).map(
            (f) => f.written,
         ),
      ).toEqual(["label=Region", "control=select"]);
   });
});

describe("old key forms in the annotation scan", () => {
   it("fails the load with the rewrite, at the old form's line", () => {
      const findings = annotationNearMisses([
         {
            text: "##| artifact {\n  layout=grid\n}\n|##",
            placement: "model",
            at: {
               url: testFileURL("m.malloy"),
               range: {
                  start: { line: 4, character: 0 },
                  end: { line: 7, character: 0 },
               },
            },
         },
      ]).filter((f) => f.code === ANNOTATION_OLD_KEY_FORM_CODE);
      expect(findings).toHaveLength(1);
      expect(findings[0]).toMatchObject({
         outcome: "malformed",
         message: "`layout=grid` is an old key form, which no longer loads",
         rewrite: 'write `layout="grid"`',
      });
      expect(findings[0]?.at?.range.start.line).toBe(5);
   });

   it("checks a given's note as a given's, and an output field's `# break` as a field's", () => {
      const codes = annotationNearMisses([
         { text: "# label=Region", placement: "given", subject: "REGION" },
         { text: "# break=@false", output: true, subject: "q.nested" },
      ]).map((f) => [f.code, f.subject]);
      expect(codes).toEqual([
         [ANNOTATION_OLD_KEY_FORM_CODE, "REGION"],
         [ANNOTATION_OLD_KEY_FORM_CODE, "q.nested"],
      ]);
   });
});
