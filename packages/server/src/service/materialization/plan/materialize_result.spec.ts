// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `#(materialize)` on a view or named query: planned as `#@ persist` there
 * is, with the `materialize-view-*` and `materialize-query-*` codes, and
 * `storage=`, `inline=` and the incremental keys refused.
 */

import { sourcesIn } from "../../../test_helpers/materialization_test_fixtures";
import { describe, expect, it } from "bun:test";
import { derivePackagePlan } from "./build_plan";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { invalidFindingLines } from "./load_gate_text";

const TABLE = `duckdb.sql("""
  select * from (values
    (1, 'aa', 10.5),
    (2, 'bb', 20.0)
  ) as t(id, carrier, d)
""")`;

const packages = planPackages({});
const compiled = async (text: string) =>
   (await packages.plan({ "m.malloy": text })).c;
type Compiled = Awaited<ReturnType<typeof compiled>>;

const findings = (c: Compiled) =>
   (c.annotationFindings ?? []).map((f) => [f.outcome, f.code, f.message]);

/** `value` as JSON with each package's temporary directory left out. */
const portable = (value: unknown) =>
   JSON.parse(
      JSON.stringify(value).replace(/publisher-buildplan-[A-Za-z0-9]+/g, "pkg"),
   );

const built = (c: Compiled) =>
   Object.values(sourcesIn(c))
      .map((s) => s.name)
      .sort();

/** One file with a view and a named query, each under `note`. */
const declared = (
   viewNote: string,
   queryNote = viewNote,
) => `##! experimental.persistence
source: ops is ${TABLE} extend {
  measure: n is count()
  ${viewNote}
  view: by_carrier is { group_by: carrier; aggregate: n }
}
${queryNote}
query: top is ops -> { group_by: carrier; aggregate: n }
`;

describe("#(materialize) on a view or named query", () => {
   it("plans exactly what #@ persist plans there: the same build sources, tables and SQL", async () => {
      const spelled = await compiled(declared("#(materialize)"));
      const persisted = await compiled(declared("#@ persist"));
      expect(built(spelled)).toEqual(["ops__by_carrier__view", "top__query"]);
      expect(findings(spelled)).toEqual([]);
      const plan = (c: Compiled) => {
         const p = derivePackagePlan(c, null).plan;
         return { sources: p?.sources, graphs: p?.graphs };
      };
      expect(portable(plan(spelled))).toEqual(portable(plan(persisted)));
      const sql = (c: Compiled) =>
         Object.values(sourcesIn(c)).map((s) => s.getSQL());
      expect(sql(spelled)).toEqual(sql(persisted));
   });

   it("carries name= and freshness onto the build", async () => {
      const c = await compiled(
         declared(
            '#(materialize) name="t1" freshness.window="6h" freshness.fallback="stale_ok"',
            '#(materialize) name="t2" freshness.window="6h"',
         ),
      );
      expect(findings(c)).toEqual([]);
      const sources = Object.values(
         derivePackagePlan(c, null).plan?.sources ?? {},
      );
      expect(
         sources
            .map((s) => [s.name, s.annotationFields?.name, s.freshness])
            .sort(),
      ).toEqual([
         [
            "ops__by_carrier__view",
            "t1",
            expect.objectContaining({ fallback: "stale_ok" }),
         ],
         ["top__query", "t2", expect.anything()],
      ]);
   });

   it("refuses storage= as a retired key, pointing at #(extract) into=", async () => {
      const c = await compiled(declared('#(materialize) storage="lake"'));
      expect(built(c)).toEqual([]);
      const codes = findings(c).map(([, code]) => code);
      expect(codes).toEqual([
         "materialize-retired-key",
         "materialize-retired-key",
      ]);
      expect(String(findings(c)[0][2])).toContain('#(extract) into="');
      expect(invalidFindingLines(c.annotationFindings ?? [])).toHaveLength(2);
   });

   it("finds inline=, an incremental key, an unknown key and both spellings invalid", async () => {
      const c = await compiled(`##! experimental.persistence
source: ops is ${TABLE} extend {
  measure: n is count()
  #(materialize) inline=["x"]
  view: va is { group_by: carrier; aggregate: n }
  #(materialize) refresh="incremental"
  view: vb is { group_by: carrier; aggregate: n }
  #(materialize) nmae="t"
  view: vc is { group_by: carrier; aggregate: n }
  #(materialize)
  #@ persist
  view: vd is { group_by: carrier; aggregate: n }
}
#(materialize) watermark="id"
query: q is ops -> { group_by: carrier; aggregate: n }
`);
      expect(built(c)).toEqual([]);
      const got = findings(c).map(([outcome, code, message]) => [
         outcome,
         code,
         String(message).replace(/:.*$/, ""),
      ]);
      expect(got).toEqual(
         expect.arrayContaining([
            [
               "malformed",
               "materialize-view-invalid",
               '#(materialize) on view "va" of source "ops" is invalid',
            ],
            [
               "malformed",
               "materialize-view-invalid",
               '#(materialize) on view "vb" of source "ops" is invalid',
            ],
            [
               "malformed",
               "materialize-unknown-key",
               '#(materialize) on view "vc" of source "ops" is invalid',
            ],
            [
               "malformed",
               "materialize-view-invalid",
               '#(materialize) on view "vd" of source "ops" is invalid',
            ],
            [
               "malformed",
               "materialize-query-invalid",
               '#(materialize) on query "q" is invalid',
            ],
         ]),
      );
      expect(got).toHaveLength(5);
   });

   it("finds a note that does not parse unparseable", async () => {
      const c = await compiled(declared('#(materialize) name="t'));
      expect(
         findings(c)
            .map(([, code]) => code)
            .sort(),
      ).toEqual([
         "materialize-query-unparseable",
         "materialize-view-unparseable",
      ]);
   });

   it("refuses a result that reads a given alone, as materialize-view-not-built and materialize-query-not-built", async () => {
      const c = await compiled(`##! experimental { persistence givens }
given: CARRIER :: string is "aa"
source: ops is ${TABLE} extend {
  measure: n is count()
  #(materialize)
  view: by_given is { where: carrier = $CARRIER; group_by: carrier; aggregate: n }
}
#(materialize)
query: q is ops -> { where: carrier = $CARRIER; group_by: carrier; aggregate: n }
`);
      expect(built(c)).toEqual([]);
      const got = findings(c);
      expect(got.map(([outcome, code]) => [outcome, code]).sort()).toEqual([
         ["unservable", "materialize-query-not-built"],
         ["unservable", "materialize-view-not-built"],
      ]);
      expect(
         got.every(([, , m]) => String(m).startsWith("#(materialize)")),
      ).toBe(true);
   });

   it("keeps #@ persist on a view and query under its own codes", async () => {
      const c = await compiled(declared('#@ persist name="t'));
      expect(
         findings(c)
            .map(([, code]) => code)
            .sort(),
      ).toEqual(["persist-query-unparseable", "persist-view-unparseable"]);
   });
});
