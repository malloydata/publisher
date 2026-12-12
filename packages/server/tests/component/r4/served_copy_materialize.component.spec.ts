// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R4 for the served copy over `#(materialize)` (materialization v2, phase 3
 * PR 3b): with PUBLISHER_MATERIALIZE on, the author's source is re-rooted on
 * its generated build source's table, each computed dimension stored under
 * its own name (its definition dropped, its annotations on the stored field),
 * and every answer equals live.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   buildScenario,
   disposeScenarios,
   rowDifference,
   type R4Fixture,
} from "./harness";

const seedSql = [
   `CREATE TABLE ev AS SELECT * FROM (VALUES
      (1, 'east', 10.5, DATE '2026-01-01'),
      (2, 'east', 20.0, DATE '2026-02-02'),
      (3, 'west', 5.5, DATE '2026-01-02'),
      (4, 'west', 11.0, DATE '2026-03-03'),
      (5, 'east', 2.0, DATE '2026-03-04')
    ) AS t(id, region, amt, d)`,
];

// `kept` is declared in another file: the re-root keeps its blocks (G8),
// across files as in one (P2-22), so `kept_west` keeps `grand` and is served
// from its own table.
const keptModel = `source: kept is duckdb.table('ev') extend {
  measure: grand is amt.sum()
}
`;

const model = `import "kept.malloy"

source: orders is duckdb.table('ev') extend {
  dimension: tier is pick 'high' when amt > 10 else 'low'
}

#(materialize)
source: east_orders is orders extend {
  where: region = 'east'
  dimension:
    big is amt > 10
    #(doc) "The month of the order"
    #(classification) internal
    order_month is d.month
  measure: total is amt.sum()
  view: by_big is { group_by: big; aggregate: total }
}

source: east_ext is east_orders extend {
  measure: n is count()
}

#(materialize)
source: kept_west is kept extend {
  where: region = 'west'
}
`;

describe("R4: the served copy over #(materialize) answers equal to live", () => {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: { "m.malloy": model, "kept.malloy": keptModel },
         seedSql,
         materialize: true,
      });
   });
   afterAll(async () => {
      await disposeScenarios();
   });

   const served = [
      [
         "a view over a dimension redefined in place",
         "run: east_orders -> by_big",
      ],
      [
         "a dimension on a newline-separated definition after an annotation",
         "run: east_orders -> { group_by: order_month; aggregate: total }",
      ],
      [
         "a computed dimension the source inherits",
         "run: east_orders -> { group_by: tier; aggregate: total }",
      ],
      [
         "a filter on a redefined dimension",
         "run: east_orders -> { where: big; aggregate: total }",
      ],
      [
         "an extension in the same file",
         "run: east_ext -> { group_by: region; aggregate: n, total }",
      ],
   ] as const;
   for (const [name, malloy] of served) {
      it(name, async () => {
         const run = await fixture.run({ name, malloy });
         expect(run.servedVia).toBe("served_copy");
         expect(run.servedFrom).toBe("database");
         expect(rowDifference(run.live, run.served)).toBeUndefined();
      });
   }

   it("builds and binds only the sources that declare #(materialize), not an extension that inherits it", async () => {
      // Malloy copies east_orders' #(materialize) onto east_ext, which
      // declares none: east_ext has no build source and no table of its own.
      expect(fixture.bindings.map((b) => b.sourceName).sort()).toEqual([
         "east_orders",
         "kept_west",
      ]);
      fixture.setBindings(fixture.bindings);
      const { path } = await fixture.runAsIs(
         "run: east_ext -> { group_by: region; aggregate: n, total }",
      );
      expect(path?.servedBy.kind).not.toBe("live");
      expect(JSON.stringify(path)).not.toContain("east_ext__mat");
   });

   it("carries a stored dimension's #(doc) and #(classification) onto the served field", async () => {
      const notes = await fixture.servedFieldNotes(
         "east_orders",
         "order_month",
      );
      expect(notes).toContain('#(doc) "The month of the order"');
      expect(notes).toContain("#(classification) internal");
   });

   it("leaves no problem on the served copy, an extension and a source whose base is in another file alike", async () => {
      expect(await fixture.servedCopyProblems()).toEqual([]);
   });

   it("serves a source whose base in another file declares a measure, keeping the measure", async () => {
      const run = await fixture.run({
         name: "inherited measure",
         malloy: "run: kept_west -> { aggregate: grand }",
      });
      expect(run.servedVia).toBe("served_copy");
      expect(rowDifference(run.live, run.served)).toBeUndefined();
   });

   it("reports that source's own table as used", async () => {
      fixture.setBindings(fixture.bindings);
      const { path } = await fixture.runAsIs(
         "run: kept_west -> { aggregate: grand }",
      );
      expect(path?.servedBy.kind).toBe("materialized");
      expect(path?.considered.map((c) => c.outcome)).toEqual(["used"]);
   });
});

// A query-shaped source whose outputs are classified only by lineage: `total`
// reads `birds`, so the compile of record classes it "none". The served copy
// must read the same classes, from the query, or it finds an unclassified
// field the compile of record does not and declines the source.
const lineageModel = `source: obs is duckdb.table('ev') extend {
  dimension: #(classification) "none"
    checklist_id is id
  measure: #(classification) "none"
    birds is amt.sum()
}

#(materialize)
source: checklists is obs -> { group_by: checklist_id; aggregate: total is birds }
`;

describe("R4: a query-shaped #(materialize) whose outputs are classified by lineage", () => {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: { "m.malloy": lineageModel },
         seedSql,
         materialize: true,
      });
   });
   afterAll(async () => {
      await disposeScenarios();
   });

   it("leaves no problem on the served copy", async () => {
      expect(await fixture.servedCopyProblems()).toEqual([]);
   });

   it("is answered from its table", async () => {
      const run = await fixture.run({
         name: "lineage-classified outputs",
         malloy:
            "run: checklists -> { aggregate: n is count(), t is total.sum() }",
      });
      expect(run.servedVia).toBe("served_copy");
      expect(run.servedFrom).toBe("database");
      expect(rowDifference(run.live, run.served)).toBeUndefined();
   });
});

// Each output of a stored query source carries one class, as live reads it:
// `region_name` declares its own over the one it inherits from `obs`, and
// `total` takes `birds`'s by lineage. Two notes on one column are malformed,
// and none is unclassified; either way the copy would not classify as live.
const ownClassModel = (head: string) => `${head}
source: obs is duckdb.table('ev') extend {
  dimension: #(classification) "geo"
    region_name is region
  measure: #(classification) "none"
    birds is amt.sum()
}

${head.includes("persistence") ? '#@ persist name="regions"' : "#(materialize)"}
source: regions is obs -> {
  group_by:
    #(classification) "geo.coarse"
    region_name
  aggregate: total is birds
}
`;

for (const [label, head, materialize] of [
   ["#@ persist", "##! experimental { persistence }", false],
   ["#(materialize)", "", true],
] as const) {
   describe(`R4: a ${label} query source whose output declares its own class over an inherited one`, () => {
      let fixture: R4Fixture;
      beforeAll(async () => {
         fixture = await buildScenario({
            files: { "m.malloy": ownClassModel(head) },
            seedSql,
            materialize,
         });
      });
      afterAll(async () => {
         await disposeScenarios();
      });

      it("is answered from its table, with no problem on the served copy", async () => {
         expect(await fixture.servedCopyProblems()).toEqual([]);
         const run = await fixture.run({
            name: "own class over an inherited one",
            malloy:
               "run: regions -> { group_by: region_name; aggregate: t is total.sum() }",
         });
         expect(run.servedVia).toBe("served_copy");
         expect(run.servedFrom).toBe("database");
         expect(rowDifference(run.live, run.served)).toBeUndefined();
      });
   });
}
