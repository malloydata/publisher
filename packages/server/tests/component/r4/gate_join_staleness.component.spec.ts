// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R4 for `gate-field-through-join-no-freshness`: a database table read past
 * a row-level gate whose field reads through a join the table bakes in
 * answers from the joined value as of its build, so after the joined source
 * changes, served and live differ; a gate through a join the table does not
 * bake in is read live at every query, and served stays live's.
 *
 * Each shape is built on the database tier, queried once, then the joined
 * source is changed (carrier AA moves from `east` to `west`) and queried
 * again, as a caller who sees only `east`. The judgement the warning makes
 * (`gateFieldsBakedThroughJoin`) is run on the harness's own compiled model
 * and must say "baked" exactly where served went stale. The unit spec
 * (gate_join_freshness_warning.spec.ts) holds the warning on a loaded
 * package for the same shapes, and a v1 `#@ persist` on a source that is
 * not query-shaped, which its build refuses (persist-not-materializable).
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { gateFieldsBakedThroughJoin } from "../../../src/service/materialization/plan/gate_join_freshness";
import { SourceMap } from "../../../src/service/materialization/text/source_map";
import { buildScenario, disposeScenarios, type R4Fixture } from "./harness";

const SEED = [
   `CREATE TABLE flights AS SELECT * FROM (VALUES (1, 'AA'), (2, 'UA')) AS t(id, carrier)`,
   `CREATE TABLE carriers AS SELECT * FROM (VALUES ('AA', 'east'), ('UA', 'west')) AS t(code, region)`,
   `CREATE TABLE owners AS SELECT * FROM (VALUES ('AA', 'east'), ('UA', 'west')) AS t(code, region)`,
];
const MOVE_AA_WEST = [
   `UPDATE carriers SET region = 'west' WHERE code = 'AA'`,
   `UPDATE owners SET region = 'west' WHERE code = 'AA'`,
];
const HEAD = `##! experimental { givens persistence }
given: REGIONS :: string[]
source: carriers is duckdb.table('carriers') extend { primary_key: code }
`;
const FLIGHTS = `duckdb.table('flights') extend {
  primary_key: id
  join_one: carriers with carrier
  dimension: region is carriers.region
  measure: flight_count is count()
}`;

interface Shape {
   label: string;
   text: string;
   /** Whether the table bakes the joined gate value in, so it goes stale. */
   stale: boolean;
   /** A `#@ persist` source, built on the database tier by name. */
   persist?: true;
}

const SHAPES: Shape[] = [
   {
      label: "a dotted gate path through an inlined join_one",
      stale: true,
      text: `#(access_filter) carriers.region in $REGIONS
#(materialize) name="t_dotted" inline=["carriers"]
source: s is ${FLIGHTS}`,
   },
   {
      label: "a gate dimension through an inlined join_one",
      stale: true,
      text: `#(access_filter) region in $REGIONS
#(materialize) name="t_dim" inline=["carriers"]
source: s is ${FLIGHTS}`,
   },
   {
      label: "a gate dimension over one through an inlined join_one",
      stale: true,
      text: `#(access_filter) loud in $REGIONS
#(materialize) name="t_indirect" inline=["carriers"]
source: s is ${FLIGHTS} extend { dimension: loud is lower(region) }`,
   },
   {
      label: "a v1 #@ persist whose query computes the gate field through a join",
      stale: true,
      persist: true,
      text: `source: f is ${FLIGHTS}
#(access_filter) region in $REGIONS
#@ persist name="t_persist_query"
source: s is f -> { select: id, region } extend {
  measure: flight_count is count()
}`,
   },
   {
      label: "a #(materialize) whose query computes the gate field through a join",
      stale: true,
      text: `source: f is ${FLIGHTS}
#(access_filter) region in $REGIONS
#(materialize) name="t_mat_query"
source: s is f -> { select: id, region is carriers.region } extend {
  measure: flight_count is count()
}`,
   },
   {
      label: "a gate dimension through a join the table does not inline",
      stale: false,
      text: `#(access_filter) region in $REGIONS
#(materialize) name="t_no_inline"
source: s is ${FLIGHTS}`,
   },
   {
      label: "a dotted gate path through a join the table does not inline",
      stale: false,
      text: `#(access_filter) carriers.region in $REGIONS
#(materialize) name="t_no_inline_dotted"
source: s is ${FLIGHTS}`,
   },
   {
      label: "a gate dimension two hops past an inlined join_one",
      stale: false,
      text: `source: owners is duckdb.table('owners') extend { primary_key: code }
source: c2 is duckdb.table('carriers') extend {
  primary_key: code
  join_one: owners with code
}
#(access_filter) region in $REGIONS
#(materialize) name="t_two_hops" inline=["c"]
source: s is duckdb.table('flights') extend {
  primary_key: id
  join_one: c is c2 with carrier
  dimension: region is c.owners.region
  measure: flight_count is count()
}`,
   },
];

const QUERY = "run: s -> { select: id; order_by: id }";
const EAST = { REGIONS: ["east"] };

for (const shape of SHAPES) {
   describe(`R4: ${shape.label}`, () => {
      let restore: () => void;
      let fx: R4Fixture;
      beforeAll(async () => {
         restore = installSettings({ env: {} }).restore;
         fx = await buildScenario({
            files: { "m.malloy": HEAD + shape.text },
            seedSql: SEED,
            ...(shape.persist ? { database: ["s"] } : { materialize: true }),
         });
      });
      afterAll(async () => {
         restore();
         await disposeScenarios();
      });

      it(`is ${shape.stale ? "stale after the joined source changes, and judged baked" : "live's after the joined source changes, and not judged baked"}`, async () => {
         expect(fx.bindings.map((b) => `${b.sourceName}:${b.tier}`)).toEqual([
            "s:database",
         ]);
         const before = await fx.run({
            name: "before",
            malloy: QUERY,
            givens: EAST,
         });
         expect(before.servedVia).toBe("served_copy");
         expect(before.live).toEqual([{ id: 1 }]);
         expect(before.served).toEqual([{ id: 1 }]);

         for (const sql of MOVE_AA_WEST) await fx.duckdb.runSQL(sql);
         const after = await fx.run({
            name: "after",
            malloy: QUERY,
            givens: EAST,
         });
         expect(after.servedVia).toBe("served_copy");
         expect(after.live).toEqual([]);
         expect(after.served).toEqual(shape.stale ? [{ id: 1 }] : []);

         const map = SourceMap.of(fx.model.getModelDef() as never);
         const node = map.nodes().find((n) => n.name === "s")!;
         const inline = fx.materializePlans["s"]?.inline ?? [];
         const baked = gateFieldsBakedThroughJoin(map, node.sourceID, inline);
         expect(baked.length > 0).toBe(shape.stale);
      });
   });
}
