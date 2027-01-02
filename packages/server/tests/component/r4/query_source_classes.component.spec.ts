// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R4 for the classes of a stored `source: s is base -> { … }`: an output that
 * declares no class has the one that the query infers for it, on the stored
 * table as live. So the table answers, the access record says the same, and a
 * `#(carries)` admits and refuses the same queries.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { unrecordedAudit } from "../../../src/service/governance/access_record";
import { QueryPrivileges } from "../../../src/service/query/model_query_request";
import {
   buildScenario,
   disposeScenarios,
   rowDifference,
   type R4Fixture,
   type Row,
} from "./harness";

const seedSql = [
   `CREATE TABLE plants_raw AS SELECT * FROM (VALUES
      (1, 'ann', 10), (2, 'bob', 20), (3, 'ann', 30)) AS t(id, buyer, price)`,
];

const base = `source: plants is duckdb.table('plants_raw') -> { select:
   #(classification) "none"
   id
   #(classification) "pii"
   buyer
   #(classification) "none"
   price
}
`;
const CARRIES = '#(carries) ["none", "pii"]';
const MEASURE = `#(classification) "none"
   measure: n is count()`;

/** `s`, stored, over each query shape. */
const SHAPES: [string, string][] = [
   ["select: *", "plants -> { select: * }"],
   ["fields by name", "plants -> { select: id, buyer, price }"],
   ["a computed output", "plants -> { select: *, tag is upper(buyer) }"],
   ["two stages", "plants -> { select: * } -> { select: *; limit: 2 }"],
   ["a filter on a class", "plants -> { where: buyer = 'ann'; select: * }"],
];

const QUERIES = [
   "run: s -> { group_by: buyer; aggregate: n }",
   "run: s -> { aggregate: n }",
   "run: s -> { select: * }",
   "run: wider -> { group_by: id }",
   "run: s extend { dimension: y is buyer } -> { group_by: y }",
];

interface Answer {
   rows?: Row[];
   error?: string;
   servedBy?: string;
   fieldsRead?: unknown;
}

async function answer(
   fixture: R4Fixture,
   query: string,
   served: boolean,
): Promise<Answer> {
   fixture.setBindings(served ? fixture.bindings : []);
   const audit = unrecordedAudit();
   try {
      const r = await fixture.model.runQuery(
         audit,
         { query, filterParams: {} },
         QueryPrivileges.of({ bypassFilters: true }),
      );
      return {
         rows: r.compactResult as unknown as Row[],
         servedBy: r.path?.servedBy.kind,
         fieldsRead: audit.summary?.fieldsRead,
      };
   } catch (error) {
      return { error: (error as Error).message };
   }
}

for (const carries of ["", CARRIES]) {
   for (const [title, text] of SHAPES) {
      describe(`R4: a stored source over ${title}${carries && ", with #(carries)"}`, () => {
         let fixture: R4Fixture;
         beforeAll(async () => {
            fixture = await buildScenario({
               files: {
                  "m.malloy": `${base}${carries}
#(materialize)
source: s is ${text} extend {
   ${MEASURE}
}
source: wider is s extend {}
`,
               },
               seedSql,
               materialize: true,
            });
         });
         afterAll(() => disposeScenarios());

         it("is built", () => {
            expect(fixture.bindings.map((b) => b.sourceName)).toEqual(["s"]);
         });
         for (const query of QUERIES) {
            it(`answers from the table as live does: ${query}`, async () => {
               const live = await answer(fixture, query, false);
               const served = await answer(fixture, query, true);
               expect(live.error).toBeUndefined();
               expect(served.error).toBeUndefined();
               expect(served.servedBy).toBe("materialized");
               expect(served.fieldsRead).toEqual(live.fieldsRead);
               expect(
                  rowDifference(live.rows ?? [], served.rows ?? []),
               ).toBeUndefined();
            });
         }
         if (carries) {
            it("refuses a field with no class, as live does", async () => {
               const query =
                  "run: s extend { join_one: o is duckdb.table('plants_raw') on id = o.id } -> { group_by: o.buyer }";
               const live = await answer(fixture, query, false);
               expect(live.error).toBeDefined();
               expect((await answer(fixture, query, true)).error).toBe(
                  live.error,
               );
            });
         }
      });
   }
}
