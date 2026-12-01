// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A rollup whose base inherits a row filter over a field the base's own
 * `extend` redefines (excepts and re-adds, or renames away and re-adds) must
 * never be served: the filter reads another column on the base than where it
 * was written, which live refuses (`redefined_field`), while on the rollup's
 * variant the name is a plain stored column.
 *
 * Gated-source serving beyond a table's own gate is off and no longer a
 * setting, so plan refuses every rollup over an inherited row filter, these
 * shapes included, and they answer live. The two defences that would hold
 * them if that serving is turned back on stay held here directly:
 *
 * - the plan's, `rowFilterFieldsRedefined`, which names the redefined fields
 *   so the rollup planner refuses them;
 * - the route's, `graftedGateRebindByModel` (what
 *   `QueryGovernor.graftsBindOnLive` reads), which turns a grafted filter that
 *   the model's own text rebinds into live's `redefined_field` denial.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   type FilterCondition,
   type ModelDef,
   Runtime,
   type SourceDef,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   graftedGateRebindByModel,
   rowFilterFieldsRedefined,
} from "../../filter_binding_guard";
import {
   type CompiledPlan,
   planPackages,
} from "../../../test_helpers/materialization_fixture";
import { testFileURL } from "../../../test_helpers/test_file_url";

const HEAD = `##! experimental.givens
##! experimental.persistence
given: REGION :: string
source: raw is duckdb.sql("""select 1 as id, 'acme' as tenant, 'east' as region, 'A' as category, 10.0 as amount""") extend { primary_key: id }
#(access_filter) region = $REGION
source: gated is raw
`;

/** Each extension of `gated` that redefines the filter's field. */
const REDEFINING: [label: string, extension: string][] = [
   [
      "except: and a new definition",
      "except: region\n  dimension: region is tenant",
   ],
   [
      "rename: away and a new definition",
      "rename: region_orig is region\n  dimension: region is tenant",
   ],
];

/** Whether the plan reports `base`'s rollup not built, and why. */
const notBuilt = (c: CompiledPlan, base: string) =>
   (c.annotationFindings ?? []).find(
      (f) => f.code === "rollup-not-built" && f.message.includes(`"${base}"`),
   )?.message;

const rollupPlanned = (c: CompiledPlan) =>
   Object.values(c.tables).some((t) => t.kind === "rollup");

describe("a rollup over an inherited row filter, at plan", () => {
   const packages = planPackages();
   const shapes: [label: string, extension: string][] = [
      ...REDEFINING,
      ["a field the base keeps", "dimension: other is tenant"],
   ];
   for (const [label, extension] of shapes) {
      for (const [where, placement] of [
         ["storage=", ' storage="lake"'],
         ["in the database", ""],
      ]) {
         it(`is refused and answers live: ${label}, ${where}`, async () => {
            const { c } = await packages.plan(
               `${HEAD}source: k is gated extend {
  ${extension}
  #(rollup) grain=["category", "region"]${placement}
  measure: total is amount.sum()
}
`,
            );
            expect(notBuilt(c, "k")).toContain("`#(access_filter)` gate");
            expect(rollupPlanned(c)).toBe(false);
         });
      }
   }

   it("a source's own row filter over a field it defines itself is still planned", async () => {
      const { c } = await packages.plan(
         `${HEAD}#(access_filter) region = $REGION
source: k is raw extend {
  except: region
  dimension: region is tenant
  #(rollup) grain=["category", "region"] storage="lake"
  measure: total is amount.sum()
}
`,
      );
      expect(notBuilt(c, "k")).toBeUndefined();
      expect(rollupPlanned(c)).toBe(true);
   });
});

describe("the defences against a redefined row-filter field", () => {
   // File-backed: db-duckdb's in-memory database is shared across spec files.
   const dbDir = fs.mkdtempSync(path.join(os.tmpdir(), "redefined-gate-"));
   const duckdb = new DuckDBConnection("duckdb", path.join(dbDir, "db.duckdb"));
   afterAll(async () => {
      await duckdb.close();
      fs.rmSync(dbDir, { recursive: true, force: true });
   });

   const MODEL_URL = testFileURL("pkg", "m.malloy");
   /** `k`, extending `gated` by `extension`, and the model it compiles in. */
   const compileK = async (
      extension: string,
   ): Promise<{ k: SourceDef; model: ModelDef }> => {
      const runtime = new Runtime({
         urlReader: new InMemoryURLReader(
            new Map([
               [
                  MODEL_URL,
                  `${HEAD}source: k is gated extend {\n  ${extension}\n}\n`,
               ],
            ]),
         ),
         connections: new FixedConnectionMap(
            new Map([["duckdb", duckdb]]),
            "duckdb",
         ),
      });
      const model = (await runtime.loadModel(new URL(MODEL_URL)).getModel())
         ._modelDef;
      return { k: model.contents["k"] as SourceDef, model };
   };
   /** The row filter's condition, as its compile records what it reads. */
   const readsRegion = {
      code: "region = $REGION",
      refSummary: { fieldUsage: [{ path: ["region"] }] },
   } as unknown as FilterCondition;

   for (const [label, extension] of REDEFINING) {
      it(`names the field for the planner, and the route denies the graft as live does: ${label}`, async () => {
         const { k, model } = await compileK(extension);
         expect(rowFilterFieldsRedefined(k, model, ["region"])).toEqual([
            "region",
         ]);
         expect(
            graftedGateRebindByModel(k, k, readsRegion, model)?.reason,
         ).toBe("redefined_field");
      });
   }

   it("passes a field the base keeps, on both", async () => {
      const { k, model } = await compileK("dimension: other is tenant");
      expect(rowFilterFieldsRedefined(k, model, ["region"])).toEqual([]);
      expect(
         graftedGateRebindByModel(k, k, readsRegion, model),
      ).toBeUndefined();
   });

   it("reports nothing for the source that declares the filter", async () => {
      const { model } = await compileK("dimension: other is tenant");
      const gated = model.contents["gated"] as SourceDef;
      expect(rowFilterFieldsRedefined(gated, model, ["region"])).toEqual([]);
   });
});
