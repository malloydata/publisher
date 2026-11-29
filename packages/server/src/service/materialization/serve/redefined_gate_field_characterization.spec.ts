// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table over a gate whose field an `extend` redefines, as the plan
 * and the serve verdict decide it today, read off a real package load. A
 * row filter inherited from `gated` reads `region`; each extension either
 * redefines it (excepts it and re-adds it over another column, or renames it
 * away and re-adds it), or keeps it. Live refuses such a redefined read
 * (`redefined_field`); a stored table would hold the redefined column under
 * the gate's name, so none may serve it.
 *
 * Every kind that stores the extension is a row: a `#(materialize)` table
 * and a `#(rollup)` rollup, each in the database and in a storage
 * destination, plus a source whose own row filter reads a field it redefines
 * itself. Rollups are keyed by their generated name, which is
 * content-addressed. The plan's own defence (`rowFilterFieldsRedefined`) and
 * the route's (`graftedGateRebindByModel`) are held directly in
 * plan/rollup_redefined_gate_field.spec.ts; this table pins what reaches the
 * wire, so a later refactor of the gate judgement shows any row it moves.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "../../../package_load/package_load_pool";
import { installSettings } from "../../../test_helpers/settings_env";
import { writeTempPackage } from "../../../test_helpers/temp_package";
import { recordConnectionsAsForTests } from "../../connection_type";
import { Package } from "../../package";

// The package sandbox stands in for a warehouse: a `storage=` build cannot
// read the sandbox, and the plan refuses a `storage=` source on it.
let restoreConnectionTypes: () => void;
beforeAll(() => {
   restoreConnectionTypes = recordConnectionsAsForTests({ duckdb: "postgres" });
});
afterAll(() => restoreConnectionTypes());

const DUMP = process.env.REDEFINED_GATE_FIELD_DUMP;

const RAW = `duckdb.sql("""select 1 as id, 'acme' as tenant, 'east' as region, 'A' as category, 10.0 as amount""")`;

/** Each extension of the gated source, by the label its rows carry. */
const EXTENSIONS: Record<string, string> = {
   except: "except: region\n  dimension: region is tenant",
   rename: "rename: region_orig is region\n  dimension: region is tenant",
   keeps: "dimension: other is tenant",
};

function declarations(): string {
   const out: string[] = [
      `source: raw is ${RAW} extend { primary_key: id }`,
      "#(access_filter) region = $REGION",
      "source: gated is raw",
   ];
   for (const [label, ext] of Object.entries(EXTENSIONS)) {
      out.push(
         `#(materialize) name="mat_${label}_t"
source: mat_${label} is gated extend {
  ${ext}
  measure: total is amount.sum()
}`,
         `#(materialize) storage="lake"
source: mat_sto_${label} is gated extend {
  ${ext}
  measure: total is amount.sum()
}`,
         `source: roll_${label} is gated extend {
  ${ext}
  #(rollup) grain=["category", "region"]
  measure: total_col is amount.sum()
  #(rollup) grain=["category", "region"] storage="lake"
  measure: total_sto is amount.sum()
}`,
      );
   }
   // A source's own row filter over a field it redefines itself.
   out.push(
      `#(access_filter) region = $REGION
#(materialize) name="own_mat_t"
source: own_mat is raw extend {
  except: region
  dimension: region is tenant
  measure: total is amount.sum()
}`,
      `#(access_filter) region = $REGION
source: own_roll is raw extend {
  except: region
  dimension: region is tenant
  #(rollup) grain=["category", "region"]
  measure: total_col is amount.sum()
  #(rollup) grain=["category", "region"] storage="lake"
  measure: total_sto is amount.sum()
}`,
   );
   return out.join("\n\n");
}

const EXPORTED = [
   ...Object.keys(EXTENSIONS).flatMap((l) => [
      `mat_${l}`,
      `mat_sto_${l}`,
      `roll_${l}`,
   ]),
   "own_mat",
   "own_roll",
];

const FILES = {
   "m.malloy":
      "##! experimental { persistence givens access_modifiers }\n" +
      "given: REGION :: string\n" +
      declarations() +
      "\n",
   "index.malloy": `import "m.malloy"\nexport { ${EXPORTED.join(", ")} }\n`,
};

/**
 * Each planned or refused source: `planned` or `refused <reason>`, its tier,
 * and its serve verdict with the reason.
 */
async function loadRows(
   files: Record<string, string>,
): Promise<Record<string, string>> {
   const restore = installSettings({}).restore;
   await __setPackageLoadPoolForTests(new PackageLoadPool(1));
   const { dir } = writeTempPackage(
      {},
      { prefix: "redefined-gate-", manifest: { name: "pkg" } },
   );
   for (const [name, text] of Object.entries(files)) {
      fs.writeFileSync(path.join(dir, name), text);
   }
   const duckdb = new DuckDBConnection("duckdb", ":memory:");
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(
      () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
   );
   try {
      const pkg = await Package.create("env", "pkg", dir, config);
      const plan = pkg.getBuildPlan();
      const rows: Record<string, string[]> = {};
      for (const s of Object.values(plan?.sources ?? {})) {
         rows[s.name] = ["planned"];
      }
      for (const s of Object.values(plan?.refusedSources ?? {})) {
         rows[s.name] = [`refused ${s.reason}`];
      }
      const verdicts = (
         pkg.materialization() as unknown as {
            serveVerdicts(): {
               sourceName: string;
               tier: string;
               verdict: string;
               reason?: string;
            }[];
         }
      ).serveVerdicts();
      for (const v of verdicts) {
         if (!rows[v.sourceName]) continue;
         rows[v.sourceName].push(
            v.tier,
            v.reason ? `${v.verdict} ${v.reason}` : v.verdict,
         );
      }
      const sorted = <T>(o: Record<string, T>) =>
         Object.fromEntries(
            Object.entries(o).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
         );
      return sorted(
         Object.fromEntries(
            Object.entries(rows).map(([k, v]) => [k, v.join(" | ")]),
         ),
      );
   } finally {
      restore();
      await duckdb.close();
      fs.rmSync(dir, { recursive: true, force: true });
   }
}

/**
 * Today's rows. Every table over an inherited row filter is refused
 * `access_filter`, whether its extension redefines the filter's field or
 * keeps it: gated-source serving beyond a table's own gate is off, so the
 * redefined-field defences sit behind this refusal. A source's own row filter
 * over a field it redefines itself is its own gate, and is planned.
 */
const ROWS: Record<string, string> = {
   mat_except: "refused access_filter | database | live refused",
   mat_keeps: "refused access_filter | database | live refused",
   mat_rename: "refused access_filter | database | live refused",
   mat_sto_except: "refused access_filter | storage | live refused",
   mat_sto_keeps: "refused access_filter | storage | live refused",
   mat_sto_rename: "refused access_filter | storage | live refused",
   own_mat: "planned | database | awaiting_build",
   own_roll__rollup__category_region__7553debb:
      "planned | database | awaiting_build",
   own_roll__rollup__category_region__b9bc963c:
      "planned | storage | awaiting_build",
   "roll_except.total_col": "refused access_filter | database | live refused",
   "roll_except.total_sto": "refused access_filter | storage | live refused",
   "roll_keeps.total_col": "refused access_filter | database | live refused",
   "roll_keeps.total_sto": "refused access_filter | storage | live refused",
   "roll_rename.total_col": "refused access_filter | database | live refused",
   "roll_rename.total_sto": "refused access_filter | storage | live refused",
};

describe("a stored table over a redefined gate field, at plan and at the serve verdict", () => {
   beforeAll(async () => {
      await __setPackageLoadPoolForTests(new PackageLoadPool(1));
   });
   afterAll(async () => {
      await __setPackageLoadPoolForTests(null);
   });

   it("plans, refuses and serves each kind as it does today", async () => {
      const rows = await loadRows(FILES);
      if (DUMP) {
         fs.writeFileSync(DUMP, JSON.stringify(rows, null, 3));
         return;
      }
      expect(rows).toEqual(ROWS);
   }, 60_000);
});
