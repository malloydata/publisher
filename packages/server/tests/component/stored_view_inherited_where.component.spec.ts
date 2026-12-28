// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored view (`#(materialize)` on a view) of a source that extends a base
 * declared in another file with a `where:`, in a package whose surface
 * exports only the extending source. The query compiles against the surface,
 * where the base is not a name; the server's own check that the stored table
 * keeps the inherited `where:` must still find the base among the model's
 * sources, and the view serves rather than answer INHERITED_FILTER_UNVERIFIED.
 * So must a rollup's, whatever name the query's own text declares. Built, bound
 * and queried through real packages on DuckDB.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { GivenValue } from "@malloydata/malloy";
import { installSettings } from "../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
} from "../../src/test_helpers/conformance/package_runner";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import { heldModel } from "../../src/test_helpers/spec_environment";

const BASE = `##! experimental.access_modifiers

source: obs_base is duckdb.table('obs.csv') include { internal: * } extend {
  where: valid = 1
  dimension: key is k
}
`;

const MAIN = `##! experimental { access_modifiers persistence }

import "base.malloy"

source: obs is obs_base extend {
  #(materialize) freshness.window="24h"
  view: by_key is { group_by: key; aggregate: total is n.sum() }
}
`;

const ROLLUP_MAIN = `##! experimental { access_modifiers persistence }

import "base.malloy"

source: obs is obs_base extend {
  #(rollup) grain=["key"] freshness.window="24h"
  measure: total is n.sum()
  view: by_key is { group_by: key; aggregate: total }
}
`;

const INDEX = `import "main.malloy"
import "base.malloy"

export { obs }
`;

const DATA = { "obs.csv": "k,valid,n\n1,1,10\n1,0,99\n2,1,5\n" };

let restore: () => void;
let loader: Awaited<ReturnType<typeof loadFixture>> | undefined;
let fixture: LoadedFixture | undefined;
let rollupLoader: Awaited<ReturnType<typeof loadFixture>> | undefined;
let rollupFixture: LoadedFixture | undefined;

beforeAll(async () => {
   restore = installSettings({ env: {} }).restore;
   await freshLoadPool();
   loader = await loadFixture({
      "index.malloy": INDEX,
      "main.malloy": MAIN,
      "base.malloy": BASE,
      ...DATA,
   });
   fixture = await loader.bind();
   rollupLoader = await loadFixture({
      "index.malloy": INDEX,
      "main.malloy": ROLLUP_MAIN,
      // A rollup whose measure reads a hidden column is not built.
      "base.malloy": BASE.replace(" include { internal: * }", ""),
      ...DATA,
   });
   rollupFixture = await rollupLoader.bind({ includeRollups: true });
}, 600_000);

afterAll(async () => {
   await fixture?.dispose();
   await loader?.dispose().catch(() => {});
   await rollupFixture?.dispose();
   await rollupLoader?.dispose().catch(() => {});
   restore?.();
   await freshLoadPool();
});

async function run(
   query: string,
   on: LoadedFixture = fixture!,
   givens?: Record<string, GivenValue>,
) {
   const model = (await heldModel(on.pkg, "index.malloy"))!;
   const result = await model.runQuery(
      unrecordedAudit(),
      { query, ...(givens ? { givens } : {}) },
      QueryPrivileges.of({}),
   );
   return {
      rows: JSON.parse(
         JSON.stringify(result.compactResult, (_k, v: unknown) =>
            typeof v === "bigint" ? Number(v) : v,
         ),
      ) as Record<string, unknown>[],
      servedBy: result.path?.servedBy.kind ?? "unknown",
   };
}

describe("a stored view of a source whose imported base has a where:", () => {
   it("is answered from its table, with the inherited where: kept", async () => {
      const answer = await run("run: obs -> by_key");
      expect(answer.servedBy).not.toBe("live");
      // The row with valid = 0 (n = 99) is filtered out.
      expect(answer.rows).toEqual([
         { key: 1, total: 10 },
         { key: 2, total: 5 },
      ]);
   });

   it("leaves the base a name caller text cannot use", async () => {
      await expect(run("run: obs_base -> { group_by: key }")).rejects.toThrow(
         "Query target is not queryable",
      );
   });
});

describe("a rollup of a source whose imported base has a where:", () => {
   for (const [label, prefix] of [
      ["alone", ""],
      [
         "after a source of an unused name",
         "source: nosuch_sr is obs extend {}\n",
      ],
      [
         "after a source of the base's name",
         "source: obs_base is obs extend {}\n",
      ],
      [
         "after a query of the base's name",
         "query: obs_base is obs -> by_key\n",
      ],
   ] as const) {
      it(`is answered from its table, ${label}`, async () => {
         const answer = await run(`${prefix}run: obs -> by_key`, rollupFixture);
         expect(answer).toEqual({
            servedBy: "rollup",
            rows: [
               { key: 1, total: 10 },
               { key: 2, total: 5 },
            ],
         });
      });
   }
});

/**
 * The hidden source is held for the server's checks by its `sourceID`, a name
 * text can declare too. A check must read the source the query runs.
 */
describe("a query that declares a source under a hidden source's sourceID", () => {
   let gatedLoader: Awaited<ReturnType<typeof loadFixture>> | undefined;
   let gated: LoadedFixture | undefined;

   beforeAll(async () => {
      gatedLoader = await loadFixture({
         "index.malloy": `##! experimental.givens
import "main.malloy"
import "base.malloy"
export { tenant, valid_only }
`,
         "main.malloy": `##! experimental.givens
import "base.malloy"
source: tenant is tenant_base extend { dimension: key is k }
source: valid_only is valid_base extend { dimension: key is k }
`,
         "base.malloy": `##! experimental.givens
given: ORG :: string
#(access_filter) org = $ORG
source: tenant_base is duckdb.table('obs.csv')
source: valid_base is duckdb.table('obs.csv') extend { where: valid = 1 }
`,
         "obs.csv": "k,valid,n,org\n1,1,10,a\n1,0,99,a\n2,1,5,b\n",
      });
      gated = await gatedLoader.bind();
   }, 600_000);

   afterAll(async () => {
      await gated?.dispose();
      await gatedLoader?.dispose().catch(() => {});
   });

   for (const [label, base, published, field, value] of [
      ["an #(access_filter)", "tenant_base", "tenant", "org", "'a'"],
      ["an inherited where:", "valid_base", "valid_only", "valid", "1"],
   ] as const) {
      it(`cannot redefine the field ${label} reads`, async () => {
         const contents = (await heldModel(
            gated!.pkg,
            "index.malloy",
         ))!.getModelDef()!.contents;
         const id = (contents[base] as { sourceID?: string }).sourceID;
         expect(id).toStartWith(`${base}@file://`);
         const attack = `source: ${base} is ${published} extend {}
source: \`${id}\` is ${published} extend { except: ${field}; dimension: ${field} is ${value} }
run: \`${id}\` -> { group_by: k, n }`;
         await expect(run(attack, gated, { ORG: "a" })).rejects.toThrow(
            "Access denied",
         );
      });
   }
});
