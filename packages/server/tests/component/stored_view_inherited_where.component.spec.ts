// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored view (`#(materialize)` on a view) of a source that extends a base
 * declared in another file with a `where:`, in a package whose surface
 * exports only the extending source. The query compiles against the surface,
 * where the base is not a name; the server's own check that the stored table
 * keeps the inherited `where:` must still find the base among the model's
 * sources, and the view serves rather than answer INHERITED_FILTER_UNVERIFIED.
 * Built, bound and queried through a real package on DuckDB.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
} from "../../src/test_helpers/conformance/package_runner";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import { setSurfaceViewsOffForSpec } from "../../src/service/governance/surface_view";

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

const INDEX = `import "main.malloy"
import "base.malloy"

export { obs }
`;

const DATA = { "obs.csv": "k,valid,n\n1,1,10\n1,0,99\n2,1,5\n" };

let restore: () => void;
let loader: Awaited<ReturnType<typeof loadFixture>> | undefined;
let fixture: LoadedFixture | undefined;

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
}, 600_000);

afterAll(async () => {
   setSurfaceViewsOffForSpec(false);
   await fixture?.dispose();
   await loader?.dispose().catch(() => {});
   restore?.();
   await freshLoadPool();
});

async function run(query: string) {
   const model = fixture!.pkg.getModel("index.malloy")!;
   const result = await model.runQuery(
      unrecordedAudit(),
      { query },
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
