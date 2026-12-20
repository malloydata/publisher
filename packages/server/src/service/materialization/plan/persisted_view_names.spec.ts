// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A persisted view is named by the plan's record of its source and view,
 * never by splitting its generated build source's name: view `by__id` on
 * source `v` builds as `v__by__id__view`, which a split reads as source
 * `v__by`, view `id`.
 */

import {
   storedAddressFor,
   withStoredAddress,
} from "../../../test_helpers/text_address_packages";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   Runtime,
   type URLReader,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import type { ExtractReaderStoredSource } from "../domain/plan_input";
import {
   targetContainerKey,
   type TargetContainerReadings,
} from "../domain/target_containers";
import {
   collectModelBuildPlan,
   derivePackagePlan,
   emptyBuildPlanParts,
   finishBuildPlan,
   type BuildPlanParts,
} from "./build_plan";
import { newCrossFileCompanions } from "./materialize_compile";
import { installSettings } from "../../../test_helpers/settings_env";
import {
   EXTRACT_UPSTREAM_REFUSED,
   storedUpstreamsOf,
} from "../../extracts/extract_stored_upstreams";

const dirs: string[] = [];
const connections: DuckDBConnection[] = [];
afterAll(async () => {
   for (const c of connections) await c.close().catch(() => {});
   for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
});

const reader: URLReader = {
   readURL: async (url: URL) => fs.readFileSync(url, "utf8"),
};

async function collect(text: string): Promise<BuildPlanParts> {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "persisted-view-names-"));
   dirs.push(dir);
   fs.writeFileSync(path.join(dir, "t.csv"), "id,amount,at\n1,2,2026-01-01\n");
   fs.writeFileSync(path.join(dir, "m.malloy"), text);
   const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
   connections.push(duckdb);
   const conns = new FixedConnectionMap(
      new Map([["duckdb", duckdb]]),
      "duckdb",
   );
   const { restore } = installSettings({ env: {} });
   try {
      const base = pathToFileURL(dir + "/");
      const runtime = new Runtime({ urlReader: reader, connections: conns });
      const materializer = runtime.loadModel(new URL("m.malloy", base), {
         importBaseURL: base,
      });
      const parts = emptyBuildPlanParts();
      await collectModelBuildPlan(parts, {
         modelPath: "m.malloy",
         packagePath: dir,
         materializer,
         malloyModel: await materializer.getModel(),
         runtime,
         crossFileCompanions: newCrossFileCompanions(),
         getRuntime: async (overlay) => ({
            runtime: new Runtime({
               urlReader: {
                  readURL: async (url: URL) =>
                     overlay.get(url.href) ?? fs.readFileSync(url, "utf8"),
               },
               connections: conns,
            }),
            importBaseURL: base,
         }),
      });
      return await withStoredAddress(parts, dir);
   } finally {
      restore();
   }
}

function plan(
   parts: BuildPlanParts,
   extractReaderStored: readonly ExtractReaderStoredSource[] = [],
   targetContainers?: TargetContainerReadings,
) {
   return derivePackagePlan(
      finishBuildPlan(parts, {
         ...storedAddressFor(parts),
         connectionDigests: { duckdb: "digest" },
         connections: new Map(),
         versionScoped: false,
         extractReaderStored,
         ...(targetContainers ? { targetContainers } : {}),
      }),
      null,
   );
}

const FLAGS = "##! experimental { persistence parameters }\n";

describe("a persisted view whose name holds `__`", () => {
   it("is refused over an extract's reader, under the view's own code", async () => {
      const parts =
         await collect(`${FLAGS}source: v is duckdb.table('t.csv') extend {
  measure: total is amount.sum()
  #@ persist
  view: by__id is { group_by: id; aggregate: total }
}
`);
      const p = plan(parts, [
         {
            modelPath: "m.malloy",
            sourceName: "v",
            line: 1,
            message: "v reads an extract's reader",
         },
      ]);
      expect(
         Object.values(p.plan?.refusedSources ?? {}).map((r) => [
            r.name,
            r.reason,
         ]),
      ).toEqual([["v__by__id__view", "extract_reader_stored"]]);
      expect(Object.keys(p.plan?.sources ?? {})).toEqual([]);
      expect(Object.values(p.refusalNotices)).toEqual([
         expect.objectContaining({ code: "persist-view-not-built" }),
      ]);
   });

   it("is named by its source and view in its not-built message", async () => {
      const parts =
         await collect(`${FLAGS}source: v is duckdb.table('t.csv') extend {
  measure: total is amount.sum()
  #(materialize) name="nosuch.by_id_t"
  view: by__id is { group_by: id; aggregate: total }
}
`);
      const p = plan(parts, [], {
         [targetContainerKey({
            connectionName: "duckdb",
            container: "nosuch",
         })]: { notFound: true },
      });
      expect(
         Object.values(p.plan?.refusedSources ?? {}).map((r) => [
            r.name,
            r.reason,
         ]),
      ).toEqual([["v__by__id__view", "container_not_found"]]);
      expect(Object.values(p.refusalNotices)).toEqual([
         expect.objectContaining({
            code: "materialize-view-not-built",
            subject: "v -> by__id",
         }),
      ]);
   });

   it("names neither of two views whose build sources share a name, so an extract reading either is refused", async () => {
      const parts =
         await collect(`${FLAGS}source: a__b is duckdb.table('t.csv') extend {
  measure: total is amount.sum()
  #@ persist
  view: c is { group_by: id; aggregate: total }
}
source: a is duckdb.table('t.csv') extend {
  measure: total is amount.sum()
  #@ persist
  view: b__c is { group_by: id; aggregate: total }
}
`);
      const p = plan(parts);
      expect(
         Object.values(p.plan?.refusedSources ?? {}).map((r) => [
            r.name,
            r.reason,
         ]),
      ).toEqual([["a__b__c__view", "build_name_collision"]]);
      // The one record names neither view.
      expect(Object.keys(parts.persistedViews)).toEqual([]);
      const found = storedUpstreamsOf(
         {
            target: "credible.x",
            queryExpression: "a -> b__c",
            reads: [{ modelPath: "m.malloy", name: "a", text: "" }],
         },
         p.plan,
         { persistedViews: parts.persistedViews },
      );
      expect(found.upstreams).toEqual([]);
      expect(found.refused?.code).toBe(EXTRACT_UPSTREAM_REFUSED);
   });
});
