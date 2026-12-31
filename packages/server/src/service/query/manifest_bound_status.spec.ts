// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `manifestBindingStatus: bound` is reported only once queries serve from
 * the new binding. A bind commits in two steps: it records the new entries,
 * then compiles every model's served copy over them while queries keep
 * reading the snapshot from before; only then do the two swap. The status
 * used to flip at the first step, so a caller that polled `/status` for
 * `bound` (a control plane confirming a bind that timed out on its side)
 * could see it while queries still answered live.
 *
 * Driven on a real Package in a real Environment over DuckDB, polling the
 * status while the bind runs.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { withNativeSchema } from "../../test_helpers/host_manifest";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { unrecordedAudit } from "../governance/access_record";
import { Environment } from "../environment/environment";
import { parsePackageName } from "../core/identity";
import { QueryPrivileges } from "./model_query_request";
import type { Package } from "../package/package";
import { heldModel } from "../../test_helpers/spec_environment";

const MODEL = `##! experimental.persistence
source: base is duckdb.sql("SELECT 1 AS a")

#(materialize) name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}
`;

/** `summary`'s total `n`: 1 live, 42 from the stored table. */
async function total(pkg: Package): Promise<number> {
   const res = await (await heldModel(pkg, "m.malloy"))!.runQuery(
      unrecordedAudit(),
      { query: "run: summary -> { aggregate: t is n.sum() }" },
      QueryPrivileges.of({ bypassFilters: true }),
   );
   return Number((res.compactResult as unknown as { t: number }[])[0].t);
}

describe("manifestBindingStatus while a bind commits", () => {
   let rootDir: string;
   let env: Environment;
   let pkg: Package;
   let manifest: string;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-bound-"));
      const envPath = path.join(rootDir, "env");
      manifest = path.join(rootDir, "manifest.json");
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "m.malloy": MODEL },
         { manifest: { name: "pkg", manifestLocation: manifest } },
      );
      env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
      pkg = await env.getPackage(parsePackageName("pkg"), false);
      const duckdb = await pkg
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_a AS SELECT 1 AS a, 42::BIGINT AS n",
      );
      const id = Object.values(pkg.getBuildPlan()?.sources ?? {})[0]
         ?.sourceEntityId;
      await fs.writeFile(
         manifest,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {
               [id!]: withNativeSchema(
                  {
                     sourceEntityId: id,
                     sourceName: "summary",
                     physicalTableName: "summary_a",
                     connectionName: "duckdb",
                  },
                  [
                     { name: "a", type: "INTEGER" },
                     { name: "n", type: "BIGINT" },
                  ],
               ),
            },
         }),
      );
   });

   afterEach(async () => {
      await env.closeAllConnections().catch(() => {});
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("reads bound only once queries serve from the bound table", async () => {
      expect(await total(pkg)).toBe(1);
      const binding = env.updatePackage("pkg", { manifestLocation: manifest });
      const served = () => env.peekPackage("pkg")!;
      let done = false;
      void binding.finally(() => {
         done = true;
      });
      // Every time the bind is seen bound before it returns, a query
      // answers from the table.
      const answersWhileBound: number[] = [];
      while (!done) {
         if (
            served().getOperationalFields().manifestBindingStatus === "bound"
         ) {
            answersWhileBound.push(await total(served()));
         }
         await new Promise((resolve) => setTimeout(resolve, 1));
      }
      await binding;
      expect(answersWhileBound.filter((t) => t !== 42)).toEqual([]);
      expect(served().getOperationalFields().manifestBindingStatus).toBe(
         "bound",
      );
      expect(await total(served())).toBe(42);
   });
});
