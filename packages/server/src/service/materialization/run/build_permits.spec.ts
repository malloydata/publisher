// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A run of a package that asks the checker for permits, on DuckDB: each kind
 * of table is built while its input is as captured, and refused once it
 * changed.
 */

import { afterEach, beforeEach, expect, it } from "bun:test";
import * as path from "path";
import type { ResourceRepository } from "../../../storage/DatabaseInterface";
import type { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import {
   runToSettled,
   serviceOverEnvironment,
} from "../../../test_helpers/materialization_service_harness";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../test_helpers/temp_storage";
import { parsePackageName } from "../../core/identity";
import { Environment } from "../../environment/environment";
import { describeOutputTypes } from "../../extracts/describe_extract";
import type { VersionContract } from "../../inputs/contract";
import { LiveChecks } from "../../inputs/live_checks";
import { InputObservations } from "../../inputs/observations";
import { __setPackageLoadPoolForTests } from "../../package/load/package_load_pool";

const ENV = "e1";
const PKG = parsePackageName("pa");
const VERSION = { environmentId: "env-1", packageName: PKG, versionId: "1" };
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: {
      setupSQL:
         "CREATE TABLE IF NOT EXISTS raw AS SELECT 1::INTEGER AS k, 2 AS n",
   },
} as const;

const MODEL = `##! experimental { persistence }
source: raw is warehouse.table('raw')
#(materialize) name="t_a"
source: a is raw -> { group_by: k; aggregate: total is n.sum() }
#(materialize) name="t_over"
source: over is a -> { aggregate: totals is total.sum() }
#(materialize) name="t_named"
query: named is a -> { aggregate: named_total is total.sum() }
source: rolled is raw extend {
  #(rollup) grain=["k"] name="t_rollup"
  measure: rolled_total is n.sum()
}
`;

const CONTRACT = {
   inputs: [
      {
         connectionName: "warehouse",
         handle: "raw",
         kind: "table",
         origin: "inferred",
         columns: ["k", "n"].map((name) => ({
            name,
            type: "number",
            numberKind: "integer",
            nativeType: "INTEGER",
         })),
         schema: { dialect: "duckdb" },
      },
   ],
} as unknown as VersionContract;

let root: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment;
let restoreSettings: () => void;

beforeEach(async () => {
   restoreSettings = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
   await __setPackageLoadPoolForTests(null);
   let envPath: string;
   ({ root, envPath, db, repo } = await openTempStorage("bp-", {
      id: "env-1",
      name: ENV,
   }));
   writePackageFiles(
      path.join(envPath, PKG),
      { "model.malloy": MODEL },
      { manifest: { name: PKG, description: "fixture" } },
   );
   env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
   const pkg = await env.addPackage(PKG);
   const checks = new LiveChecks({
      observations: await InputObservations.open({
         listInputObservations: async () => [],
         putInputObservations: async () => {},
      }),
      connections: () => ({
         edits: () => 0,
         openedDialect: () => undefined,
         settings: () => ({
            config: WAREHOUSE as never,
            editedAt: new Date(0),
         }),
         open: () => env.getMalloyConnection("warehouse"),
      }),
      describe: describeOutputTypes,
      intervalMs: () => 900_000,
   });
   checks.hold(VERSION, CONTRACT);
   pkg!.usePermits({
      checks,
      version: VERSION,
      loadedAt: () => new Date(0),
      judgedBy: () => ({ contract: "captured", hostOwned: false }),
      facts: () => [],
   });
}, 60_000);

afterEach(async () => {
   await env.closeAllConnections().catch(() => undefined);
   await disposeTempStorage({ db, root });
   restoreSettings();
   await __setPackageLoadPoolForTests(null);
});

/** What a run of everything answers for each source: `built`, or its failure. */
async function run(): Promise<Record<string, unknown>> {
   const service = serviceOverEnvironment(
      () => repo,
      () => env,
   );
   const { manifest } = await runToSettled(service, repo, ENV, PKG, 60_000, {
      forceRefresh: true,
   });
   return Object.fromEntries([
      ...Object.values(manifest?.entries ?? {}).map((e) => [
         e.sourceName,
         "built",
      ]),
      ...Object.values(manifest?.failures ?? {}).map((f) => [
         f.sourceName,
         { code: f.code, retryable: f.retryable },
      ]),
   ]);
}

it("builds what reads the table as it was captured, and refuses it once the table changed", async () => {
   const built = await run();
   expect(Object.values(built)).toEqual(["built", "built", "built", "built"]);
   const warehouse = await env.getMalloyConnection("warehouse");
   await warehouse.runSQL("ALTER TABLE raw ALTER k TYPE VARCHAR");
   const refused = { code: "source_refused", retryable: false };
   const after = await run();
   expect(Object.keys(after).sort()).toEqual(Object.keys(built).sort());
   expect(Object.values(after)).toEqual([refused, refused, refused, refused]);
}, 120_000);
