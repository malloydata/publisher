// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A build over a table that no longer holds what the version was published with
 * (docs/inputs.md, §5), through a real Environment and MaterializationService: a
 * run checks the inputs before it builds, each stored source that reads the table
 * fails as its own failure with code `source_refused`, what reads no such table
 * builds, and the table built before stays and goes on answering.
 */

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import { DuckDBConnection as DuckDBWarehouse } from "@malloydata/db-duckdb";
import * as fs from "fs";
import * as path from "path";
import { parsePackageName, VersionRef } from "../../src/service/core/identity";
import { Environment } from "../../src/service/environment/environment";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { runStoreBindingResolverFor } from "../../src/service/materialization/run/run_history";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import type { Package } from "../../src/service/package/package";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import type {
   Materialization,
   ResourceRepository,
   VersionContractStore,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { checkInputs } from "../../src/test_helpers/holder_for_specs";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { pollUntil } from "../../src/test_helpers/poll";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";
import { heldModel } from "../../src/test_helpers/spec_environment";

setDefaultTimeout(120_000);

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
const V = "1.0.0";

const KEPT_MODEL = `
source: orders is warehouse.table('orders')
source: other is warehouse.table('other')

#(materialize)
source: stored is orders -> { group_by: id, amount }

#(materialize)
source: over_stored is stored -> { group_by: id }

#(materialize)
source: fine is other -> { group_by: id }
`;
const ORDERS = "SELECT 1 AS id, 10 AS amount";
const TWO_IDS = "SELECT UNNEST([1, 2]) AS id";

type Failure = {
   sourceName: string;
   code?: string;
   retryable?: boolean;
   refused?: boolean;
   reason: string;
};

describe("a build over a table that changed since the publish", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   const restores: (() => void)[] = [];

   async function server(): Promise<Environment> {
      const made = await Environment.create(ENV, envPath, [
         {
            name: "warehouse",
            type: "duckdb",
            duckdbConnection: {
               setupSQL: `CREATE TABLE orders AS ${ORDERS}; CREATE TABLE other AS SELECT 1 AS id`,
            },
         } as never,
      ]);
      await checkInputs(made);
      made.bindVersions(repo, ENV_ID, {
         downloaderFor: (_packageName, location) => async (stagingPath) => {
            await fs.promises.cp(location, stagingPath, { recursive: true });
         },
         contracts: repo as VersionContractStore,
      });
      made.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
      return made;
   }

   const load = (): Promise<Package> =>
      env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse(V),
      });

   /** Publish the version from `files`, and let its first check end. */
   async function published(files: Record<string, string>): Promise<void> {
      const dir = path.join(root, "source");
      writePackageFiles(dir, files, { manifest: { name: PKG, version: V } });
      env = await server();
      await env.getVersionService()!.publish(
         PKG,
         async (stagingPath) => {
            await fs.promises.cp(dir, stagingPath, { recursive: true });
         },
         { sourceLocation: dir, promotion: "on-publish" },
      );
   }

   beforeEach(async () => {
      restores.push(
         installSettings({
            env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
         }).restore,
      );
      await __setPackageLoadPoolForTests(null);
      ({ root, envPath, db, repo } = await openTempStorage("refused-input-", {
         id: ENV_ID,
         name: ENV,
      }));
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      for (const restore of restores.splice(0).reverse()) restore();
      await __setPackageLoadPoolForTests(null);
   });

   async function run(options: Record<string, unknown> = {}) {
      const created = await service.createMaterialization(ENV, PKG, {
         versionId: VersionRef.parse(V),
         ...options,
      } as never);
      let settled: Materialization | null = null;
      await pollUntil(async () => {
         settled = await repo.getMaterializationById(created.id);
         return ["MANIFEST_FILE_READY", "FAILED"].includes(
            settled?.status ?? "",
         );
      }, 60_000);
      const manifest = settled!.manifest as {
         entries?: Record<string, { sourceName: string; dataAsOf?: string }>;
         failures?: Record<string, Failure>;
      } | null;
      return {
         status: settled!.status as string,
         built: Object.values(manifest?.entries ?? {}).map((e) => e.sourceName),
         dataAsOf: Object.fromEntries(
            Object.values(manifest?.entries ?? {}).map((e) => [
               e.sourceName,
               e.dataAsOf ?? "",
            ]),
         ),
         failures: Object.values(manifest?.failures ?? {}),
      };
   }

   const shown = (failures: Failure[]) =>
      failures.map((f) => [f.code, f.retryable, "refused" in f]);

   describe("when a table it reads changed since the publish", () => {
      const table = async (name: string, select: string) => {
         const warehouse = await env.getMalloyConnection("warehouse");
         await (warehouse as DuckDBWarehouse).runSQL(
            `CREATE OR REPLACE TABLE ${name} AS ${select}`,
         );
      };

      /** Published, and each stored source built. */
      async function built() {
         await published({
            "m.malloy": KEPT_MODEL,
         });
         const ran = await run();
         expect([ran.built.sort(), ran.failures]).toEqual([
            ["fine", "over_stored", "stored"],
            [],
         ]);
         return ran;
      }

      /** The rows of `query`, or the code that refused it. */
      async function answer(query: string): Promise<unknown> {
         const pkg = await load();
         try {
            const { compactResult } = await (await heldModel(
               pkg,
               "m.malloy",
            ))!.runQuery(unrecordedAudit(), { query });
            return JSON.parse(
               JSON.stringify(compactResult, (_key, value) =>
                  typeof value === "bigint" ? Number(value) : value,
               ),
            );
         } catch (error) {
            return (error as { finding?: { code: string } }).finding?.code;
         }
      }
      const STORED = "run: stored -> { group_by: id, amount }";
      const OVER = "run: over_stored -> { group_by: id }";
      const FINE = "run: fine -> { group_by: id }";

      it("finds it before it builds, fails what reads it, builds the rest, and keeps the table that answers", async () => {
         const first = await built();
         await table("orders", TWO_IDS);
         await table("other", TWO_IDS);
         // No check has seen the change: the run's own does.
         expect((await load()).refusedInputCount()).toBe(0);
         for (let runs = 0; runs < 2; runs++) {
            const ran = await run({ forceRefresh: true });
            expect(ran.status).toBe("MANIFEST_FILE_READY");
            expect(ran.failures.map((f) => f.sourceName).sort()).toEqual([
               "over_stored",
               "stored",
            ]);
            // The manifest still names the table of each one it failed, as
            // old as it was.
            expect(ran.built.sort()).toEqual(["fine", "over_stored", "stored"]);
            expect(ran.dataAsOf.stored).toBe(first.dataAsOf.stored);
            expect(ran.dataAsOf.fine > first.dataAsOf.fine).toBe(true);
            expect(shown(ran.failures)).toEqual([
               ["source_refused", false, false],
               ["source_refused", false, false],
            ]);
            expect(await answer(FINE)).toEqual([{ id: 1 }, { id: 2 }]);
            expect(await answer(STORED)).toEqual([{ id: 1, amount: 10 }]);
            expect(await answer(OVER)).toEqual([{ id: 1 }]);
            expect(await answer("run: orders -> { group_by: id }")).toBe(
               "load-type-field-missing",
            );
         }
      });

      it("builds a table over the last good one of a source it does not build again", async () => {
         const first = await built();
         await table("orders", TWO_IDS);
         const ran = await run({
            sourceNames: ["over_stored"],
            forceRefresh: true,
         });
         expect([ran.status, ran.failures]).toEqual([
            "MANIFEST_FILE_READY",
            [],
         ]);
         expect(ran.dataAsOf.over_stored).toBe(first.dataAsOf.stored);
         expect(await answer(OVER)).toEqual([{ id: 1 }]);
      });

      it("keeps the table when the run built nothing", async () => {
         await built();
         await table("orders", TWO_IDS);
         const ran = await run({
            sourceNames: ["stored"],
            forceRefresh: true,
         });
         expect([ran.status, ran.built]).toEqual(["FAILED", []]);
         expect(shown(ran.failures)).toEqual([
            ["source_refused", false, false],
         ]);
         expect(await answer(STORED)).toEqual([{ id: 1, amount: 10 }]);
         // Its entry was not given up either: the next run carries it.
         const next = await run({ sourceNames: ["stored"] });
         expect([next.status, next.failures]).toEqual([
            "MANIFEST_FILE_READY",
            [],
         ]);
         expect(await answer(STORED)).toEqual([{ id: 1, amount: 10 }]);
      });

      it("leaves the tables a run of one source does not name as old as they were", async () => {
         const first = await built();
         await table("orders", TWO_IDS);
         const ran = await run({ sourceNames: ["fine"], forceRefresh: true });
         expect(ran.failures).toEqual([]);
         expect(ran.dataAsOf.stored).toBe(first.dataAsOf.stored);
         expect(await answer(STORED)).toEqual([{ id: 1, amount: 10 }]);
      });

      it("builds again on the first run after the table is repaired", async () => {
         await built();
         await table("orders", TWO_IDS);
         await run({ forceRefresh: true });
         await table("orders", "SELECT 1 AS id, 11 AS amount");
         const ran = await run({ forceRefresh: true });
         expect([ran.built.sort(), ran.failures]).toEqual([
            ["fine", "over_stored", "stored"],
            [],
         ]);
         expect(await answer(STORED)).toEqual([{ id: 1, amount: 11 }]);
      });

      it("only reports it with refuseOnDrift off, and builds", async () => {
         await built();
         restores.push(
            installSettings({
               env: {
                  PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
                  PUBLISHER_REFUSE_ON_DRIFT: "false",
               },
            }).restore,
         );
         await table("orders", "SELECT 1 AS id, 'ten' AS amount");
         const ran = await run({ forceRefresh: true });
         expect(ran.failures).toEqual([]);
      });
   });
});
