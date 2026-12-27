// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An accepted version with no copy loaded (here, a restart), one of whose
 * files reads a connection that cannot answer: that is no fault of the file's
 * text, so the load fails and the next request tries again, rather than the
 * file being refused and the refusal kept (docs/inputs.md, §5). The same for
 * a `.table()` source and a `.sql()` one.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { ModelCompilationError } from "../../errors";
import type { VersionContractStore } from "../../storage/DatabaseInterface";
import { refusingPostgres } from "../../test_helpers/refusing_postgres";
import { installSettings } from "../../test_helpers/settings_env";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import type { ApiConnection } from "../connections/types/types";
import { parsePackageName } from "../core/identity";
import { unrecordedAudit } from "../governance/access_record";
import { Environment } from "./environment";

const ENV_ID = "env-1";
const PKG = parsePackageName("pkg");
const WORKING: ApiConnection = {
   name: "wh",
   type: "duckdb",
   duckdbConnection: { setupSQL: "CREATE OR REPLACE TABLE t AS SELECT 1 AS a" },
};
const SOURCES = {
   ".table()": `source: t is wh.table('main.t')\n`,
   ".sql()": `source: t is wh.sql("select 1 as a")\n`,
};

describe("a version that reads a connection that cannot answer", () => {
   usePackageLoadPool();
   let storage: Awaited<ReturnType<typeof openTempStorage>>;
   let postgres: ReturnType<typeof refusingPostgres>;
   const envs: Environment[] = [];
   let restoreSettings: () => void;

   async function boot(connections: ApiConnection[]): Promise<Environment> {
      const env = await Environment.create(
         "testEnv",
         storage.envPath,
         connections,
      );
      env.bindVersions(storage.repo, ENV_ID, {
         contracts: storage.repo as unknown as VersionContractStore,
         downloaderFor: (_packageName, location) => (stagingPath) =>
            fs.promises.cp(location, stagingPath, { recursive: true }),
      });
      envs.push(env);
      return env;
   }

   /** Publish the version while `wh` works, then restart with `connections`. */
   async function restartWith(
      source: string,
      connections: ApiConnection[],
      { keepContract }: { keepContract: boolean },
   ): Promise<Environment> {
      const location = path.join(storage.root, "sources", "1.0.0");
      writePackageFiles(
         location,
         {
            "good.malloy": `source: ok is duckdb.sql("select 1 as a")\n`,
            "wh.malloy": source,
         },
         { manifest: { name: "pkg", version: "1.0.0" } },
      );
      const first = await boot([WORKING]);
      await first
         .getVersionService()!
         .publish(
            "pkg",
            (stagingPath) =>
               fs.promises.cp(location, stagingPath, { recursive: true }),
            { sourceLocation: location, promotion: "on-publish" },
         );
      await first.closeAllConnections();
      if (!keepContract) {
         await storage.db.run("DELETE FROM version_contracts");
      }
      return boot(connections);
   }

   const load = (env: Environment) =>
      env.getPackage(PKG, false).catch((e: unknown) => e);

   /** Two requests fail their load; once `wh` works, the next one serves. */
   async function failsUntilItWorks(env: Environment): Promise<void> {
      expect(await load(env)).toBeInstanceOf(ModelCompilationError);
      expect(await load(env)).toBeInstanceOf(ModelCompilationError);
      await env.update({ connections: [WORKING] });
      const pkg = await env.getPackage(PKG, false);
      const { compactResult } = await pkg
         .getModel("wh.malloy")!
         .runQuery(unrecordedAudit(), {
            query: "run: t -> { select: a }",
            filterParams: {},
            responseShape: "compact",
         });
      expect(compactResult).toEqual([{ a: 1 }]);
   }

   beforeEach(async () => {
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      storage = await openTempStorage("publisher-read-failure-", {
         id: ENV_ID,
         name: "testEnv",
      });
      postgres = refusingPostgres("login");
   });

   afterEach(async () => {
      for (const env of envs.splice(0)) {
         await env.closeAllConnections().catch(() => {});
      }
      postgres.stop();
      restoreSettings();
      await disposeTempStorage(storage);
   });

   for (const [kind, source] of Object.entries(SOURCES)) {
      it(`fails its load, and logs in again on the next request, when the login of a ${kind} source is refused`, async () => {
         // With its contract, a load reads no schema from the database.
         const env = await restartWith(source, [postgres.connection("wh")], {
            keepContract: false,
         });
         expect(await load(env)).toBeInstanceOf(ModelCompilationError);
         const attempts = postgres.attempts();
         expect(attempts).toBeGreaterThan(0);
         expect(await load(env)).toBeInstanceOf(ModelCompilationError);
         expect(postgres.attempts()).toBeGreaterThan(attempts);
         await failsUntilItWorks(env);
      });

      it(`fails its load until the connection of a ${kind} source is back`, async () => {
         const env = await restartWith(source, [], { keepContract: true });
         await failsUntilItWorks(env);
      });

      it(`fails its load while the connection of a ${kind} source is another dialect's`, async () => {
         const env = await restartWith(source, [postgres.connection("wh")], {
            keepContract: true,
         });
         await failsUntilItWorks(env);
      });
   }
});
