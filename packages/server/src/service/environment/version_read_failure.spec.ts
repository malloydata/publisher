// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An accepted version with no copy loaded (here, a restart), one of whose
 * files reads a connection that cannot answer: the rest is answered, and the
 * file is too once the connection works, with nobody loading the version again
 * (docs/inputs.md, §5). The same for a `.table()` source and a `.sql()` one.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type { VersionContractStore } from "../../storage/DatabaseInterface";
import { pollUntil } from "../../test_helpers/poll";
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
import { heldModel } from "../../test_helpers/spec_environment";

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

   const ask = async (env: Environment, model: string, query: string) => {
      const pkg = await env.getPackage(PKG, false);
      const { compactResult } = await (await heldModel(pkg, model))!.runQuery(
         unrecordedAudit(),
         { query, filterParams: {}, responseShape: "compact" },
      );
      return compactResult;
   };
   const askWarehouse = (env: Environment) =>
      ask(env, "wh.malloy", "run: t -> { select: a }");

   /** The other file is answered all along, and this one once `wh` works. */
   async function refusedUntilItWorks(env: Environment): Promise<void> {
      expect(await ask(env, "good.malloy", "run: ok -> { select: a }")).toEqual(
         [{ a: 1 }],
      );
      await expect(askWarehouse(env)).rejects.toThrow();
      await env.update({ connections: [WORKING] });
      await pollUntil(
         () =>
            askWarehouse(env).then(
               () => true,
               () => false,
            ),
         20_000,
      );
      expect(await askWarehouse(env)).toEqual([{ a: 1 }]);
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
      it(`refuses the file of a ${kind} source whose login is refused, and only that file, until it works`, async () => {
         // With its contract, a load reads no schema from the database.
         const env = await restartWith(source, [postgres.connection("wh")], {
            keepContract: false,
         });
         await env.getPackage(PKG, false);
         expect(postgres.attempts()).toBeGreaterThan(0);
         await refusedUntilItWorks(env);
      });

      it(`refuses the queries of a ${kind} source until its connection is back`, async () => {
         const env = await restartWith(source, [], { keepContract: true });
         await refusedUntilItWorks(env);
      });

      it(`refuses the queries of a ${kind} source while its connection is another dialect's`, async () => {
         const env = await restartWith(source, [postgres.connection("wh")], {
            keepContract: true,
         });
         await refusedUntilItWorks(env);
      });
   }
});
