// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A published version loads while a database it reads is down: it compiles
 * and plans from its input contract, and every connection's facts come from
 * its settings, so no connection is opened to compile. Only the check of its
 * inputs, which reads the database, reports it. End to end through a real
 * Environment on DuckDB, whose connection's setup reads a file that is gone.
 */

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName, VersionRef } from "../../src/service/core/identity";
import { runStoreBindingResolverFor } from "../../src/service/materialization/run/run_history";
import type {
   ResourceRepository,
   VersionContractStore,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";
import { heldModel } from "../../src/test_helpers/spec_environment";

setDefaultTimeout(300_000);

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
const VERSION = "1.0.0";

const MODEL = `##! experimental.persistence
source: ev is warehouse.table('ev')
source: ev_sql is warehouse.sql("SELECT region, amt FROM ev")

source: live is ev extend { measure: total is amt.sum() }

#(materialize) name="by_region"
source: by_region is ev -> { group_by: region }

#(materialize) name="by_sql"
source: by_sql is ev_sql -> { group_by: region }
`;

for (const refuseOnDrift of [true, false]) {
   describe(`a published version whose database is down when it loads, refuseOnDrift=${refuseOnDrift}`, () => {
      let root: string;
      let envPath: string;
      let upstream: string;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let env: Environment;
      let restore: () => void;
      let published: Record<string, string>;

      /** The connection copies its table from the upstream file as it is set up. */
      const start = async () => {
         env = await Environment.create(ENV, envPath, [
            {
               name: "warehouse",
               type: "duckdb",
               duckdbConnection: {
                  setupSQL: `CREATE OR REPLACE TABLE ev AS SELECT region, amt::INTEGER AS amt FROM read_csv_auto('${upstream}')`,
               },
            } as never,
         ]);
         env.bindVersions(repo, ENV_ID, {
            downloaderFor: () => copy,
            contracts: repo as VersionContractStore,
         });
         env.setRunStoreBindingResolver(
            runStoreBindingResolverFor(repo, ENV_ID),
         );
      };
      const copy = async (stagingPath: string) => {
         await fs.promises.cp(path.join(root, "source"), stagingPath, {
            recursive: true,
         });
      };
      const loaded = () =>
         env.getPackage(parsePackageName(PKG), false, {
            versionId: VersionRef.parse(VERSION),
         });
      const addresses = async () =>
         Object.fromEntries(
            Object.values((await loaded()).getBuildPlan()?.sources ?? {}).map(
               (s) => [s.name, s.sourceEntityId],
            ),
         );

      beforeAll(async () => {
         restore = installSettings({
            env: {
               PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
               PUBLISHER_REFUSE_ON_DRIFT: String(refuseOnDrift),
            },
         }).restore;
         await freshLoadPool();
         ({ root, envPath, db, repo } = await openTempStorage("version-down-", {
            id: ENV_ID,
            name: ENV,
         }));
         // Under the connection's working directory, which is all it may read.
         upstream = path.join(envPath, "upstream.csv");
         await fs.promises.writeFile(upstream, "region,amt\neast,1\n");
         writePackageFiles(
            path.join(root, "source"),
            { "m.malloy": MODEL },
            {
               manifest: {
                  name: PKG,
                  description: "fixture",
                  version: VERSION,
               },
            },
         );
         await start();
         await env.getVersionService()!.publish(PKG, copy, {
            sourceLocation: path.join(root, "source"),
            promotion: "on-publish",
         });
         published = await addresses();
         expect(Object.keys(published).sort()).toEqual(["by_region", "by_sql"]);

         await env.closeAllConnections();
         await fs.promises.rename(upstream, `${upstream}.down`);
         await freshLoadPool();
         await start();
      });

      afterAll(async () => {
         await env?.closeAllConnections().catch(() => undefined);
         await disposeTempStorage({ db, root });
         restore();
         await freshLoadPool();
      });

      it("the connection cannot be read", async () => {
         expect(
            await env
               .getMalloyConnection("warehouse")
               .then((c) => c.runSQL("SELECT 1"))
               .then(
                  () => "read",
                  () => "failed",
               ),
         ).toBe("failed");
      });

      it("compiles and plans what it was published with", async () => {
         const pkg = await loaded();
         expect((await heldModel(pkg, "m.malloy"))?.getSources()?.length).toBe(
            5,
         );
         expect(await addresses()).toEqual(published);
      });
   });
}
