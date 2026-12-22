// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A published version whose `name=` names a schema its warehouse lacks: the
 * publish warns, the run plans the source and its build stops before it
 * writes anything, and the run after the schema exists builds it, with no
 * reload. End to end through a real Environment and MaterializationService on
 * DuckDB.
 */

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import type { Connection } from "@malloydata/malloy";
import * as fs from "fs";
import * as path from "path";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName, VersionRef } from "../../src/service/core/identity";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { runStoreBindingResolverFor } from "../../src/service/materialization/run/run_history";
import type { ResourceRepository } from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";

setDefaultTimeout(300_000);

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
const VERSION = "1.0.0";

const MODEL = `##! experimental.persistence
source: ev is warehouse.table('ev')

#(materialize) name="later.by_region"
source: missing is ev -> { group_by: region }

#(materialize) name="placed"
source: placed is ev -> { group_by: region }
`;

type Manifest = {
   entries: Record<string, { sourceName: string }>;
   failures?: Record<string, { reason?: string }>;
};

describe("a version whose target schema is created after its publish", () => {
   let root: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let warehouse: Connection;
   let restore: () => void;

   beforeAll(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await freshLoadPool();
      let envPath: string;
      ({ root, envPath, db, repo } = await openTempStorage("version-target-", {
         id: ENV_ID,
         name: ENV,
      }));
      const source = path.join(root, "source");
      writePackageFiles(
         source,
         { "m.malloy": MODEL },
         {
            manifest: { name: PKG, description: "fixture", version: VERSION },
         },
      );
      env = await Environment.create(ENV, envPath, [
         {
            name: "warehouse",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         } as never,
      ]);
      warehouse = await env.getMalloyConnection("warehouse");
      await warehouse.runSQL("CREATE TABLE ev AS SELECT 'east' AS region");
      const copy = async (stagingPath: string) => {
         await fs.promises.cp(source, stagingPath, { recursive: true });
      };
      env.bindVersions(repo, ENV_ID, { downloaderFor: () => copy });
      env.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
      await env.getVersionService()!.publish(PKG, copy, {
         sourceLocation: source,
         promotion: "on-publish",
      });
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restore();
      await freshLoadPool();
   });

   async function build() {
      const created = await service.createMaterialization(ENV, PKG, {
         version: VERSION,
      } as never);
      const running = (
         service as unknown as { runningAbortControllers: Map<string, unknown> }
      ).runningAbortControllers;
      const deadline = Date.now() + 60_000;
      while (running.has(created.id)) {
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      const run = (await repo.getMaterializationById(created.id))!;
      const manifest = run.manifest as unknown as Manifest | null;
      return {
         built: Object.values(manifest?.entries ?? {})
            .map((e) => e.sourceName)
            .sort(),
         failures: Object.values(manifest?.failures ?? {}).map(
            (f) => f.reason ?? "",
         ),
      };
   }

   const warned = async () => {
      const pkg = await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse(VERSION),
      });
      return (pkg.getPackageMetadata().warnings ?? [])
         .filter((w) => w.reason === "container_not_found")
         .map((w) => w.subject);
   };

   it("fails that build alone, then builds it once the schema exists", async () => {
      expect(await warned()).toEqual(["missing"]);

      const first = await build();
      expect(first.built).toEqual(["placed"]);
      expect(first.failures).toHaveLength(1);
      expect(first.failures[0]).toContain('its table in schema "later"');
      expect(await warned()).toEqual(["missing"]);

      await warehouse.runSQL("CREATE SCHEMA later");
      const second = await build();
      expect(second.built).toEqual(["missing", "placed"]);
      expect(second.failures).toEqual([]);
      expect(await warned()).toEqual([]);
   });
});
