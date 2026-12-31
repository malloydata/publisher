// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { unrecordedAudit } from "../../governance/access_record";
import type {
   Materialization,
   ResourceRepository,
} from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import { Environment } from "../../environment/environment";
import { parsePackageName } from "../../core/identity";
import { packageTableSuffix } from "../../../test_helpers/legacy_table_names";
import { MaterializationService } from "./materialization_service";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../../test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";
import { heldModel } from "../../../test_helpers/spec_environment";

/**
 * Readable table names, end to end on a DuckDB warehouse. A table an earlier
 * release (before 0.14) built under the name Publisher gave it then
 * (`<source>__p<hash>`) is no longer moved since 0.25.0: it keeps that name.
 */

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pa";
const LEGACY = `summary${packageTableSuffix({ environmentName: ENV, packageName: PKG })}`;

const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SELECT 1" },
} as const;

const MODEL = [
   "##! experimental.persistence",
   `source: base is warehouse.sql("SELECT 'fresh' AS who")`,
   "#(materialize)",
   "source: summary is base -> { group_by: who }",
   "",
].join("\n");

describe("a table named before readable names", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restoreSettings: () => void;

   beforeEach(async () => {
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      ({ root, envPath, db, repo } = await openTempStorage(
         "readable-name-migration-",
         {
            id: ENV_ID,
            name: ENV,
         },
      ));
      writePackageFiles(
         path.join(envPath, PKG),
         { "model.malloy": MODEL },
         { manifest: { name: PKG, description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
      await env.addPackage(PKG);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterEach(async () => {
      await env.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restoreSettings();
   });

   async function build(): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, PKG, {});
      const deadline = Date.now() + 60_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
         ) {
            const running = (
               service as unknown as {
                  runningAbortControllers: Map<string, unknown>;
               }
            ).runningAbortControllers;
            while (running.has(created.id)) {
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            return (await repo.getMaterializationById(created.id)) ?? m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   async function sql(text: string): Promise<Record<string, unknown>[]> {
      const connection = await env.getMalloyConnection("warehouse");
      return (await connection.runSQL(text)).rows as Record<string, unknown>[];
   }

   async function tables(): Promise<string[]> {
      return (
         await sql(
            "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'main' ORDER BY 1",
         )
      ).map((r) => String(r.table_name));
   }

   async function who(): Promise<string> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const result = await (await heldModel(pkg, "model.malloy"))!.runQuery(
         unrecordedAudit(),
         {
            query: "run: summary -> { select: who }",
         },
      );
      return (result as unknown as { compactResult: { who: string }[] })
         .compactResult[0].who;
   }

   /**
    * As an earlier release left it: `summary` built at its old name, and a
    * committed run of `version` (null: the package's own) naming it.
    */
   async function earlierRelease(
      options: { version?: string; metadata?: Record<string, unknown> } = {},
   ): Promise<void> {
      await sql(`CREATE TABLE ${LEGACY} AS SELECT 'old' AS who`);
      const plan = (
         await env.getPackage(parsePackageName(PKG), false)
      ).getBuildPlan()!;
      const entries = Object.fromEntries(
         Object.values(plan.sources).map((s) => [
            s.sourceEntityId,
            {
               sourceEntityId: s.sourceEntityId,
               sourceName: s.name,
               physicalTableName: LEGACY,
               connectionName: "warehouse",
               realization: "COPY",
            },
         ]),
      );
      const run = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "PENDING",
         options.metadata ?? { mode: "auto" },
         options.version ? { version: options.version } : undefined,
      );
      await repo.updateMaterialization(run.id, {
         status: "MANIFEST_FILE_READY",
         manifest: { builtAt: new Date().toISOString(), entries } as never,
         completedAt: new Date(),
      } as never);
   }

   const readableNames = (m: Materialization) =>
      Object.values(m.manifest?.entries ?? {}).map((e) => e.physicalTableName);

   it("keeps the name an earlier release gave it: it is not moved, and nothing is dropped", async () => {
      await earlierRelease();
      const m = await build();
      expect(m.status).toBe("MANIFEST_FILE_READY");
      expect(readableNames(m)).toEqual([LEGACY]);
      expect(await tables()).toEqual([LEGACY]);
      // Rebuilt under that name: its old entry recorded no contract.
      expect(await who()).toBe("fresh");
      // And the next run carries it under that name too.
      const again = await build();
      expect(readableNames(again)).toEqual([LEGACY]);
      expect(await tables()).toEqual([LEGACY]);
   });

   it("names a table, and plans its source, by the model that declares it, whatever imports it", async () => {
      const importer = (name: string) =>
         fs.writeFileSync(
            path.join(envPath, PKG, name),
            [
               "##! experimental.persistence",
               'import "model.malloy"',
               "query: everyone is summary -> { select: who }",
               "",
            ].join("\n"),
         );
      const plannedPaths = async () =>
         Object.values(
            (await env.getPackage(parsePackageName(PKG), true)).getBuildPlan()!
               .sources,
         ).map((source) => source.modelPath);

      // An importer that sorts after the declaring model.
      importer("z_imports.malloy");
      expect(await plannedPaths()).toEqual(["model.malloy"]);
      const first = await build();
      const [name] = readableNames(first);
      expect(name).toMatch(/^pa__model__summary__p[0-9a-f]{8}$/);

      // Another that sorts before it, and the first one gone.
      fs.rmSync(path.join(envPath, PKG, "z_imports.malloy"));
      importer("0_imports.malloy");
      expect(await plannedPaths()).toEqual(["model.malloy"]);
      const second = await build();
      expect(readableNames(second)).toEqual([name]);
      expect(await tables()).toEqual([name]);
   });
});
