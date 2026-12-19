// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Temporary packages whose build plans compute each table's text address
 * with the real port (stored_address_port.ts), over a DuckDB sandbox rooted
 * at the package, as a package's own is.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import * as fs from "fs/promises";
import * as path from "path";
import { UnknownConnectionKeys } from "../service/address/stored_identity";
import { recordConnectionType } from "../service/connection_type";
import type { BuildPlanPackage } from "../service/materialization/domain/plan_input";
import type { FinishedBuildPlan } from "../service/materialization/plan/build_plan";
import { compilePackageBuildPlan } from "../service/materialization/plan/build_plan_compile";
import { readUpstreamSchemas } from "../service/materialization/run/upstream_schema_read";
import { storedAddressPortOf } from "../service/stored_address_port";
import {
   hashPackageTreeWithFiles,
   type VersionFiles,
} from "../service/versions/package_content_hash";
import { tempBuildPlanPackages } from "./incremental_test_harness";

/** Rows any model can read: `${ROWS}` as a source. */
export const ROWS = `duckdb.sql("SELECT 1 AS id, 10 AS amount, 'A' AS category")`;

export function textAddressPackages(): {
   /**
    * A package of `files` (models and data), its plan's port the real one;
    * a published version with `versionId`, its kept manifest `kept` (`true`
    * reads its tree as a publish does).
    */
   create(
      files: Record<string, string>,
      versionId?: string,
      kept?: VersionFiles | true,
   ): Promise<BuildPlanPackage>;
   cleanup(): Promise<void>;
} {
   const packages = tempBuildPlanPackages();
   const opened: DuckDBConnection[] = [];
   return {
      create: async (files, versionId, kept) => {
         const models = Object.fromEntries(
            Object.entries(files).filter(([f]) => f.endsWith(".malloy")),
         );
         const pkg = await packages.create(models);
         const dir = pkg.getPackagePath();
         for (const [file, text] of Object.entries(files)) {
            if (file.endsWith(".malloy")) continue;
            await fs.mkdir(path.dirname(path.join(dir, file)), {
               recursive: true,
            });
            await fs.writeFile(path.join(dir, file), text);
         }
         const duckdb = recordConnectionType(
            new DuckDBConnection("duckdb", ":memory:", dir),
            "duckdb",
         );
         opened.push(duckdb);
         const malloyConfig = new MalloyConfig({ connections: {} });
         malloyConfig.wrapConnections(
            () =>
               new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
         );
         const unknownKeys = new UnknownConnectionKeys(() => {});
         const manifest =
            kept === true ? (await hashPackageTreeWithFiles(dir)).files : kept;
         return {
            ...pkg,
            getMalloyConfig: () => malloyConfig,
            getMalloyConnection: async () => duckdb,
            // The catalog's types of each table a build reads, read now, as
            // a run reads them: what the upstream fold folds.
            readUpstreamSchemas: (tables) =>
               readUpstreamSchemas({
                  tables,
                  connection: async () => duckdb,
                  refresh: true,
               }),
            getVersionId: () => versionId,
            storedAddressPort: () =>
               storedAddressPortOf({
                  packagePath: dir,
                  environmentName: "env",
                  packageName: "pkg",
                  versionId,
                  ...(manifest ? { files: manifest } : {}),
                  unknownKeys,
               }),
         };
      },
      cleanup: async () => {
         for (const c of opened.splice(0)) await c.close().catch(() => {});
         await packages.cleanup();
      },
   };
}

/** Each planned table's text address, by its source's name; throws for one with none. */
export async function textAddressesOf(
   pkg: BuildPlanPackage,
): Promise<Record<string, string>> {
   return textAddressesIn(await compilePackageBuildPlan(pkg));
}

/** {@link textAddressesOf} of a compiled plan. */
export function textAddressesIn(
   compiled: FinishedBuildPlan,
): Record<string, string> {
   const out: Record<string, string> = {};
   for (const [sourceID, table] of Object.entries(compiled.tables)) {
      const name = table.source.name;
      const address = compiled.textAddresses?.[sourceID];
      if (address === undefined) throw new Error(`${name}: no text address`);
      if (typeof address !== "string") {
         throw new Error(`${name}: ${address.untextable}`);
      }
      out[name] = address;
   }
   return out;
}
