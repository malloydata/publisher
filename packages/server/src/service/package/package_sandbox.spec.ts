// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig } from "@malloydata/malloy";
import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { closeMalloyConfig } from "../duckdb/duckdb_hard_close";
import { UnknownConnectionKeys } from "../address/stored_identity";
import { Package } from "./package";
import {
   configuredStoredIdentity,
   connectionStoredIdentity,
} from "./stored_address_port";

const roots: string[] = [];

afterEach(() => {
   for (const root of roots.splice(0)) {
      fs.rmSync(root, { recursive: true, force: true });
   }
});

function packageConfig(): MalloyConfig {
   const packagePath = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "sandbox-pkg-")),
   );
   roots.push(packagePath);
   return (
      Package as unknown as {
         buildPackageMalloyConfig(
            packagePath: string,
            environment: () => MalloyConfig,
         ): MalloyConfig;
      }
   ).buildPackageMalloyConfig(
      packagePath,
      () => new MalloyConfig({ connections: {} }),
   );
}

describe("a package's DuckDB sandbox", () => {
   it("is one wrapper for every lookup, named or not, and closes with the package", async () => {
      const config = packageConfig();
      const sandbox = (await config.connections.lookupConnection(
         "duckdb",
      )) as DuckDBConnection;
      expect(await config.connections.lookupConnection()).toBe(sandbox);
      expect(await config.connections.lookupConnection("duckdb")).toBe(sandbox);
      expect((await sandbox.runSQL("SELECT 1 AS one")).rows).toEqual([
         { one: 1 },
      ]);

      await closeMalloyConfig(config);

      await expect(sandbox.runSQL("SELECT 1")).rejects.toThrow(/closed/);
   });

   it("has the same stored identity before it is opened", async () => {
      const config = packageConfig();
      const unknownKeys = new UnknownConnectionKeys(() => {});
      const identity = await configuredStoredIdentity(config, "duckdb", {
         unknownKeys,
         extractBound: false,
      });
      const sandbox = await config.connections.lookupConnection("duckdb");
      expect(identity).toBe(
         connectionStoredIdentity("duckdb", sandbox, unknownKeys),
      );
      await closeMalloyConfig(config);
   });

   it("is rebuilt by a lookup after the package was released", async () => {
      const config = packageConfig();
      const released = (await config.connections.lookupConnection(
         "duckdb",
      )) as DuckDBConnection;
      await closeMalloyConfig(config);

      const rebuilt = (await config.connections.lookupConnection(
         "duckdb",
      )) as DuckDBConnection;

      expect(rebuilt).not.toBe(released);
      expect((await rebuilt.runSQL("SELECT 1 AS one")).rows).toEqual([
         { one: 1 },
      ]);
      await closeMalloyConfig(config);
   });
});
