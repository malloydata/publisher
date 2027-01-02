// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig } from "@malloydata/malloy";
import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
// It installs what closes an instance and counts it.
import "../connections/connection";
import { closeMalloyConfig } from "../duckdb/duckdb_hard_close";
import { UnknownConnectionKeys } from "../address/stored_identity";
import { openDuckDBInstances } from "../duckdb/duckdb_instance_sharing";
import { runBounded } from "../materialization/domain/bounded_pool";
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

   it("is not opened by a read that outlives the work its connections were for", async () => {
      const packagePath = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "sandbox-pkg-")),
      );
      roots.push(packagePath);
      // As the metric `publisher_duckdb_instances` counts them.
      const open = () =>
         openDuckDBInstances().filter(({ owner }) => owner === "package")
            .length;
      const before = open();
      const stopped = new Error("stopped");
      const late: unknown[] = [];
      let reads!: Promise<unknown>;
      let goOn!: () => void;
      const isClosed = new Promise<void>((resolve) => (goOn = resolve));

      await expect(
         Package.withConnectionsOf(
            { packageName: "pkg", packagePath },
            () => new MalloyConfig({ connections: {} }),
            {} as Parameters<typeof Package.withConnectionsOf>[2],
            async ({ connections }) => {
               const read = async () => {
                  const sandbox = (await connections.lookupConnection(
                     "duckdb",
                  )) as DuckDBConnection;
                  await sandbox.runSQL("SELECT 1");
               };
               await read();
               expect(open()).toBe(before + 1);
               // One read has started, and two wait for their turn.
               reads = runBounded(
                  [
                     () => isClosed,
                     () => read().catch((error) => void late.push(error)),
                     () => read().catch((error) => void late.push(error)),
                  ],
                  1,
               );
               throw stopped;
            },
         ),
      ).rejects.toBe(stopped);
      expect(open()).toBe(before);

      goOn();
      await reads;

      expect(open()).toBe(before);
      expect(late.map(String)).toEqual([
         expect.stringContaining("have ended"),
         expect.stringContaining("have ended"),
      ]);
   });
});
