// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { ConnectionController } from "../../controller/connection.controller";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { QuerySlots } from "../query/query_concurrency";
import { indexValueFetcherFor } from "../../retrieval/index/values_index";
import type { ConnectionMetadataRequest } from "../package/load/protocol";
import { resetInstrumentsForTesting } from "../../telemetry";
import {
   type MetricsHarness,
   startMetricsHarness,
} from "../../test_helpers/metrics_harness";
import "../connections/connection";
import { closeMalloyConfig } from "./duckdb_hard_close";
import { openDuckDBInstances } from "./duckdb_instance_sharing";
import type { EnvironmentStore } from "../server_root/environment_store";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import { Package } from "../package/package";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { duckDBInstanceUse } from "./duckdb_hard_close";
import { Environment } from "../environment/environment";
import { parsePackageName } from "../core/identity";
import {
   inPackageSandboxUpkeep,
   PACKAGE_SANDBOX_OPEN_TRIGGERS,
   packageInstanceLastQueryAt,
   packageSandboxOpenTrigger,
   withPackageSandboxUse,
} from "./package_sandbox_use";

const roots: string[] = [];
const configs: MalloyConfig[] = [];

function packageDir(files: Record<string, string> = {}): string {
   const dir = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "sandbox-open-")),
   );
   roots.push(dir);
   fs.writeFileSync(path.join(dir, "publisher.json"), "{}");
   for (const [name, text] of Object.entries(files)) {
      fs.writeFileSync(path.join(dir, name), text);
   }
   return dir;
}

function packageConfig(dir = packageDir()): MalloyConfig {
   const config = (
      Package as unknown as {
         buildPackageMalloyConfig(
            packagePath: string,
            environment: () => MalloyConfig,
         ): MalloyConfig;
      }
   ).buildPackageMalloyConfig(dir, () => new MalloyConfig({ connections: {} }));
   configs.push(config);
   return config;
}

/** Look `name` up on `config` and wait for the sandbox's instance to open. */
async function openThrough(
   config: MalloyConfig,
   name?: string,
): Promise<DuckDBConnection> {
   const sandbox = (await config.connections.lookupConnection(
      name,
   )) as DuckDBConnection;
   await sandbox.runSQL("SELECT 1");
   return sandbox;
}

/** Package instances open under `dir`, read from the registry's scopes. */
function packageInstancesUnder(dir: string): number {
   return openDuckDBInstances().filter(
      ({ activeDB, owner }) =>
         owner === "package" &&
         Object.entries(DuckDBConnection.activeDBs).some(
            ([key, open]) => open === activeDB && key.includes(dir),
         ),
   ).length;
}

describe("package sandbox opens", () => {
   let harness: MetricsHarness;
   const opens = (trigger: string) =>
      harness.collectCounter("publisher_duckdb_sandbox_opens_total", {
         trigger,
      });
   const allOpens = () =>
      harness.collectCounter("publisher_duckdb_sandbox_opens_total");

   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
   });
   afterEach(async () => {
      for (const config of configs.splice(0)) await closeMalloyConfig(config);
      await harness.shutdown();
      resetInstrumentsForTesting();
      for (const root of roots.splice(0)) {
         fs.rmSync(root, { recursive: true, force: true });
      }
   });

   it("counts a lookup naming duckdb as named_duckdb", async () => {
      await openThrough(packageConfig(), "duckdb");
      expect(await opens("named_duckdb")).toBe(1);
      expect(await allOpens()).toBe(1);
   });

   it("counts a lookup naming no connection as unnamed_default", async () => {
      await openThrough(packageConfig());
      expect(await opens("unnamed_default")).toBe(1);
      expect(await allOpens()).toBe(1);
   });

   it("counts the load's data-file probe as read_databases, and a later lookup of the same sandbox not at all", async () => {
      const dir = packageDir({ "orders.csv": "id,total\n1,10\n2,20\n" });
      const config = packageConfig(dir);
      const databases = await (
         Package as unknown as {
            readDatabases(
               packagePath: string,
               malloyConfig: MalloyConfig,
            ): Promise<{ path: string }[]>;
         }
      ).readDatabases(dir, config);
      expect(databases.map((d) => d.path)).toEqual(["orders.csv"]);

      await openThrough(config, "duckdb");

      expect(await opens("read_databases")).toBe(1);
      expect(await allOpens()).toBe(1);
   });

   it("counts a lookup through the connection routes as connection_route", async () => {
      const config = packageConfig();
      const controller = new ConnectionController({
         getEnvironment: async () => ({
            listPackages: async () => [{ name: "orders" }],
            getPackage: async () => ({
               getMalloyConnection: (name: string) =>
                  config.connections.lookupConnection(name),
            }),
         }),
      } as unknown as EnvironmentStore);
      const sandbox = (await (
         controller as unknown as {
            getMalloyConnection(
               environmentName: string,
               connectionName: string,
               packageName?: string,
            ): Promise<DuckDBConnection>;
         }
      ).getMalloyConnection("env", "duckdb", "orders")) as DuckDBConnection;
      await sandbox.runSQL("SELECT 1");

      expect(await opens("connection_route")).toBe(1);
      expect(await allOpens()).toBe(1);
   });

   it("counts a load worker's lookup by what the compile named", async () => {
      const unnamed = packageConfig();
      const named = packageConfig();
      // The pool's own handler, as a worker's connection-metadata request reaches it.
      const pool = Object.create(PackageLoadPool.prototype) as {
         jobs: Map<string, unknown>;
         postToWorker(pw: unknown, message: { type: string }): void;
         handleWorkerMessage(
            pw: unknown,
            msg: ConnectionMetadataRequest,
            markReady: () => void,
            spawnTimer: ReturnType<typeof setTimeout>,
         ): void;
      };
      const answers: { type: string; requestId?: string }[] = [];
      pool.jobs = new Map([
         ["unnamed-job", { connections: unnamed.connections }],
         ["named-job", { connections: named.connections }],
      ]);
      pool.postToWorker = (_pw, message) => answers.push(message);
      const ask = async (jobId: string, defaulted: boolean) => {
         const requestId = `${jobId}-request`;
         pool.handleWorkerMessage(
            { id: 0, exited: false },
            {
               type: "connection-metadata",
               requestId,
               jobId,
               connectionName: "duckdb",
               ...(defaulted ? { defaulted: true as const } : {}),
            },
            () => {},
            setTimeout(() => {}, 0),
         );
         for (let i = 0; i < 500; i++) {
            const answer = answers.find((a) => a.requestId === requestId);
            if (answer) return answer;
            await new Promise((resolve) => setTimeout(resolve, 10));
         }
         throw new Error(`no answer to ${requestId}`);
      };

      expect((await ask("unnamed-job", true)).type).toBe(
         "connection-metadata-response",
      );
      expect((await ask("named-job", false)).type).toBe(
         "connection-metadata-response",
      );
      await (
         (await unnamed.connections.lookupConnection(
            "duckdb",
         )) as DuckDBConnection
      ).runSQL("SELECT 1");
      await (
         (await named.connections.lookupConnection(
            "duckdb",
         )) as DuckDBConnection
      ).runSQL("SELECT 1");

      expect(await opens("unnamed_default")).toBe(1);
      expect(await opens("named_duckdb")).toBe(1);
      expect(await allOpens()).toBe(2);
   });

   it("counts once a sandbox that joins an instance an earlier one of the same package path holds", async () => {
      const dir = packageDir();
      const first = await openThrough(packageConfig(dir), "duckdb");
      const second = await openThrough(packageConfig(dir), "duckdb");
      expect(second).not.toBe(first);
      const instanceOf = (c: DuckDBConnection) =>
         DuckDBConnection.activeDBs[
            (c as unknown as { shareKey: string }).shareKey
         ];
      expect(instanceOf(second)).toBe(instanceOf(first));

      expect(await allOpens()).toBe(1);
   });

   it("opens no sandbox for a package with no data files and no duckdb reference", async () => {
      const dir = packageDir({ "notes.malloy": "// nothing to read\n" });
      const pkg = await packageFromFolder({
         environmentName: "env",
         packageName: "plain",
         packagePath: dir,
         connections: new Map(),
      });
      try {
         expect(await allOpens()).toBe(0);
         expect(packageInstancesUnder(dir)).toBe(0);
      } finally {
         await pkg.releaseConnections();
      }
   });

   it("opens the sandbox of a package whose models read no duckdb when its data files are first listed", async () => {
      const dir = packageDir({
         "notes.malloy": "// nothing to read\n",
         "orders.csv": "id,total\n1,10\n",
      });
      const pkg = await packageFromFolder({
         environmentName: "env",
         packageName: "files",
         packagePath: dir,
         connections: new Map(),
      });
      try {
         expect(await allOpens()).toBe(0);
         expect((await pkg.listDatabases()).map(({ path }) => path)).toEqual([
            "orders.csv",
         ]);
         await pkg.listDatabases();
         expect(await opens("read_databases")).toBe(1);
         expect(await allOpens()).toBe(1);
      } finally {
         await pkg.releaseConnections();
      }
   });

   it("opens the sandbox of a package with no data files when a model names duckdb, through the load worker", async () => {
      const dir = packageDir({
         "orders.malloy":
            'source: orders is duckdb.sql("SELECT 1 AS id, 10 AS total")\n',
      });
      const pkg = await packageFromFolder({
         environmentName: "env",
         packageName: "sql",
         packagePath: dir,
         connections: new Map(),
      });
      try {
         expect(await opens("named_duckdb")).toBe(1);
         expect(await allOpens()).toBe(1);
      } finally {
         await pkg.releaseConnections();
      }
   });

   it("spawns a load worker outside any sandbox use, so its later messages inherit no trigger", () => {
      // On Node a Worker delivers every later message in the context it was
      // constructed in; a spawn from a connection route's lookup would label
      // every later open of that worker's jobs as the route's.
      const pool = Object.create(PackageLoadPool.prototype) as {
         spawnWorker(): unknown;
         spawnWorkerMetered(): unknown;
      };
      let seen: string | undefined;
      pool.spawnWorkerMetered = () => {
         seen = packageSandboxOpenTrigger("duckdb");
         return {};
      };
      withPackageSandboxUse({ trigger: "connection_route" }, () =>
         pool.spawnWorker(),
      );
      expect(seen).toBe("named_duckdb");
   });

   it("labels a worker's named lookup named_duckdb even inside another trigger's scope", async () => {
      const config = packageConfig();
      const pool = Object.create(PackageLoadPool.prototype) as {
         jobs: Map<string, unknown>;
         postToWorker(pw: unknown, message: { requestId?: string }): void;
         handleWorkerMessage(
            pw: unknown,
            msg: ConnectionMetadataRequest,
            markReady: () => void,
            spawnTimer: ReturnType<typeof setTimeout>,
         ): void;
      };
      let answered!: () => void;
      const answer = new Promise<void>((resolve) => (answered = resolve));
      pool.jobs = new Map([["job", { connections: config.connections }]]);
      pool.postToWorker = () => answered();
      withPackageSandboxUse({ trigger: "connection_route" }, () =>
         pool.handleWorkerMessage(
            { id: 0, exited: false },
            {
               type: "connection-metadata",
               requestId: "r",
               jobId: "job",
               connectionName: "duckdb",
            },
            () => {},
            setTimeout(() => {}, 0),
         ),
      );
      await answer;
      await (
         (await config.connections.lookupConnection(
            "duckdb",
         )) as DuckDBConnection
      ).runSQL("SELECT 1");

      expect(await opens("named_duckdb")).toBe(1);
      expect(await opens("connection_route")).toBe(0);
   });

   it("leaves a sandbox unqueried after a main-thread compile reads a new source's schema, and marks it on a query", async () => {
      const root = packageDir();
      const envPath = path.join(root, "env");
      fs.mkdirSync(envPath, { recursive: true });
      const env = await Environment.create("compileEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, {
            "model.malloy": 'source: raw is duckdb.sql("SELECT 1 AS a")\n',
         }),
      );
      const pkg = await env.getPackage(parsePackageName("pkg"), false);
      const sandbox = (await pkg.getMalloyConnection(
         "duckdb",
      )) as DuckDBConnection;
      await withPackageSandboxUse({ upkeep: true }, () =>
         sandbox.runSQL("SELECT 1"),
      );
      const instance =
         DuckDBConnection.activeDBs[
            (sandbox as unknown as { shareKey: string }).shareKey
         ];
      const queried = () =>
         packageInstanceLastQueryAt(
            instance,
            duckDBInstanceUse(instance)?.wrappers ?? [],
         ) !== undefined;
      expect(queried()).toBe(false);

      // An edit at file scope adds a source the schema cache has not seen: its
      // DESCRIBE runs on the sandbox.
      const compiled = await env.compileSource(
         "pkg",
         "model.malloy",
         'source: raw is duckdb.sql("SELECT 1 AS a")\n' +
            'source: fresh is duckdb.sql("SELECT 42 AS fresh")\n',
         false,
         undefined,
         "file",
      );
      expect(compiled.problems.filter((p) => p.severity === "error")).toEqual(
         [],
      );
      expect(queried()).toBe(false);

      await sandbox.runSQL("SELECT 42 AS answer");
      expect(queried()).toBe(true);
   });

   it("runs the value index's own reads as the package's upkeep, not as a query", async () => {
      let upkeep: boolean | undefined;
      const fetchValues = indexValueFetcherFor({
         querySlots: new QuerySlots(),
         setupWording: undefined,
      });
      await fetchValues({
         environmentStore: {
            getEnvironment: async () => {
               // Where the read reaches the package: is it upkeep?
               upkeep = inPackageSandboxUpkeep();
               throw new Error("stop here");
            },
         },
         environmentName: "env",
         packageName: "pkg",
         modelPath: "model.malloy",
         source: "orders",
         dimension: "status",
         limit: 10,
      } as unknown as Parameters<typeof fetchValues>[0]).catch(() => {});

      expect(upkeep).toBe(true);
      expect(inPackageSandboxUpkeep()).toBe(false);
   });

   it("reads the trigger from the enclosing scope, else from the name", () => {
      expect(packageSandboxOpenTrigger(undefined)).toBe("unnamed_default");
      expect(packageSandboxOpenTrigger("")).toBe("unnamed_default");
      expect(packageSandboxOpenTrigger("duckdb")).toBe("named_duckdb");
      expect(
         withPackageSandboxUse({ trigger: "read_databases" }, () =>
            packageSandboxOpenTrigger("duckdb"),
         ),
      ).toBe("read_databases");
      // A nested upkeep scope keeps the outer trigger.
      expect(
         withPackageSandboxUse({ trigger: "connection_route" }, () =>
            withPackageSandboxUse({ upkeep: true }, () =>
               packageSandboxOpenTrigger(undefined),
            ),
         ),
      ).toBe("connection_route");
      expect(PACKAGE_SANDBOX_OPEN_TRIGGERS).toEqual([
         "read_databases",
         "named_duckdb",
         "unnamed_default",
         "connection_route",
         "other",
      ]);
   });
});
