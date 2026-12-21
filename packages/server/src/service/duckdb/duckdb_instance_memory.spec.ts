// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import "../connections/connection";
import { logger } from "../../logger";
import { kill } from "../../test_helpers/duckdb_fatal_fake";
import { closeMalloyConfig, duckDBInstanceUse } from "./duckdb_hard_close";
import {
   readDuckDBMemory,
   readDuckDBMemoryOf,
   resetDuckDBMemoryReaderForTesting,
} from "./duckdb_instance_memory";
import {
   holdDuckDBInstanceOpen,
   openDuckDBInstances,
   withDuckDBIsolationScope,
} from "./duckdb_instance_sharing";
import { Package } from "../package/package";
import {
   PACKAGE_SANDBOX_IDLE_AFTER_MS,
   packageSandboxLastQuery,
   withPackageSandboxUse,
} from "./package_sandbox_use";

type ActiveDB = (typeof DuckDBConnection.activeDBs)[string];

const roots: string[] = [];
const configs: MalloyConfig[] = [];
const others: DuckDBConnection[] = [];

function tempDir(prefix: string): string {
   const dir = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), `${prefix}-`)),
   );
   roots.push(dir);
   return dir;
}

function packageConfig(): MalloyConfig {
   const config = (
      Package as unknown as {
         buildPackageMalloyConfig(
            packagePath: string,
            environment: () => MalloyConfig,
         ): MalloyConfig;
      }
   ).buildPackageMalloyConfig(
      tempDir("memory-pkg"),
      () => new MalloyConfig({ connections: {} }),
   );
   configs.push(config);
   return config;
}

/** A package's sandbox, looked up and opened as the load's own upkeep: it has served no query. */
async function sandboxOf(config: MalloyConfig): Promise<DuckDBConnection> {
   return withPackageSandboxUse({ upkeep: true }, async () => {
      const sandbox = (await config.connections.lookupConnection(
         "duckdb",
      )) as DuckDBConnection;
      // The lookup does not wait for the lazy open; a statement does.
      await sandbox.runSQL("SELECT 1");
      return sandbox;
   });
}

function environmentConnection(): DuckDBConnection {
   const connection = withDuckDBIsolationScope(
      { owner: "environment", root: tempDir("memory-env"), kind: "duckdb" },
      () =>
         new DuckDBConnection({ name: "warehouse", databasePath: ":memory:" }),
   );
   others.push(connection);
   return connection;
}

function instanceOf(connection: DuckDBConnection): ActiveDB {
   const shareKey = (connection as unknown as { shareKey: string }).shareKey;
   const activeDB = DuckDBConnection.activeDBs[shareKey];
   expect(activeDB).toBeDefined();
   return activeDB;
}

/** `connection`'s instance as the registry lists it, with its owner. */
function listed(connection: DuckDBConnection) {
   const activeDB = instanceOf(connection);
   const entry = openDuckDBInstances().find((i) => i.activeDB === activeDB);
   expect(entry).toBeDefined();
   return entry!;
}

/** What DuckDB itself says `connection`'s instance holds, asked on that connection. */
async function ownBytes(connection: DuckDBConnection): Promise<number> {
   const { rows } = await connection.runSQL(
      "SELECT COALESCE(SUM(memory_usage_bytes), 0)::BIGINT AS b FROM duckdb_memory()",
   );
   return Number(rows[0].b);
}

/** Count the native connections a reader opens on `activeDB`'s instance. */
function spyOnConnects(activeDB: ActiveDB): { count: number; restore(): void } {
   const instance = activeDB.instance as unknown as {
      connect(): Promise<unknown>;
   };
   const connect = instance.connect;
   const spy = {
      count: 0,
      restore: () => {
         instance.connect = connect;
      },
   };
   instance.connect = function (this: unknown) {
      spy.count++;
      return connect.call(this);
   };
   return spy;
}

const holdTable = (connection: DuckDBConnection, rows: number) =>
   withPackageSandboxUse({ upkeep: true }, () =>
      connection.runSQL(
         `CREATE TABLE held AS SELECT range AS x FROM range(${rows})`,
      ),
   );

beforeEach(() => {
   resetDuckDBMemoryReaderForTesting({ minIntervalMs: 0 });
});

afterEach(async () => {
   for (const config of configs.splice(0)) await closeMalloyConfig(config);
   for (const connection of others.splice(0)) await connection.close();
   for (const root of roots.splice(0)) {
      fs.rmSync(root, { recursive: true, force: true });
   }
   resetDuckDBMemoryReaderForTesting();
});

describe("DuckDB instance memory", () => {
   it("sums duckdb_memory() over each instance, by its owner", async () => {
      const first = await sandboxOf(packageConfig());
      const second = await sandboxOf(packageConfig());
      const warehouse = environmentConnection();
      await holdTable(first, 300_000);
      await holdTable(second, 600_000);
      await warehouse.runSQL(
         "CREATE TABLE held AS SELECT range AS x FROM range(400000)",
      );

      const snapshot = await readDuckDBMemoryOf(
         [listed(first), listed(second), listed(warehouse)],
         10_000,
      );

      const packageBytes = (await ownBytes(first)) + (await ownBytes(second));
      expect(packageBytes).toBeGreaterThan(0);
      expect(snapshot?.bytesByOwner.get("package")).toBe(packageBytes);
      expect(snapshot?.bytesByOwner.get("environment")).toBe(
         await ownBytes(warehouse),
      );
      // Every owner is reported, at 0 when it has none.
      expect([...(snapshot?.bytesByOwner.keys() ?? [])].sort()).toEqual([
         "destination",
         "environment",
         "package",
         "session",
         "unscoped",
      ]);
      expect(snapshot?.bytesByOwner.get("destination")).toBe(0);
      expect(snapshot?.read).toBe(3);
   });

   it("splits package sandboxes by when they last served a query", async () => {
      const probedOnly = await sandboxOf(packageConfig());
      const queriedConfig = packageConfig();
      const queried = await sandboxOf(queriedConfig);
      await holdTable(probedOnly, 200_000);
      // A model's query: outside any upkeep scope.
      await (
         (await queriedConfig.connections.lookupConnection(
            "duckdb",
         )) as DuckDBConnection
      ).runSQL("SELECT 42 AS answer");

      const snapshot = await readDuckDBMemoryOf(
         [listed(probedOnly), listed(queried)],
         10_000,
      );

      expect(snapshot?.packageSandboxes.get("never")).toEqual({
         count: 1,
         bytes: await ownBytes(probedOnly),
      });
      expect(snapshot?.packageSandboxes.get("under_1h")).toEqual({
         count: 1,
         bytes: await ownBytes(queried),
      });
      // Every bucket is reported, an empty one at 0.
      expect(snapshot?.packageSandboxes.get("over_1h")).toEqual({
         count: 0,
         bytes: 0,
      });
   });

   it("buckets a last query by its age: never, under an hour, over an hour", () => {
      const now = 10 * PACKAGE_SANDBOX_IDLE_AFTER_MS;
      expect(packageSandboxLastQuery(undefined, now)).toBe("never");
      expect(packageSandboxLastQuery(now - 1, now)).toBe("under_1h");
      expect(
         packageSandboxLastQuery(now - PACKAGE_SANDBOX_IDLE_AFTER_MS + 1, now),
      ).toBe("under_1h");
      expect(
         packageSandboxLastQuery(now - PACKAGE_SANDBOX_IDLE_AFTER_MS, now),
      ).toBe("over_1h");
   });

   it("reports an owner none of whose instances has a reading as unknown, not 0, and counts it unread", async () => {
      const warehouse = environmentConnection();
      await warehouse.runSQL("ATTACH ':memory:' AS side");
      const sandbox = await sandboxOf(packageConfig());

      const snapshot = await readDuckDBMemoryOf(
         [listed(warehouse), listed(sandbox)],
         10_000,
      );

      // The catalog instance is never read: its owner's memory is unknown.
      expect(snapshot?.bytesByOwner.has("environment")).toBe(false);
      expect(snapshot?.unreadByOwner.get("environment")).toBe(1);
      // An owner with a reading, and one with no instance at all, are reported.
      expect(snapshot?.bytesByOwner.get("package")).toBe(
         await ownBytes(sandbox),
      );
      expect(snapshot?.unreadByOwner.get("package")).toBe(0);
      expect(snapshot?.bytesByOwner.get("destination")).toBe(0);
      expect(snapshot?.unreadByOwner.get("destination")).toBe(0);
   });

   it("keeps an instance queried after the sandbox that queried it is released, while another of the same package holds it", async () => {
      const dir = tempDir("memory-shared");
      const build = () => {
         const config = (
            Package as unknown as {
               buildPackageMalloyConfig(
                  packagePath: string,
                  environment: () => MalloyConfig,
               ): MalloyConfig;
            }
         ).buildPackageMalloyConfig(
            dir,
            () => new MalloyConfig({ connections: {} }),
         );
         configs.push(config);
         return config;
      };
      const querying = build();
      const upkeepOnly = build();
      const first = await sandboxOf(querying);
      const second = await sandboxOf(upkeepOnly);
      expect(instanceOf(second)).toBe(instanceOf(first));
      await first.runSQL("SELECT 42 AS answer");
      const entry = listed(second);

      await closeMalloyConfig(querying);

      const snapshot = await readDuckDBMemoryOf([entry], 10_000);
      expect(snapshot?.packageSandboxes.get("under_1h")?.count).toBe(1);
      expect(snapshot?.packageSandboxes.get("never")?.count).toBe(0);
   });

   it("runs no statement on a connect that finishes past the budget, and counts the instance at its last reading", async () => {
      const sandbox = await sandboxOf(packageConfig());
      await holdTable(sandbox, 100_000);
      const entry = listed(sandbox);
      const first = await readDuckDBMemoryOf([entry], 10_000);

      const instance = entry.activeDB.instance as unknown as {
         connect(): Promise<{ runAndReadAll(sql: string): Promise<unknown> }>;
      };
      const connect = instance.connect;
      let statements = 0;
      let settled!: () => void;
      const done = new Promise<void>((resolve) => (settled = resolve));
      instance.connect = async function (this: unknown) {
         // Slower than the budget: the read gives up before this resolves.
         await new Promise((resolve) => setTimeout(resolve, 150));
         const fresh = await connect.call(this);
         const run = fresh.runAndReadAll.bind(fresh);
         fresh.runAndReadAll = (sql: string) => {
            statements++;
            return run(sql);
         };
         setTimeout(settled, 50);
         return fresh;
      };
      try {
         const late = await readDuckDBMemoryOf([entry], 50);
         expect(late?.read).toBe(0);
         expect(late?.leftOut).toBe(1);
         expect(late?.bytesByOwner.get("package")).toBe(
            first?.bytesByOwner.get("package") ?? -1,
         );
         await done;
         expect(statements).toBe(0);
      } finally {
         instance.connect = connect;
      }
   });

   it("starts no read on any instance while an earlier read's native work is still unsettled", async () => {
      const stuck = listed(await sandboxOf(packageConfig()));
      const other = listed(await sandboxOf(packageConfig()));
      const instance = stuck.activeDB.instance as unknown as {
         connect(): Promise<unknown>;
      };
      const connect = instance.connect;
      let unblock!: () => void;
      const blocked = new Promise<void>((resolve) => (unblock = resolve));
      let settled!: () => void;
      const done = new Promise<void>((resolve) => (settled = resolve));
      instance.connect = async function (this: unknown) {
         // Native work that does not settle until the spec lets it.
         await blocked;
         const fresh = await connect.call(this);
         setTimeout(settled, 50);
         return fresh;
      };
      try {
         const late = await readDuckDBMemoryOf([stuck], 50);
         expect(late?.leftOut).toBe(1);

         const connects = spyOnConnects(other.activeDB);
         const held = await readDuckDBMemoryOf([other], 10_000);
         connects.restore();
         expect(connects.count).toBe(0);
         expect(held?.read).toBe(0);
         expect(held?.leftOut).toBe(1);
      } finally {
         unblock();
         await done;
         instance.connect = connect;
      }

      const after = await readDuckDBMemoryOf([other], 10_000);
      expect(after?.read).toBe(1);
   });

   it("logs a native read failure once at warn with its code and instance, and counts the instance at its last reading", async () => {
      const sandbox = await sandboxOf(packageConfig());
      await holdTable(sandbox, 100_000);
      const entry = listed(sandbox);
      const first = await readDuckDBMemoryOf([entry], 10_000);
      const instance = entry.activeDB.instance as unknown as {
         connect(): Promise<unknown>;
      };
      const connect = instance.connect;
      instance.connect = () => Promise.reject(new Error("connect refused"));
      const warn = spyOn(logger, "warn");
      const debug = spyOn(logger, "debug");
      try {
         const failed = await readDuckDBMemoryOf([entry], 10_000);
         expect(failed?.leftOut).toBe(1);
         expect(failed?.bytesByOwner.get("package")).toBe(
            first?.bytesByOwner.get("package") ?? -1,
         );
         await readDuckDBMemoryOf([entry], 10_000);

         const warned = warn.mock.calls.filter(([message]) =>
            String(message).startsWith(
               "Reading a DuckDB instance's memory failed",
            ),
         );
         expect(warned).toHaveLength(1);
         // The logger's overloads type a call as one object; ours passes fields second.
         const fields = (warned[0] as unknown[])[1] as Record<string, unknown>;
         expect(typeof fields.errorCode).toBe("string");
         expect(typeof fields.instance).toBe("number");
         // The message never reaches the log, only its code.
         expect(JSON.stringify(fields)).not.toContain("connect refused");
         expect(
            debug.mock.calls.filter(([message]) =>
               String(message).startsWith(
                  "Reading a DuckDB instance's memory failed",
               ),
            ),
         ).toHaveLength(1);
      } finally {
         warn.mockRestore();
         debug.mockRestore();
         instance.connect = connect;
      }
   });

   it("logs nothing for a read skipped past its budget", async () => {
      const sandbox = await sandboxOf(packageConfig());
      const entry = listed(sandbox);
      const warn = spyOn(logger, "warn");
      try {
         await readDuckDBMemoryOf([entry], 0);
         expect(
            warn.mock.calls.filter(([message]) =>
               String(message).includes("memory"),
            ),
         ).toEqual([]);
      } finally {
         warn.mockRestore();
      }
   });

   it("counts an instance with no bound wrapper (still opening) as busy, and never connects to it", async () => {
      const config = packageConfig();
      const sandbox = await sandboxOf(config);
      const entry = listed(sandbox);
      // Another holder keeps the instance open while its only wrapper is
      // released: open, but with no wrapper bound, as during a first open's
      // preload.
      const unpin = holdDuckDBInstanceOpen(entry.activeDB, {});
      expect(unpin).toBeDefined();
      await closeMalloyConfig(config);
      try {
         expect(duckDBInstanceUse(entry.activeDB)?.wrappers).toEqual([]);
         const connects = spyOnConnects(entry.activeDB);
         const snapshot = await readDuckDBMemoryOf([entry], 10_000);
         connects.restore();
         expect(connects.count).toBe(0);
         expect(snapshot?.busy).toBe(1);
         expect(snapshot?.read).toBe(0);
      } finally {
         unpin?.();
      }
   });

   it("never touches an instance that attached a catalog", async () => {
      const warehouse = environmentConnection();
      await warehouse.runSQL("ATTACH ':memory:' AS side");
      const entry = listed(warehouse);
      const connects = spyOnConnects(entry.activeDB);

      const snapshot = await readDuckDBMemoryOf([entry], 10_000);

      connects.restore();
      expect(connects.count).toBe(0);
      expect(snapshot?.leftOut).toBe(1);
      // Never read: unknown, not 0.
      expect(snapshot?.bytesByOwner.has("environment")).toBe(false);
      expect(snapshot?.unreadByOwner.get("environment")).toBe(1);
   });

   it("never reads an instance busy with a query, and counts it at its last reading", async () => {
      const sandbox = await sandboxOf(packageConfig());
      await holdTable(sandbox, 300_000);
      const entry = listed(sandbox);
      const before = await readDuckDBMemoryOf([entry], 10_000);
      expect(before?.read).toBe(1);

      const rows = sandbox.runSQLStream("SELECT * FROM range(1000000)");
      await rows.next();
      const connects = spyOnConnects(entry.activeDB);
      try {
         const during = await readDuckDBMemoryOf([entry], 10_000);
         expect(connects.count).toBe(0);
         expect(during?.busy).toBe(1);
         expect(during?.read).toBe(0);
         expect(during?.bytesByOwner.get("package")).toBe(
            before?.bytesByOwner.get("package") ?? -1,
         );
      } finally {
         connects.restore();
         await rows.return?.();
      }
   });

   it("never reads a released sandbox still draining a stream, and leaves it out once it closed", async () => {
      const config = packageConfig();
      const sandbox = await sandboxOf(config);
      const entry = listed(sandbox);
      const rows = sandbox.runSQLStream("SELECT * FROM range(1000000)");
      await rows.next();
      // The package is released while the stream runs: its handle drains.
      await closeMalloyConfig(config);
      const connects = spyOnConnects(entry.activeDB);
      try {
         const draining = await readDuckDBMemoryOf([entry], 10_000);
         expect(connects.count).toBe(0);
         expect(draining?.busy).toBe(1);
         expect(draining?.read).toBe(0);
      } finally {
         await rows.return?.();
      }

      // Drained and closed: no longer listed, and never reopened by a read.
      expect(
         openDuckDBInstances().some((i) => i.activeDB === entry.activeDB),
      ).toBe(false);
      const closed = await readDuckDBMemoryOf([entry], 10_000);
      connects.restore();
      expect(connects.count).toBe(0);
      expect(closed?.leftOut).toBe(1);
      expect(closed?.bytesByOwner.has("package")).toBe(false);
      expect(closed?.unreadByOwner.get("package")).toBe(1);
   });

   it("never touches an instance a fatal error invalidated", async () => {
      const sandbox = await sandboxOf(packageConfig());
      const entry = listed(sandbox);
      await kill(sandbox);
      const connects = spyOnConnects(entry.activeDB);

      const snapshot = await readDuckDBMemoryOf([entry], 10_000);

      connects.restore();
      expect(connects.count).toBe(0);
      expect(snapshot?.leftOut).toBe(1);
      expect(snapshot?.read).toBe(0);
      expect(snapshot?.bytesByOwner.has("package")).toBe(false);
      expect(snapshot?.unreadByOwner.get("package")).toBe(1);
   });

   it("starts no read past its budget, and counts the rest at their last reading", async () => {
      const sandbox = await sandboxOf(packageConfig());
      await holdTable(sandbox, 100_000);
      const entry = listed(sandbox);
      const first = await readDuckDBMemoryOf([entry], 10_000);

      const late = await readDuckDBMemoryOf([entry], 0);

      expect(late?.read).toBe(0);
      expect(late?.leftOut).toBe(1);
      expect(late?.bytesByOwner.get("package")).toBe(
         first?.bytesByOwner.get("package") ?? -1,
      );
   });

   it("reads at most once per window, and shares a read already running", async () => {
      await sandboxOf(packageConfig());
      resetDuckDBMemoryReaderForTesting({ minIntervalMs: 60_000 });
      const [one, two] = await Promise.all([
         readDuckDBMemory(),
         readDuckDBMemory(),
      ]);
      expect(one).toBeDefined();
      expect(two).toBe(one);
      expect(await readDuckDBMemory()).toBe(one);

      resetDuckDBMemoryReaderForTesting({ minIntervalMs: 0 });
      expect(await readDuckDBMemory()).not.toBe(one);
   });
});
