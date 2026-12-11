// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The global DuckDB memory budget: the limit derived when the operator sets
// none, that every instance opens with it and with the allocator's flush
// threshold (a package sandbox, locked as it opens, included), and the sum of
// the caps `/status` and the boot warning compare to the ceiling.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   cgroupMemoryLimit,
   deriveDuckDBMemoryLimitBytes,
   getDuckDBDestinationMemoryLimit,
   getDuckDBMemoryLimit,
   MIN_DERIVED_DUCKDB_MEMORY_LIMIT_BYTES,
} from "../config";
import { installSettings } from "../test_helpers/settings_env";
import {
   duckDBMemoryCommitment,
   duckDBMemoryOvercommit,
} from "./duckdb_memory_budget";
import {
   installDuckDBInstanceSharing,
   withInstanceMemoryBounds,
} from "./duckdb_instance_sharing";
import { runInternalSQL, sandboxedDuckDBOptions } from "./duckdb_lockdown";

const GiB = 2 ** 30;
const MiB = 2 ** 20;

let restore: (() => void) | undefined;
function installEnv(env: Record<string, string>): void {
   restore?.();
   restore = installSettings({ env }).restore;
}
afterEach(() => {
   restore?.();
   restore = undefined;
});

describe("deriveDuckDBMemoryLimitBytes", () => {
   it("splits half the ceiling across the budgeted instances", () => {
      expect(deriveDuckDBMemoryLimitBytes(8 * GiB, 8)).toBe(512 * MiB);
      expect(deriveDuckDBMemoryLimitBytes(4 * GiB, 8)).toBe(256 * MiB);
      expect(deriveDuckDBMemoryLimitBytes(4 * GiB, 1)).toBe(2 * GiB);
   });

   it("never derives less than the floor", () => {
      expect(deriveDuckDBMemoryLimitBytes(1 * GiB, 1000)).toBe(
         MIN_DERIVED_DUCKDB_MEMORY_LIMIT_BYTES,
      );
   });
});

describe("cgroupMemoryLimit", () => {
   const host = 64 * GiB;
   it("reads a v2 or v1 limit in bytes", () => {
      expect(cgroupMemoryLimit("4294967296\n", host)).toBe(4 * GiB);
   });
   it("reads no limit from v2 `max`, v1's LONG_MAX, or anything at or past the host", () => {
      expect(cgroupMemoryLimit("max\n", host)).toBeUndefined();
      expect(cgroupMemoryLimit("9223372036854771712", host)).toBeUndefined();
      expect(cgroupMemoryLimit(String(host), host)).toBeUndefined();
      expect(cgroupMemoryLimit("", host)).toBeUndefined();
      expect(cgroupMemoryLimit(undefined, host)).toBeUndefined();
   });
});

describe("the derived limit", () => {
   it("is derived from memory.maxBytes when the operator sets none", () => {
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB) });
      expect(getDuckDBMemoryLimit()).toBe("512MiB");
   });

   it("lets a storage destination hold the whole DuckDB budget", () => {
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB) });
      expect(getDuckDBDestinationMemoryLimit()).toBe("4096MiB");
   });

   it("is the operator's when set, and DuckDB's default under off", () => {
      installEnv({ PUBLISHER_DUCKDB_MEMORY_LIMIT: "1GB" });
      expect(getDuckDBMemoryLimit()).toBe("1GB");
      expect(getDuckDBDestinationMemoryLimit()).toBe("1GB");
      installEnv({ PUBLISHER_DUCKDB_MEMORY_LIMIT: "off" });
      expect(getDuckDBMemoryLimit()).toBeUndefined();
      expect(getDuckDBDestinationMemoryLimit()).toBeUndefined();
   });
});

describe("withInstanceMemoryBounds", () => {
   it("adds the limit and the flush threshold an instance opens with", () => {
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB) });
      expect(withInstanceMemoryBounds({ threads: "4" })).toEqual({
         threads: "4",
         memory_limit: "512MiB",
         allocator_bulk_deallocation_flush_threshold: "64MB",
      });
   });

   it("keeps what the connection set itself", () => {
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB) });
      expect(
         withInstanceMemoryBounds({
            memory_limit: "2GB",
            allocator_bulk_deallocation_flush_threshold: "16MB",
         }),
      ).toEqual({
         memory_limit: "2GB",
         allocator_bulk_deallocation_flush_threshold: "16MB",
      });
   });

   it("adds no limit under off", () => {
      installEnv({ PUBLISHER_DUCKDB_MEMORY_LIMIT: "off" });
      expect(withInstanceMemoryBounds({})).toEqual({
         allocator_bulk_deallocation_flush_threshold: "64MB",
      });
   });
});

describe("a package sandbox, locked as it opens", () => {
   it("opens with the derived limit and the flush threshold, read back from DuckDB", async () => {
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB) });
      installDuckDBInstanceSharing();
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "budget-sandbox-"));
      const sandbox = new DuckDBConnection({
         name: "duckdb",
         databasePath: ":memory:",
         ...sandboxedDuckDBOptions(root),
      });
      try {
         // Internal: once the statement gate is installed (by any spec in the
         // same process), a locked sandbox refuses current_setting from callers.
         const result = await runInternalSQL(
            sandbox,
            "SELECT current_setting('memory_limit') AS m, current_setting('allocator_bulk_deallocation_flush_threshold') AS t, current_setting('lock_configuration') AS locked",
         );
         // DuckDB's own rendering: 512MiB, and 64MB (61.0 MiB), where its
         // default threshold would read 512.0 MiB.
         expect(result.rows[0]).toEqual({
            m: "512.0 MiB",
            t: "61.0 MiB",
            locked: true,
         });
      } finally {
         await sandbox.close();
         fs.rmSync(root, { recursive: true, force: true });
      }
   });
});

describe("duckDBMemoryCommitment", () => {
   const owners = (entries: [string, number][]) => new Map(entries);

   it("sums each instance's cap, the metadata store included", () => {
      expect(
         duckDBMemoryCommitment({
            instancesByOwner: owners([
               ["environment", 2],
               ["destination", 1],
               ["package", 3],
               ["session", 0],
               ["unscoped", 0],
            ]),
            loadedPackageCopies: 3,
            instanceLimitBytes: 256 * MiB,
            destinationLimitBytes: 2 * GiB,
            ceilingBytes: 4 * GiB,
         }),
      ).toEqual({
         instances: 7,
         committedBytes: 2 * GiB + 6 * 256 * MiB,
      });
   });

   it("counts a sandbox for every loaded package copy whose own has not opened", () => {
      expect(
         duckDBMemoryCommitment({
            instancesByOwner: owners([["package", 1]]),
            loadedPackageCopies: 110,
            instanceLimitBytes: 256 * MiB,
            destinationLimitBytes: 256 * MiB,
            ceilingBytes: 4 * GiB,
         }).instances,
      ).toBe(111);
   });

   it("counts an uncapped instance at DuckDB's 80% default", () => {
      expect(
         duckDBMemoryCommitment({
            instancesByOwner: owners([["environment", 1]]),
            loadedPackageCopies: 0,
            instanceLimitBytes: undefined,
            destinationLimitBytes: undefined,
            ceilingBytes: 10 * GiB,
         }).committedBytes,
      ).toBe(2 * Math.floor(10 * GiB * 0.8));
   });
});

describe("duckDBMemoryOvercommit", () => {
   it("is absent while the caps fit under the ceiling", () => {
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB) });
      // 4 sandboxes and the metadata store at 512MiB each.
      expect(duckDBMemoryOvercommit(4, new Map())).toBeUndefined();
   });

   it("reports the sum, the limit and where each came from once they do not", () => {
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB) });
      expect(duckDBMemoryOvercommit(110, new Map())).toEqual({
         memoryLimit: "512MiB",
         memoryLimitSource: "derived",
         instances: 111,
         committedBytes: 111 * 512 * MiB,
         memoryCeilingBytes: 8 * GiB,
         memoryCeilingSource: "memory.maxBytes",
      });
   });

   it("fires for an explicitly set limit too: 768MB on 110 instances in an 8 GiB pod", () => {
      // The dev incident: every instance was capped, at a value too high for
      // how many there were.
      installEnv({
         PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB),
         PUBLISHER_DUCKDB_MEMORY_LIMIT: "768MB",
      });
      expect(
         duckDBMemoryOvercommit(
            105,
            new Map([
               ["environment", 3],
               ["destination", 1],
               ["package", 105],
               ["session", 0],
               ["unscoped", 0],
            ]),
         ),
      ).toEqual({
         memoryLimit: "768MB",
         memoryLimitSource: "configured",
         instances: 110,
         committedBytes: 110 * 768e6,
         memoryCeilingBytes: 8 * GiB,
         memoryCeilingSource: "memory.maxBytes",
      });
   });

   it("names an operator's limit as configured", () => {
      installEnv({
         PUBLISHER_MEMORY_MAX_BYTES: String(4 * GiB),
         PUBLISHER_DUCKDB_MEMORY_LIMIT: "1GiB",
      });
      expect(duckDBMemoryOvercommit(4, new Map())).toMatchObject({
         memoryLimit: "1GiB",
         memoryLimitSource: "configured",
         committedBytes: 5 * GiB,
      });
   });
});
