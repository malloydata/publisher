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
   cgroupMemoryFiles,
   cgroupMemoryLimit,
   deriveDuckDBMemoryLimitBytes,
   detectedMemoryBytes,
   getDuckDBDestinationMemoryLimit,
   getDuckDBMemoryLimit,
   MIN_DERIVED_DUCKDB_MEMORY_LIMIT_BYTES,
   tightestCgroupMemoryLimit,
} from "../../config";
import { installSettings } from "../../test_helpers/settings_env";
import {
   installDuckDBHardClose,
   ownDuckDBConnection,
   ownsUnopenedDuckDBConnection,
} from "./duckdb_hard_close";
import {
   duckDBMemoryCommitment,
   duckDBMemoryOvercommit,
} from "./duckdb_memory_budget";
import {
   installDuckDBInstanceSharing,
   withInstanceMemoryBounds,
} from "./duckdb_instance_sharing";
import {
   localLockedDuckDBOptions,
   runInternalSQL,
   sandboxedDuckDBOptions,
} from "./duckdb_lockdown";
import {
   duckDBInstanceOwnCap,
   heldDuckDBInstanceCaps,
   registerHeldDuckDBInstance,
   renderedMemoryLimitUpperBound,
} from "./duckdb_instance_caps";
import { applySessionResourceLimits } from "./duckdb_session_setup";
import { applyLoadSessionSettings } from "../materialization/run/materialization_build_session";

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

describe("cgroupMemoryFiles", () => {
   it("reads the mount root and, outside a namespace, the process's own cgroup and its ancestors", () => {
      expect(cgroupMemoryFiles("0::/system.slice/publisher.service\n")).toEqual(
         [
            "/sys/fs/cgroup/memory.max",
            "/sys/fs/cgroup/memory/memory.limit_in_bytes",
            "/sys/fs/cgroup/system.slice/publisher.service/memory.max",
            "/sys/fs/cgroup/system.slice/memory.max",
         ],
      );
   });

   it("reads the v1 memory controller's hierarchy", () => {
      expect(
         cgroupMemoryFiles(
            "12:cpu,cpuacct:/a\n4:memory:/user.slice/job\n1:name=systemd:/x\n",
         ),
      ).toEqual([
         "/sys/fs/cgroup/memory.max",
         "/sys/fs/cgroup/memory/memory.limit_in_bytes",
         "/sys/fs/cgroup/memory/user.slice/job/memory.limit_in_bytes",
         "/sys/fs/cgroup/memory/user.slice/memory.limit_in_bytes",
      ]);
   });

   it("is the root alone inside a container's namespace", () => {
      expect(cgroupMemoryFiles("0::/\n")).toEqual([
         "/sys/fs/cgroup/memory.max",
         "/sys/fs/cgroup/memory/memory.limit_in_bytes",
      ]);
   });
});

describe("tightestCgroupMemoryLimit", () => {
   it("takes a systemd unit's MemoryMax the root does not show", () => {
      const files: Record<string, string> = {
         "/sys/fs/cgroup/memory.max": "max\n",
         "/sys/fs/cgroup/system.slice/memory.max": "max\n",
         "/sys/fs/cgroup/system.slice/publisher.service/memory.max": String(
            2 * GiB,
         ),
      };
      expect(
         tightestCgroupMemoryLimit(
            cgroupMemoryFiles("0::/system.slice/publisher.service"),
            (file) => files[file],
            64 * GiB,
         ),
      ).toBe(2 * GiB);
   });

   it("takes the tightest of the cgroup and its ancestors", () => {
      const files: Record<string, string> = {
         "/sys/fs/cgroup/a/memory.max": String(3 * GiB),
         "/sys/fs/cgroup/a/b/memory.max": String(5 * GiB),
      };
      expect(
         tightestCgroupMemoryLimit(
            cgroupMemoryFiles("0::/a/b"),
            (file) => files[file],
            64 * GiB,
         ),
      ).toBe(3 * GiB);
   });

   it("is undefined when nothing binds", () => {
      expect(
         tightestCgroupMemoryLimit(
            cgroupMemoryFiles("0::/a"),
            () => undefined,
            64 * GiB,
         ),
      ).toBeUndefined();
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

describe("a cap an operator's setupSQL sets", () => {
   it.each([
      ["an unlocked connection", (_root: string) => ({})],
      [
         "a connection locked around its setup",
         (root: string) => localLockedDuckDBOptions(root),
      ],
   ])(
      "is recorded for %s, and summed in place of the default",
      async (_name, options) => {
         installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB) });
         installDuckDBInstanceSharing();
         const root = fs.mkdtempSync(path.join(os.tmpdir(), "budget-setup-"));
         const connection = new DuckDBConnection({
            name: "warehouse",
            databasePath: ":memory:",
            setupSQL: "SET memory_limit = '3GiB'",
            ...options(root),
         });
         try {
            await runInternalSQL(connection, "SELECT 1");
            const shareKey = (connection as unknown as { shareKey: string })
               .shareKey;
            const instance = DuckDBConnection.activeDBs[shareKey].instance;
            // DuckDB reads it back as `3.0 GiB`: counted at the next tenth up.
            const cap = duckDBInstanceOwnCap(instance)!;
            // As DuckDB holds it, even above the memory it detects.
            expect(cap).toBe(Math.ceil(3.1 * GiB));
            // Three such connections alone exceed 8 GiB; at the derived 512MiB
            // they would not.
            expect(
               duckDBMemoryOvercommit(0, {
                  instancesByOwner: new Map([["environment", 3]]),
                  ownCaps: [
                     { owner: "environment", bytes: 3 * GiB },
                     { owner: "environment", bytes: 3 * GiB },
                     { owner: "environment", bytes: 3 * GiB },
                  ],
                  heldCaps: [],
                  unclosedDead: [],
               }),
            ).toMatchObject({ committedBytes: 9 * GiB + 512 * MiB });
         } finally {
            await connection.close();
            fs.rmSync(root, { recursive: true, force: true });
         }
      },
   );
});

describe("a cap read back from DuckDB", () => {
   it.each([
      ["3.0 GiB", 3.1 * GiB],
      // `3GB` renders truncated: the bound stays above what was set.
      ["2.7 GiB", 2.8 * GiB],
      ["488.2 MiB", 488.3 * MiB],
      ["16383.9 PiB", 16384 * 2 ** 50],
      ["1000 bytes", 1000],
   ])("bounds %s from above", (rendered, bytes) => {
      expect(renderedMemoryLimitUpperBound(rendered)).toBe(Math.ceil(bytes));
   });

   it("reads `3GB` back no lower than 3GB, and DuckDB's unlimited at the detected memory", async () => {
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB) });
      installDuckDBInstanceSharing();
      for (const [limit, check] of [
         ["3GB", (cap: number) => expect(cap).toBeGreaterThanOrEqual(3e9)],
         ["-1", (cap: number) => expect(cap).toBe(detectedMemoryBytes())],
      ] as const) {
         const connection = new DuckDBConnection({
            name: `setup-${limit}`,
            databasePath: ":memory:",
            setupSQL: `SET memory_limit = '${limit}'`,
         });
         try {
            await runInternalSQL(connection, "SELECT 1");
            const shareKey = (connection as unknown as { shareKey: string })
               .shareKey;
            check(
               duckDBInstanceOwnCap(
                  DuckDBConnection.activeDBs[shareKey].instance,
               )!,
            );
         } finally {
            await connection.close();
         }
      }
   });

   it("is replaced by the limit the session funnel sets after the setup", async () => {
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB) });
      installDuckDBInstanceSharing();
      const connection = new DuckDBConnection({
         name: "attached",
         databasePath: ":memory:",
         setupSQL: "SET memory_limit = '3GiB'",
      });
      try {
         await runInternalSQL(connection, "SELECT 1");
         const shareKey = (connection as unknown as { shareKey: string })
            .shareKey;
         const instance = DuckDBConnection.activeDBs[shareKey].instance;
         expect(duckDBInstanceOwnCap(instance)).toBe(Math.ceil(3.1 * GiB));
         // An attached connection's lookup runs the funnel next.
         await applySessionResourceLimits(connection);
         expect(duckDBInstanceOwnCap(instance)).toBe(512 * MiB);
      } finally {
         await connection.close();
      }
   });
});

describe("a native instance Publisher holds", () => {
   it("leaves the sum once nothing holds it", async () => {
      const before = heldDuckDBInstanceCaps().length;
      let parser: object | undefined = {};
      registerHeldDuckDBInstance(parser, "64MB");
      expect(heldDuckDBInstanceCaps().length).toBe(before + 1);
      // A parser replaced after a fatal error: dropped, never closed.
      parser = undefined;
      void parser;
      await new Promise((resolve) => setTimeout(resolve, 0));
      Bun.gc(true);
      await new Promise((resolve) => setTimeout(resolve, 0));
      Bun.gc(true);
      expect(heldDuckDBInstanceCaps().length).toBe(before);
   });
});

describe("a package sandbox built but not yet open", () => {
   it("counts once, until its instance opens, and not after it closes", async () => {
      installDuckDBInstanceSharing();
      installDuckDBHardClose();
      const owner = {};
      const sandbox = new DuckDBConnection({
         name: "duckdb",
         databasePath: ":memory:",
      });
      // Built by a lookup: its instance opens asynchronously.
      ownDuckDBConnection(owner, sandbox);
      expect(ownsUnopenedDuckDBConnection(owner)).toBe(true);
      await sandbox.runSQL("SELECT 1");
      // Open: now among the open instances, so no longer counted here.
      expect(ownsUnopenedDuckDBConnection(owner)).toBe(false);
      await sandbox.close();
      expect(ownsUnopenedDuckDBConnection(owner)).toBe(false);
   });

   it("is not expected of a copy that built none", () => {
      expect(ownsUnopenedDuckDBConnection({})).toBe(false);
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
            unopenedSandboxes: 0,
            instanceLimitBytes: 256 * MiB,
            destinationLimitBytes: 2 * GiB,
            ceilingBytes: 4 * GiB,
            detectedBytes: 4 * GiB,
         }),
      ).toEqual({
         instances: 7,
         committedBytes: 2 * GiB + 6 * 256 * MiB,
      });
   });

   it("adds a sandbox for every loaded copy whose own has not opened to the open ones", () => {
      // An open sandbox of a version still draining after its unload, and a
      // loaded version whose sandbox has not opened: two, not one.
      expect(
         duckDBMemoryCommitment({
            instancesByOwner: owners([["package", 1]]),
            unopenedSandboxes: 1,
            instanceLimitBytes: 256 * MiB,
            destinationLimitBytes: 256 * MiB,
            ceilingBytes: 4 * GiB,
            detectedBytes: 4 * GiB,
         }).instances,
      ).toBe(3);
   });

   it("counts an uncapped instance at 80% of what DuckDB detects, not of the ceiling", () => {
      // memory.maxBytes of 1 GiB on an 8 GiB host: DuckDB sizes its default
      // from the 8 GiB it detects.
      expect(
         duckDBMemoryCommitment({
            instancesByOwner: owners([["environment", 1]]),
            unopenedSandboxes: 0,
            instanceLimitBytes: undefined,
            destinationLimitBytes: undefined,
            ceilingBytes: 1 * GiB,
            detectedBytes: 8 * GiB,
         }).committedBytes,
      ).toBe(2 * Math.floor(8 * GiB * 0.8));
   });
});

describe("duckDBMemoryOvercommit", () => {
   it("is absent while the caps fit under the ceiling", () => {
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB) });
      // 4 sandboxes and the metadata store at 512MiB each.
      expect(
         duckDBMemoryOvercommit(4, {
            instancesByOwner: new Map(),
            ownCaps: [],
            heldCaps: [],
            unclosedDead: [],
         }),
      ).toBeUndefined();
   });

   it("reports the sum, the limit and where each came from once they do not", () => {
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB) });
      expect(
         duckDBMemoryOvercommit(110, {
            instancesByOwner: new Map(),
            ownCaps: [],
            heldCaps: [],
            unclosedDead: [],
         }),
      ).toEqual({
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
         duckDBMemoryOvercommit(0, {
            instancesByOwner: new Map([
               ["environment", 3],
               ["destination", 1],
               ["package", 105],
               ["session", 0],
               ["unscoped", 0],
            ]),
            ownCaps: [],
            heldCaps: [],
            unclosedDead: [],
         }),
      ).toEqual({
         memoryLimit: "768MB",
         memoryLimitSource: "configured",
         instances: 110,
         committedBytes: 110 * 768e6,
         memoryCeilingBytes: 8 * GiB,
         memoryCeilingSource: "memory.maxBytes",
      });
   });

   it("counts an admin load's session at its own cap", () => {
      // 13 sandboxes and the metadata store at the derived 512MiB are 7 GiB;
      // an admin load's session at its default 1.5GB takes the sum past 8 GiB.
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB) });
      const owners = new Map([["session", 1]]);
      expect(
         duckDBMemoryOvercommit(13, {
            instancesByOwner: owners,
            ownCaps: [],
            heldCaps: [],
            unclosedDead: [],
         }),
      ).toBeUndefined();
      expect(
         duckDBMemoryOvercommit(13, {
            instancesByOwner: owners,
            ownCaps: [{ owner: "session", bytes: 1.5e9 }],
            heldCaps: [],
            unclosedDead: [],
         }),
      ).toMatchObject({
         instances: 15,
         committedBytes: 14 * 512 * MiB + 1.5e9,
      });
   });

   it("learns that cap from the load's own session settings", async () => {
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB) });
      installDuckDBInstanceSharing();
      const session = new DuckDBConnection({
         name: "admin-load",
         databasePath: ":memory:",
      });
      try {
         await applyLoadSessionSettings(session);
         const shareKey = (session as unknown as { shareKey: string }).shareKey;
         const instance = DuckDBConnection.activeDBs[shareKey].instance;
         // Only this session's own cap: other specs' instances may be open.
         expect(duckDBInstanceOwnCap(instance)).toBe(1.5e9);
         expect(
            duckDBMemoryOvercommit(13, {
               instancesByOwner: new Map([["unscoped", 1]]),
               ownCaps: [
                  { owner: "unscoped", bytes: duckDBInstanceOwnCap(instance)! },
               ],
               heldCaps: [],
               unclosedDead: [],
            }),
         ).toMatchObject({ committedBytes: 14 * 512 * MiB + 1.5e9 });
      } finally {
         await session.close();
      }
   });

   it("counts the native instances Publisher holds, and the unclosedDead ones", () => {
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * GiB) });
      // 15 instances and the metadata store at 512MiB fill 8 GiB exactly.
      const full = {
         instancesByOwner: new Map([["package", 15]]),
         ownCaps: [],
         heldCaps: [],
         unclosedDead: [],
      };
      expect(duckDBMemoryOvercommit(0, full)).toBeUndefined();
      // The janitor, once a pass opened it, tips it over.
      expect(
         duckDBMemoryOvercommit(0, { ...full, heldCaps: [32e6] }),
      ).toMatchObject({ instances: 17, committedBytes: 8 * GiB + 32e6 });
      // So does a dead instance not yet closed (draining, or abandoned), at its owner's cap.
      expect(
         duckDBMemoryOvercommit(0, {
            ...full,
            unclosedDead: [{ owner: "package" }],
         }),
      ).toMatchObject({ instances: 17, committedBytes: 8.5 * GiB });
   });

   it("counts an unclosedDead destination at a destination's cap, or the cap it recorded", () => {
      // A 4 GiB ceiling: twelve instances and the metadata store at the
      // derived 256MiB are 3.25 GiB; an unclosedDead destination at half the
      // ceiling takes the sum to 5.25 GiB.
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(4 * GiB) });
      const inventory = {
         instancesByOwner: new Map([["package", 12]]),
         ownCaps: [],
         heldCaps: [],
      };
      expect(
         duckDBMemoryOvercommit(0, {
            ...inventory,
            unclosedDead: [{ owner: "destination" }],
         }),
      ).toMatchObject({ committedBytes: 13 * 256 * MiB + 2 * GiB });
      expect(
         duckDBMemoryOvercommit(0, {
            ...inventory,
            unclosedDead: [{ owner: "environment", bytes: 3 * GiB }],
         }),
      ).toMatchObject({ committedBytes: 13 * 256 * MiB + 3 * GiB });
   });

   it("names an operator's limit as configured", () => {
      installEnv({
         PUBLISHER_MEMORY_MAX_BYTES: String(4 * GiB),
         PUBLISHER_DUCKDB_MEMORY_LIMIT: "1GiB",
      });
      expect(
         duckDBMemoryOvercommit(4, {
            instancesByOwner: new Map(),
            ownCaps: [],
            heldCaps: [],
            unclosedDead: [],
         }),
      ).toMatchObject({
         memoryLimit: "1GiB",
         memoryLimitSource: "configured",
         committedBytes: 5 * GiB,
      });
   });
});
