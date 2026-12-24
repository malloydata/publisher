// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBPreparedStatement } from "@duckdb/node-api";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   mock,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import nodeFs from "fs";
import nodeOs from "os";
import {
   canonicalDuckDBFile,
   dbDuckDBInternalsMatch,
   deadDuckDBFilesForTesting,
   DuckDBFileScopeConflictError,
   DuckDBInstanceSettingsChangedError,
   installDuckDBInstanceSharing,
   instanceKeyOf,
   isMotherDuckDatabasePath,
   mustEvictDuckDBConnection,
   openDuckDBFilesForTesting,
   retireDuckDBFile,
   serializeAttachRun,
   setDuckDBCloseWaitMsForTesting,
   setDuckDBLockedReopenWaitMsForTesting,
   withDuckDBIsolationScope,
   withThreadCap,
   heldDownConnections,
} from "./duckdb_instance_sharing";
import { attachmentDigest } from "../connections/connection";
import {
   ConnectionError,
   DUCKDB_DELETED_FILE_UNMOVED_MESSAGE,
   DuckDBInstanceReplacingError,
   DuckDBInstanceUnrecoverableError,
   ServiceUnavailableError,
} from "../../errors";
import { resetLivenessStateForTests } from "../../test_helpers/liveness_state";
import { logger } from "../../logger";
import { DUCKDB_INVALIDATED_ERROR } from "../../duckdb_fatal";
import { duckDBInstanceId } from "./duckdb_lockdown";
import * as hardClose from "./duckdb_hard_close";
import {
   deadInstanceClosed,
   hardCloseOutcome,
   hardCloseWhenIdle,
   installDuckDBHardClose,
   pendingDuckDBReleases,
   resetDuckDBDeathForTests,
} from "./duckdb_hard_close";
import { Environment } from "../environment/environment";
import {
   availableCpus,
   cgroupQuotaCores,
} from "../../settings/registry/storage";
import {
   INTERNAL_ERROR,
   INVALIDATED_ERROR,
   invalidateInstanceOf,
   kill,
} from "../../test_helpers/duckdb_fatal_fake";
import { installSettings } from "../../test_helpers/settings_env";

installDuckDBInstanceSharing();

type Internals = { shareKey: string };
const shareKeyOf = (connection: DuckDBConnection) =>
   (connection as unknown as Internals).shareKey;
/**
 * Whether this process can open a file again after closing it. Not on Windows:
 * db-duckdb's close is a refcount decrement that keeps the OS file lock while
 * its C++ connections live (its own note in `detachInstance`), so a reopen in
 * the same process is refused there until they are collected. Sharing means an
 * edit never needs that reopen; it is checked where the platform allows it.
 */
const canReopenAfterClose = process.platform !== "win32";
const instanceOf = (connection: DuckDBConnection) =>
   DuckDBConnection.activeDBs[shareKeyOf(connection)]?.instance;
/** The open files under this test's directory; other specs share the process. */
const openFilesHere = () =>
   openDuckDBFilesForTesting().filter((file) =>
      file.startsWith(canonicalDuckDBFile(dir)!),
   );

let dir: string;
const opened: DuckDBConnection[] = [];

function open(options: Record<string, unknown>): DuckDBConnection {
   const connection = new DuckDBConnection({ name: "duck", ...options });
   opened.push(connection);
   return connection;
}

/**
 * Hold the next `connect()` to `connection`'s shared instance until the
 * test releases or fails it, and report whether the instance was closed. A
 * held connect never reaches DuckDB once the instance is closed, so a
 * regression fails an assertion instead of crashing the process.
 */
function holdConnects(connection: DuckDBConnection) {
   const instance = instanceOf(connection)! as unknown as {
      connect(): Promise<unknown>;
      closeSync(): void;
   };
   const connect = instance.connect.bind(instance);
   const closeSync = instance.closeSync.bind(instance);
   let closed = false;
   instance.closeSync = () => {
      closed = true;
      closeSync();
   };
   let settle!: (error?: Error) => void;
   const gate = new Promise<Error | undefined>((resolve) => {
      settle = resolve;
   });
   let first = true;
   instance.connect = async () => {
      // Only the pending open's connect waits; a failing call's probe connects at once.
      if (first) {
         first = false;
         const error = await gate;
         if (error) throw error;
      }
      if (closed) throw new Error("connect on a closed instance");
      return connect();
   };
   return {
      closed: () => closed,
      release: () => settle(),
      fail: (error: Error) => settle(error),
   };
}

async function waitFor(
   condition: () => boolean,
   timeoutMs = 5_000,
): Promise<void> {
   const deadline = Date.now() + timeoutMs;
   while (!condition() && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 10));
   }
   expect(condition()).toBe(true);
}

beforeEach(() => {
   dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "duck-share-")));
});

afterEach(async () => {
   for (const connection of opened.splice(0)) {
      await connection.close().catch(() => {});
   }
   // Nothing this spec opened may outlive its test: in a serial run every later
   // spec file shares this process.
   expect(openFilesHere()).toEqual([]);
   fs.rmSync(dir, { recursive: true, force: true });
});

type Handle = {
   run(sql: string): Promise<unknown>;
   disconnectSync(): void;
};
const handleOf = (connection: DuckDBConnection) =>
   (connection as unknown as { connection: Handle }).connection;
const activeDBOf = (connection: DuckDBConnection) =>
   DuckDBConnection.activeDBs[shareKeyOf(connection)];
const settle = () => new Promise<void>((resolve) => setImmediate(resolve));

/** A statement on `connection` that stays in flight until released, then fails as on a dead instance. */
function holdStatement(connection: DuckDBConnection) {
   let release!: () => void;
   const gate = new Promise<void>((resolve) => (release = resolve));
   let entered!: () => void;
   const started = new Promise<void>((resolve) => (entered = resolve));
   handleOf(connection).run = async () => {
      entered();
      await gate;
      throw new Error(INVALIDATED_ERROR);
   };
   return { release, started };
}

describe("isMotherDuckDatabasePath", () => {
   it("is true for md: and motherduck: paths only", () => {
      expect(isMotherDuckDatabasePath("md:analytics")).toBe(true);
      expect(isMotherDuckDatabasePath("motherduck:analytics")).toBe(true);
      for (const local of [
         undefined,
         "",
         ":memory:",
         "/data/md:x.duckdb",
         "./a.duckdb",
      ]) {
         expect(isMotherDuckDatabasePath(local)).toBe(false);
      }
   });

   it("is what each open binds as its catalog", async () => {
      const bind = spyOn(hardClose, "bindDuckDBHandle");
      try {
         const connection = open({
            databasePath: ":memory:",
            workingDirectory: dir,
            threads: 1,
         });
         await connection.runSQL("SELECT 1");
         expect(bind.mock.calls.at(-1)?.[3]).toBe(false);

         // The path is read when the open settles, and this one opened locally.
         const first = handleOf(connection);
         const wrapper = connection as unknown as {
            normalized: { databasePath: string };
            init(): Promise<void>;
         };
         wrapper.normalized.databasePath = "md:analytics";
         await wrapper.init();
         expect(bind.mock.calls.at(-1)?.[3]).toBe(true);

         // The first handle is no longer the wrapper's, so nothing else detaches it.
         const activeDB = activeDBOf(connection);
         activeDB.connections = activeDB.connections.filter(
            (held) => held !== (first as never),
         );
         first.disconnectSync();
      } finally {
         bind.mockRestore();
      }
   });
});

describe("canonicalDuckDBFile", () => {
   it("names no file for in-memory and MotherDuck databases", () => {
      expect(canonicalDuckDBFile(undefined)).toBeUndefined();
      expect(canonicalDuckDBFile(":memory:")).toBeUndefined();
      expect(canonicalDuckDBFile("md:analytics")).toBeUndefined();
      expect(canonicalDuckDBFile("motherduck:analytics")).toBeUndefined();
   });

   it("spells one file one way through a symlinked directory", () => {
      const real = path.join(dir, "real");
      fs.mkdirSync(real);
      fs.writeFileSync(path.join(real, "a.duckdb"), "");
      const link = path.join(dir, "link");
      fs.symlinkSync(real, link, "dir");
      expect(canonicalDuckDBFile(path.join(link, "a.duckdb"))).toBe(
         canonicalDuckDBFile(path.join(real, "a.duckdb")),
      );
   });

   it("resolves a file not created yet through its directory", () => {
      const expected = path.join(dir, "new.duckdb");
      expect(canonicalDuckDBFile(expected)).toBe(
         process.platform === "win32" ? expected.toLowerCase() : expected,
      );
   });

   it("case-folds on Windows, whose file system is case-insensitive", () => {
      const file = path.join(dir, "Mixed.DuckDB");
      expect(canonicalDuckDBFile(file, "win32")).toBe(file.toLowerCase());
      expect(canonicalDuckDBFile(file, "linux")).toBe(file);
   });
});

describe("instanceKeyOf", () => {
   const base = { databasePath: "/x.duckdb", threads: 2, readOnly: false };

   it("ignores setupSQL, which each connection runs on its own session", () => {
      expect(instanceKeyOf({ ...base, setupSQL: "SELECT 1" })).toBe(
         instanceKeyOf({ ...base, setupSQL: "SELECT 2" }),
      );
   });

   it("differs on a setting DuckDB fixes when it opens the file", () => {
      expect(instanceKeyOf({ ...base, threads: 4 })).not.toBe(
         instanceKeyOf(base),
      );
   });
});

describe("one DuckDB instance per file", () => {
   it("shares one instance between connections that differ only in setupSQL", async () => {
      const file = path.join(dir, "shared.duckdb");
      const a = open({ databasePath: file, setupSQL: "SELECT 1" });
      await a.runSQL("CREATE TABLE t AS SELECT 42 AS v");
      const b = open({ databasePath: file, setupSQL: "SELECT 2" });
      const rows = await b.runSQL("SELECT v FROM t");

      expect(shareKeyOf(a)).not.toBe(shareKeyOf(b));
      expect(instanceOf(b)).toBe(instanceOf(a));
      expect(rows.rows).toEqual([{ v: 42 }]);
      expect(openFilesHere()).toEqual([canonicalDuckDBFile(file)!]);
   });

   it("keeps the instance open until the last connection on it closes", async () => {
      const file = path.join(dir, "refcount.duckdb");
      const a = open({ databasePath: file, setupSQL: "SELECT 1" });
      await a.runSQL("CREATE TABLE t AS SELECT 1 AS v");
      const b = open({ databasePath: file, setupSQL: "SELECT 2" });
      await b.runSQL("SELECT 1");

      await a.close();
      expect(
         (await b.runSQL("SELECT count(*)::INTEGER AS n FROM t")).rows,
      ).toEqual([{ n: 1 }]);

      await b.close();
      expect(openFilesHere()).toEqual([]);
      expect(
         Object.keys(DuckDBConnection.activeDBs).filter(
            (key) => key === shareKeyOf(a) || key === shareKeyOf(b),
         ),
      ).toEqual([]);
   });

   it.skipIf(!canReopenAfterClose)(
      "opens the file afresh for a connection made after the last one closed",
      async () => {
         const file = path.join(dir, "reopen.duckdb");
         const a = open({ databasePath: file, setupSQL: "SELECT 1" });
         await a.runSQL("CREATE TABLE t AS SELECT 1 AS v");
         await a.close();

         const c = open({ databasePath: file, setupSQL: "SELECT 3" });
         expect(
            (await c.runSQL("SELECT count(*)::INTEGER AS n FROM t")).rows,
         ).toEqual([{ n: 1 }]);
      },
   );

   it("keeps the instance open while a joining connection connects, even if the last other one closes meanwhile", async () => {
      const file = path.join(dir, "race.duckdb");
      const a = open({ databasePath: file, setupSQL: "SELECT 1" });
      await a.runSQL("CREATE TABLE t AS SELECT 5 AS v");
      // b joins a's instance; its connect is still pending when a closes.
      const b = open({ databasePath: file, setupSQL: "SELECT 2" });
      await a.close();
      expect((await b.runSQL("SELECT v FROM t")).rows).toEqual([{ v: 5 }]);
      await b.close();
      expect(openFilesHere()).toEqual([]);
   });

   it("opens one instance when two connections to a file open at once", async () => {
      const file = path.join(dir, "concurrent.duckdb");
      const a = open({ databasePath: file, setupSQL: "SELECT 1" });
      const b = open({ databasePath: file, setupSQL: "SELECT 2" });
      // Neither open has finished when the other starts.
      await Promise.all([a.runSQL("SELECT 1"), b.runSQL("SELECT 1")]);
      expect(instanceOf(b)).toBe(instanceOf(a));
      expect(openFilesHere()).toEqual([canonicalDuckDBFile(file)!]);
   });

   it("does not share between different files", async () => {
      const a = open({ databasePath: path.join(dir, "a.duckdb") });
      const b = open({ databasePath: path.join(dir, "b.duckdb") });
      await a.runSQL("SELECT 1");
      await b.runSQL("SELECT 1");
      expect(instanceOf(a)).not.toBe(instanceOf(b));
   });

   it("refuses a second instance with different open-time settings, rather than opening one", async () => {
      const file = path.join(dir, "settings.duckdb");
      const a = open({ databasePath: file, threads: 1 });
      await a.runSQL("SELECT 1");
      const b = open({ databasePath: file, threads: 2 });
      await expect(b.runSQL("SELECT 1")).rejects.toBeInstanceOf(
         DuckDBInstanceSettingsChangedError,
      );
   });

   it.skipIf(!canReopenAfterClose)(
      "opens a file with new settings once the file is released",
      async () => {
         const file = path.join(dir, "settings-reopen.duckdb");
         const a = open({ databasePath: file, threads: 1 });
         await a.runSQL("SELECT 1");
         await a.close();

         const c = open({ databasePath: file, threads: 2 });
         expect((await c.runSQL("SELECT 1 AS one")).rows).toEqual([{ one: 1 }]);
      },
   );
});

describe("one shared in-memory DuckDB instance", () => {
   // db-duckdb shares an in-memory instance between connections with the same
   // settings, as it does a file's, so the same race applies: closing the last
   // registered connection while another is still connecting to the instance
   // freed the database under the connect, and the process segfaulted (the
   // Windows unit-suite crash). It crashed within two rounds when unguarded.
   it("keeps the instance open while a joining connection connects, even if the last other one closes meanwhile", async () => {
      for (let round = 0; round < 20; round++) {
         const a = open({ databasePath: ":memory:", workingDirectory: dir });
         await a.runSQL("SELECT 1");
         const b = open({ databasePath: ":memory:", workingDirectory: dir });
         await a.close();
         expect((await b.runSQL("SELECT 42 AS v")).rows).toEqual([{ v: 42 }]);
         await b.close();
         expect(DuckDBConnection.activeDBs[shareKeyOf(b)]).toBeUndefined();
      }
   });

   it("closes the instance of a connection closed before its first query", async () => {
      const connection = open({
         databasePath: ":memory:",
         workingDirectory: dir,
      });
      // The constructor's init() is still opening the instance.
      await connection.close();
      await connection.connecting;
      expect(
         DuckDBConnection.activeDBs[shareKeyOf(connection)],
      ).toBeUndefined();
   });

   it("never closes the instance under a pending connect", async () => {
      const a = open({ databasePath: ":memory:", workingDirectory: dir });
      await a.runSQL("SELECT 1");
      const held = holdConnects(a);
      const b = open({ databasePath: ":memory:", workingDirectory: dir });
      await a.close();
      // Deterministic, unlike the round loop above: b's connect is held open
      // in JavaScript, so a premature close fails this assertion rather than
      // segfaulting the whole test process.
      expect(held.closed()).toBe(false);
      held.release();
      expect((await b.runSQL("SELECT 42 AS v")).rows).toEqual([{ v: 42 }]);
      await b.close();
      expect(held.closed()).toBe(true);
      expect(DuckDBConnection.activeDBs[shareKeyOf(b)]).toBeUndefined();
   });

   it("releases the instance when a join's connect fails after the last other connection closed", async () => {
      const a = open({ databasePath: ":memory:", workingDirectory: dir });
      await a.runSQL("SELECT 1");
      const held = holdConnects(a);
      const b = open({ databasePath: ":memory:", workingDirectory: dir });
      await a.close();
      held.fail(new Error("connect failed"));
      await expect(b.runSQL("SELECT 1")).rejects.toThrow("connect failed");
      expect(held.closed()).toBe(true);
      expect(DuckDBConnection.activeDBs[shareKeyOf(b)]).toBeUndefined();
      await b.close();
   });

   it("leaves no placeholder behind when a join's connect fails while another connection holds the instance", async () => {
      const a = open({ databasePath: ":memory:", workingDirectory: dir });
      await a.runSQL("SELECT 1");
      const held = holdConnects(a);
      const b = open({ databasePath: ":memory:", workingDirectory: dir });
      // b closes during its own failing connect.
      const closing = b.close();
      held.fail(new Error("connect failed"));
      await closing;
      expect(
         DuckDBConnection.activeDBs[shareKeyOf(a)]!.connections,
      ).toHaveLength(1);
      expect(held.closed()).toBe(false);
      // No pin is left, so a's close is the last and closes the instance.
      await a.close();
      expect(held.closed()).toBe(true);
      expect(DuckDBConnection.activeDBs[shareKeyOf(a)]).toBeUndefined();
   });

   it("closes once when closed twice before its first query", async () => {
      const connection = open({
         databasePath: ":memory:",
         workingDirectory: dir,
      });
      await Promise.all([connection.close(), connection.close()]);
      await connection.close();
      expect(
         DuckDBConnection.activeDBs[shareKeyOf(connection)],
      ).toBeUndefined();
      await expect(connection.runSQL("SELECT 1")).rejects.toThrow(/closed/);
   });

   it("finishes closing a connection whose connect never settles, and releases the instance once it does", async () => {
      setDuckDBCloseWaitMsForTesting(50);
      try {
         const a = open({ databasePath: ":memory:", workingDirectory: dir });
         await a.runSQL("SELECT 1");
         const held = holdConnects(a);
         const b = open({ databasePath: ":memory:", workingDirectory: dir });
         await a.close();
         // A connect that hangs (a remote database that never answers) must
         // not hold an environment delete or a shutdown forever.
         const outcome = await Promise.race([
            b.close().then(() => "closed"),
            new Promise((resolve) => setTimeout(resolve, 2_000, "hung")),
         ]);
         expect(outcome).toBe("closed");
         // The pending connect is still using the instance: it stays open.
         expect(held.closed()).toBe(false);
         held.release();
         await b.connecting;
         await waitFor(() => held.closed());
         expect(DuckDBConnection.activeDBs[shareKeyOf(b)]).toBeUndefined();
      } finally {
         setDuckDBCloseWaitMsForTesting(undefined);
      }
   });

   it("hard-closes a connection whose open settles after its close timed out", async () => {
      installDuckDBHardClose();
      setDuckDBCloseWaitMsForTesting(50);
      try {
         const a = open({ databasePath: ":memory:", workingDirectory: dir });
         await a.runSQL("SELECT 1");
         const held = holdConnects(a);
         const b = open({ databasePath: ":memory:", workingDirectory: dir });
         await b.close();
         // Its open has not settled, so there is no handle to free yet.
         hardCloseWhenIdle(b);
         expect(hardCloseOutcome(b)).toBe("skipped");
         held.release();
         await b.connecting;
         // The deferred close detaches the handle, and the hard close lands.
         await waitFor(() => hardCloseOutcome(b) === "disconnected", 10_000);
         await a.close();
      } finally {
         setDuckDBCloseWaitMsForTesting(undefined);
      }
   });
});

describe("a file-backed connection closed before its first query", () => {
   it("closes its instance and releases the file", async () => {
      const file = path.join(dir, "early.duckdb");
      const connection = open({ databasePath: file });
      await connection.close();
      await connection.connecting;
      expect(
         DuckDBConnection.activeDBs[shareKeyOf(connection)],
      ).toBeUndefined();
      expect(openFilesHere()).toEqual([]);
   });

   it.skipIf(!canReopenAfterClose)(
      "leaves the file free to open again",
      async () => {
         const file = path.join(dir, "early-reopen.duckdb");
         const connection = open({ databasePath: file });
         await connection.close();
         await connection.connecting;

         const again = open({ databasePath: file });
         expect((await again.runSQL("SELECT 1 AS v")).rows).toEqual([{ v: 1 }]);
      },
   );
});

describe("attach runs of one connection on one instance", () => {
   it("run one at a time", async () => {
      const a = open({ databasePath: path.join(dir, "runs.duckdb") });
      await a.runSQL("SELECT 1");
      const order: string[] = [];
      let release!: () => void;
      const held = new Promise<void>((resolve) => (release = resolve));
      const first = serializeAttachRun(a, "duck", async () => {
         order.push("first started");
         await held;
         order.push("first done");
      });
      const second = serializeAttachRun(a, "duck", async () => {
         order.push("second started");
      });
      await Promise.resolve();
      release();
      await Promise.all([first, second]);
      expect(order).toEqual(["first started", "first done", "second started"]);
   });

   it("still runs the next after one fails", async () => {
      const a = open({ databasePath: path.join(dir, "runs.duckdb") });
      await a.runSQL("SELECT 1");
      const first = serializeAttachRun(a, "duck", async () => {
         throw new Error("unreachable host");
      });
      const second = serializeAttachRun(a, "duck", async () => "ran");
      await expect(first).rejects.toThrow("unreachable host");
      expect(await second).toBe("ran");
   });
});

it("digests an attached database's settings whatever order its keys arrive in", () => {
   const stored = {
      name: "warehouse",
      type: "postgres",
      postgresConnection: { host: "h", password: "p", port: 5432 },
   };
   // As an echoed update arrives: the withheld password put back last.
   const echoed = {
      type: "postgres",
      name: "warehouse",
      postgresConnection: { port: 5432, host: "h", password: "p" },
   };
   expect(attachmentDigest(echoed as never)).toBe(
      attachmentDigest(stored as never),
   );
   expect(
      attachmentDigest({
         ...stored,
         postgresConnection: { ...stored.postgresConnection, host: "other" },
      } as never),
   ).not.toBe(attachmentDigest(stored as never));
});

it("finds the db-duckdb internals it patches", () => {
   // False skips sharing and the thread cap with only a warning, so an
   // upgrade that reshapes them must fail here instead.
   expect(dbDuckDBInternalsMatch()).toBe(true);
});

describe("the per-instance thread cap", () => {
   let restore: (() => void) | undefined;
   afterEach(() => {
      restore?.();
      restore = undefined;
   });

   it("defaults each instance to four threads, or fewer on a smaller host", () => {
      restore = installSettings({ env: {} }).restore;
      expect(withThreadCap({})).toEqual({
         threads: String(Math.min(4, availableCpus())),
      });
   });

   it("reads a cgroup CPU quota, and no quota as none", () => {
      // The reader answers every path, so this is the v2 file's text.
      const quota = (line: string) => cgroupQuotaCores(() => line);
      expect(quota("200000 100000")).toBe(2);
      expect(quota("50000 100000")).toBe(0.5);
      expect(quota("150000 100000")).toBe(1.5);
      // No quota, in either spelling, and a file that held nothing.
      expect(quota("max 100000")).toBeUndefined();
      expect(quota("-1 100000")).toBeUndefined();
      expect(quota("")).toBeUndefined();
      expect(availableCpus()).toBeGreaterThanOrEqual(1);
   });

   it("rounds a fractional CPU quota up to whole CPUs", () => {
      const read = nodeFs.readFileSync;
      let line = "";
      const file = spyOn(nodeFs, "readFileSync").mockImplementation(((
         ...args: Parameters<typeof nodeFs.readFileSync>
      ) =>
         args[0] === "/sys/fs/cgroup/cpu.max"
            ? line
            : read(...args)) as typeof nodeFs.readFileSync);
      const host = spyOn(nodeOs, "availableParallelism").mockReturnValue(8);
      try {
         line = "150000 100000";
         expect(availableCpus()).toBe(2);
         line = "50000 100000";
         expect(availableCpus()).toBe(1);
      } finally {
         file.mockRestore();
         host.mockRestore();
      }
   });

   it("keeps a connection's own threads setting", () => {
      restore = installSettings({
         env: { PUBLISHER_DUCKDB_THREADS: "8" },
      }).restore;
      expect(withThreadCap({ threads: "1" })).toEqual({ threads: "1" });
      expect(withThreadCap({})).toEqual({ threads: "8" });
   });

   it("leaves DuckDB's one-per-core default under off", () => {
      restore = installSettings({
         env: { PUBLISHER_DUCKDB_THREADS: "off" },
      }).restore;
      expect(withThreadCap({})).toEqual({});
   });

   it("caps an instance whose connection sets no threads", async () => {
      // Through db-duckdb's own open: an upgrade that stops building instance
      // options in buildInstanceOptions would drop the cap silently. The test
      // preload's cap applies here, ahead of the production one.
      const a = open({ databasePath: path.join(dir, "capped.duckdb") });
      expect(
         (await a.runSQL("SELECT current_setting('threads')::INTEGER AS n"))
            .rows,
      ).toEqual([
         { n: Number(process.env.PUBLISHER_TEST_DUCKDB_THREADS ?? 2) },
      ]);
   });

   it("opens an instance with the threads its connection asks for", async () => {
      const a = open({ databasePath: path.join(dir, "t.duckdb"), threads: 1 });
      expect(
         (await a.runSQL("SELECT current_setting('threads')::INTEGER AS n"))
            .rows,
      ).toEqual([{ n: 1 }]);
   });
});

describe("a connection edit to a file-backed DuckDB connection", () => {
   let restoreSettings: () => void;
   let envPath: string;

   beforeEach(() => {
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      envPath = path.join(dir, "env");
      fs.mkdirSync(envPath);
   });

   afterEach(() => {
      restoreSettings();
   });

   const duck = (setupSQL: string) =>
      ({
         name: "duck",
         type: "duckdb",
         duckdbConnection: { setupSQL },
      }) as never;

   it("opens a setupSQL edit on the same locked instance, and the draining one keeps answering", async () => {
      const env = await Environment.create("testEnv", envPath, [
         duck("SELECT 1"),
      ]);
      try {
         const before = (await env.getMalloyConnection(
            "duck",
         )) as unknown as DuckDBConnection;
         await before.runSQL("CREATE TABLE t AS SELECT 7 AS v");

         await env.update({
            name: "testEnv",
            connections: [duck("SELECT 2")],
         } as never);
         const after = (await env.getMalloyConnection(
            "duck",
         )) as unknown as DuckDBConnection;

         expect(after).not.toBe(before);
         // Each connection runs its own setupSQL, on the locked instance too.
         expect(instanceOf(after)).toBe(instanceOf(before));
         const [now, draining] = await Promise.all([
            after.runSQL("SELECT v FROM t"),
            before.runSQL("SELECT v FROM t"),
         ]);
         expect(now.rows).toEqual([{ v: 7 }]);
         expect(draining.rows).toEqual([{ v: 7 }]);
      } finally {
         await env.closeAllConnections();
      }
   });

   // A transaction setupSQL leaves open would be closed open (duckdb_open_transaction.ts).
   it("refuses a setupSQL that leaves a transaction open, and keeps one that ends it", async () => {
      const env = await Environment.create("testEnv", envPath, [
         duck("BEGIN TRANSACTION;\nCREATE TABLE t AS SELECT 1 AS v;\nCOMMIT"),
      ]);
      try {
         const ended = (await env.getMalloyConnection(
            "duck",
         )) as unknown as DuckDBConnection;
         expect((await ended.runSQL("SELECT v FROM t")).rows).toEqual([
            { v: 1 },
         ]);

         // On the same locked instance, the path a joining connection takes.
         await env.update({
            name: "testEnv",
            connections: [duck("BEGIN TRANSACTION;\nSELECT 1")],
         } as never);
         const refused = (async () =>
            (
               (await env.getMalloyConnection(
                  "duck",
               )) as unknown as DuckDBConnection
            ).runSQL("SELECT v FROM t"))();
         const error = await refused.then(
            () => undefined,
            (e: unknown) => e,
         );
         expect(error).toBeInstanceOf(ConnectionError);
         expect((error as ConnectionError).callerSafe).toBe(true);
         expect((error as Error).message).toBe(
            'The setupSQL of DuckDB connection "duck" leaves a transaction open. End every transaction it begins with COMMIT or ROLLBACK.',
         );
      } finally {
         await env.closeAllConnections();
      }
   });

   it("a connection joining the instance a refused setupSQL locked opens on it", async () => {
      const env = await Environment.create("testEnv", envPath, [
         duck("BEGIN TRANSACTION"),
      ]);
      try {
         const refused = (await env.getMalloyConnection(
            "duck",
         )) as unknown as DuckDBConnection;
         await expect(refused.runSQL("SELECT 1")).rejects.toThrow(
            /leaves a transaction open/,
         );
         await env.update({
            name: "testEnv",
            connections: [duck("SELECT 1")],
         } as never);
         const joiner = (await env.getMalloyConnection(
            "duck",
         )) as unknown as DuckDBConnection;
         expect(instanceOf(joiner)).toBe(instanceOf(refused));
         expect((await joiner.runSQL("SELECT 2 AS v")).rows).toEqual([
            { v: 2 },
         ]);
      } finally {
         await env.closeAllConnections();
      }
   });

   /** Whether `connection`'s own native connection has a transaction open: a BEGIN inside one fails. */
   const transactionOpen = (connection: DuckDBConnection) =>
      (
         connection as unknown as {
            connection: { run(sql: string): Promise<unknown> };
         }
      ).connection
         .run("BEGIN; ROLLBACK")
         .then(
            () => false,
            () => true,
         );

   it("rolls back a setupSQL that fails after its own BEGIN, on the connection's own instance and on a locked one", async () => {
      const failing = "BEGIN TRANSACTION;\nSELECT * FROM no_such_table";
      const own = open({
         databasePath: path.join(dir, "failed-setup.duckdb"),
         setupSQL: failing,
      });
      await expect(own.runSQL("SELECT 1")).rejects.toThrow(/no_such_table/);
      expect(await transactionOpen(own)).toBe(false);

      const env = await Environment.create("testEnv", envPath, [
         duck("SELECT 1"),
      ]);
      try {
         await (
            (await env.getMalloyConnection(
               "duck",
            )) as unknown as DuckDBConnection
         ).runSQL("SELECT 1");
         await env.update({
            name: "testEnv",
            connections: [duck(failing)],
         } as never);
         const joiner = (await env.getMalloyConnection(
            "duck",
         )) as unknown as DuckDBConnection;
         await expect(joiner.runSQL("SELECT 1")).rejects.toThrow(
            /no_such_table/,
         );
         expect(await transactionOpen(joiner)).toBe(false);
      } finally {
         await env.closeAllConnections();
      }
   });

   it("does not probe for a transaction on a shareable connection's idle re-attach, which runs no setupSQL", async () => {
      const connection = open({
         databasePath: path.join(dir, "shareable.duckdb"),
         shareable: true,
         setupSQL: "SELECT 1",
      });
      const probes = () =>
         ran.mock.calls.filter(([sql]) => sql === "BEGIN; ROLLBACK").length;
      const ran = spyOn(
         connection as unknown as { runDuckDBQuery(sql: string): unknown },
         "runDuckDBQuery",
      );
      await connection.runSQL("SELECT 1");
      expect(probes()).toBe(1);
      await connection.idle();
      await connection.runSQL("SELECT 1");
      expect(probes()).toBe(1);
   });

   it("still refuses a shareable connection's setupSQL that leaves a transaction open after an idle()", async () => {
      const connection = open({
         databasePath: path.join(dir, "shareable-open-txn.duckdb"),
         shareable: true,
         setupSQL: "BEGIN TRANSACTION",
      });
      await expect(connection.runSQL("SELECT 1")).rejects.toThrow(
         /leaves a transaction open/,
      );
      await connection.idle();
      await expect(connection.runSQL("SELECT 1")).rejects.toThrow(
         /leaves a transaction open/,
      );
   });

   it("refuses a setupSQL that leaves a transaction open on a connection's own instance", async () => {
      const connection = open({
         databasePath: path.join(dir, "open-txn.duckdb"),
         setupSQL: "BEGIN TRANSACTION",
      });
      await expect(connection.runSQL("SELECT 1")).rejects.toThrow(
         /leaves a transaction open/,
      );
   });

   /** A connection whose attached bucket is keyed `key`: an edit changes its setup. */
   const withBucket = (key: string) =>
      ({
         name: "duck",
         type: "duckdb",
         duckdbConnection: {
            attachedDatabases: [
               {
                  name: "bucket",
                  type: "s3",
                  s3Connection: { accessKeyId: key, secretAccessKey: "s" },
               },
            ],
         },
      }) as never;

   // Reopening a file in the same process needs `canReopenAfterClose`.
   it.skipIf(!canReopenAfterClose)(
      "opens an edit of the attached databases afresh once the draining one releases the file",
      async () => {
         setDuckDBLockedReopenWaitMsForTesting(10_000);
         const env = await Environment.create("testEnv", envPath, [
            withBucket("k1"),
         ]);
         try {
            const before = (await env.getMalloyConnection(
               "duck",
            )) as unknown as DuckDBConnection;
            await before.runSQL("CREATE TABLE t AS SELECT 7 AS v");

            await env.update({
               name: "testEnv",
               connections: [withBucket("k2")],
            } as never);
            // A locked instance cannot take another setup (duckdb_lockdown.ts),
            // so the edited connection waits for the draining generation, which
            // keeps answering until it lets the file go.
            const after = env.getMalloyConnection("duck");
            const draining = await before.runSQL("SELECT v FROM t");
            expect(draining.rows).toEqual([{ v: 7 }]);
            await before.close();
            const edited = (await after) as unknown as DuckDBConnection;
            expect((await edited.runSQL("SELECT v FROM t")).rows).toEqual([
               { v: 7 },
            ]);
         } finally {
            setDuckDBLockedReopenWaitMsForTesting(undefined);
            await env.closeAllConnections();
         }
      },
   );

   it("refuses an edit of the attached databases when the file is never released", async () => {
      setDuckDBLockedReopenWaitMsForTesting(200);
      const env = await Environment.create("testEnv", envPath, [
         withBucket("k1"),
      ]);
      try {
         await env.getMalloyConnection("duck");
         await env.update({
            name: "testEnv",
            connections: [withBucket("k2")],
         } as never);
         await expect(env.getMalloyConnection("duck")).rejects.toThrow(
            /already open with different open-time settings/,
         );
      } finally {
         setDuckDBLockedReopenWaitMsForTesting(undefined);
         await env.closeAllConnections();
      }
   });
});

describe("build-plan retries after an environment closes", () => {
   it("cancels a pending retry and queues nothing more once the environment closes", async () => {
      const envPath = path.join(dir, "retry-env");
      fs.mkdirSync(envPath);
      const env = await Environment.create("retryEnv", envPath, []);
      const refreshBuildPlan = mock(async () => true);
      const pkg = {
         refreshBuildPlan,
         isBuildPlanUnavailable: () => true,
         markBuildPlanStale: () => {},
         getPackageName: () => "p",
         getVersionId: () => undefined,
      };
      const internals = env as unknown as {
         schedulePlanRefresh(p: unknown, changed: string[]): void;
         planRefreshes: {
            scheduleRetry(p: unknown): void;
            backoff: Map<unknown, { timer?: unknown }>;
         };
      };
      const queue = internals.planRefreshes;

      queue.scheduleRetry(pkg);
      expect(queue.backoff.get(pkg)?.timer).toBeDefined();

      await env.closeAllConnections();
      expect(queue.backoff.size).toBe(0);

      // Nothing queues or runs after close.
      internals.schedulePlanRefresh(pkg, []);
      queue.scheduleRetry(pkg);
      expect(queue.backoff.size).toBe(0);
      expect(refreshBuildPlan).not.toHaveBeenCalled();
   });

   it("cancels every open environment's retries on shutdown", async () => {
      const envPath = path.join(dir, "shutdown-env");
      fs.mkdirSync(envPath);
      const env = await Environment.create("shutdownEnv", envPath, []);
      const queue = (
         env as unknown as {
            planRefreshes: {
               scheduleRetry(p: unknown): void;
               backoff: Map<unknown, unknown>;
            };
         }
      ).planRefreshes;
      queue.scheduleRetry({
         refreshBuildPlan: async () => true,
         isBuildPlanUnavailable: () => true,
         getPackageName: () => "p",
      });
      expect(queue.backoff.size).toBe(1);

      Environment.cancelAllPlanRefreshes();
      expect(queue.backoff.size).toBe(0);
   });
});

describe("package-load workers", () => {
   // Workers are threads of this process, and the registry above lives in the
   // main thread's isolate: a worker that opened a DuckDB file would be a
   // second instance of it. They never do: every connection a worker looks up
   // is a proxy whose statements run on the main thread's connection
   // (package_load_worker.ts, buildWorkerMalloyConfig). This pins it, by
   // checking nothing the worker imports loads db-duckdb.
   it("never import db-duckdb, so they never open a DuckDB file", () => {
      const root = path.resolve(
         __dirname,
         "../package/load/package_load_worker.ts",
      );
      const seen = new Set<string>();
      const bare = new Set<string>();
      const visit = (file: string) => {
         if (seen.has(file)) return;
         seen.add(file);
         const text = fs.readFileSync(file, "utf-8");
         const specifiers = [
            ...text.matchAll(
               /^\s*import\s+(?!type\b)[^;]*?from\s+["']([^"']+)["']/gms,
            ),
            ...text.matchAll(
               /^\s*export\s+(?!type\b)[^;]*?from\s+["']([^"']+)["']/gms,
            ),
            ...text.matchAll(/^\s*import\s+["']([^"']+)["']/gm),
         ].map((m) => m[1]);
         for (const spec of specifiers) {
            if (!spec.startsWith(".")) {
               bare.add(spec);
               continue;
            }
            const base = path.resolve(path.dirname(file), spec);
            const candidates = [
               base,
               `${base}.ts`,
               path.join(base, "index.ts"),
               base.replace(/\.js$/, ".ts"),
            ];
            const found = candidates.find(
               (c) => fs.existsSync(c) && fs.statSync(c).isFile(),
            );
            if (found && found.endsWith(".ts")) visit(found);
         }
      };
      visit(root);
      expect(seen.size).toBeGreaterThan(10);
      expect(
         [...bare].filter((s) => s.startsWith("@malloydata/db-duckdb")),
      ).toEqual([]);
      expect([...bare].filter((s) => s.startsWith("@duckdb/"))).toEqual([]);
   });
});

describe("a DuckDB instance that died of a fatal error", () => {
   beforeAll(() => installDuckDBHardClose());

   afterEach(() => {
      resetDuckDBDeathForTests();
      resetLivenessStateForTests();
      setDuckDBLockedReopenWaitMsForTesting(undefined);
   });

   it("leaves activeDBs and the open-files map, and the same share key opens a new instance", async () => {
      const file = path.join(dir, "dead.duckdb");
      const a = open({ databasePath: file });
      await a.runSQL("SELECT 1");
      const dead = activeDBOf(a);
      expect(openFilesHere()).toEqual([canonicalDuckDBFile(file)!]);

      await kill(a);
      expect(activeDBOf(a)).toBeUndefined();
      expect(openFilesHere()).toEqual([]);
      await deadInstanceClosed(dead);
      // Once closed, the file's dead entry is pruned.
      await settle();
      expect(deadDuckDBFilesForTesting()).not.toContain(
         canonicalDuckDBFile(file)!,
      );
   });

   it.skipIf(!canReopenAfterClose)(
      "the same share key opens a new instance once the dead one closes",
      async () => {
         const file = path.join(dir, "dead-reopen.duckdb");
         const a = open({ databasePath: file });
         await a.runSQL("SELECT 1");
         const dead = activeDBOf(a);
         await kill(a);
         await deadInstanceClosed(dead);

         const b = open({ databasePath: file });
         expect((await b.runSQL("SELECT 1 AS one")).rows).toEqual([{ one: 1 }]);
         expect(shareKeyOf(b)).toBe(shareKeyOf(a));
         expect(activeDBOf(b)).toBeDefined();
         expect(activeDBOf(b)).not.toBe(dead);
      },
   );

   it("closing a dead instance's wrapper never closes the fresh instance", async () => {
      const options = { databasePath: ":memory:", workingDirectory: dir };
      const a = open(options);
      await a.runSQL("SELECT 1");
      const sibling = open(options);
      await sibling.runSQL("SELECT 1");
      const dead = activeDBOf(a);
      expect(activeDBOf(sibling)).toBe(dead);
      // A statement in flight on the sibling keeps the dead instance draining.
      const held = holdStatement(sibling);
      const pending = sibling
         .runSQL("SELECT 5")
         .catch((error: unknown) => error);
      await held.started;

      await kill(a);
      const fresh = open(options);
      await fresh.runSQL("SELECT 1");
      const freshActiveDB = activeDBOf(fresh);
      expect(freshActiveDB).not.toBe(dead);
      const closeFresh = mock(() => {});
      const realClose = freshActiveDB.instance.closeSync.bind(
         freshActiveDB.instance,
      );
      freshActiveDB.instance.closeSync = () => {
         closeFresh();
         realClose();
      };

      // Repeat closes of the dead instance's wrappers, then its drain finishing.
      await a.close();
      await sibling.close();
      held.release();
      const refusal = (await pending) as Error;
      expect(refusal).toBeInstanceOf(DuckDBInstanceReplacingError);
      expect((refusal.cause as Error).message).toMatch(/^FATAL Error:/);
      expect(await deadInstanceClosed(dead)).toBe("closed");

      expect(closeFresh).not.toHaveBeenCalled();
      expect(activeDBOf(fresh)).toBe(freshActiveDB);
      expect((await fresh.runSQL("SELECT 6 AS n")).rows).toEqual([{ n: 6 }]);
      await fresh.close();
   });

   it("a frozen wrapper parked in its lockdown parse after setup() when a sibling kills the instance answers the retryable refusal", async () => {
      const options = {
         databasePath: ":memory:",
         workingDirectory: dir,
         lockConfiguration: true,
      };
      const killer = open(options);
      await killer.runSQL("SELECT 1");
      const holder = open(options);
      await holder.runSQL("SELECT 1");
      expect(activeDBOf(holder)).toBe(activeDBOf(killer));

      // Park the holder's statement in the parse the lockdown awaits after setup() and before the hard close reads the handle.
      const bound = new WeakMap<object, unknown>();
      const bind = DuckDBPreparedStatement.prototype.bindVarchar;
      const run = DuckDBPreparedStatement.prototype.run;
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let parked!: () => void;
      const parkedParse = new Promise<void>((resolve) => (parked = resolve));
      DuckDBPreparedStatement.prototype.bindVarchar = function (i, v) {
         bound.set(this, v);
         return bind.call(this, i, v);
      };
      DuckDBPreparedStatement.prototype.run = async function (...args) {
         if (String(bound.get(this)).includes("parked_marker")) {
            parked();
            await gate;
         }
         return run.apply(this, args);
      };
      try {
         const pending = holder
            .runSQL("SELECT 7 AS parked_marker")
            .catch((error: unknown) => error);
         await parkedParse;
         await kill(killer);
         await settle();
         expect((holder as unknown as { closed: boolean }).closed).toBe(true);

         release();
         const refusal = (await pending) as Error;
         expect(refusal).toBeInstanceOf(DuckDBInstanceReplacingError);
         expect((refusal.cause as Error).message).toMatch(
            /Connection not open/,
         );
      } finally {
         DuckDBPreparedStatement.prototype.bindVarchar = bind;
         DuckDBPreparedStatement.prototype.run = run;
         release();
      }
   });

   it("two aliases of one dead file instance are both dropped", async () => {
      const file = path.join(dir, "aliases.duckdb");
      const a = open({ databasePath: file, setupSQL: "SELECT 1" });
      await a.runSQL("SELECT 1");
      const b = open({ databasePath: file, setupSQL: "SELECT 2" });
      await b.runSQL("SELECT 1");
      const dead = activeDBOf(a);
      expect(activeDBOf(b)).toBe(dead);
      expect(shareKeyOf(a)).not.toBe(shareKeyOf(b));

      await kill(a);
      expect(activeDBOf(a)).toBeUndefined();
      expect(activeDBOf(b)).toBeUndefined();
      expect(openFilesHere()).toEqual([]);
      await deadInstanceClosed(dead);
   });

   it.skipIf(!canReopenAfterClose)(
      "a file reopens after its dead instance closes, with its committed data",
      async () => {
         const file = path.join(dir, "committed.duckdb");
         const a = open({ databasePath: file });
         await a.runSQL("CREATE TABLE t AS SELECT 42 AS v");
         const dead = activeDBOf(a);
         await kill(a);

         // The open waits for the dead instance to close: it never opens the file beside it.
         const b = open({ databasePath: file });
         expect((await b.runSQL("SELECT v FROM t")).rows).toEqual([{ v: 42 }]);
         expect(activeDBOf(b)).not.toBe(dead);
         expect(await deadInstanceClosed(dead)).toBe("closed");
      },
   );

   it.skipIf(!canReopenAfterClose)(
      "a file whose dead instance still drains is refused as retryable",
      async () => {
         const file = path.join(dir, "draining.duckdb");
         const a = open({ databasePath: file });
         await a.runSQL("CREATE TABLE t AS SELECT 7 AS v");
         const sibling = open({ databasePath: file });
         await sibling.runSQL("SELECT 1");
         const dead = activeDBOf(a);
         const held = holdStatement(sibling);
         const pending = sibling
            .runSQL("SELECT 5")
            .catch((error: unknown) => error);
         await held.started;
         await kill(a);

         setDuckDBLockedReopenWaitMsForTesting(50);
         const refused = open({ databasePath: file });
         const error = await refused
            .runSQL("SELECT 1")
            .catch((e: unknown) => e);
         expect(error).toBeInstanceOf(DuckDBInstanceReplacingError);
         expect(error).toBeInstanceOf(ServiceUnavailableError);
         expect(heldDownConnections()).toEqual([]);
         expect(deadDuckDBFilesForTesting()).toContain(
            canonicalDuckDBFile(file)!,
         );

         held.release();
         await pending;
         expect(await deadInstanceClosed(dead)).toBe("closed");
         const retried = open({ databasePath: file });
         expect((await retried.runSQL("SELECT v FROM t")).rows).toEqual([
            { v: 7 },
         ]);
      },
   );

   it("a file whose dead instance is still draining a second window later is unrecoverable, and a burst in one window is not", async () => {
      const file = path.join(dir, "overdue.duckdb");
      const a = open({ databasePath: file });
      await a.runSQL("CREATE TABLE t AS SELECT 7 AS v");
      const sibling = open({ databasePath: file });
      await sibling.runSQL("SELECT 1");
      const dead = activeDBOf(a);
      const held = holdStatement(sibling);
      const pending = sibling
         .runSQL("SELECT 5")
         .catch((error: unknown) => error);
      await held.started;
      await kill(a);
      setDuckDBLockedReopenWaitMsForTesting(50);
      const lookup = () =>
         open({ databasePath: file })
            .runSQL("SELECT 1")
            .catch((error: unknown) => error);

      // Every lookup of one window starts with the instance not yet overdue, so none escalates.
      const burst = await Promise.all([lookup(), lookup(), lookup()]);
      for (const error of burst) {
         expect(error).toBeInstanceOf(DuckDBInstanceReplacingError);
      }
      expect(heldDownConnections()).toEqual([]);

      // The next one starts after a full window has passed with no drain.
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      let later: unknown;
      try {
         later = await lookup();
         // A later generation's lookup refuses again, but names the lost connection once.
         await lookup();
         const logs = (error.mock.calls as unknown[][]).map(([, meta]) => meta);
         expect(
            logs.filter(
               (meta) =>
                  (meta as { code?: string } | undefined)?.code ===
                  "duckdb_instance_unrecoverable",
            ),
         ).toEqual([
            expect.objectContaining({
               source: "drain_overdue",
               instance: duckDBInstanceId(undefined, dead.instance),
            }),
         ]);
      } finally {
         error.mockRestore();
      }
      expect(later).toBeInstanceOf(DuckDBInstanceUnrecoverableError);
      expect(heldDownConnections()).toHaveLength(1);

      held.release();
      await pending;
      expect(await deadInstanceClosed(dead)).toBe("closed");
   });

   it("a retired generation's drain escalation refuses but lists nothing, and a current generation's lists the file", async () => {
      const file = path.join(dir, "overdue-retired.duckdb");
      const scoped = (current: () => boolean) =>
         withDuckDBIsolationScope(
            { owner: "environment", root: dir, kind: "duckdb", current },
            () => open({ databasePath: file }),
         );
      const a = scoped(() => true);
      await a.runSQL("CREATE TABLE t AS SELECT 7 AS v");
      const sibling = scoped(() => true);
      await sibling.runSQL("SELECT 1");
      const dead = activeDBOf(a);
      const held = holdStatement(sibling);
      const pending = sibling
         .runSQL("SELECT 5")
         .catch((error: unknown) => error);
      await held.started;
      await kill(a);
      setDuckDBLockedReopenWaitMsForTesting(50);
      const lookup = (current: () => boolean) =>
         scoped(current)
            .runSQL("SELECT 1")
            .catch((error: unknown) => error);

      await lookup(() => false);
      expect(await lookup(() => false)).toBeInstanceOf(
         DuckDBInstanceUnrecoverableError,
      );
      expect(heldDownConnections()).toEqual([]);

      expect(await lookup(() => true)).toBeInstanceOf(
         DuckDBInstanceUnrecoverableError,
      );
      expect(heldDownConnections()).toHaveLength(1);

      held.release();
      await pending;
      expect(await deadInstanceClosed(dead)).toBe("closed");
   });

   it("a file whose dead instance was abandoned is refused with DuckDBInstanceUnrecoverableError", async () => {
      const file = path.join(dir, "abandoned.duckdb");
      const a = open({ databasePath: file });
      await a.runSQL("SELECT 1");
      const dead = activeDBOf(a);
      const handle = handleOf(a);
      const run = handle.run.bind(handle);
      // An instance that attached a catalog is abandoned when it dies, with no transaction open.
      await a.runSQL("ATTACH ':memory:' AS x");
      await kill(a);
      try {
         expect(await deadInstanceClosed(dead)).toBe("abandoned");
         // It is held down at the abandon, before any lookup.
         expect(heldDownConnections()).toHaveLength(1);

         const refused = open({ databasePath: file });
         await expect(refused.runSQL("SELECT 1")).rejects.toBeInstanceOf(
            DuckDBInstanceUnrecoverableError,
         );
         expect(heldDownConnections()).toHaveLength(1);
      } finally {
         // No real invalidation happened, so the handle can go.
         handle.run = run;
         handle.disconnectSync();
         dead.instance.closeSync();
      }
   });

   // A release closes the last wrapper with its call in flight, so db-duckdb's detach drops the file before the call kills the instance.
   it("a file whose last wrapper closed mid-call, then died, stays registered: refused and held down when abandoned, reopened once closed", async () => {
      for (const attach of [true, false]) {
         resetLivenessStateForTests();
         const file = path.join(dir, `retired-${attach}.duckdb`);
         const a = open({ databasePath: file });
         await a.runSQL("SELECT 1");
         if (attach) await a.runSQL("ATTACH ':memory:' AS x");
         const dead = activeDBOf(a);
         const handle = handleOf(a);
         let fail!: () => void;
         const gate = new Promise<void>((resolve) => (fail = resolve));
         let entered!: () => void;
         const started = new Promise<void>((resolve) => (entered = resolve));
         handle.run = async () => {
            entered();
            await gate;
            invalidateInstanceOf(handle);
            throw new Error(INTERNAL_ERROR);
         };
         const inFlight = a.runSQL("SELECT 9").catch((e: unknown) => e);
         await started;
         await a.close();
         hardCloseWhenIdle(a);
         // The call in flight holds the instance, and its file, open: its failure asks the instance whether it died.
         expect(openFilesHere()).toHaveLength(1);

         fail();
         expect(((await inFlight) as Error).message).toMatch(INTERNAL);
         const outcome = await deadInstanceClosed(dead);
         const reopened = open({ databasePath: file });
         if (attach) {
            expect(outcome).toBe("abandoned");
            expect(heldDownConnections()).toHaveLength(1);
            expect(deadDuckDBFilesForTesting()).toContain(
               canonicalDuckDBFile(file)!,
            );
            await expect(reopened.runSQL("SELECT 1")).rejects.toBeInstanceOf(
               DuckDBInstanceUnrecoverableError,
            );
            // No real invalidation happened, so the handle can go.
            handle.disconnectSync();
            dead.instance.closeSync();
         } else {
            expect(outcome).toBe("closed");
            expect(heldDownConnections()).toEqual([]);
            expect((await reopened.runSQL("SELECT 1 AS n")).rows).toEqual([
               { n: 1 },
            ]);
            expect(activeDBOf(reopened)).not.toBe(dead);
         }
         await reopened.close();
      }
   });

   it("an abandoned file names its instance in the connection-lost log, and a connection on another file keeps serving", async () => {
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      const file = path.join(dir, "abandoned-named.duckdb");
      const a = open({ databasePath: file });
      await a.runSQL("SELECT 1");
      const dead = activeDBOf(a);
      const handle = handleOf(a);
      const run = handle.run.bind(handle);
      // Serving on another file before the abandon, so it is the abandon that must leave it alone.
      const other = open({ databasePath: path.join(dir, "kept.duckdb") });
      expect((await other.runSQL("SELECT 1 AS n")).rows).toEqual([{ n: 1 }]);
      await a.runSQL("ATTACH ':memory:' AS x");
      await kill(a);
      try {
         expect(await deadInstanceClosed(dead)).toBe("abandoned");
         const instance = duckDBInstanceId(undefined, dead.instance);
         const logs = (error.mock.calls as unknown[][]).map(([, meta]) => meta);
         expect(logs).toContainEqual({
            code: "duckdb_instance_abandoned",
            instance,
            cause: "catalog",
         });
         expect(logs).toContainEqual(
            expect.objectContaining({
               code: "duckdb_instance_unrecoverable",
               source: "file_instance",
               instance,
            }),
         );

         expect((await other.runSQL("SELECT 1 AS n")).rows).toEqual([{ n: 1 }]);
         await expect(
            open({ databasePath: file }).runSQL("SELECT 1"),
         ).rejects.toBeInstanceOf(DuckDBInstanceUnrecoverableError);
         expect((await other.runSQL("SELECT 2 AS n")).rows).toEqual([{ n: 2 }]);
      } finally {
         error.mockRestore();
         // No real invalidation happened, so the transaction can go.
         handle.run = run;
         handle.disconnectSync();
         dead.instance.closeSync();
      }
   });

   it("a connect pending at death is bound, closed, and lets the instance drain", async () => {
      const options = { databasePath: ":memory:", workingDirectory: dir };
      const a = open(options);
      await a.runSQL("SELECT 1");
      const dead = activeDBOf(a);
      const held = holdConnects(a);
      const late = open(options);
      await settle();

      await kill(a);
      // The pending connect holds the instance open.
      expect(held.closed()).toBe(false);
      held.release();
      await (late as unknown as { connecting: Promise<void> }).connecting;
      expect(await deadInstanceClosed(dead)).toBe("closed");
      expect((late as unknown as { closed: boolean }).closed).toBe(true);
      expect(hardCloseOutcome(late)).toBe("disconnected");
      expect(held.closed()).toBe(true);
   });

   it("a connect that fails on a dead instance still lets it close", async () => {
      const options = { databasePath: ":memory:", workingDirectory: dir };
      const a = open(options);
      await a.runSQL("SELECT 1");
      const dead = activeDBOf(a);
      const held = holdConnects(a);
      const late = open(options);
      await settle();

      await kill(a);
      expect(held.closed()).toBe(false);
      held.fail(new Error("connect failed"));
      await (late as unknown as { connecting: Promise<void> }).connecting;
      expect(await deadInstanceClosed(dead)).toBe("closed");
      expect(held.closed()).toBe(true);
   });
});

describe("a joiner waits for a first open still in its preload", () => {
   beforeAll(() => installDuckDBHardClose());

   afterEach(() => resetDuckDBDeathForTests());

   it("waits out the preload and then joins the one instance", async () => {
      const options = {
         databasePath: ":memory:",
         workingDirectory: dir,
         lockConfiguration: true,
      };
      // Hold the first statement a restricted open runs after db-duckdb registers its instance.
      const probe = open({ databasePath: ":memory:" });
      await probe.runSQL("SELECT 1");
      const nativeProto = Object.getPrototypeOf(handleOf(probe)) as Handle;
      const run = nativeProto.run;
      let releasePreload!: () => void;
      const preloadGate = new Promise<void>((resolve) => {
         releasePreload = resolve;
      });
      let held = false;
      nativeProto.run = function (this: Handle, sql: string) {
         if (!held && sql.includes("SET GLOBAL TimeZone")) {
            held = true;
            return preloadGate.then(() => run.call(this, sql));
         }
         return run.call(this, sql);
      };
      try {
         const first = open(options);
         // The first registers its instance (the read a joiner used to bind
         // from) before it preloads it.
         await waitFor(() => activeDBOf(first) !== undefined);
         const instance = activeDBOf(first);
         // A second open of the same share key, started while the first is
         // still in its preload, now waits for that open instead of reaching
         // the instance mid-preload: its own open has not settled yet.
         const joiner = open(options);
         const joinerConnecting = (
            joiner as unknown as { connecting: Promise<void> }
         ).connecting;
         let joined = false;
         void joinerConnecting.then(() => {
            joined = true;
         });
         await settle();
         expect(joined).toBe(false);
         // Once the first finishes its preload, the joiner's open completes on
         // that same instance.
         releasePreload();
         await joinerConnecting;
         await (first as unknown as { connecting: Promise<void> }).connecting;
         expect(activeDBOf(joiner)).toBe(instance);
         expect(activeDBOf(first)).toBe(instance);
         expect((await joiner.runSQL("SELECT 1 AS n")).rows[0].n).toBe(1);
      } finally {
         nativeProto.run = run;
         releasePreload();
      }
   });
});

/** What the fixture's `serving` and `store` modes print: one `RESULT` line, in a child that must exit 0. */
async function fixtureResult<T>(...args: string[]): Promise<T> {
   // The child's files go under one directory removed here: Windows holds DuckDB's files past a close, and an abandoned instance holds them by design.
   const scratch = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "fatal-fixture-")),
   );
   const child = Bun.spawn(
      [
         process.execPath,
         path.join(
            import.meta.dir,
            "../../test_helpers/fatal_session_fixture.ts",
         ),
         ...args,
      ],
      {
         cwd: path.join(import.meta.dir, "../../.."),
         // A child ignores the settings an in-process override would make.
         env: {
            ...process.env,
            PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
            FATAL_FIXTURE_DIR: scratch,
         },
         stdout: "pipe",
         stderr: "pipe",
         // Below the suite's timeout, so a hung child fails with its stderr.
         timeout: 60_000,
      },
   );
   try {
      const [stdout, stderr, exitCode] = await Promise.all([
         new Response(child.stdout).text(),
         new Response(child.stderr).text(),
         child.exited,
      ]);
      // Exit 134 (SIGABRT) is DuckDB 1.5 destroying a handle that holds a transaction against an attached catalog on a dead instance.
      expect({
         exitCode,
         signal: child.signalCode,
         stderr: exitCode === 0 ? "" : stderr,
      }).toEqual({ exitCode: 0, signal: null, stderr: "" });
      const line = stdout.split("\n").find((l) => l.startsWith("RESULT "));
      return JSON.parse(line!.slice("RESULT ".length)) as T;
   } finally {
      child.kill();
      await child.exited.catch(() => {});
      try {
         fs.rmSync(scratch, { recursive: true, force: true });
      } catch {
         // Best effort: a handle the OS still holds (Windows) must not fail the case.
      }
   }
}

const INTERNAL = /^INTERNAL Error:/;

type ServingRound = {
   error: string | null;
   invalidated: boolean;
   rollback?: string;
   freshWrapper?: boolean;
   freshInvalidated?: boolean;
   refusedAt?: "lookup" | "query";
   rows?: number[];
   refusal?: string | null;
   abandoned: number;
   unrecoverable: "process" | "connection" | null;
};
type Serving = {
   rounds: ServingRound[];
   abandoned: number;
   unrecoverable: "process" | "connection" | null;
};

/** A trigger that no longer raises reads as null, which fails here with the reason rather than as a generic mismatch. */
const expectRaised = (error: string | null) =>
   expect(error ?? "the trigger did not raise").toMatch(INTERNAL);

describe("a real DuckDB invalidation, in a child process", () => {
   it("interrupts a sibling's long statement on a really invalidated plain instance, then closes it and reopens the file", async () => {
      const result = await fixtureResult<{
         error: string | null;
         siblingInvalidated: boolean;
         sibling: { outcome: string; cause: string | null };
         pausedNext: string;
         closed: string;
         handlesAtReopen: number | null;
         rows: number[] | string;
         abandoned: number;
         unrecoverable: "process" | "connection" | null;
      }>("sibling");
      expectRaised(result.error);
      expect(result).toMatchObject({
         siblingInvalidated: true,
         // Refused as retryable, its own error the interrupt, not a statement left running.
         sibling: {
            outcome: "DuckDBInstanceReplacingError",
            cause: "INTERRUPT Error",
         },
         // A third wrapper's paused stream is returned by the death, so the instance still closes, and its reader is refused rather than ended.
         pausedNext: "DuckDBInstanceReplacingError",
         closed: "closed",
         rows: [1, 2, 3],
         abandoned: 0,
         unrecoverable: null,
      });
      // The paused stream's native result is closed at the death, so no handle holds the file when the replacement opens it (Windows refuses a second open); null where /proc is not readable.
      if (result.handlesAtReopen !== null) {
         expect(result.handlesAtReopen).toBe(0);
      }
   });

   it("closes a really invalidated plain instance after streams were read short, then reopens its file with no handle still on it", async () => {
      const result = await fixtureResult<{
         error: string | null;
         cappedRows: number;
         closed: string;
         handlesAtReopen: number | null;
         rows: number[] | string;
         abandoned: number;
         unrecoverable: "process" | "connection" | null;
      }>("cut-stream");
      expectRaised(result.error);
      expect(result).toMatchObject({
         cappedRows: 3,
         closed: "closed",
         rows: [1, 2, 3],
         abandoned: 0,
         unrecoverable: null,
      });
      if (result.handlesAtReopen !== null) {
         expect(result.handlesAtReopen).toBe(0);
      }
   });

   it("returns a stream paused on an abandoned catalog instance, refusing its reader, and a full GC afterwards does not abort the process", async () => {
      const result = await fixtureResult<{
         error: string | null;
         invalidated: boolean;
         pausedNext: string;
         abandoned: number;
      }>("catalog-sibling");
      expectRaised(result.error);
      expect(result).toMatchObject({
         invalidated: true,
         pausedNext: "DuckDBInstanceReplacingError",
         abandoned: 1,
      });
   });

   it("holds an in-memory connection that attached a catalog down once its death passes the abandon cap: the next open of its config is refused, another catalog opens", async () => {
      const result = await fixtureResult<{
         rounds: {
            error: string | null;
            invalidated: boolean;
            abandoned: number;
            unrecoverable: string | null;
            heldDown: unknown[];
            buffer: number;
            rss: number;
            threads: number | null;
         }[];
         baseline: { rss: number; threads: number | null };
         refusal: string | null;
         rows: number[];
         abandoned: number;
         unrecoverable: string | null;
         heldDown: unknown[];
      }>("memlake");
      for (const round of result.rounds) {
         expectRaised(round.error);
         expect(round.invalidated).toBe(true);
      }
      expect(result.rounds.map((round) => round.abandoned)).toEqual([
         1, 2, 3, 4, 5,
      ]);
      // Past the cap only, and connection-scoped: the default probe stays up.
      expect(result.rounds.map((round) => round.unrecoverable)).toEqual([
         null,
         null,
         null,
         null,
         "connection",
      ]);
      // The list holds exactly the connection the fifth death held down, from that round on; the first four lost only their own instance.
      const held = [
         expect.objectContaining({
            owner: "environment",
            connection: "c",
            kind: "ducklake",
         }),
      ];
      expect(result.rounds.map((round) => round.heldDown)).toEqual([
         [],
         [],
         [],
         [],
         held,
      ]);
      expect(result.heldDown).toEqual(held);
      expect(result.refusal).toBe("DuckDBInstanceUnrecoverableError");
      expect(result.rows).toEqual([1, 2, 3]);
      expect(result.abandoned).toBe(5);

      // Each instance carried a loaded buffer pool when it died; an abandoned instance is never closed, so DuckDB never frees it.
      const mib = (bytes: number) => Math.round(bytes / 2 ** 20);
      // Recorded, never asserted: RSS and threads, which cannot tell an abandon from a close.
      console.info(
         JSON.stringify({
            baselineRssMiB: mib(result.baseline.rss),
            baselineThreads: result.baseline.threads,
            rounds: result.rounds.map((round) => ({
               abandoned: round.abandoned,
               rssMiB: mib(round.rss),
               threads: round.threads,
               bufferMiB: mib(round.buffer),
            })),
         }),
      );
      if (process.platform !== "linux") return;
      for (const round of result.rounds)
         expect(round.buffer).toBeGreaterThan(0);
   });

   async function recovered(args: string[]) {
      // Releasing the generation and exiting 0 is the abort check, made in fixtureResult.
      const { rounds, abandoned, unrecoverable } = await fixtureResult<Serving>(
         "serving",
         ...args,
      );
      const [round] = rounds;
      expectRaised(round.error);
      expect(round.invalidated).toBe(true);
      return { round, abandoned, unrecoverable };
   }

   // A plain file has no catalog to roll back, so the instance closes and the file reopens with its committed rows, without the uncommitted write.
   async function recoversInTransaction(rounds: number) {
      const args = ["duckdb", "txn", ...(rounds > 1 ? [String(rounds)] : [])];
      const result = await fixtureResult<Serving>("serving", ...args);
      expect(result.rounds).toHaveLength(rounds);
      for (const round of result.rounds) {
         expectRaised(round.error);
         expect(round.invalidated).toBe(true);
         // The ROLLBACK after the fatal error finds the wrapper closed by the death, and is refused as retryable.
         expect(round.rollback).toContain("temporarily unavailable");
         expect(round.freshWrapper).toBe(true);
         expect(round.refusal).toBeNull();
         expect(round.rows).toEqual([1, 2, 3]);
         expect(round.abandoned).toBe(0);
         expect(round.unrecoverable).toBeNull();
      }
      expect(result.abandoned).toBe(0);
      expect(result.unrecoverable).toBeNull();
   }

   // DuckDB never frees an instance that died in a statement on its catalog, so it is held for good, and with it the connection's file: the next lookup is refused.
   async function abandoned(args: string[]) {
      const { round, abandoned } = await recovered(args);
      expect(round.abandoned).toBe(1);
      expect(round.unrecoverable).toBe("connection");
      expect(round.refusedAt).toBe("lookup");
      expect(round.refusal).toBe("DuckDBInstanceUnrecoverableError");
      expect(abandoned).toBe(1);
      return round;
   }

   it("a real invalidation is recovered on the next lookup: duckdb", async () => {
      const { round, abandoned, unrecoverable } = await recovered(["duckdb"]);
      expect(round.freshWrapper).toBe(true);
      expect(round.freshInvalidated).toBe(false);
      expect(round.rows).toEqual([1, 2, 3]);
      expect(abandoned).toBe(0);
      expect(unrecoverable).toBeNull();
   });
   it("a real invalidation in a read of an attached catalog is abandoned, not reopened: lake", () =>
      abandoned(["lake"]));
   it("a real invalidation inside a transaction on a plain file is recovered: duckdb txn", () =>
      recoversInTransaction(1));
   it("a real invalidation inside a transaction on an attached catalog is abandoned, not aborted: lake txn", async () => {
      const round = await abandoned(["lake", "txn"]);
      // The ROLLBACK after the fatal error finds the wrapper closed by the death.
      expect(round.rollback).toContain("temporarily unavailable");
   });

   it("the same bad query five times recovers five times", async () => {
      const { rounds, abandoned, unrecoverable } = await fixtureResult<Serving>(
         "serving",
         "duckdb",
         "5",
      );
      expect(rounds).toHaveLength(5);
      for (const round of rounds) {
         expectRaised(round.error);
         expect(round.freshWrapper).toBe(true);
         expect(round.rows).toEqual([1, 2, 3]);
         expect(round.abandoned).toBe(0);
         expect(round.unrecoverable).toBeNull();
      }
      expect(abandoned).toBe(0);
      expect(unrecoverable).toBeNull();
   });

   it("the same bad transaction five times recovers five times: duckdb txn 5", () =>
      recoversInTransaction(5));

   it("each transaction death on an attached catalog holds its connection down: lake txn 5", async () => {
      const { rounds, abandoned, unrecoverable } = await fixtureResult<Serving>(
         "serving",
         "lake",
         "txn",
         "5",
      );
      expect(rounds.map((round) => round.abandoned)).toEqual([1, 2, 3, 4, 5]);
      expect(rounds.map((round) => round.unrecoverable)).toEqual([
         "connection",
         "connection",
         "connection",
         "connection",
         "connection",
      ]);
      expect(abandoned).toBe(5);
      expect(unrecoverable).toBe("connection");
   });

   it("a real store invalidation reopens publisher.db with its data", async () => {
      const result = await fixtureResult<{
         error: string | null;
         cause: string | null;
         rows: number[];
         rowsAfterWrite: number[];
         unrecoverable: "process" | "connection" | null;
      }>("store");
      expect(result.error ?? "the trigger did not raise").toContain(
         "INTERNAL Error:",
      );
      expectRaised(result.cause);
      expect(result.rows).toEqual([1, 2, 3]);
      expect(result.rowsAfterWrite).toEqual([1, 2, 3, 4]);
      expect(result.unrecoverable).toBeNull();
   });

   it("a real store invalidation inside a transaction reopens publisher.db without the uncommitted write", async () => {
      const result = await fixtureResult<{
         error: string | null;
         cause: string | null;
         rows: number[];
         rowsAfterWrite: number[];
         unrecoverable: "process" | "connection" | null;
      }>("store", "txn");
      // The transaction rejects with the fatal error, and its close of the dead instance neither aborts nor keeps the write.
      expect(result.error ?? "the trigger did not raise").toContain(
         "INTERNAL Error:",
      );
      expectRaised(result.cause);
      expect(result.rows).toEqual([1, 2, 3]);
      expect(result.rowsAfterWrite).toEqual([1, 2, 3, 4]);
      expect(result.unrecoverable).toBeNull();
   });

   // TODO(duckdb-2.0): duckdb#24311 is closed by #24312 (no release named); once released, trigger with pg_terminate_backend on the catalog connection mid-transaction instead.
   it("the trigger still raises an INTERNAL error", async () => {
      const { rounds } = await fixtureResult<Serving>("serving", "duckdb");
      expect(
         rounds[0].error ?? "the trigger did not raise",
         "A second read of a cached encrypted Parquet file no longer raises: DuckDB fixed duckdb#24311, so the child-process invalidation tests have no trigger left",
      ).toMatch(INTERNAL);
   });

   // Who keeps the 400 rests on telling the killer's error from the invalidation answer every later statement gets.
   it("DuckDB's own invalidation answer matches DUCKDB_INVALIDATED_ERROR, and the killer's error does not", async () => {
      const { error, after } = await fixtureResult<{
         error: string | null;
         after: string | null;
      }>("invalidated-text");
      expectRaised(error);
      expect(error).not.toMatch(DUCKDB_INVALIDATED_ERROR);
      expect(after ?? "the next statement succeeded").toMatch(
         DUCKDB_INVALIDATED_ERROR,
      );
   });

   it("DuckDB's invalidation answer is the same inside a transaction", async () => {
      const { error, after } = await fixtureResult<{
         error: string | null;
         after: string | null;
      }>("invalidated-text", "txn");
      expectRaised(error);
      expect(after ?? "the next statement succeeded").toMatch(
         DUCKDB_INVALIDATED_ERROR,
      );
   });

   // The probe rests on this: a fresh connection to an invalidated instance opens and answers the invalidated text, and neither it nor its disconnect takes the process down.
   for (const extra of [[], ["txn"]]) {
      it(`a fresh connection to a really invalidated instance answers the invalidated text and does not crash${extra.length ? " inside a transaction" : ""}`, async () => {
         const { error, connect, select, disconnect } = await fixtureResult<{
            error: string | null;
            connect: string | null;
            select: string | null;
            disconnect: string | null;
         }>("probe-connect", ...extra);
         expectRaised(error);
         expect(connect ?? select ?? "the fresh connection ran").toMatch(
            DUCKDB_INVALIDATED_ERROR,
         );
         expect(disconnect).toBeNull();
      });
   }

   it("a fatal error its instance survives is answered as itself, and the next query runs", async () => {
      const result = await fixtureResult<{
         error: string | null;
         invalidated: boolean;
         abandoned: number;
         unrecoverable: "process" | "connection" | null;
         next: number | string;
      }>("survives");
      expectRaised(result.error);
      expect(result.invalidated).toBe(false);
      expect(result.abandoned).toBe(0);
      expect(result.unrecoverable).toBeNull();
      expect(result.next).toBe(42);
   });
});

describe("a release under a running call", () => {
   beforeAll(() => installDuckDBHardClose());

   it("is counted as under way until the call returns and the instance closes", async () => {
      const a = open({ databasePath: path.join(dir, "held.duckdb") });
      await a.runSQL("SELECT 1");
      const shared = activeDBOf(a);
      const handle = handleOf(a);
      const run = handle.run.bind(handle);
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let entered!: () => void;
      const started = new Promise<void>((resolve) => (entered = resolve));
      handle.run = async (sql: string) => {
         entered();
         await gate;
         return run(sql);
      };
      const before = pendingDuckDBReleases();
      const call = a.runSQL("SELECT 2 AS n");
      await started;
      await a.close();
      hardCloseWhenIdle(a);
      // The call holds the instance open, so its close is still to come.
      expect(activeDBOf(a)).toBe(shared);
      expect(pendingDuckDBReleases()).toBe(before + 1);

      release();
      expect((await call).rows).toEqual([{ n: 2 }]);
      await settle();
      expect(activeDBOf(a)).toBeUndefined();
      expect(pendingDuckDBReleases()).toBe(before);
   });
});

describe("a deleted connection's file (retireDuckDBFile)", () => {
   it("refuses a connection of another scope reaching the file at once, not after the retired instance's wait", async () => {
      const file = path.join(dir, "retired-cross-scope.duckdb");
      const inScope = (root: string) =>
         withDuckDBIsolationScope(
            { owner: "environment", root, kind: "duckdb" },
            () => open({ databasePath: file }),
         );
      const deleted = inScope(dir);
      await deleted.runSQL("SELECT 1");
      await retireDuckDBFile(file, async () => {});

      setDuckDBLockedReopenWaitMsForTesting(3_000);
      try {
         const started = Date.now();
         const other = await inScope(path.join(dir, "elsewhere"))
            .runSQL("SELECT 1")
            .catch((error: unknown) => error);
         expect(other).toBeInstanceOf(DuckDBFileScopeConflictError);
         expect(Date.now() - started).toBeLessThan(2_000);
      } finally {
         setDuckDBLockedReopenWaitMsForTesting(undefined);
      }
   });

   it("refuses an open for what it is once the deleted file's move has failed repeatedly, and opens once it moves", async () => {
      const file = path.join(dir, "retired-unmovable.duckdb");
      let movable = false;
      await retireDuckDBFile(file, async () => {
         if (!movable) throw new Error("EPERM: operation not permitted");
      });
      const attempt = () =>
         withDuckDBIsolationScope(
            { owner: "environment", root: dir, kind: "duckdb" },
            () => open({ databasePath: file }),
         );
      const refusals: unknown[] = [];
      let last: DuckDBConnection | undefined;
      for (let i = 0; i < 3; i++) {
         last = attempt();
         refusals.push(
            await last.runSQL("SELECT 1").catch((error: unknown) => error),
         );
      }
      expect(refusals[0]).toBeInstanceOf(DuckDBInstanceReplacingError);
      expect(refusals[1]).toBeInstanceOf(DuckDBInstanceReplacingError);
      expect(refusals[2]).toBeInstanceOf(DuckDBInstanceUnrecoverableError);
      expect((refusals[2] as Error).message).toBe(
         DUCKDB_DELETED_FILE_UNMOVED_MESSAGE,
      );
      // Replaced on the next lookup, which tries the move again.
      expect(mustEvictDuckDBConnection(last!)).toBe(true);

      movable = true;
      const rows = await attempt().runSQL("SELECT 1 AS n");
      expect(rows.rows).toEqual([{ n: 1 }]);
   });

   it("retires nothing when the instance holding the file serves another connection", async () => {
      const file = path.join(dir, "retired-other-owner.duckdb");
      const other = () =>
         withDuckDBIsolationScope(
            { owner: "environment", root: dir, kind: "duckdb" },
            () => open({ databasePath: file, name: "other" }),
         );
      await other().runSQL("CREATE TABLE kept AS SELECT 7 AS v");
      let moved = false;
      const retired = await retireDuckDBFile(
         file,
         async () => {
            moved = true;
         },
         { root: dir, connection: "duck" },
      );
      expect(retired.ownedByAnother).toBe(true);

      setDuckDBLockedReopenWaitMsForTesting(100);
      try {
         // Another wrapper of the other connection still joins its instance.
         const rows = await other().runSQL("SELECT v FROM kept");
         expect(rows.rows).toEqual([{ v: 7 }]);
         expect(moved).toBe(false);
      } finally {
         setDuckDBLockedReopenWaitMsForTesting(undefined);
      }
   });

   it("is never joined again, even through a join that was in flight when it was retired", async () => {
      const file = path.join(dir, "retired-join.duckdb");
      const scoped = () =>
         withDuckDBIsolationScope(
            { owner: "environment", root: dir, kind: "duckdb" },
            () => open({ databasePath: file }),
         );
      const deleted = scoped();
      await deleted.runSQL("CREATE TABLE deleted_data AS SELECT 1 AS v");
      // Another generation's wrapper joins the open instance; its join
      // completes after the retirement and records the file again.
      const held = holdConnects(deleted);
      const joining = scoped().runSQL("SELECT 1");
      await retireDuckDBFile(file, async () => {});
      held.release();
      await joining;

      setDuckDBLockedReopenWaitMsForTesting(100);
      try {
         const recreated = await scoped()
            .runSQL("SELECT count(*) AS n FROM deleted_data")
            .catch((error: unknown) => error);
         expect(recreated).toBeInstanceOf(DuckDBInstanceReplacingError);
      } finally {
         setDuckDBLockedReopenWaitMsForTesting(undefined);
      }
   });
});
