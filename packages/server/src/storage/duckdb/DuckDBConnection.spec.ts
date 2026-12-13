// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

// Direct unit tests for the storage-layer DuckDBConnection -- the embedded
// metadata DAO (publisher.db) that was migrated from the legacy `duckdb`
// callback binding to `@duckdb/node-api` (the "neo" promise API). The
// repositories depend on this class's public surface, so these assert it
// behaves identically across the migration: lifecycle, parameterized CRUD with
// `?` placeholders, row-shape parity, and error wrapping.

import { DuckDBInstance } from "@duckdb/node-api";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { existsSync, statSync } from "fs";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { DuckDBInstanceUnrecoverableError } from "../../errors";
import { isStoreUnrecoverable, resetLivenessForTests } from "../../liveness";
import { logger } from "../../logger";
import {
   DuckDBConnection,
   StoreCloseIncompleteError,
} from "./DuckDBConnection";

describe("DuckDBConnection (storage DAO over @duckdb/node-api)", () => {
   let dbDir: string;
   let conn: DuckDBConnection;

   beforeEach(async () => {
      // Unique dir per test so file handles never collide across tests
      // (Windows runners are sensitive to reopening the same DuckDB file).
      dbDir = await fs.mkdtemp(path.join(os.tmpdir(), "duckdb-conn-"));
      conn = new DuckDBConnection(path.join(dbDir, "test.db"));
      await conn.initialize();
   });

   afterEach(async () => {
      try {
         await conn.close();
      } catch {
         // already closed / never opened
      }
      await fs.rm(dbDir, { recursive: true, force: true });
   });

   describe("lifecycle", () => {
      it("initializes and reports a usable connection", async () => {
         const rows = await conn.all<{ answer: number }>("SELECT 42 AS answer");
         expect(rows[0].answer).toBe(42);
      });

      it("isInitialized is false before the schema exists", async () => {
         // Fresh DB with no `environments` table yet.
         expect(await conn.isInitialized()).toBe(false);
      });

      it("isInitialized becomes true once the environments table exists", async () => {
         await conn.run("CREATE TABLE environments (id VARCHAR PRIMARY KEY)");
         expect(await conn.isInitialized()).toBe(true);
      });

      it("a failed opening check closes the connection as well as the instance", async () => {
         const closed = { connection: 0, instance: 0 };
         const create = spyOn(DuckDBInstance, "create").mockResolvedValueOnce({
            connect: async () => ({
               run: async () => {
                  throw new Error("check failed");
               },
               closeSync: () => closed.connection++,
            }),
            closeSync: () => closed.instance++,
         } as never);
         try {
            const failing = new DuckDBConnection(path.join(dbDir, "check.db"));
            await expect(failing.initialize()).rejects.toThrow("check failed");
            expect(closed).toEqual({ connection: 1, instance: 1 });
         } finally {
            create.mockRestore();
         }
      });

      it("close() is idempotent and a second close does not throw", async () => {
         await conn.close();
         await expect(conn.close()).resolves.toBeUndefined();
      });

      it("close() checkpoints with an async statement first, so its blocking native close has no write-ahead log left to apply", async () => {
         // Shutdown bounds the close with a timer, which cannot fire while a
         // synchronous native close blocks the thread: the checkpoint, the slow
         // part, has to run while the timer can still fire.
         await conn.run("CREATE TABLE written AS SELECT 42 AS answer");
         const wal = path.join(dbDir, "test.db.wal");
         const walBytes = () => (existsSync(wal) ? statSync(wal).size : 0);
         expect(walBytes()).toBeGreaterThan(0);
         const native = (
            conn as unknown as { connection: { closeSync(): void } }
         ).connection;
         const closeSync = native.closeSync.bind(native);
         let walAtNativeClose = -1;
         native.closeSync = () => {
            walAtNativeClose = walBytes();
            closeSync();
         };
         await conn.close();
         expect(walAtNativeClose).toBe(0);
      });

      it("close() rejects when its checkpoint fails, after closing the handle anyway", async () => {
         await conn.run("CREATE TABLE written AS SELECT 42 AS answer");
         const native = (
            conn as unknown as {
               connection: { run(sql: string): Promise<unknown> };
            }
         ).connection;
         const run = native.run.bind(native);
         native.run = (sql: string) =>
            sql === "CHECKPOINT"
               ? Promise.reject(new Error("checkpoint failed"))
               : run(sql);

         const closing = conn.close();

         await expect(closing).rejects.toBeInstanceOf(
            StoreCloseIncompleteError,
         );
         await expect(closing).rejects.toThrow("the checkpoint failed");
         // The handle is gone either way: a second close has nothing left to do.
         expect(
            (conn as unknown as { connection: unknown }).connection,
         ).toBeNull();
         await expect(conn.close()).resolves.toBeUndefined();
      });

      it("close() rejects for a store a fatal error retired and nothing reopened", async () => {
         // replaceIfInvalidated's state when its reopen failed: the dead
         // instance closed without a checkpoint, a reopen still pending.
         const internals = conn as unknown as {
            connection: { closeSync(): void } | null;
            instance: { closeSync(): void } | null;
            reopenPending: boolean;
         };
         internals.connection?.closeSync();
         internals.instance?.closeSync();
         internals.connection = null;
         internals.instance = null;
         internals.reopenPending = true;

         await expect(conn.close()).rejects.toThrow(
            "a fatal error retired the store and it was never reopened",
         );
      });

      it("close() waits for the statement in flight, which still answers", async () => {
         // A close under a running statement used to free the handle that
         // statement was using: the statement never settled on macOS, and
         // the process crashed on the CI runners.
         const inFlight = conn.all<{ n: bigint | number }>(
            "SELECT count(*) AS n FROM range(30000000) t(x) WHERE x % 7 = 3",
         );
         await new Promise((resolve) => setTimeout(resolve, 10));
         await conn.close();
         const rows = await inFlight;
         expect(Number(rows[0].n)).toBe(4285714);
      }, 20000);

      it("a statement issued while close() waits is refused, not run on the closed handle", async () => {
         const inFlight = conn.all("SELECT count(*) FROM range(30000000)");
         await new Promise((resolve) => setTimeout(resolve, 10));
         const closing = conn.close();
         const late = conn.all("SELECT 1 AS one");
         await closing;
         await inFlight;
         await expect(late).rejects.toThrow("Database not initialized");
         await expect(
            conn.transaction((tx) => tx.run("SELECT 1")),
         ).rejects.toThrow("Database not initialized");
      }, 20000);
   });

   describe("run / all / get with ? placeholders", () => {
      beforeEach(async () => {
         await conn.run(`
            CREATE TABLE t (
               id VARCHAR PRIMARY KEY,
               name VARCHAR,
               flag BOOLEAN,
               metadata JSON,
               created_at TIMESTAMP
            )
         `);
      });

      it("binds positional ? parameters on INSERT and reads them back", async () => {
         const now = new Date().toISOString();
         await conn.run(
            "INSERT INTO t (id, name, flag, metadata, created_at) VALUES (?, ?, ?, ?, ?)",
            ["a", "alpha", true, JSON.stringify({ k: 1 }), now],
         );

         const row = await conn.get<{
            id: string;
            name: string;
            flag: boolean;
            metadata: string;
            created_at: unknown;
         }>("SELECT * FROM t WHERE id = ?", ["a"]);

         expect(row).not.toBeNull();
         expect(row!.id).toBe("a");
         expect(row!.name).toBe("alpha");
         // BOOLEAN round-trips as a JS boolean.
         expect(row!.flag).toBe(true);
         // JSON is stored/returned as a string the repositories JSON.parse().
         expect(typeof row!.metadata).toBe("string");
         expect(JSON.parse(row!.metadata)).toEqual({ k: 1 });
         // TIMESTAMP is consumable by `new Date(...)` (repositories do exactly this).
         expect(new Date(row!.created_at as string).toISOString()).toBe(now);
      });

      it("all() returns every matching row", async () => {
         await conn.run("INSERT INTO t (id, name) VALUES (?, ?)", ["a", "x"]);
         await conn.run("INSERT INTO t (id, name) VALUES (?, ?)", ["b", "y"]);

         const rows = await conn.all<{ id: string }>(
            "SELECT id FROM t ORDER BY id",
         );
         expect(rows.map((r) => r.id)).toEqual(["a", "b"]);
      });

      it("get() returns null when no row matches", async () => {
         const row = await conn.get("SELECT * FROM t WHERE id = ?", [
            "missing",
         ]);
         expect(row).toBeNull();
      });

      it("all() returns an empty array when no row matches", async () => {
         const rows = await conn.all("SELECT * FROM t WHERE id = ?", ["nope"]);
         expect(rows).toEqual([]);
      });

      it("supports statements with no parameters", async () => {
         await conn.run("INSERT INTO t (id) VALUES ('solo')");
         const rows = await conn.all<{ n: number | bigint }>(
            "SELECT count(*) AS n FROM t",
         );
         expect(Number(rows[0].n)).toBe(1);
      });

      it("UPDATE and DELETE bind ? parameters", async () => {
         await conn.run("INSERT INTO t (id, name) VALUES (?, ?)", ["a", "old"]);
         await conn.run("UPDATE t SET name = ? WHERE id = ?", ["new", "a"]);
         expect(
            (await conn.get<{ name: string }>(
               "SELECT name FROM t WHERE id = ?",
               ["a"],
            ))!.name,
         ).toBe("new");

         await conn.run("DELETE FROM t WHERE id = ?", ["a"]);
         expect(
            await conn.get("SELECT * FROM t WHERE id = ?", ["a"]),
         ).toBeNull();
      });
   });

   describe("error handling", () => {
      it("run() wraps a failing query with the query text", async () => {
         await expect(
            conn.run("INSERT INTO does_not_exist VALUES (1)"),
         ).rejects.toThrow(/Query execution failed[\s\S]*does_not_exist/);
      });

      it("all() wraps a failing query with the query text", async () => {
         await expect(conn.all("SELECT * FROM does_not_exist")).rejects.toThrow(
            /Query execution failed[\s\S]*does_not_exist/,
         );
      });

      it("run() throws when the connection is not initialized", async () => {
         const fresh = new DuckDBConnection(path.join(dbDir, "uninit.db"));
         await expect(fresh.run("SELECT 1")).rejects.toThrow(/not initialized/);
      });
   });

   describe("durability", () => {
      it("persists data to the file across reopen", async () => {
         const dbPath = path.join(dbDir, "persist.db");
         const first = new DuckDBConnection(dbPath);
         await first.initialize();
         await first.run("CREATE TABLE k (v VARCHAR)");
         await first.run("INSERT INTO k VALUES (?)", ["kept"]);
         await first.close();

         const second = new DuckDBConnection(dbPath);
         await second.initialize();
         const rows = await second.all<{ v: string }>("SELECT v FROM k");
         await second.close();
         expect(rows.map((r) => r.v)).toEqual(["kept"]);
      });
   });

   describe("a fatal DuckDB error", () => {
      type Native = {
         run: (...args: unknown[]) => Promise<unknown>;
         runAndReadAll: (...args: unknown[]) => Promise<unknown>;
      };
      const internals = () =>
         conn as unknown as {
            instance: unknown;
            connection: Native;
            unrecoverable: boolean;
         };
      const fatal = () => new Error("INTERNAL Error: simulated invalidation");

      beforeEach(async () => {
         await conn.run("CREATE TABLE k (v VARCHAR)");
         await conn.run("INSERT INTO k VALUES ('committed')");
      });

      it("keeps its message, adds its cause, and the next call runs on a fresh instance with the data", async () => {
         const before = internals().instance;
         const native = fatal();
         spyOn(internals().connection, "runAndReadAll").mockRejectedValueOnce(
            native,
         );

         const failed = await conn.all("SELECT v FROM k").catch((e) => e);
         expect(failed.message).toBe(
            `Query execution failed: ${native.message}\nQuery: SELECT v FROM k`,
         );
         expect(failed.cause).toBe(native);

         expect(internals().instance).not.toBe(before);
         const rows = await conn.all<{ v: string }>("SELECT v FROM k");
         expect(rows.map((r) => r.v)).toEqual(["committed"]);
      });

      it("leaves a non-fatal error without a cause and keeps the instance", async () => {
         const before = internals().instance;
         const failed = await conn.run("SELECT * FROM missing").catch((e) => e);
         expect(failed.cause).toBeUndefined();
         expect(internals().instance).toBe(before);
      });

      it("a queued call during the failure runs on the fresh instance", async () => {
         const before = internals().instance;
         spyOn(internals().connection, "run").mockRejectedValueOnce(fatal());

         const failing = conn.run("INSERT INTO k VALUES ('lost')");
         const queued = conn.all<{ v: string }>("SELECT v FROM k");
         await expect(failing).rejects.toThrow("INTERNAL Error");
         expect((await queued).map((r) => r.v)).toEqual(["committed"]);
         expect(internals().instance).not.toBe(before);
      });

      it("two failed reopens mark liveness", async () => {
         resetLivenessForTests();
         const create = spyOn(DuckDBInstance, "create");
         try {
            create.mockRejectedValue(new Error("cannot open"));
            spyOn(internals().connection, "run").mockRejectedValueOnce(fatal());

            await expect(conn.run("SELECT 1")).rejects.toThrow("INTERNAL");
            expect(isStoreUnrecoverable()).toBe(false);
            await expect(conn.all("SELECT 1")).rejects.toBeInstanceOf(
               DuckDBInstanceUnrecoverableError,
            );
            expect(isStoreUnrecoverable()).toBe(true);
            expect(create).toHaveBeenCalledTimes(2);
         } finally {
            create.mockRestore();
            resetLivenessForTests();
         }
      });

      it("a failed close of the dead instance marks liveness and never reopens the file", async () => {
         resetLivenessForTests();
         const create = spyOn(DuckDBInstance, "create");
         const native = internals().connection as unknown as {
            closeSync(): void;
         };
         const close = spyOn(native, "closeSync").mockImplementation(() => {
            throw new Error("close failed");
         });
         try {
            spyOn(internals().connection, "run").mockRejectedValueOnce(fatal());

            await expect(conn.run("SELECT 1")).rejects.toThrow("INTERNAL");
            expect(isStoreUnrecoverable()).toBe(true);
            expect(create).not.toHaveBeenCalled();
         } finally {
            close.mockRestore();
            create.mockRestore();
            resetLivenessForTests();
         }
      });

      it("once the store has marked itself unrecoverable, a statement answers the 503 refusal and runs nothing", async () => {
         resetLivenessForTests();
         const native = internals().connection as unknown as {
            closeSync(): void;
         };
         const close = spyOn(native, "closeSync").mockImplementation(() => {
            throw new Error("close failed");
         });
         const run = spyOn(internals().connection, "run");
         const read = spyOn(internals().connection, "runAndReadAll");
         try {
            run.mockRejectedValueOnce(fatal());
            await expect(conn.run("SELECT 1")).rejects.toThrow("INTERNAL");
            expect(isStoreUnrecoverable()).toBe(true);

            const ran = run.mock.calls.length;
            await expect(conn.run("SELECT 2")).rejects.toBeInstanceOf(
               DuckDBInstanceUnrecoverableError,
            );
            await expect(conn.all("SELECT 3")).rejects.toBeInstanceOf(
               DuckDBInstanceUnrecoverableError,
            );
            await expect(
               conn.transaction(async (tx) => tx.run("SELECT 4")),
            ).rejects.toBeInstanceOf(DuckDBInstanceUnrecoverableError);
            expect(run.mock.calls.length).toBe(ran);
            expect(read).not.toHaveBeenCalled();
         } finally {
            close.mockRestore();
            resetLivenessForTests();
         }
      });

      it("a replacement whose cleanup throws gives up and never schedules a reopen", async () => {
         resetLivenessForTests();
         const create = spyOn(DuckDBInstance, "create");
         try {
            // A half-opened instance whose own close fails: its native state is unknown.
            create.mockResolvedValueOnce({
               connect: () => Promise.reject(new Error("cannot connect")),
               closeSync: () => {
                  throw new Error("close failed");
               },
            } as unknown as DuckDBInstance);
            spyOn(internals().connection, "run").mockRejectedValueOnce(fatal());

            await expect(conn.run("SELECT 1")).rejects.toThrow("INTERNAL");
            expect(isStoreUnrecoverable()).toBe(true);
            expect(internals().unrecoverable).toBe(true);
            await expect(conn.all("SELECT 2")).rejects.toBeInstanceOf(
               DuckDBInstanceUnrecoverableError,
            );
            expect(create).toHaveBeenCalledTimes(1);
         } finally {
            create.mockRestore();
            resetLivenessForTests();
         }
      });

      it("a failed reopen is retried by the next call, which then succeeds", async () => {
         const create = spyOn(DuckDBInstance, "create");
         try {
            create.mockRejectedValueOnce(new Error("cannot open"));
            spyOn(internals().connection, "run").mockRejectedValueOnce(fatal());

            await expect(conn.run("SELECT 1")).rejects.toThrow("INTERNAL");
            const rows = await conn.all<{ v: string }>("SELECT v FROM k");
            expect(rows.map((r) => r.v)).toEqual(["committed"]);
            expect(create).toHaveBeenCalledTimes(2);
            expect(isStoreUnrecoverable()).toBe(false);
         } finally {
            create.mockRestore();
         }
      });

      it("inside transaction() rolls back what it can and the next call sees only committed data", async () => {
         const before = internals().instance;
         const native = internals().connection;
         const run = native.run.bind(native);
         spyOn(native, "run").mockImplementation((query, ...rest) =>
            /^ROLLBACK/.test(String(query))
               ? Promise.reject(new Error("FATAL Error: rollback refused"))
               : run(query, ...rest),
         );
         spyOn(native, "runAndReadAll").mockRejectedValueOnce(fatal());

         const failed = await conn
            .transaction(async (tx) => {
               await tx.run("INSERT INTO k VALUES ('uncommitted')");
               return tx.all("SELECT v FROM k");
            })
            .catch((e) => e);
         expect(failed.message).toContain("INTERNAL Error");
         expect(internals().instance).not.toBe(before);

         const rows = await conn.all<{ v: string }>("SELECT v FROM k");
         expect(rows.map((r) => r.v)).toEqual(["committed"]);
      });

      it("inside transaction() logs the first fatal type, not the rollback's", async () => {
         const native = internals().connection;
         const run = native.run.bind(native);
         spyOn(native, "run").mockImplementation((query, ...rest) =>
            /^ROLLBACK/.test(String(query))
               ? Promise.reject(new Error("FATAL Error: rollback refused"))
               : run(query, ...rest),
         );
         spyOn(native, "runAndReadAll").mockRejectedValueOnce(fatal());
         const error = spyOn(logger, "error").mockImplementation(() => logger);
         try {
            await conn
               .transaction(async (tx) => tx.all("SELECT v FROM k"))
               .catch(() => {});
            await conn.all("SELECT v FROM k");

            const logged = (error.mock.calls as unknown[][]).find(
               ([, fields]) =>
                  (fields as { code?: string })?.code ===
                  "duckdb_store_invalidated",
            )?.[1] as { fatalType: string };
            expect(logged.fatalType).toBe("INTERNAL");
         } finally {
            error.mockRestore();
         }
      });
   });
});
