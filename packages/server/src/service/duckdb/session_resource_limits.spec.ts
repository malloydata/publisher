// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The resource bound that keeps N DuckDB instances in one process from each
// claiming most of the container. Asserted on the SQL actually issued, against a
// recording stub, so an unset value proving to be a no-op is a real assertion
// rather than an absence of one.
import { afterEach, describe, expect, it } from "bun:test";
import { chmodSync, existsSync, mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   applyExtensionSessionSettings,
   applySessionResourceLimits,
} from "./duckdb_session_setup";
import {
   applyLoadSessionSettings,
   createIsolatedBuildSession,
} from "../materialization/run/materialization_build_session";
import { DuckDBConnection as MetadataStoreConnection } from "../../storage/duckdb/DuckDBConnection";
import { assertDuckDBResourceConfig, duckDBByteSize } from "../../config";
import { installSettings } from "../../test_helpers/settings_env";

let restoreSettings: (() => void) | undefined;

/** Make `env` the only variables the settings were loaded from. */
function installEnv(env: Record<string, string>): void {
   restoreSettings?.();
   restoreSettings = installSettings({ env }).restore;
}

afterEach(() => {
   restoreSettings?.();
   restoreSettings = undefined;
});

function recorder(): { conn: DuckDBConnection; sql: string[] } {
   const sql: string[] = [];
   const conn = {
      runSQL: async (q: string) => {
         sql.push(q);
         return { rows: [], totalRows: 0 };
      },
   } as unknown as DuckDBConnection;
   return { conn, sql };
}

describe("duckDBByteSize", () => {
   it.each([
      ["1.5GB", 1.5e9],
      ["1GiB", 2 ** 30],
      ["512 MB", 512e6],
      ["512mib", 512 * 2 ** 20],
      ["100B", 100],
      ["2TB", 2e12],
   ])("reads %s as DuckDB does", (size, bytes) => {
      expect(duckDBByteSize(size)).toBe(bytes);
   });

   it("refuses what DuckDB would not take as a size", () => {
      for (const bad of ["", "off", "1", "0GB", "GB", "1.5 XB"]) {
         expect(() => duckDBByteSize(bad)).toThrow(/Not a DuckDB size/);
      }
   });
});

describe("applyLoadSessionSettings", () => {
   const settingsFor = async (memoryLimit?: string): Promise<string[]> => {
      installEnv(
         memoryLimit === undefined
            ? {}
            : { PUBLISHER_DUCKDB_MEMORY_LIMIT: memoryLimit },
      );
      const { conn, sql } = recorder();
      await applyLoadSessionSettings(conn);
      // The open that keys the instance's lane comes first.
      expect(sql[0]).toBe("SELECT 1");
      return sql.slice(1);
   };

   it("caps a load at 1.5GB of memory and 6GiB of spill when the operator set no limit", async () => {
      expect(await settingsFor()).toEqual([
         "SET memory_limit='1.5GB'",
         "SET max_temp_directory_size='6GiB'",
         "SET preserve_insertion_order=false",
         "SET enable_http_metadata_cache=true",
      ]);
   });

   it("takes the operator's memory limit when it is the smaller", async () => {
      expect((await settingsFor("512MB"))[0]).toBe("SET memory_limit='512MB'");
      expect((await settingsFor("1GiB"))[0]).toBe("SET memory_limit='1GiB'");
   });

   it("keeps its own cap when the operator's limit is larger, equal, or off", async () => {
      for (const limit of ["4GB", "1500MB", "off"]) {
         expect((await settingsFor(limit))[0]).toBe("SET memory_limit='1.5GB'");
      }
   });

   it("leaves the spill cap at its default when the general limit is set", async () => {
      expect((await settingsFor("512MB"))[1]).toBe(
         "SET max_temp_directory_size='6GiB'",
      );
   });

   it("takes the admin caps; a memory cap above the general limit is held to it", async () => {
      installEnv({
         PUBLISHER_ADMIN_MEMORY_LIMIT: "3GB",
         PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE: "20GB",
         PUBLISHER_DUCKDB_MEMORY_LIMIT: "2GB",
      });
      const { conn, sql } = recorder();
      await applyLoadSessionSettings(conn);
      expect(sql.slice(1, 3)).toEqual([
         "SET memory_limit='2GB'",
         "SET max_temp_directory_size='20GB'",
      ]);
   });
});

describe("applySessionResourceLimits", () => {
   /** What the funnel issues on every session (`duckdb.bulkDeallocationFlushThreshold`, 64MB by default). */
   const FLUSH = "SET allocator_bulk_deallocation_flush_threshold = '64MB'";

   it("derives a memory limit from the ceiling when none is configured", async () => {
      // Half of 8 GiB split across the default 8 instances.
      installEnv({ PUBLISHER_MEMORY_MAX_BYTES: String(8 * 2 ** 30) });
      const { conn, sql } = recorder();
      await applySessionResourceLimits(conn);
      expect(sql).toEqual(["SET memory_limit = '512MiB'", FLUSH]);
   });

   it("sets a flat memory limit verbatim", async () => {
      installEnv({ PUBLISHER_DUCKDB_MEMORY_LIMIT: "1GB" });
      const { conn, sql } = recorder();
      await applySessionResourceLimits(conn);
      expect(sql).toEqual(["SET memory_limit = '1GB'", FLUSH]);
   });

   it("treats `off` as unset, so a large single-session host can opt out", async () => {
      installEnv({ PUBLISHER_DUCKDB_MEMORY_LIMIT: "off" });
      const { conn, sql } = recorder();
      await applySessionResourceLimits(conn);
      expect(sql).toEqual([FLUSH]);
   });

   it("sets the configured temp directory", async () => {
      installEnv({
         PUBLISHER_DUCKDB_MEMORY_LIMIT: "off",
         PUBLISHER_DUCKDB_TEMP_DIRECTORY: "/var/spill",
      });
      const { conn, sql } = recorder();
      await applySessionResourceLimits(conn);
      expect(sql).toEqual(["SET temp_directory = '/var/spill'", FLUSH]);
   });

   it("prefers a session-owned directory over the configured default", async () => {
      // A build session's disposable workDir: unique per build, removed with it.
      installEnv({
         PUBLISHER_DUCKDB_MEMORY_LIMIT: "off",
         PUBLISHER_DUCKDB_TEMP_DIRECTORY: "/var/spill",
      });
      const { conn, sql } = recorder();
      await applySessionResourceLimits(conn, { tempDirectory: "/tmp/build-1" });
      expect(sql).toEqual(["SET temp_directory = '/tmp/build-1'", FLUSH]);
   });

   it("sets temp_directory BEFORE memory_limit", async () => {
      // Order matters: a limit low enough to force spill must never be in effect
      // while temp_directory still points at DuckDB's default.
      installEnv({
         PUBLISHER_DUCKDB_MEMORY_LIMIT: "512MB",
         PUBLISHER_DUCKDB_TEMP_DIRECTORY: "/var/spill",
      });
      const { conn, sql } = recorder();
      await applySessionResourceLimits(conn);
      expect(sql).toEqual([
         "SET temp_directory = '/var/spill'",
         "SET memory_limit = '512MB'",
         FLUSH,
      ]);
   });

   it("lets a session-owned directory re-point one already set from the default", async () => {
      // The order these are reached in is not visible from inside: a destination
      // attach carries a build session through the extension funnel, which knows
      // nothing of the build's own directory. Latching the first value silently
      // cost the build its directory on the destination type that reaches
      // production, so spill went to the shared path, outlived `dispose`, and
      // could collide between concurrent builds.
      installEnv({
         PUBLISHER_DUCKDB_MEMORY_LIMIT: "512MB",
         PUBLISHER_DUCKDB_TEMP_DIRECTORY: "/var/spill",
      });
      const { conn, sql } = recorder();
      await applySessionResourceLimits(conn); // the funnel
      await applySessionResourceLimits(conn, { tempDirectory: "/tmp/build-1" });
      expect(sql).toEqual([
         "SET temp_directory = '/var/spill'",
         "SET memory_limit = '512MB'",
         FLUSH,
         "SET temp_directory = '/tmp/build-1'",
      ]);
   });

   it("does not re-issue when the session-owned directory is already in effect", async () => {
      installEnv({
         PUBLISHER_DUCKDB_MEMORY_LIMIT: "off",
         PUBLISHER_DUCKDB_TEMP_DIRECTORY: "/var/spill",
      });
      const { conn, sql } = recorder();
      await applySessionResourceLimits(conn, { tempDirectory: "/tmp/build-1" });
      await applySessionResourceLimits(conn, { tempDirectory: "/tmp/build-1" });
      await applySessionResourceLimits(conn);
      expect(sql).toEqual(["SET temp_directory = '/tmp/build-1'", FLUSH]);
   });

   it("applies once per connection even when the funnel is reached twice", async () => {
      installEnv({ PUBLISHER_DUCKDB_MEMORY_LIMIT: "1GB" });
      const { conn, sql } = recorder();
      await applySessionResourceLimits(conn);
      await applySessionResourceLimits(conn);
      expect(sql).toEqual(["SET memory_limit = '1GB'", FLUSH]);
   });

   it("escapes a quote in a configured value rather than breaking the statement", async () => {
      installEnv({
         PUBLISHER_DUCKDB_MEMORY_LIMIT: "off",
         PUBLISHER_DUCKDB_TEMP_DIRECTORY: "/var/it's",
      });
      const { conn, sql } = recorder();
      await applySessionResourceLimits(conn);
      expect(sql).toEqual(["SET temp_directory = '/var/it''s'", FLUSH]);
   });

   it("propagates a rejected value instead of opening an unbounded session", async () => {
      installEnv({ PUBLISHER_DUCKDB_MEMORY_LIMIT: "not-a-size" });
      const conn = {
         runSQL: async () => {
            throw new Error("Parser Error: unrecognized memory size");
         },
      } as unknown as DuckDBConnection;
      await expect(applySessionResourceLimits(conn)).rejects.toThrow(
         /unrecognized memory size/,
      );
   });

   it("opens a session that refuses the flush threshold, with its memory limit", async () => {
      // The threshold bounds nothing DuckDB enforces, so a refusal is not worth
      // the session; the memory limit, which is a bound, still goes out.
      installEnv({ PUBLISHER_DUCKDB_MEMORY_LIMIT: "1GB" });
      const sql: string[] = [];
      const conn = {
         runSQL: async (q: string) => {
            if (q.includes("allocator_bulk_deallocation_flush_threshold")) {
               throw new Error("Catalog Error: unrecognized configuration");
            }
            sql.push(q);
            return { rows: [], totalRows: 0 };
         },
      } as unknown as DuckDBConnection;
      await applySessionResourceLimits(conn);
      expect(sql).toEqual(["SET memory_limit = '1GB'"]);
   });

   it("takes effect on a REAL build session, read back from DuckDB", async () => {
      // Against a real instance, not a stub. Every other case here asserts the
      // SQL a stub was handed, which cannot tell whether the statements reached
      // an engine or whether DuckDB accepted them — and it is what let an
      // ordering bug ship with nine green tests. `488.2 MiB` rather than `512MB`
      // is DuckDB reporting its own rounding, which is itself the evidence the
      // value was parsed rather than merely issued.
      installEnv({ PUBLISHER_DUCKDB_MEMORY_LIMIT: "512MB" });
      const { session, dispose, workDir } =
         createIsolatedBuildSession("limits_test");
      try {
         await applySessionResourceLimits(session, { tempDirectory: workDir });
         const settings = await session.runSQL(
            "SELECT current_setting('memory_limit') AS m, " +
               "current_setting('temp_directory') AS t, " +
               "current_setting('allocator_bulk_deallocation_flush_threshold') AS f",
         );
         const row = (
            settings as unknown as {
               rows: { m: string; t: string; f: string }[];
            }
         ).rows[0];
         expect(row.m).toBe("488.2 MiB");
         expect(row.t).toBe(workDir);
         // 64MB, as DuckDB reports it; its own default is 512.0 MiB.
         expect(row.f).toBe("61.0 MiB");
      } finally {
         await dispose();
      }
   }, 30_000);

   it("takes an operator's flush threshold on a REAL build session", async () => {
      // On Linux, memory DuckDB frees goes back to its allocator, not the system;
      // a one-thread session has no worker threads to return it, so this
      // threshold is what does. Read back, so a value DuckDB ignored fails here.
      installEnv({
         PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD: "256MiB",
      });
      const { session, dispose, workDir } =
         createIsolatedBuildSession("flush_test");
      try {
         await applySessionResourceLimits(session, { tempDirectory: workDir });
         const r = await session.runSQL(
            "SELECT current_setting('allocator_bulk_deallocation_flush_threshold') AS f",
         );
         expect((r as unknown as { rows: { f: string }[] }).rows[0].f).toBe(
            "256.0 MiB",
         );
      } finally {
         await dispose();
      }
   }, 30_000);

   // WIRING. Everything above proves the applier behaves; these prove it is
   // actually reached. Deleting a call site left the whole suite green, so the
   // "every session is bounded" claim rested on reading the code.

   it("is reached through the extension-settings funnel", async () => {
      // The funnel is what covers the serve/package/attach paths — the limits sit
      // ahead of its autoinstall early-return precisely so they do not inherit
      // its conditions, and nothing held that.
      installEnv({ PUBLISHER_DUCKDB_MEMORY_LIMIT: "512MB" });
      const conn = new DuckDBConnection("funnel_wiring", ":memory:");
      try {
         await applyExtensionSessionSettings(conn);
         const r = await conn.runSQL(
            "SELECT current_setting('memory_limit') AS m",
         );
         expect((r as unknown as { rows: { m: string }[] }).rows[0].m).toBe(
            "488.2 MiB",
         );
      } finally {
         await conn.close();
      }
   }, 30_000);

   it("is reached by the metadata store, which is a different DuckDB class", async () => {
      // `publisher.db` is not Malloy's connection, so the funnel never sees it and
      // it takes its bound as instance config. It is also held open for the whole
      // server lifetime, which makes it one of the budgets that has to fit.
      installEnv({ PUBLISHER_DUCKDB_MEMORY_LIMIT: "512MB" });
      const store = new MetadataStoreConnection(":memory:");
      try {
         await store.initialize();
         const rows = await store.all<{ m: string; f: string }>(
            "SELECT current_setting('memory_limit') AS m, " +
               "current_setting('allocator_bulk_deallocation_flush_threshold') AS f",
         );
         expect(rows[0].m).toBe("488.2 MiB");
         // The flush threshold too, as an instance option: 64MB as DuckDB reports it.
         expect(rows[0].f).toBe("61.0 MiB");
      } finally {
         await store.close();
      }
   }, 30_000);

   describe("assertDuckDBResourceConfig", () => {
      it("rejects trailing garbage that DuckDB would reject later", () => {
         installEnv({ PUBLISHER_DUCKDB_MEMORY_LIMIT: "1GBB" });
         expect(() => assertDuckDBResourceConfig()).toThrow(
            /PUBLISHER_DUCKDB_MEMORY_LIMIT/,
         );
      });

      it("rejects a bare byte count, which DuckDB has no unit for", () => {
         installEnv({ PUBLISHER_DUCKDB_MEMORY_LIMIT: "1073741824" });
         expect(() => assertDuckDBResourceConfig()).toThrow(
            /PUBLISHER_DUCKDB_MEMORY_LIMIT/,
         );
      });

      it("accepts the spellings DuckDB accepts", () => {
         for (const value of ["1GB", "1gb", "1 GB", "1GiB", "1.5GB", "512MB"]) {
            installEnv({ PUBLISHER_DUCKDB_MEMORY_LIMIT: value });
            expect(() => assertDuckDBResourceConfig()).not.toThrow();
         }
      });

      it("rejects an admin cap that is not a DuckDB size", () => {
         for (const variable of [
            "PUBLISHER_ADMIN_MEMORY_LIMIT",
            "PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE",
         ]) {
            for (const bad of ["lots", "off", "6"]) {
               installEnv({ [variable]: bad });
               expect(() => assertDuckDBResourceConfig()).toThrow(
                  new RegExp(variable),
               );
            }
         }
      });

      it("accepts `off`, which is the documented opt-out", () => {
         installEnv({ PUBLISHER_DUCKDB_MEMORY_LIMIT: "off" });
         expect(() => assertDuckDBResourceConfig()).not.toThrow();
      });

      // Not on Windows: there `chmod` only sets a directory's read-only
      // attribute, which does not stop files being created in it, so the
      // directory stays writable. Node's `access(W_OK)` ignores that attribute
      // on a directory, and so does Bun from 1.4.
      it.skipIf(process.platform === "win32")(
         "fails on an existing directory it cannot write to",
         () => {
            // The common Kubernetes shape: a volume mounted with the wrong
            // ownership. `mkdirSync(…, { recursive: true })` returns silently for an
            // existing directory whatever its mode, so without the explicit access
            // check this surfaced only at the first spill.
            const dir = mkdtempSync(path.join(os.tmpdir(), "unwritable-"));
            chmodSync(dir, 0o500);
            installEnv({ PUBLISHER_DUCKDB_TEMP_DIRECTORY: dir });
            try {
               expect(() => assertDuckDBResourceConfig()).toThrow(
                  /PUBLISHER_DUCKDB_TEMP_DIRECTORY/,
               );
            } finally {
               chmodSync(dir, 0o700);
               rmSync(dir, { recursive: true, force: true });
            }
         },
      );

      it("creates a missing spill directory rather than failing at first spill", () => {
         const base = mkdtempSync(path.join(os.tmpdir(), "spillbase-"));
         const dir = path.join(base, "nested", "spill");
         installEnv({ PUBLISHER_DUCKDB_TEMP_DIRECTORY: dir });
         try {
            expect(() => assertDuckDBResourceConfig()).not.toThrow();
            expect(existsSync(dir)).toBe(true);
         } finally {
            rmSync(base, { recursive: true, force: true });
         }
      });
   });
});
