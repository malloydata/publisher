// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A storage destination's DuckDB instance takes its own memory limit, thread
// count and external file cache validation; every other instance keeps the
// general values. On real in-memory instances, read back from DuckDB, so a
// statement DuckDB would refuse or ignore fails here.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { installSettings } from "../../test_helpers/settings_env";
import {
   installDuckDBInstanceSharing,
   isStorageDestinationConnection,
   openDuckDBInstancesByOwner,
   withDuckDBIsolationScope,
   type DuckDBIsolationScope,
} from "./duckdb_instance_sharing";
import {
   applySessionResourceLimits,
   destinationThreadsOf,
} from "./duckdb_session_setup";
import { gateRequested, withStatementTiming } from "./statement_timing";

installDuckDBInstanceSharing();

/** What the general and destination settings are, unless a test says otherwise. */
const BOTH = {
   PUBLISHER_DUCKDB_MEMORY_LIMIT: "512MiB",
   PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT: "2GiB",
   PUBLISHER_DUCKDB_DESTINATION_THREADS: "16",
   PUBLISHER_DUCKDB_DESTINATION_CACHE_VALIDATION: "NO_VALIDATION",
};

let dir: string;
let restoreSettings: (() => void) | undefined;
const opened: DuckDBConnection[] = [];

beforeEach(() => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "destination-resources-"));
});

afterEach(async () => {
   restoreSettings?.();
   restoreSettings = undefined;
   await Promise.all(opened.splice(0).map((c) => c.close().catch(() => {})));
   fs.rmSync(dir, { recursive: true, force: true });
});

function settingsFrom(env: Record<string, string>): void {
   restoreSettings?.();
   restoreSettings = installSettings({ env }).restore;
}

/** An in-memory connection named `credible`, opened in `owner`'s scope rooted at this test's directory. */
function openIn(owner: DuckDBIsolationScope["owner"]): DuckDBConnection {
   const connection = withDuckDBIsolationScope(
      { owner, root: dir, kind: "ducklake" },
      () =>
         new DuckDBConnection({
            name: "credible",
            databasePath: ":memory:",
            workingDirectory: dir,
         }),
   );
   opened.push(connection);
   return connection;
}

async function settingsOf(connection: DuckDBConnection): Promise<{
   memory: unknown;
   threads: unknown;
   validation: unknown;
}> {
   const { rows } = await connection.runSQL(
      "SELECT current_setting('memory_limit') AS memory, " +
         "current_setting('threads')::INTEGER AS threads, " +
         "current_setting('validate_external_file_cache') AS validation",
   );
   const [row] = rows as {
      memory: unknown;
      threads: unknown;
      validation: unknown;
   }[];
   return row;
}

/** The thread pool an instance opens with under the test preload (duckdb_test_threads.ts). */
const PRELOAD_THREADS = Number(process.env.PUBLISHER_TEST_DUCKDB_THREADS ?? 2);

describe("a storage destination's DuckDB instance", () => {
   it("takes the destination's memory limit, threads and cache validation", async () => {
      settingsFrom(BOTH);
      const destination = openIn("destination");
      await applySessionResourceLimits(destination);

      expect(isStorageDestinationConnection(destination)).toBe(true);
      expect(await settingsOf(destination)).toEqual({
         memory: "2.0 GiB",
         threads: 16,
         validation: "NO_VALIDATION",
      });
      expect(destinationThreadsOf(destination)).toBe(16);
   });

   it("leaves every other instance on the general values", async () => {
      settingsFrom(BOTH);
      const environment = openIn("environment");
      await applySessionResourceLimits(environment);

      expect(isStorageDestinationConnection(environment)).toBe(false);
      expect(await settingsOf(environment)).toEqual({
         memory: "512.0 MiB",
         threads: PRELOAD_THREADS,
         validation: "VALIDATE_ALL",
      });
      expect(destinationThreadsOf(environment)).toBeUndefined();
   });

   it("takes the general memory limit, and keeps its pool and DuckDB's validation, when only that is set", async () => {
      settingsFrom({ PUBLISHER_DUCKDB_MEMORY_LIMIT: "512MiB" });
      const destination = openIn("destination");
      await applySessionResourceLimits(destination);

      expect(await settingsOf(destination)).toEqual({
         memory: "512.0 MiB",
         threads: PRELOAD_THREADS,
         validation: "VALIDATE_ALL",
      });
      expect(destinationThreadsOf(destination)).toBeUndefined();
   });

   it("bounds the destination even when the general limit is off", async () => {
      settingsFrom({
         PUBLISHER_DUCKDB_MEMORY_LIMIT: "off",
         PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT: "1GiB",
      });
      const destination = openIn("destination");
      await applySessionResourceLimits(destination);

      expect((await settingsOf(destination)).memory).toBe("1.0 GiB");
   });

   it("gives a session that joins the instance later the instance's thread count", async () => {
      settingsFrom(BOTH);
      const primary = openIn("destination");
      await applySessionResourceLimits(primary);
      // Same name, options and scope: db-duckdb joins it to the primary's
      // instance, as a destination's pool member is.
      const member = openIn("destination");
      await member.runSQL("SELECT 1");

      expect(await settingsOf(member)).toEqual(await settingsOf(primary));
      expect(destinationThreadsOf(member)).toBe(16);
   });

   it("counts open instances by their scope's owner", async () => {
      settingsFrom(BOTH);
      const before = openDuckDBInstancesByOwner();
      const destination = openIn("destination");
      const environment = openIn("environment");
      await destination.runSQL("SELECT 1");
      await environment.runSQL("SELECT 1");
      // A second session of the destination joins its instance: not counted again.
      const member = openIn("destination");
      await member.runSQL("SELECT 1");

      const after = openDuckDBInstancesByOwner();
      expect(
         (after.get("destination") ?? 0) - (before.get("destination") ?? 0),
      ).toBe(1);
      expect(
         (after.get("environment") ?? 0) - (before.get("environment") ?? 0),
      ).toBe(1);
   });

   it("reports every owner, at 0 when it has none", () => {
      const counts = openDuckDBInstancesByOwner();
      expect([...counts.keys()].sort()).toEqual([
         "destination",
         "environment",
         "package",
         "session",
         "unscoped",
      ]);
      for (const count of counts.values()) {
         expect(count).toBeGreaterThanOrEqual(0);
      }
   });

   it("records the destination's thread count for a statement abandoned while it waits for the session", async () => {
      settingsFrom(BOTH);
      const destination = openIn("destination");
      await applySessionResourceLimits(destination);

      const { timing, result } = withStatementTiming(async () => {
         // Its wait ends unrun (a cancel): no grant.
         gateRequested(destination).abandoned();
      });
      await result;

      expect(timing.session).toBeUndefined();
      expect(timing.threads).toBe(16);
   });

   describe("when db-duckdb's instance cache breaks", () => {
      const statics = DuckDBConnection as unknown as { activeDBs: unknown };
      let original: unknown;

      beforeEach(() => {
         original = statics.activeDBs;
      });

      afterEach(() => {
         statics.activeDBs = original;
      });

      it("reads no destination thread count rather than throwing", async () => {
         settingsFrom(BOTH);
         const destination = openIn("destination");
         await applySessionResourceLimits(destination);
         statics.activeDBs = new Proxy(
            {},
            {
               get() {
                  throw new Error("activeDBs reshaped");
               },
            },
         );

         expect(destinationThreadsOf(destination)).toBeUndefined();
         // The gate's grant reads it while it holds the session: it must not throw.
         const { result } = withStatementTiming(async () => {
            const ticket = gateRequested(destination);
            ticket.granted();
            ticket.released();
         });
         await expect(result).resolves.toBeUndefined();
      });

      it("counts every owner at 0 rather than failing the scrape", () => {
         const zeros = (counts: Map<string, number>) =>
            [...counts.values()].every((count) => count === 0) &&
            counts.size === 5;
         statics.activeDBs = undefined;
         expect(zeros(openDuckDBInstancesByOwner())).toBe(true);
         statics.activeDBs = new Proxy(
            {},
            {
               ownKeys() {
                  throw new Error("activeDBs reshaped");
               },
            },
         );
         expect(zeros(openDuckDBInstancesByOwner())).toBe(true);
      });
   });
});
