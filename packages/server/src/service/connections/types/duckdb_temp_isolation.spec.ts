// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A networked DuckDB instance's temp (spill) directory belongs to that
 * instance alone: two connections in different isolation scopes never share
 * one, and a locked instance's allowlist admits its own and no other. MotherDuck itself needs a real account, so
 * its entry's options are opened on a local in-memory database instead: the
 * same options derivation, the same lockdown.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { installSettings } from "../../../test_helpers/settings_env";
import { MOTHERDUCK } from "./motherduck";
import type { NamedConnection } from "./types";
import {
   installDuckDBInstanceSharing,
   withDuckDBIsolationScope,
} from "../../duckdb/duckdb_instance_sharing";
import {
   installDuckDBStatementLockdown,
   isNetworkedTempDirectory,
   localLockedDuckDBOptions,
   lockDownDuckDBSession,
   lockdownTempRoot,
   networkedDuckDBOptions,
   openTimeLockdownOptions,
   removeAbandonedInstanceDirectories,
   removeInstanceSecretDirectory,
   sandboxedDuckDBOptions,
   runInternalSQL,
} from "../../duckdb/duckdb_lockdown";

installDuckDBInstanceSharing();
installDuckDBStatementLockdown();

function rowsOf(result: unknown): Record<string, unknown>[] {
   const rows = (result as { rows?: unknown }).rows;
   return Array.isArray(rows) ? (rows as Record<string, unknown>[]) : [];
}

async function refusedOrEmpty(
   connection: DuckDBConnection,
   sql: string,
): Promise<boolean> {
   try {
      return rowsOf(await connection.runSQL(sql)).length === 0;
   } catch {
      return true;
   }
}

/** A MotherDuck entry, built as a tenant's environment builds it. */
function motherDuckEntry(tenant: string): Record<string, unknown> {
   return withDuckDBIsolationScope(
      {
         owner: "environment",
         root: `/tenants/${tenant}`,
         kind: "motherduck",
      },
      () =>
         MOTHERDUCK.coreEntry(
            {
               name: "md",
               type: "motherduck",
               motherduckConnection: { accessToken: `token-${tenant}` },
            } as unknown as NamedConnection,
            `/tenants/${tenant}`,
         ) as unknown as Record<string, unknown>,
   );
}

/** Open a MotherDuck entry's options on a local database, then lock it. */
async function openLocked(
   tenant: string,
   entry: Record<string, unknown>,
): Promise<DuckDBConnection> {
   const connection = withDuckDBIsolationScope(
      {
         owner: "environment",
         root: `/tenants/${tenant}`,
         kind: "motherduck",
      },
      () =>
         new DuckDBConnection({
            name: "md",
            databasePath: ":memory:",
            tempDirectory: entry.tempDirectory as string,
            // Distinct per tenant, as each tenant's own MotherDuck token
            // keeps their instances apart.
            memoryLimit: tenant === "a" ? "64MB" : "65MB",
         }),
   );
   await lockDownDuckDBSession(connection, { motherDuck: "md" });
   return connection;
}

/** The spill directory the instance `connection` is on opened with. */
async function spillOf(connection: DuckDBConnection): Promise<string> {
   const [row] = rowsOf(
      await runInternalSQL(
         connection,
         "SELECT current_setting('temp_directory') AS v",
      ),
   );
   return String(row?.v);
}

describe("a networked instance's temp directory", () => {
   let entryA: Record<string, unknown>;
   let entryB: Record<string, unknown>;
   let a: DuckDBConnection;
   let b: DuckDBConnection;
   let spillA: string;
   let spillB: string;
   const planted: string[] = [];

   function plant(dir: string, name: string): string {
      fs.mkdirSync(dir, { recursive: true });
      const file = path.join(dir, name);
      fs.writeFileSync(file, "tenant-b-rows");
      planted.push(file);
      return file;
   }

   beforeAll(async () => {
      entryA = motherDuckEntry("a");
      entryB = motherDuckEntry("b");
      a = await openLocked("a", entryA);
      b = await openLocked("b", entryB);
      spillA = await spillOf(a);
      spillB = await spillOf(b);
   });

   afterAll(async () => {
      await a?.close();
      await b?.close();
      for (const file of planted) fs.rmSync(file, { force: true });
   });

   it("is the instance's own, not shared by two scopes' MotherDuck connections", () => {
      expect(spillA).not.toBe(spillB);
      expect(spillA).not.toBe(entryA.tempDirectory);
      expect(spillB).not.toBe(entryB.tempDirectory);
      const root = fs.realpathSync.native(lockdownTempRoot());
      expect(spillA.startsWith(root)).toBe(true);
      expect(spillB.startsWith(root)).toBe(true);
   });

   it("is outside another instance's allowlist", async () => {
      for (const dir of [spillB, entryB.tempDirectory as string]) {
         const file = plant(dir, "spill-b.tmp");
         expect(await refusedOrEmpty(a, `SELECT * FROM glob('${dir}/*')`)).toBe(
            true,
         );
         expect(
            await refusedOrEmpty(a, `SELECT content FROM read_blob('${file}')`),
         ).toBe(true);
      }
   });

   it("admits nothing beside it: its secret directory, a sibling, the parent or the root", async () => {
      // DuckDB admits an instance's own temp directory when external access
      // goes off, so a caller may read its own instance's spill: that is its
      // own connection's data. Nothing beside it is reachable.
      const secrets = path.dirname(spillA);
      const file = plant(secrets, "persisted.duckdb_secret");
      plant(`${spillA}-sibling`, "x.tmp");
      for (const sql of [
         `SELECT * FROM glob('${secrets}/*')`,
         `SELECT content FROM read_text('${file}')`,
         `SELECT * FROM glob('${spillA}-sibling/*')`,
         `SELECT * FROM glob('${path.dirname(secrets)}/*')`,
         `SELECT * FROM glob('${fs.realpathSync.native(lockdownTempRoot())}/*')`,
      ]) {
         expect(await refusedOrEmpty(a, sql)).toBe(true);
      }
   });

   it("is inside its own instance's allowlist", async () => {
      const file = plant(spillA, "own-a.tmp");
      expect(
         rowsOf(await a.runSQL(`SELECT content FROM read_text('${file}')`)),
      ).toEqual([{ content: "tenant-b-rows" }]);
   });
});

describe("isNetworkedTempDirectory", () => {
   it("names each networked kind's key directory, and no other", () => {
      for (const kind of [
         "ducklake",
         "attached",
         "motherduck",
         "destination",
      ] as const) {
         expect(
            isNetworkedTempDirectory(
               networkedDuckDBOptions(kind, "spec").tempDirectory,
            ),
         ).toBe(true);
      }
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "temp-iso-"));
      try {
         expect(
            isNetworkedTempDirectory(
               localLockedDuckDBOptions(root).tempDirectory,
            ),
         ).toBe(false);
         expect(
            isNetworkedTempDirectory(
               sandboxedDuckDBOptions(root).tempDirectory,
            ),
         ).toBe(false);
      } finally {
         fs.rmSync(root, { recursive: true, force: true });
      }
      expect(isNetworkedTempDirectory(undefined)).toBe(false);
      expect(isNetworkedTempDirectory("/elsewhere/locked-motherduck-x")).toBe(
         false,
      );
   });
});

describe.skipIf(process.platform === "win32")(
   "instance directories an exited process left are removed at startup",
   () => {
      let restore: () => void;
      let tempRoot: string;
      let parent: string;
      // Past any pid_max (Linux caps at 2^22), so no process has it.
      const deadPid = 4194304 + 7;
      // This process's tag, read from a directory it creates.
      let tag: string;

      beforeAll(() => {
         tempRoot = fs.realpathSync(
            fs.mkdtempSync(path.join(os.tmpdir(), "abandoned-instances-")),
         );
         ({ restore } = installSettings({
            env: { PUBLISHER_DUCKDB_TEMP_DIRECTORY: tempRoot },
         }));
         parent = path.join(tempRoot, "publisher-duckdb", "instance-secrets");
         fs.mkdirSync(parent, { recursive: true });
         const probe = openTimeLockdownOptions(false).secret_directory;
         tag = path
            .basename(probe)
            .replace(new RegExp(`-${process.pid}-[^-]*$`), "");
         removeInstanceSecretDirectory(probe);
      });

      afterAll(() => {
         restore();
         fs.rmSync(tempRoot, { recursive: true, force: true });
      });

      function dirWithSpill(name: string): string {
         const dir = path.join(parent, name);
         fs.mkdirSync(path.join(dir, "spill"), { recursive: true });
         fs.writeFileSync(path.join(dir, "spill", "block.tmp"), "rows");
         return dir;
      }

      it("removes an exited process's, and keeps this process's, a running one's, another process-id space's and an older release's", () => {
         const abandoned = dirWithSpill(`${tag}-${deadPid}-abc123`);
         const own = dirWithSpill(`${tag}-${process.pid}-abc123`);
         const running = dirWithSpill(`${tag}-${process.ppid}-abc123`);
         const elsewhere = dirWithSpill(`s-000000000000-${deadPid}-abc123`);
         const legacy = dirWithSpill("s-abc123");
         removeAbandonedInstanceDirectories();
         expect(fs.existsSync(abandoned)).toBe(false);
         for (const kept of [own, running, elsewhere, legacy]) {
            expect(fs.existsSync(path.join(kept, "spill", "block.tmp"))).toBe(
               true,
            );
         }
      });

      it("leaves a symlink, and what it points at, alone", () => {
         if (process.platform === "win32") return;
         const target = path.join(tempRoot, "elsewhere");
         fs.mkdirSync(target, { recursive: true });
         fs.writeFileSync(path.join(target, "keep.txt"), "keep");
         const link = path.join(parent, `${tag}-${deadPid}-link01`);
         fs.symlinkSync(target, link);
         removeAbandonedInstanceDirectories();
         expect(fs.lstatSync(link).isSymbolicLink()).toBe(true);
         expect(fs.existsSync(path.join(target, "keep.txt"))).toBe(true);
      });

      it("names each new instance directory by this process", () => {
         const options = openTimeLockdownOptions(false, true);
         try {
            expect(path.basename(options.secret_directory)).toStartWith(
               `${tag}-${process.pid}-`,
            );
            expect(options.temp_directory).toBe(
               path.join(options.secret_directory, "spill"),
            );
         } finally {
            removeInstanceSecretDirectory(options.secret_directory);
         }
      });

      it("does nothing when the directory is missing", () => {
         fs.rmSync(parent, { recursive: true, force: true });
         expect(() => removeAbandonedInstanceDirectories()).not.toThrow();
      });
   },
);
