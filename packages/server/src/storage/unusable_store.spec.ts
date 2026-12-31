// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   UNUSABLE_DIR,
   SET_ASIDE_JOURNAL,
   SET_ASIDE_LOCK,
   SetAsideJournalError,
   SetAsideRefusedError,
   setAsideStore,
   recoverInterruptedSetAside,
   storeIdentity,
   postgresStoreUnusable,
   StoreUnusableError,
   heldByAnotherProcess,
   unusableStoreReason,
   unusableStoreRemedy,
   type UnusableStoreReason,
} from "./unusable_store";
import { storePlaces } from "./store_directory";

function coded(code: string): Error {
   return Object.assign(new Error(`refused: ${code}`), { code });
}

describe("which refusals mean the store itself cannot be used", () => {
   const RUNNER_REFUSALS: [string, UnusableStoreReason][] = [
      ["PUBLISHER_STORE_TOO_NEW", "too_new"],
      ["PUBLISHER_STORE_MIGRATION_CHANGED", "migration_changed"],
      ["PUBLISHER_STORE_SCHEMA_MISMATCH", "schema_mismatch"],
   ];
   for (const [code, reason] of RUNNER_REFUSALS) {
      it(`the migration runner's ${code} is ${reason}`, () => {
         expect(unusableStoreReason(coded(code))).toBe(reason);
      });
   }

   it.each([
      'Failed to initialize DuckDB: IO Error: The file "/r/publisher.db" exists, but it is not a valid DuckDB database file!',
      'Failed to initialize DuckDB: IO Error: Could not read enough bytes from file "/r/publisher.db": attempted to read 4096 bytes',
      "Failed to initialize DuckDB: IO Error: Corrupt database file: computed checksum 1 does not match stored checksum 2 in block at location 3",
      'Failed to initialize DuckDB: Failure while replaying WAL file "/r/publisher.db.wal": Corrupt WAL file: entry size exceeded remaining data in file',
   ])("DuckDB's damaged-file error is unreadable: %s", (message) => {
      expect(unusableStoreReason(new Error(message))).toBe("unreadable");
   });

   it.each([
      // Another process holds the store: moving it would pull it from under that process.
      'Failed to initialize DuckDB: IO Error: Could not set lock on file "/r/publisher.db": Conflicting lock is held in /usr/bin/bun (PID 42). See also https://duckdb.org/docs/connect/concurrency',
      // Not the store's fault: a fresh store would fail the same way, or a retry would not.
      'Failed to initialize DuckDB: IO Error: Cannot open file "/r/publisher.db": Permission denied',
      'Failed to initialize DuckDB: IO Error: Could not write file "/r/publisher.db.wal": No space left on device',
      "Failed to initialize DuckDB: Out of Memory Error: could not allocate block of size 256 KiB",
      // DuckDB wraps resource failures during replay in the same words as damage.
      'Failed to initialize DuckDB: Failure while replaying WAL file "/r/publisher.db.wal": Out of Memory Error: could not allocate block of size 256 KiB',
      "something else entirely",
   ])("is not, and refuses as before: %s", (message) => {
      expect(unusableStoreReason(new Error(message))).toBeUndefined();
   });

   // DuckDB's own words off Windows; on Windows, the sharing violation it passes on.
   const HELD = [
      'IO Error: Could not set lock on file "/r/publisher.db": Conflicting lock is held in /usr/bin/bun (PID 42). See also https://duckdb.org/docs/connect/concurrency',
      'IO Error: Cannot open file "D:\\Temp\\r\\publisher.db": The process cannot access the file because it is being used by another process.\n\nFile is already open in \nD:\\.bun\\bin\\bun.exe (PID 2880)',
   ];

   it.each(HELD)("another process holds the file: %s", (message) => {
      expect(heldByAnotherProcess(message)).toBe(true);
      expect(
         unusableStoreReason(
            new Error(`${message}: not a valid DuckDB database file`),
         ),
      ).toBeUndefined();
   });

   it("no other message says the file is held", () => {
      // The words in a path are not the diagnostic.
      const named =
         'IO Error: The file "/tmp/being used by another process/publisher.db" exists, but it is not a valid DuckDB database file!';
      expect(heldByAnotherProcess(named)).toBe(false);
      expect(unusableStoreReason(new Error(named))).toBe("unreadable");
      for (const message of [
         'IO Error: Cannot open file "/r/publisher.db": Permission denied',
         'IO Error: The file "/r/publisher.db" exists, but it is not a valid DuckDB database file!',
      ]) {
         expect(heldByAnotherProcess(message)).toBe(false);
      }
   });

   it("a lock beside a damaged-file message is still a lock", () => {
      expect(
         unusableStoreReason(
            new Error(
               'Could not set lock on file "/r/publisher.db": not a valid DuckDB database file',
            ),
         ),
      ).toBeUndefined();
   });

   it("a code-less value is not", () => {
      expect(unusableStoreReason(undefined)).toBeUndefined();
      expect(unusableStoreReason("PUBLISHER_STORE_TOO_NEW")).toBeUndefined();
   });
});

describe("setting the store aside", () => {
   let root: string;
   const at = (iso: string) => new Date(iso);
   const unusableRoot = () => path.join(root, UNUSABLE_DIR);
   /** Where the entries of publisher_data are set aside: inside publisher_data. */
   const dataUnusable = () => path.join(root, "publisher_data", UNUSABLE_DIR);

   beforeEach(() => {
      root = fs.mkdtempSync(path.join(os.tmpdir(), "store-set-aside-"));
   });
   afterEach(() => fs.rmSync(root, { recursive: true, force: true }));

   function writeStore(): void {
      fs.writeFileSync(path.join(root, "publisher.db"), "db");
      fs.writeFileSync(path.join(root, "publisher.db.wal"), "wal");
      fs.mkdirSync(path.join(root, "publisher_data", "env1", "pkg"), {
         recursive: true,
      });
      fs.writeFileSync(
         path.join(root, "publisher_data", "env1", "pkg", "model.malloy"),
         "source: s is duckdb.sql('select 1')",
      );
   }

   const setAside = (iso = "2026-12-08T10:00:00Z") =>
      setAsideStore(
         storePlaces(root),
         "unreadable",
         storeIdentity(storePlaces(root)),
         at(iso),
      );

   it("moves publisher.db, its log and publisher_data's entries into one dated folder", async () => {
      writeStore();

      const moved = await setAside();

      expect(moved.dir).toBe(
         path.join(unusableRoot(), "2026-12-08T10-00-00-000Z"),
      );
      expect(fs.readdirSync(moved.dir).sort()).toEqual([
         "publisher.db",
         "publisher.db.wal",
      ]);
      expect(moved.dataDir).toBe(
         path.join(dataUnusable(), "2026-12-08T10-00-00-000Z"),
      );
      expect(
         fs.readFileSync(
            path.join(moved.dataDir, "env1", "pkg", "model.malloy"),
            "utf8",
         ),
      ).toContain("duckdb.sql");
      expect(moved.moved).toEqual([
         "publisher.db",
         "publisher.db.wal",
         "publisher_data/env1",
      ]);
      expect(fs.existsSync(path.join(root, "publisher.db"))).toBe(false);
      expect(fs.existsSync(path.join(root, "publisher.db.wal"))).toBe(false);
      // publisher_data can be a mount point, which cannot be renamed or removed:
      // it stays, holding only what was set aside.
      expect(fs.readdirSync(path.join(root, "publisher_data"))).toEqual([
         UNUSABLE_DIR,
      ]);
      // The transition is closed: no journal. The lock file stays, released.
      expect(fs.readdirSync(unusableRoot())).toEqual([
         "2026-12-08T10-00-00-000Z",
      ]);
   });

   it("moves only what is there", async () => {
      fs.writeFileSync(path.join(root, "publisher.db"), "db");

      const moved = await setAside();

      expect(moved.moved).toEqual(["publisher.db"]);
      expect(fs.readdirSync(moved.dir)).toEqual(["publisher.db"]);
   });

   it("keeps only the newest store set aside, removing the older one once the new one is whole", async () => {
      writeStore();
      const first = await setAside("2026-12-08T10:00:00Z");
      writeStore();

      const second = await setAside("2026-12-08T11:00:00Z");

      expect(fs.existsSync(first.dir)).toBe(false);
      expect(fs.readdirSync(unusableRoot())).toEqual([
         path.basename(second.dir),
      ]);
      expect(fs.readdirSync(dataUnusable())).toEqual([
         path.basename(second.dir),
      ]);
   });

   it("leaves a store kept in publisher_data/.store, and what was set aside before, where they are", async () => {
      writeStore();
      const kept = path.join(root, "publisher_data", ".store");
      fs.mkdirSync(kept);
      fs.writeFileSync(path.join(kept, "publisher.db"), "another store");

      const moved = await setAside();

      expect(moved.moved).toEqual([
         "publisher.db",
         "publisher.db.wal",
         "publisher_data/env1",
      ]);
      expect(fs.readFileSync(path.join(kept, "publisher.db"), "utf8")).toBe(
         "another store",
      );
      expect(fs.readdirSync(path.join(root, "publisher_data")).sort()).toEqual([
         ".store",
         UNUSABLE_DIR,
      ]);
   });

   it("copies an entry whose rename answers EXDEV, as an image's own folder does on an overlay disk, and finishes", async () => {
      writeStore();
      fs.mkdirSync(path.join(root, "publisher_data", "env2"));
      fs.writeFileSync(path.join(root, "publisher_data", "env2", "f"), "y");
      const rename = spyOn(fs.promises, "rename");
      rename.mockImplementation(async (from, to) => {
         if (path.basename(String(from)) === "env1") {
            throw Object.assign(new Error("cross-device link not permitted"), {
               code: "EXDEV",
            });
         }
         fs.renameSync(from, to);
      });
      try {
         const moved = await setAside();

         expect([...moved.moved].sort()).toEqual([
            "publisher.db",
            "publisher.db.wal",
            "publisher_data/env1",
            "publisher_data/env2",
         ]);
         expect(
            fs.existsSync(
               path.join(moved.dataDir, "env1", "pkg", "model.malloy"),
            ),
         ).toBe(true);
         expect(fs.existsSync(path.join(root, "publisher_data", "env1"))).toBe(
            false,
         );
         expect(
            fs.existsSync(path.join(unusableRoot(), SET_ASIDE_JOURNAL)),
         ).toBe(false);
      } finally {
         rename.mockRestore();
      }
   });

   describe("with the store in a directory of its own", () => {
      let directory: string;
      beforeEach(() => {
         directory = fs.mkdtempSync(path.join(os.tmpdir(), "store-dir-"));
         fs.writeFileSync(path.join(directory, "publisher.db"), "db");
         fs.writeFileSync(path.join(directory, "publisher.db.wal"), "wal");
         fs.mkdirSync(path.join(root, "publisher_data", "env1"), {
            recursive: true,
         });
         fs.writeFileSync(path.join(root, "publisher.db"), "the root's own");
      });
      afterEach(() => fs.rmSync(directory, { recursive: true, force: true }));

      it("sets the database aside in that directory and publisher_data's entries in publisher_data: every move stays on its own disk", async () => {
         const places = storePlaces(root, directory);
         const rename = spyOn(fs.promises, "rename");
         const copy = spyOn(fs.promises, "cp");
         try {
            const moved = await setAsideStore(
               places,
               "unreadable",
               storeIdentity(places),
               at("2026-12-08T10:00:00Z"),
            );

            const name = "2026-12-08T10-00-00-000Z";
            expect(moved.dir).toBe(path.join(directory, UNUSABLE_DIR, name));
            expect(moved.dataDir).toBe(path.join(dataUnusable(), name));
            expect(fs.readdirSync(moved.dir).sort()).toEqual([
               "publisher.db",
               "publisher.db.wal",
            ]);
            expect(fs.readdirSync(moved.dataDir)).toEqual(["env1"]);
            // Nothing crosses from one tree to the other, and nothing is copied.
            for (const [from, to] of rename.mock.calls.map((c) =>
               c.map(String),
            )) {
               if (from.endsWith(".tmp")) continue;
               expect(to.startsWith(root)).toBe(from.startsWith(root));
            }
            expect(copy).not.toHaveBeenCalled();
            // The lock and the journal's folder are the directory's; the root's own files are not touched.
            expect(fs.existsSync(path.join(directory, SET_ASIDE_LOCK))).toBe(
               true,
            );
            expect(fs.existsSync(unusableRoot())).toBe(false);
            expect(
               fs.readFileSync(path.join(root, "publisher.db"), "utf8"),
            ).toBe("the root's own");
         } finally {
            rename.mockRestore();
            copy.mockRestore();
         }
      });

      it("finishes a move its journal in that directory names, and ignores a journal in the root", async () => {
         const places = storePlaces(root, directory);
         const name = "2026-12-08T10-00-00-000Z";
         fs.mkdirSync(path.join(directory, UNUSABLE_DIR, name), {
            recursive: true,
         });
         fs.writeFileSync(
            path.join(directory, UNUSABLE_DIR, SET_ASIDE_JOURNAL),
            JSON.stringify({ dir: name, reason: "unreadable" }),
         );

         const recovered = await recoverInterruptedSetAside(places);

         expect(recovered?.moved).toEqual([
            "publisher.db",
            "publisher.db.wal",
            "publisher_data/env1",
         ]);
         expect(
            fs.existsSync(
               path.join(directory, UNUSABLE_DIR, SET_ASIDE_JOURNAL),
            ),
         ).toBe(false);
         expect(fs.existsSync(path.join(root, "publisher.db"))).toBe(true);
      });
   });

   it("leaves the rest of the root alone", async () => {
      writeStore();
      fs.writeFileSync(path.join(root, "publisher.config.json"), "{}");

      await setAside();

      expect(fs.readdirSync(root).sort()).toEqual([
         UNUSABLE_DIR,
         SET_ASIDE_LOCK,
         "publisher.config.json",
         "publisher_data",
      ]);
   });

   it("refuses, moving nothing, when the files are no longer the ones that failed", async () => {
      writeStore();
      const failed = storeIdentity(storePlaces(root));
      // Another process put a store of its own at the root since the failed open.
      fs.rmSync(path.join(root, "publisher.db"));
      fs.writeFileSync(path.join(root, "publisher.db"), "someone else's");

      const refused = setAsideStore(storePlaces(root), "unreadable", failed);

      await expect(refused).rejects.toBeInstanceOf(SetAsideRefusedError);
      await expect(refused).rejects.toMatchObject({ refusal: "store_changed" });
      expect(fs.readFileSync(path.join(root, "publisher.db"), "utf8")).toBe(
         "someone else's",
      );
      expect(fs.existsSync(path.join(root, "publisher_data", "env1"))).toBe(
         true,
      );
   });

   /** Another process holding `file` with a DuckDB write lock, until killed. */
   async function holdInAnotherProcess(file: string) {
      const script = `
         const { DuckDBInstance } = await import("@duckdb/node-api");
         const instance = await DuckDBInstance.create(process.argv[1]);
         const connection = await instance.connect();
         await connection.run("CREATE TABLE IF NOT EXISTS t AS SELECT 1 AS x");
         console.log("holding");
         // Held until the test kills it, however long the test takes: a promise
         // that never settles keeps the instance (and its lock) reachable.
         setInterval(() => undefined, 1 << 30);
         await new Promise(() => undefined);
      `;
      const holder = Bun.spawn(["bun", "-e", script, file], {
         cwd: path.join(import.meta.dir, "..", ".."),
         stdout: "pipe",
         stderr: "ignore",
      });
      const { value } = await holder.stdout.getReader().read();
      expect(new TextDecoder().decode(value)).toContain("holding");
      return {
         /** SIGKILL: the holder dies without releasing anything itself. */
         kill: async () => {
            holder.kill("SIGKILL");
            await holder.exited;
         },
      };
   }

   it("refuses, moving nothing, while another process has the store open", async () => {
      const db = path.join(root, "publisher.db");
      const holder = await holdInAnotherProcess(db);
      try {
         const refused = setAsideStore(
            storePlaces(root),
            "too_new",
            storeIdentity(storePlaces(root)),
         );

         await expect(refused).rejects.toMatchObject({ refusal: "store_held" });
         expect(fs.existsSync(db)).toBe(true);
         expect(fs.existsSync(unusableRoot())).toBe(false);
      } finally {
         await holder.kill();
      }
   });

   it("refuses, moving nothing, while another process holds the root's set-aside lock", async () => {
      writeStore();
      const holder = await holdInAnotherProcess(
         path.join(root, SET_ASIDE_LOCK),
      );
      try {
         await expect(setAside()).rejects.toMatchObject({
            refusal: "set_aside_busy",
         });
         expect(fs.existsSync(path.join(root, "publisher.db"))).toBe(true);
         expect(fs.existsSync(unusableRoot())).toBe(false);
      } finally {
         await holder.kill();
      }
   });

   it("takes the lock once its holder has died, whatever process id comes next", async () => {
      writeStore();
      // A holder killed outright: the operating system drops its lock, and a
      // replacement (in a container, often PID 1 again) is not mistaken for it.
      const holder = await holdInAnotherProcess(
         path.join(root, SET_ASIDE_LOCK),
      );
      await holder.kill();

      const moved = await setAside();

      expect(moved.moved).toContain("publisher.db");
   });

   it("replaces a lock file that is not a DuckDB file", async () => {
      writeStore();
      fs.writeFileSync(path.join(root, SET_ASIDE_LOCK), "12345");

      const moved = await setAside();

      expect(moved.moved).toContain("publisher.db");
   });

   // Mode 0500 does not stop root from removing it, so the failure this needs only happens unprivileged.
   it.skipIf(process.platform === "win32" || process.getuid?.() === 0)(
      "does not report a completed move as refused when an older set-aside cannot be removed",
      async () => {
         writeStore();
         const first = await setAside("2026-12-08T10:00:00Z");
         // An older set-aside whose contents cannot be removed.
         const stuck = first.dataDir;
         fs.chmodSync(stuck, 0o500);
         writeStore();
         try {
            const second = await setAside("2026-12-08T11:00:00Z");

            expect(second.moved).toContain("publisher.db");
            expect(fs.existsSync(path.join(second.dir, "publisher.db"))).toBe(
               true,
            );
            expect(
               fs.existsSync(path.join(unusableRoot(), SET_ASIDE_JOURNAL)),
            ).toBe(false);
         } finally {
            fs.chmodSync(stuck, 0o700);
         }
      },
   );

   describe("a set-aside a boot started and did not finish", () => {
      function interruptedAfterTheDatabase(): string {
         writeStore();
         const dir = path.join(unusableRoot(), "2026-12-08T10-00-00-000Z");
         fs.mkdirSync(dir, { recursive: true });
         fs.writeFileSync(
            path.join(unusableRoot(), SET_ASIDE_JOURNAL),
            JSON.stringify({ dir: path.basename(dir), reason: "too_new" }),
         );
         // It stopped after moving publisher.db and before the rest.
         fs.renameSync(
            path.join(root, "publisher.db"),
            path.join(dir, "publisher.db"),
         );
         return dir;
      }

      it("is finished into the folder it named, and reported as recovered", async () => {
         const dir = interruptedAfterTheDatabase();
         fs.mkdirSync(path.join(unusableRoot(), "2026-12-01T00-00-00-000Z"));

         const recovered = await recoverInterruptedSetAside(storePlaces(root));

         expect(recovered).toEqual({
            reason: "too_new",
            dir,
            dataDir: path.join(dataUnusable(), path.basename(dir)),
            moved: ["publisher.db.wal", "publisher_data/env1"],
            recovered: true,
         });
         expect(fs.readdirSync(dir).sort()).toEqual([
            "publisher.db",
            "publisher.db.wal",
         ]);
         expect(
            fs.readdirSync(path.join(dataUnusable(), path.basename(dir))),
         ).toEqual(["env1"]);
         // Closed: the journal and the older store set aside are gone.
         expect(fs.readdirSync(unusableRoot())).toEqual([path.basename(dir)]);
         expect(fs.existsSync(path.join(root, "publisher.db.wal"))).toBe(false);
      });

      /** Every file of the interrupted store, by path, to show nothing moved. */
      const everything = () =>
         fs
            .readdirSync(root, { recursive: true })
            .map(String)
            .filter((p) => !p.startsWith(SET_ASIDE_LOCK))
            .sort();

      it("stops, moving nothing, when its journal is not valid JSON", async () => {
         const dir = interruptedAfterTheDatabase();
         fs.writeFileSync(
            path.join(unusableRoot(), SET_ASIDE_JOURNAL),
            "{not json",
         );
         const before = everything();

         await expect(
            recoverInterruptedSetAside(storePlaces(root)),
         ).rejects.toBeInstanceOf(SetAsideJournalError);
         // The only copy of publisher.db, in the folder the journal would have named, is kept.
         expect(fs.existsSync(path.join(dir, "publisher.db"))).toBe(true);
         expect(everything()).toEqual(before);
      });

      it("stops, moving nothing, when its journal names no folder that exists", async () => {
         interruptedAfterTheDatabase();
         fs.writeFileSync(
            path.join(unusableRoot(), SET_ASIDE_JOURNAL),
            JSON.stringify({
               dir: "2026-01-01T00-00-00-000Z",
               reason: "too_new",
            }),
         );
         const before = everything();

         await expect(
            recoverInterruptedSetAside(storePlaces(root)),
         ).rejects.toThrow("does not name a set-aside folder that exists");
         expect(everything()).toEqual(before);
      });

      it.skipIf(process.platform === "win32" || process.getuid?.() === 0)(
         "stops, moving nothing, when its journal cannot be read",
         async () => {
            interruptedAfterTheDatabase();
            const journal = path.join(unusableRoot(), SET_ASIDE_JOURNAL);
            fs.chmodSync(journal, 0o000);
            const before = everything();
            try {
               await expect(
                  recoverInterruptedSetAside(storePlaces(root)),
               ).rejects.toThrow("cannot be read (EACCES)");
               expect(everything()).toEqual(before);
            } finally {
               fs.chmodSync(journal, 0o600);
            }
         },
      );

      describe("when a store was put back since (#3551)", () => {
         /** A set-aside that stopped at its first move, with the journal it wrote. */
         async function stoppedAtTheFirstMove(): Promise<string> {
            writeStore();
            const rename = spyOn(fs.promises, "rename");
            const real = rename.getMockImplementation();
            rename.mockImplementation(async (from, to) => {
               if (String(from).endsWith(".tmp")) {
                  fs.renameSync(from, to);
                  return;
               }
               throw Object.assign(new Error("no space"), { code: "ENOSPC" });
            });
            try {
               await expect(setAside()).rejects.toThrow("no space");
            } finally {
               rename.mockImplementation(real as never);
               rename.mockRestore();
            }
            return path.join(unusableRoot(), SET_ASIDE_JOURNAL);
         }

         it("the journal names the files that failed", async () => {
            const journal = await stoppedAtTheFirstMove();
            // Nothing moved, so the files that failed are still in place.
            const failed = storeIdentity(storePlaces(root));

            expect(JSON.parse(fs.readFileSync(journal, "utf8"))).toEqual({
               dir: "2026-12-08T10-00-00-000Z",
               reason: "unreadable",
               store: failed,
            });
         });

         it("finishes the move while the files are still the ones that failed", async () => {
            await stoppedAtTheFirstMove();

            const recovered = await recoverInterruptedSetAside(
               storePlaces(root),
            );

            expect(recovered?.moved).toEqual([
               "publisher.db",
               "publisher.db.wal",
               "publisher_data/env1",
            ]);
         });

         it("finishes the move when it stopped after the database: what is left is still what failed", async () => {
            const journal = await stoppedAtTheFirstMove();
            const { dir } = JSON.parse(fs.readFileSync(journal, "utf8"));
            fs.renameSync(
               path.join(root, "publisher.db"),
               path.join(unusableRoot(), dir, "publisher.db"),
            );

            const recovered = await recoverInterruptedSetAside(
               storePlaces(root),
            );

            expect(recovered?.moved).toEqual([
               "publisher.db.wal",
               "publisher_data/env1",
            ]);
         });

         it("finishes the move when only the disk's device number changed, as it can across a restart", async () => {
            const journal = await stoppedAtTheFirstMove();
            const written = JSON.parse(fs.readFileSync(journal, "utf8"));
            // The same files, as a boot would have named them on a disk that
            // came up under another number.
            const renumbered = (written.store as string)
               .split("|")
               .map((part) => part.replace(/^\d+:/, "999999:"))
               .join("|");
            expect(renumbered).not.toBe(written.store);
            fs.writeFileSync(
               journal,
               JSON.stringify({ ...written, store: renumbered }),
            );

            const recovered = await recoverInterruptedSetAside(
               storePlaces(root),
            );

            expect(recovered?.moved).toContain("publisher.db");
            expect(fs.existsSync(journal)).toBe(false);
         });

         it("says where everything already moved is, and that this start moved nothing", async () => {
            await stoppedAtTheFirstMove();
            fs.rmSync(path.join(root, "publisher.db"));
            fs.writeFileSync(path.join(root, "publisher.db"), "restored");

            const stopped = recoverInterruptedSetAside(storePlaces(root));

            await expect(stopped).rejects.toThrow("this start moved nothing");
            await expect(stopped).rejects.toThrow(
               path.join(dataUnusable(), "2026-12-08T10-00-00-000Z"),
            );
            await expect(stopped).rejects.toThrow(
               path.join(unusableRoot(), "2026-12-08T10-00-00-000Z"),
            );
         });

         it("stops, moving nothing, when publisher.db is not the file that failed", async () => {
            const journal = await stoppedAtTheFirstMove();
            // An operator put a good store back, from a backup.
            fs.rmSync(path.join(root, "publisher.db"));
            fs.rmSync(path.join(root, "publisher.db.wal"));
            fs.writeFileSync(path.join(root, "publisher.db"), "restored");
            const before = everything();

            const stopped = recoverInterruptedSetAside(storePlaces(root));

            await expect(stopped).rejects.toBeInstanceOf(SetAsideJournalError);
            await expect(stopped).rejects.toThrow(
               "names a publisher.db that is not the one there now",
            );
            expect(
               fs.readFileSync(path.join(root, "publisher.db"), "utf8"),
            ).toBe("restored");
            expect(everything()).toEqual(before);
            expect(fs.existsSync(journal)).toBe(true);
         });

         it("stops when the file there has the size and the time of the one that failed, and is another file", async () => {
            const journal = await stoppedAtTheFirstMove();
            const db = path.join(root, "publisher.db");
            // A time that a copy can be given exactly, and the journal a boot
            // would have written for the file at that time.
            const at = new Date("2026-12-08T09:00:00Z");
            fs.utimesSync(db, at, at);
            const written = JSON.parse(fs.readFileSync(journal, "utf8"));
            fs.writeFileSync(
               journal,
               JSON.stringify({
                  ...written,
                  store: storeIdentity(storePlaces(root)),
               }),
            );
            const failed = fs.statSync(db);
            // Put in place by a rename, while the first still exists, so that
            // the inode cannot be the same one used again.
            const copy = path.join(root, "restored");
            fs.writeFileSync(copy, "DB");
            fs.utimesSync(copy, at, at);
            fs.renameSync(copy, db);
            const restored = fs.statSync(db);
            expect(restored.size).toBe(failed.size);
            expect(restored.mtimeMs).toBe(failed.mtimeMs);
            expect(restored.ino).not.toBe(failed.ino);

            await expect(
               recoverInterruptedSetAside(storePlaces(root)),
            ).rejects.toThrow(
               "names a publisher.db that is not the one there now",
            );
            expect(fs.readFileSync(db, "utf8")).toBe("DB");
         });

         it("a journal from a release that named no file keeps that release's rule: the move is finished", async () => {
            // What 0.32.4 writes: the folder and the reason, nothing else.
            writeStore();
            const dir = path.join(unusableRoot(), "2026-12-08T10-00-00-000Z");
            fs.mkdirSync(dir, { recursive: true });
            fs.writeFileSync(
               path.join(unusableRoot(), SET_ASIDE_JOURNAL),
               JSON.stringify({
                  dir: path.basename(dir),
                  reason: "unreadable",
               }),
            );

            const recovered = await recoverInterruptedSetAside(
               storePlaces(root),
            );

            expect(recovered?.moved).toContain("publisher.db");
         });
      });

      it("is nothing to do without a journal", async () => {
         writeStore();

         expect(
            await recoverInterruptedSetAside(storePlaces(root)),
         ).toBeUndefined();
         expect(fs.existsSync(path.join(root, "publisher.db"))).toBe(true);
      });
   });
});

describe("what a boot that cannot use its store tells the operator", () => {
   it("names the reason in words and in a code, with the error it failed with", () => {
      const error = new StoreUnusableError(
         "too_new",
         "PUBLISHER_STORE_TOO_NEW: 9999_from_the_future",
         unusableStoreRemedy("too_new", "refuse"),
      );
      expect(error.code).toBe("PUBLISHER_STORE_TOO_NEW");
      expect(error.message).toStartWith(
         "publisher.db cannot be used (PUBLISHER_STORE_TOO_NEW): a newer release migrated it past what this release reads (PUBLISHER_STORE_TOO_NEW: 9999_from_the_future). To recover: ",
      );
      expect(new StoreUnusableError("unreadable", "x", "y").code).toBe(
         "PUBLISHER_STORE_UNREADABLE",
      );
   });

   it("names the Postgres database, and not publisher.db, when that is the store it refused", () => {
      const error = postgresStoreUnusable(
         "too_new",
         "PUBLISHER_STORE_TOO_NEW: publisher.db was migrated by a newer release; publisher.db is unchanged",
      );
      expect(error.code).toBe("PUBLISHER_STORE_TOO_NEW");
      expect(error.message).toBe(
         "The Postgres store cannot be used (PUBLISHER_STORE_TOO_NEW): a newer release migrated it past what this release reads (PUBLISHER_STORE_TOO_NEW: the Postgres store was migrated by a newer release; the Postgres store is unchanged). The refused store is the Postgres database at store.postgresUrl, which store.onUnusable=recreate never sets aside. To recover: run the release that migrated it, or a newer one; or restore the catalog from a backup; or reset it with --initialize-storage.",
      );
      expect(error.message).not.toContain("publisher.db");
      // The error it failed with is kept as it was.
      expect(error.detail).toContain("publisher.db was migrated");
   });

   it("too new: the release that migrated it, recreate, or --initialize-storage", () => {
      expect(unusableStoreRemedy("too_new", "refuse")).toBe(
         "To recover: run the release that migrated it, or a newer one (its release notes name the migration); or set store.onUnusable=recreate to set this store aside and start on an empty one; or start once with --initialize-storage, which rebuilds the store from the config and discards what was created through the API.",
      );
   });

   it("unreadable: a backup, recreate, or moving the files; not --initialize-storage, which must open the store", () => {
      const remedy = unusableStoreRemedy("unreadable", "refuse");
      expect(remedy).toContain(
         "restore the whole backup set, taken together at the same path",
      );
      expect(remedy).toContain("store.onUnusable=recreate");
      expect(remedy).toContain(
         "move publisher.db and its .wal out of their directory",
      );
      expect(remedy).toContain("--initialize-storage cannot help");
   });

   it("a changed migration or a schema mismatch: never recreate, which would hide a broken release", () => {
      for (const reason of ["migration_changed", "schema_mismatch"] as const) {
         for (const mode of ["refuse", "recreate"] as const) {
            const remedy = unusableStoreRemedy(reason, mode);
            expect(remedy).not.toContain("set store.onUnusable=recreate");
            expect(remedy).toContain(
               "store.onUnusable=recreate does not act on this",
            );
            expect(remedy).toContain("--initialize-storage");
         }
      }
   });

   it("under recreate, says why the store could not be set aside, and drops recreate from the options", () => {
      const remedy = unusableStoreRemedy("too_new", "recreate", "store_held");
      expect(remedy).toStartWith(
         "store.onUnusable=recreate could not set it aside (store_held). To recover: ",
      );
      expect(remedy).not.toContain("set store.onUnusable=recreate");
   });
});
