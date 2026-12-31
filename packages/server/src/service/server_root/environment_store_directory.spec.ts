// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

// `store.directory`: a start with publisher.db in a directory of its own.
// The store's files are there and none in the server root; the reset and a
// set-aside leave a store kept in publisher_data/.store alone; a start never
// opens an empty store beside package folders.

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { logger } from "../../logger";
import { UNUSABLE_DIR } from "../../storage/unusable_store";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { EnvironmentStore } from "./environment_store";

interface StoreInternals {
   initError: string | null;
   isInitialized: boolean;
   storageManager: { close(): Promise<void> };
}

describe("a boot with store.directory set", () => {
   let base: string;
   let root: string;
   let store: EnvironmentStore | undefined;
   let restoreSettings: (() => void) | undefined;

   beforeEach(() => {
      base = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "store-directory-boot-")),
      );
      root = path.join(base, "root");
      fs.mkdirSync(root);
   });

   afterEach(async () => {
      await closeStore();
      restoreSettings?.();
      restoreSettings = undefined;
      fs.rmSync(base, { recursive: true, force: true });
   });

   async function boot(
      directory: string | undefined,
      options: { argv?: string[]; env?: Record<string, string> } = {},
   ): Promise<StoreInternals> {
      await closeStore();
      restoreSettings?.();
      restoreSettings = installSettings({
         cwd: root,
         argv: options.argv,
         env: {
            ...(directory ? { PUBLISHER_STORE_DIRECTORY: directory } : {}),
            ...options.env,
         },
      }).restore;
      store = startedStore(new EnvironmentStore(root));
      await store.finishedInitialization;
      return store as unknown as StoreInternals;
   }

   async function closeStore(): Promise<void> {
      if (!store) return;
      await (store as unknown as StoreInternals).storageManager.close();
      store = undefined;
   }

   const packageFolder = (name = "pkg") => {
      const dir = path.join(root, "publisher_data", "env1", name, "1.0.0");
      fs.mkdirSync(dir, { recursive: true });
      return dir;
   };

   it("keeps publisher.db in that directory and none in the server root, and opens it again", async () => {
      const directory = path.join(base, "store");

      const first = await boot(directory);

      expect(first.initError).toBeNull();
      expect(first.isInitialized).toBe(true);
      expect(fs.existsSync(path.join(directory, "publisher.db"))).toBe(true);
      expect(
         fs.readdirSync(root).filter((f) => f.startsWith("publisher.db")),
      ).toEqual([]);
      expect(fs.existsSync(path.join(root, UNUSABLE_DIR))).toBe(false);
      // publisher_data stays in the server root.
      expect(fs.existsSync(path.join(root, "publisher_data"))).toBe(true);

      const second = await boot(directory);
      expect(second.isInitialized).toBe(true);
   });

   it("is as before when unset: publisher.db in the server root", async () => {
      const booted = await boot(undefined);

      expect(booted.isInitialized).toBe(true);
      expect(fs.existsSync(path.join(root, "publisher.db"))).toBe(true);
   });

   it("fails startup, creating nothing, when the directory's parent is missing", async () => {
      const directory = path.join(base, "not-mounted", "store");

      const booted = await boot(directory);

      expect(booted.isInitialized).toBe(false);
      expect(booted.initError).toContain("PUBLISHER_STORE_DIRECTORY_UNUSABLE");
      expect(fs.existsSync(path.join(base, "not-mounted"))).toBe(false);
      expect(fs.existsSync(path.join(root, "publisher.db"))).toBe(false);
   });

   it("fails startup for a place inside publisher_data other than .store", async () => {
      const booted = await boot(path.join(root, "publisher_data", "store"));

      expect(booted.isInitialized).toBe(false);
      expect(booted.initError).toContain("PUBLISHER_STORE_DIRECTORY_UNUSABLE");
      expect(fs.existsSync(path.join(root, "publisher_data", "store"))).toBe(
         false,
      );
   });

   // Which names are one folder is the disk's rule. A first start under
   // --initialize-storage resets publisher_data/ after the store's directory
   // is checked: a store that the disk puts there would be deleted open.
   for (const name of ["PUBLISHER_DATA", "publi\u017fher_data"]) {
      it(`a first start under --initialize-storage fails for ${name} where the disk reads it as publisher_data, before the reset, and leaves the root empty`, async () => {
         fs.mkdirSync(path.join(base, "probe", "publisher_data"), {
            recursive: true,
         });
         const same = fs.existsSync(path.join(base, "probe", name));

         const booted = await boot(path.join(root, name), {
            argv: ["--initialize-storage"],
         });

         if (!same) {
            expect(booted.initError).toBeNull();
            expect(fs.existsSync(path.join(root, name, "publisher.db"))).toBe(
               true,
            );
            return;
         }
         expect(booted.isInitialized).toBe(false);
         expect(booted.initError).toContain(
            "PUBLISHER_STORE_DIRECTORY_UNUSABLE",
         );
         expect(booted.initError).toContain("is inside publisher_data/");
         expect(fs.readdirSync(root)).toEqual([]);
      });
   }

   it.skipIf(process.platform === "win32")(
      "a start under --initialize-storage fails for a .store that is a link to an environment's folder, before the reset",
      async () => {
         const env1 = path.join(root, "publisher_data", "env1");
         fs.mkdirSync(env1, { recursive: true });
         fs.writeFileSync(path.join(env1, "kept"), "");
         fs.symlinkSync(env1, path.join(root, "publisher_data", ".store"));

         const booted = await boot(
            path.join(root, "publisher_data", ".store"),
            {
               argv: ["--initialize-storage"],
            },
         );

         expect(booted.isInitialized).toBe(false);
         expect(booted.initError).toContain(
            "PUBLISHER_STORE_DIRECTORY_UNUSABLE",
         );
         expect(booted.initError).toContain("named exactly");
         expect(fs.readdirSync(env1)).toEqual(["kept"]);
      },
   );

   for (const [title, storeAtRoot] of [
      ["a directory that holds no store", false],
      ["a store that was left in the server root", true],
   ] as const) {
      it(`fails startup beside package folders, moving and deleting nothing: ${title}`, async () => {
         const directory = path.join(base, "store");
         // A package only the API published: no config names it.
         const version = packageFolder();
         fs.writeFileSync(path.join(version, "publisher.json"), "{}");
         if (storeAtRoot) {
            fs.writeFileSync(path.join(root, "publisher.db"), "left behind");
         }

         const booted = await boot(directory);

         expect(booted.isInitialized).toBe(false);
         expect(booted.initError).toContain("PUBLISHER_STORE_NOT_MOVED");
         expect(booted.initError).toContain(directory);
         expect(booted.initError).not.toContain("initialize-storage");
         expect(fs.existsSync(path.join(version, "publisher.json"))).toBe(true);
         expect(fs.existsSync(path.join(directory, "publisher.db"))).toBe(
            false,
         );
         if (storeAtRoot) {
            expect(booted.initError).toContain(
               "There is a publisher.db in the server root",
            );
            expect(
               fs.readFileSync(path.join(root, "publisher.db"), "utf8"),
            ).toBe("left behind");
         }
      });
   }

   it("fails startup when the server root holds a store and no package folder, and leaves it unread", async () => {
      // A server whose packages are read from their source: its store is in
      // the root, and publisher_data holds no package folder.
      await boot(undefined);
      await closeStore();
      const atRoot = fs.readFileSync(path.join(root, "publisher.db"));
      const directory = path.join(base, "store");

      const booted = await boot(directory);

      expect(booted.isInitialized).toBe(false);
      expect(booted.initError).toContain("PUBLISHER_STORE_NOT_MOVED");
      expect(fs.existsSync(path.join(directory, "publisher.db"))).toBe(false);
      expect(
         fs.readFileSync(path.join(root, "publisher.db")).equals(atRoot),
      ).toBe(true);
   });

   it("does not warn of a second store when the directory is the server root in another spelling", async () => {
      const warn = spyOn(logger, "warn");
      try {
         const link = path.join(base, "root-link");
         fs.symlinkSync(root, link, "junction");
         const booted = await boot(link);
         expect(booted.isInitialized).toBe(true);
         await closeStore();
         const again = await boot(link);
         expect(again.isInitialized).toBe(true);
         expect(
            warn.mock.calls.some(
               (c) =>
                  ((c as unknown[])[1] as { code?: string } | undefined)
                     ?.code === "store_also_at_root",
            ),
         ).toBe(false);
      } finally {
         warn.mockRestore();
      }
   });

   it("fails the same way under --initialize-storage: the reset would delete those folders", async () => {
      const version = packageFolder();

      const booted = await boot(path.join(base, "store"), {
         argv: ["--initialize-storage"],
      });

      expect(booted.isInitialized).toBe(false);
      expect(booted.initError).toContain("PUBLISHER_STORE_NOT_MOVED");
      expect(fs.existsSync(version)).toBe(true);
   });

   describe("in publisher_data/.store", () => {
      const inData = () => path.join(root, "publisher_data", ".store");

      it("is left alone by --initialize-storage, which removes the package copies beside it", async () => {
         await boot(inData());
         expect(fs.existsSync(path.join(inData(), "publisher.db"))).toBe(true);
         await closeStore();
         const copy = packageFolder();
         const kept = path.join(root, "publisher_data", UNUSABLE_DIR, "t");
         fs.mkdirSync(kept, { recursive: true });

         const booted = await boot(inData(), {
            argv: ["--initialize-storage"],
         });

         expect(booted.initError).toBeNull();
         expect(booted.isInitialized).toBe(true);
         expect(fs.existsSync(path.join(inData(), "publisher.db"))).toBe(true);
         expect(fs.existsSync(copy)).toBe(false);
         // What a set-aside kept is not a package copy either.
         expect(fs.existsSync(kept)).toBe(true);
      });

      it("is not read as an environment, and is opened again", async () => {
         await boot(inData());

         const booted = await boot(inData());

         expect(booted.initError).toBeNull();
         expect(booted.isInitialized).toBe(true);
      });

      it("with recreate, a damaged store there is set aside there, and the folder stays", async () => {
         fs.mkdirSync(inData(), { recursive: true });
         const damaged = Buffer.alloc(16_384, 0x5a);
         fs.writeFileSync(path.join(inData(), "publisher.db"), damaged);
         fs.mkdirSync(path.join(root, "publisher_data", "env1"));
         fs.writeFileSync(
            path.join(root, "publisher_data", "env1", "kept"),
            "x",
         );

         const booted = await boot(inData(), {
            env: { PUBLISHER_STORE_ON_UNUSABLE: "recreate" },
         });

         expect(booted.initError).toBeNull();
         expect(booted.isInitialized).toBe(true);
         const [name] = fs.readdirSync(path.join(inData(), UNUSABLE_DIR));
         expect(
            fs
               .readFileSync(
                  path.join(inData(), UNUSABLE_DIR, name, "publisher.db"),
               )
               .equals(damaged),
         ).toBe(true);
         expect(
            fs.readFileSync(
               path.join(
                  root,
                  "publisher_data",
                  UNUSABLE_DIR,
                  name,
                  "env1",
                  "kept",
               ),
               "utf8",
            ),
         ).toBe("x");
         expect(fs.existsSync(path.join(root, UNUSABLE_DIR))).toBe(false);
      });
   });
});
