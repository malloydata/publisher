// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

// `store.directory`: where publisher.db lives. What a start checks about the
// place it was given, before any store opens.

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { installSettings } from "../test_helpers/settings_env";
import {
   configuredStorePlaces,
   prepareStoreDirectory,
   refuseStoreNotMoved,
   StoreDirectoryError,
   storeIsInData,
   storePlaces,
} from "./store_directory";

describe("the store's directory", () => {
   let base: string;
   let root: string;
   const never = () => false;

   beforeEach(() => {
      base = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "store-directory-")),
      );
      root = path.join(base, "root");
      fs.mkdirSync(path.join(root, "publisher_data"), { recursive: true });
   });
   afterEach(() => fs.rmSync(base, { recursive: true, force: true }));

   /** The error a call fails with, or undefined. */
   function refusal(fn: () => unknown): StoreDirectoryError | undefined {
      try {
         fn();
      } catch (error) {
         expect(error).toBeInstanceOf(StoreDirectoryError);
         return error as StoreDirectoryError;
      }
      return undefined;
   }

   describe("as the settings name it", () => {
      let restore: (() => void) | undefined;
      afterEach(() => {
         restore?.();
         restore = undefined;
      });
      const withEnv = (env: Record<string, string>) => {
         restore = installSettings({ cwd: root, env }).restore;
      };

      it("is the server root when unset", () => {
         withEnv({});
         expect(configuredStorePlaces(root)).toEqual({ directory: root, root });
      });

      it("is the directory PUBLISHER_STORE_DIRECTORY names", () => {
         const directory = path.join(base, "disk", "store");
         withEnv({ PUBLISHER_STORE_DIRECTORY: directory });
         expect(configuredStorePlaces(root)).toEqual({ directory, root });
      });

      it("reads a relative path from the server root", () => {
         withEnv({ PUBLISHER_STORE_DIRECTORY: "publisher_data/.store" });
         expect(configuredStorePlaces(root).directory).toBe(
            path.join(root, "publisher_data", ".store"),
         );
      });
   });

   describe("before a store opens", () => {
      it("checks nothing for a store kept in the server root", () => {
         expect(prepareStoreDirectory(storePlaces(root))).toEqual({
            created: false,
         });
      });

      it("uses a folder that exists, and creates nothing", () => {
         const directory = path.join(base, "store");
         fs.mkdirSync(directory);
         expect(prepareStoreDirectory(storePlaces(root, directory))).toEqual({
            created: false,
         });
      });

      it("creates the last folder of the path, and only that one", () => {
         const directory = path.join(base, "store");
         expect(prepareStoreDirectory(storePlaces(root, directory))).toEqual({
            created: true,
         });
         expect(fs.statSync(directory).isDirectory()).toBe(true);
      });

      it("refuses a path whose parent is missing, creating nothing: usually a disk that is not mounted", () => {
         const directory = path.join(base, "not-mounted", "store");
         const error = refusal(() =>
            prepareStoreDirectory(storePlaces(root, directory)),
         );
         expect(error?.code).toBe("PUBLISHER_STORE_DIRECTORY_UNUSABLE");
         expect(error?.message).toContain(path.join(base, "not-mounted"));
         expect(error?.message).toContain("not mounted");
         expect(fs.existsSync(path.join(base, "not-mounted"))).toBe(false);
      });

      it("refuses a path that is a file", () => {
         const directory = path.join(base, "publisher.db");
         fs.writeFileSync(directory, "a file");
         const error = refusal(() =>
            prepareStoreDirectory(storePlaces(root, directory)),
         );
         expect(error?.code).toBe("PUBLISHER_STORE_DIRECTORY_UNUSABLE");
         expect(error?.message).toContain("is not a folder");
      });

      // Mode 0500 does not stop root from writing.
      it.skipIf(process.platform === "win32" || process.getuid?.() === 0)(
         "refuses a folder the server cannot write",
         () => {
            const directory = path.join(base, "store");
            fs.mkdirSync(directory, { mode: 0o500 });
            try {
               const error = refusal(() =>
                  prepareStoreDirectory(storePlaces(root, directory)),
               );
               expect(error?.code).toBe("PUBLISHER_STORE_DIRECTORY_UNUSABLE");
               expect(error?.message).toContain("cannot write");
            } finally {
               fs.chmodSync(directory, 0o700);
            }
         },
      );

      it("allows publisher_data/.store at a first start, before publisher_data exists", () => {
         fs.rmSync(path.join(root, "publisher_data"), { recursive: true });
         expect(
            prepareStoreDirectory(
               storePlaces(root, path.join(root, "publisher_data", ".store")),
            ),
         ).toEqual({ created: true });
      });

      it("allows publisher_data/.store, the one place for a store inside publisher_data", () => {
         const places = storePlaces(
            root,
            path.join(root, "publisher_data", ".store"),
         );
         expect(prepareStoreDirectory(places)).toEqual({ created: true });
         expect(storeIsInData(places)).toBe(true);
      });

      for (const inside of [
         "",
         "store",
         ".compiled",
         ".unusable",
         path.join("env1", "store"),
         path.join(".store", "deeper"),
      ]) {
         it(`refuses publisher_data/${inside}: every other place inside publisher_data`, () => {
            const places = storePlaces(
               root,
               path.join(root, "publisher_data", inside),
            );
            const error = refusal(() => prepareStoreDirectory(places));
            expect(error?.code).toBe("PUBLISHER_STORE_DIRECTORY_UNUSABLE");
            expect(error?.message).toContain("publisher_data/.store");
            expect(storeIsInData(places)).toBe(false);
         });
      }

      // Whether two names are one folder is the disk's rule, not the
      // platform's: a Mac volume can keep letter case, a Linux mount can
      // ignore it, and a disk folds more than case. So each case asks the
      // disk it runs on, and holds either way.
      describe("under a name the disk may read as publisher_data, before publisher_data exists", () => {
         /** Whether this disk reads `name` as `publisher_data`. */
         function readAsData(name: string): boolean {
            const probe = fs.mkdtempSync(path.join(base, "probe-"));
            fs.mkdirSync(path.join(probe, "publisher_data"));
            return fs.existsSync(path.join(probe, name));
         }
         beforeEach(() =>
            fs.rmSync(path.join(root, "publisher_data"), { recursive: true }),
         );

         for (const name of ["PUBLISHER_DATA", "publi\u017fher_data"]) {
            it(`refuses ${name} where the disk reads it as publisher_data, removing the folder it made; uses it where the disk does not`, () => {
               const same = readAsData(name);
               const places = storePlaces(root, path.join(root, name));
               if (!same) {
                  expect(prepareStoreDirectory(places)).toEqual({
                     created: true,
                  });
                  expect(fs.readdirSync(root)).toEqual([name]);
                  return;
               }
               const error = refusal(() => prepareStoreDirectory(places));
               expect(error?.code).toBe("PUBLISHER_STORE_DIRECTORY_UNUSABLE");
               expect(error?.message).toContain("is inside publisher_data/");
               expect(fs.readdirSync(root)).toEqual([]);
            });

            it(`refuses a ${name} made by hand where the disk reads it as publisher_data, and leaves it`, () => {
               const same = readAsData(name);
               fs.mkdirSync(path.join(root, name));
               const places = storePlaces(root, path.join(root, name));
               if (!same) {
                  expect(prepareStoreDirectory(places)).toEqual({
                     created: false,
                  });
                  return;
               }
               const error = refusal(() => prepareStoreDirectory(places));
               expect(error?.message).toContain("is inside publisher_data/");
               expect(fs.readdirSync(root)).toEqual([name]);
            });

            it(`refuses a folder under a ${name} made by hand where the disk reads it as publisher_data, creating nothing`, () => {
               const same = readAsData(name);
               fs.mkdirSync(path.join(root, name));
               const places = storePlaces(root, path.join(root, name, "mine"));
               if (!same) {
                  expect(prepareStoreDirectory(places)).toEqual({
                     created: true,
                  });
                  return;
               }
               const error = refusal(() => prepareStoreDirectory(places));
               expect(error?.message).toContain("is inside publisher_data/");
               expect(fs.readdirSync(path.join(root, name))).toEqual([]);
            });
         }
      });

      it.skipIf(process.platform === "win32")(
         "refuses a folder inside the folder a publisher_data link names",
         () => {
            fs.rmSync(path.join(root, "publisher_data"), { recursive: true });
            const disk = path.join(base, "disk");
            fs.mkdirSync(disk);
            fs.symlinkSync(disk, path.join(root, "publisher_data"));
            const error = refusal(() =>
               prepareStoreDirectory(
                  storePlaces(root, path.join(disk, "mine")),
               ),
            );
            expect(error?.message).toContain("is inside publisher_data/");
            expect(fs.readdirSync(disk)).toEqual([]);
         },
      );

      // The reset and a set-aside spare the entry of publisher_data named
      // exactly `.store`. A store the disk puts there under another entry, or
      // behind a link, is one they would delete or move while it is open.
      describe("at publisher_data/.store, once the folder exists", () => {
         const data = () => path.join(root, "publisher_data");
         const inside = (title: string, directory: () => string) => {
            const error = refusal(() =>
               prepareStoreDirectory(storePlaces(root, directory())),
            );
            expect(error?.code, title).toBe(
               "PUBLISHER_STORE_DIRECTORY_UNUSABLE",
            );
            expect(error?.message).toContain("is inside publisher_data/");
            expect(error?.message).toContain("named exactly");
         };

         it("refuses a folder the disk holds as .STORE, under either spelling, where it reads that as .store", () => {
            fs.mkdirSync(path.join(data(), ".STORE"));
            if (!fs.existsSync(path.join(data(), ".store"))) return;
            inside(".store", () => path.join(data(), ".store"));
            inside(".STORE", () => path.join(data(), ".STORE"));
            expect(fs.readdirSync(data())).toEqual([".STORE"]);
         });

         describe.skipIf(process.platform === "win32")("with a link", () => {
            it("refuses .store as a link to an environment's folder", () => {
               fs.mkdirSync(path.join(data(), "env1"));
               fs.symlinkSync(
                  path.join(data(), "env1"),
                  path.join(data(), ".store"),
               );
               inside(".store", () => path.join(data(), ".store"));
               inside("env1", () => path.join(data(), "env1"));
            });

            it("refuses .store as a link to publisher_data itself", () => {
               fs.symlinkSync(data(), path.join(data(), ".store"));
               inside(".store", () => path.join(data(), ".store"));
            });

            it("uses .store as a link to a disk outside publisher_data", () => {
               const disk = path.join(base, "disk");
               fs.mkdirSync(disk);
               fs.symlinkSync(disk, path.join(data(), ".store"));
               for (const directory of [path.join(data(), ".store"), disk]) {
                  expect(
                     prepareStoreDirectory(storePlaces(root, directory)),
                  ).toEqual({ created: false });
               }
            });

            it("uses publisher_data/.store through a link from outside", () => {
               fs.mkdirSync(path.join(data(), ".store"));
               const link = path.join(base, "link");
               fs.symlinkSync(path.join(data(), ".store"), link);
               expect(prepareStoreDirectory(storePlaces(root, link))).toEqual({
                  created: false,
               });
            });
         });
      });

      // A Linux server over a disk that ignores letter case gets a path
      // back as it was written, so only the disk's numbers say where a
      // folder is. A link stands in for such a name here: it is one folder
      // under two spellings on every disk.
      describe.skipIf(process.platform === "win32")(
         "when the resolved path is the path as written",
         () => {
            let spy: ReturnType<typeof spyOn> | undefined;
            let alias: string;
            beforeEach(() => {
               alias = path.join(root, "alias");
               fs.symlinkSync(path.join(root, "publisher_data"), alias);
               spy = spyOn(fs.realpathSync, "native").mockImplementation(((
                  p: fs.PathLike,
               ) => {
                  fs.statSync(p);
                  return path.resolve(String(p));
               }) as typeof fs.realpathSync.native);
            });
            afterEach(() => spy?.mockRestore());

            it("refuses a new folder two levels under publisher_data, and removes it", () => {
               fs.mkdirSync(path.join(alias, "env1"));
               const directory = path.join(alias, "env1", "mine");
               const error = refusal(() =>
                  prepareStoreDirectory(storePlaces(root, directory)),
               );
               expect(error?.message).toContain("is inside publisher_data/");
               expect(fs.existsSync(directory)).toBe(false);
            });

            it("refuses a folder under publisher_data that was there, and leaves it", () => {
               const directory = path.join(alias, "env1");
               fs.mkdirSync(directory);
               const error = refusal(() =>
                  prepareStoreDirectory(storePlaces(root, directory)),
               );
               expect(error?.message).toContain("is inside publisher_data/");
               expect(fs.existsSync(directory)).toBe(true);
            });

            it("keeps the code when the folder it made cannot be removed again", () => {
               const directory = path.join(alias, "mine");
               const rmdir = spyOn(fs, "rmdirSync").mockImplementation(() => {
                  throw Object.assign(new Error("not empty"), {
                     code: "ENOTEMPTY",
                  });
               });
               try {
                  const error = refusal(() =>
                     prepareStoreDirectory(storePlaces(root, directory)),
                  );
                  expect(error?.code).toBe(
                     "PUBLISHER_STORE_DIRECTORY_UNUSABLE",
                  );
                  expect(error?.message).toContain("is inside publisher_data/");
               } finally {
                  rmdir.mockRestore();
               }
            });
         },
      );

      it("does not take a folder on another disk for publisher_data when both give one file number", () => {
         const stat = fs.statSync;
         const data = path.join(root, "publisher_data");
         const spy = spyOn(fs, "statSync").mockImplementation(((
            p: fs.PathLike,
            options?: fs.StatSyncOptions,
         ) => {
            const s = stat(p, options) as fs.Stats | fs.BigIntStats;
            if (options?.bigint) {
               Object.defineProperty(s, "ino", { value: 5n });
               Object.defineProperty(s, "dev", {
                  value: String(p) === data ? 1n : 2n,
               });
            }
            return s;
         }) as typeof fs.statSync);
         try {
            expect(
               prepareStoreDirectory(
                  storePlaces(root, path.join(base, "store")),
               ),
            ).toEqual({ created: true });
         } finally {
            spy.mockRestore();
         }
      });

      // Windows reports a file number of 0 on some disks: two folders that
      // both say 0 are not thereby one folder.
      it("does not take two folders for one when the disk gives no file number", () => {
         const stat = fs.statSync;
         const spy = spyOn(fs, "statSync").mockImplementation(((
            p: fs.PathLike,
            options?: fs.StatSyncOptions,
         ) => {
            const s = stat(p, options) as fs.Stats | fs.BigIntStats;
            if (options?.bigint) {
               Object.defineProperty(s, "ino", { value: 0n });
               Object.defineProperty(s, "dev", { value: 7n });
            }
            return s;
         }) as typeof fs.statSync);
         try {
            expect(
               prepareStoreDirectory(
                  storePlaces(root, path.join(base, "store")),
               ),
            ).toEqual({ created: true });
            const error = refusal(() =>
               prepareStoreDirectory(
                  storePlaces(root, path.join(root, "publisher_data", "mine")),
               ),
            );
            expect(error?.message).toContain("is inside publisher_data/");
         } finally {
            spy.mockRestore();
         }
      });

      it("refuses a name inside publisher_data that begins with two dots: only .. itself leads out", () => {
         const places = storePlaces(
            root,
            path.join(root, "publisher_data", "..mine"),
         );
         const error = refusal(() => prepareStoreDirectory(places));
         expect(error?.code).toBe("PUBLISHER_STORE_DIRECTORY_UNUSABLE");
         expect(fs.existsSync(places.directory)).toBe(false);
      });

      describe.skipIf(process.platform === "win32")(
         "with the server root reached through a link",
         () => {
            let link: string;
            beforeEach(() => {
               link = path.join(base, "root-link");
               fs.symlinkSync(root, link);
            });

            it("refuses a folder inside publisher_data that does not exist yet, creating nothing", () => {
               const directory = path.join(link, "publisher_data", "mine");
               const error = refusal(() =>
                  prepareStoreDirectory(storePlaces(link, directory)),
               );
               expect(error?.code).toBe("PUBLISHER_STORE_DIRECTORY_UNUSABLE");
               expect(fs.existsSync(directory)).toBe(false);
            });

            for (const [title, spelled] of [
               ["the link", () => link],
               ["the real path", () => root],
            ] as const) {
               it(`allows publisher_data/.store spelled through ${title}, before and after it exists`, () => {
                  const places = storePlaces(
                     link,
                     path.join(spelled(), "publisher_data", ".store"),
                  );
                  expect(storeIsInData(places)).toBe(true);
                  expect(prepareStoreDirectory(places)).toEqual({
                     created: true,
                  });
                  expect(storeIsInData(places)).toBe(true);
                  expect(prepareStoreDirectory(places)).toEqual({
                     created: false,
                  });
               });
            }

            it("allows publisher_data/.store through the real path at a first start, before publisher_data exists", () => {
               fs.rmSync(path.join(root, "publisher_data"), {
                  recursive: true,
               });
               const places = storePlaces(
                  link,
                  path.join(root, "publisher_data", ".store"),
               );
               expect(prepareStoreDirectory(places)).toEqual({ created: true });
            });
         },
      );

      it.skipIf(process.platform === "win32")(
         "refuses a place inside publisher_data that a link outside it names",
         () => {
            fs.mkdirSync(path.join(root, "publisher_data", "env1"));
            const link = path.join(base, "link");
            fs.symlinkSync(path.join(root, "publisher_data", "env1"), link);
            const error = refusal(() =>
               prepareStoreDirectory(storePlaces(root, link)),
            );
            expect(error?.code).toBe("PUBLISHER_STORE_DIRECTORY_UNUSABLE");
         },
      );
   });

   describe("a directory with no store, beside package folders", () => {
      let directory: string;
      beforeEach(() => {
         directory = path.join(base, "store");
         fs.mkdirSync(directory);
      });
      const packageFolder = (environment = "env1", name = "pkg") =>
         fs.mkdirSync(
            path.join(root, "publisher_data", environment, name, "1.0.0"),
            { recursive: true },
         );
      const check = () =>
         refusal(() =>
            refuseStoreNotMoved(storePlaces(root, directory), never),
         );

      it("is refused: the store that describes them is somewhere else", () => {
         packageFolder();
         const error = check();
         expect(error?.code).toBe("PUBLISHER_STORE_NOT_MOVED");
         expect(error?.message).toContain(directory);
         expect(error?.message).toContain("env1/pkg");
         expect(error?.message).toContain("Check that store.directory names");
      });

      it("names the server root and the move to make when the store was left there", () => {
         packageFolder();
         fs.writeFileSync(path.join(root, "publisher.db"), "left behind");
         const error = check();
         expect(error?.code).toBe("PUBLISHER_STORE_NOT_MOVED");
         expect(error?.message).toContain(
            `There is a publisher.db in the server root ${root}`,
         );
         expect(error?.message).toContain(`into ${directory}`);
         expect(fs.readFileSync(path.join(root, "publisher.db"), "utf8")).toBe(
            "left behind",
         );
      });

      it("is refused when the server root holds a publisher.db and no package folder: a watched environment's store", () => {
         // Packages served from their source leave nothing in publisher_data,
         // and the root's store still holds what the API created.
         fs.writeFileSync(path.join(root, "publisher.db"), "left behind");
         const error = check();
         expect(error?.code).toBe("PUBLISHER_STORE_NOT_MOVED");
         expect(error?.message).toContain(
            `There is a publisher.db in the server root ${root}`,
         );
         expect(error?.message).not.toContain("package folders");
         expect(error?.message).not.toContain("initialize-storage");
      });

      it("names the unfinished set-aside in the server root when its journal is there", () => {
         packageFolder();
         fs.mkdirSync(path.join(root, ".unusable"));
         fs.writeFileSync(
            path.join(root, ".unusable", "in-progress.json"),
            "{}",
         );
         const message = check()?.message ?? "";
         expect(message).toContain(path.join(root, ".unusable"));
         expect(message).toContain("in-progress.json");
      });

      it("never offers the reset, which would delete those folders", () => {
         packageFolder();
         const message = check()?.message ?? "";
         expect(message).not.toContain("initialize-storage");
         expect(message).not.toContain("--init");
      });

      it("names five folders and counts the rest", () => {
         for (let i = 0; i < 7; i++) packageFolder("env1", `pkg${i}`);
         expect(check()?.message).toContain("env1/pkg4, and 2 more");
      });

      it("goes on when the directory holds a publisher.db", () => {
         packageFolder();
         fs.writeFileSync(path.join(directory, "publisher.db"), "db");
         expect(check()).toBeUndefined();
      });

      it("goes on at a first start: no package folder anywhere", () => {
         // What a start leaves that is not a package: an environment's own
         // files, and Publisher's dot folders.
         fs.mkdirSync(path.join(root, "publisher_data", ".compiled", "x"), {
            recursive: true,
         });
         fs.mkdirSync(path.join(root, "publisher_data", "env1", ".staging"), {
            recursive: true,
         });
         fs.writeFileSync(
            path.join(root, "publisher_data", "env1", "warehouse.duckdb"),
            "",
         );
         expect(check()).toBeUndefined();
      });

      it("does not count Publisher's own environment", () => {
         packageFolder("logs", "logs");
         expect(
            refusal(() =>
               refuseStoreNotMoved(
                  storePlaces(root, directory),
                  (dir) => path.basename(dir) === "logs",
               ),
            ),
         ).toBeUndefined();
      });

      it("checks nothing for a store kept in the server root", () => {
         packageFolder();
         expect(
            refusal(() => refuseStoreNotMoved(storePlaces(root), never)),
         ).toBeUndefined();
      });
   });
});
