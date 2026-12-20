// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An install's rollback puts the previous tree back through a `.restoring/`
 * entry, so a crash mid-restore never leaves a package with no tree: the next
 * boot's sweep finishes the restore before it removes what is left. The
 * entry is a namespace of its own, so no ordinary retirement reads as one.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as crypto from "crypto";
import * as fs from "fs/promises";
import { promises as fsp } from "fs";
import * as os from "os";
import * as path from "path";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "./environment";

describe("a boot after an interrupted install rollback", () => {
   let envPath: string;

   beforeEach(async () => {
      envPath = path.join(
         await fs.mkdtemp(path.join(os.tmpdir(), "publisher-restore-")),
         "env",
      );
      await fs.mkdir(envPath, { recursive: true });
   });

   afterEach(async () => {
      await fs.rm(path.dirname(envPath), { recursive: true, force: true });
   });

   async function restoring(packageName: string, text: string) {
      const entry = path.join(envPath, ".restoring", crypto.randomUUID());
      await fs.mkdir(path.join(entry, "tree"), { recursive: true });
      await fs.writeFile(path.join(entry, "package"), packageName);
      await fs.writeFile(path.join(entry, "tree", "model.malloy"), text);
      return entry;
   }

   const model = (packageName: string) =>
      fs.readFile(path.join(envPath, packageName, "model.malloy"), "utf-8");

   it("puts the tree back when the crash came after the canonical tree was moved aside", async () => {
      await restoring("my-pkg", "previous");
      await Environment.sweepStaleInstallDirs(envPath);
      expect(await model("my-pkg")).toBe("previous");
      expect((await fs.readdir(envPath)).sort()).toEqual([
         ".restoring",
         "my-pkg",
      ]);
      expect(await fs.readdir(path.join(envPath, ".restoring"))).toEqual([]);
   });

   it("puts the tree back over the rolled-back install's tree, which it removes", async () => {
      await restoring("pkg", "previous");
      await fs.mkdir(path.join(envPath, "pkg"), { recursive: true });
      await fs.writeFile(
         path.join(envPath, "pkg", "model.malloy"),
         "rolled back",
      );
      await Environment.sweepStaleInstallDirs(envPath);
      expect(await model("pkg")).toBe("previous");
      expect((await fs.readdir(envPath)).sort()).toEqual([".restoring", "pkg"]);
   });

   it("leaves a deleted package's retired tree to the sweep", async () => {
      // A delete renames the tree aside into .retired/: never brought back.
      const retired = path.join(
         envPath,
         ".retired",
         `pkg-${crypto.randomUUID()}`,
      );
      await fs.mkdir(retired, { recursive: true });
      await Environment.sweepStaleInstallDirs(envPath);
      expect(await fs.readdir(envPath)).toEqual([]);
   });

   it("never reads a retired package whose name starts with restore- as a restore", async () => {
      // Deleting `restore-foo` retires it to `.retired/restore-foo-<uuid>`;
      // the last characters of that uuid must not name a package to replace.
      const uuid = crypto.randomUUID();
      const victim = uuid.slice(-3);
      await fs.mkdir(path.join(envPath, ".retired", `restore-foo-${uuid}`), {
         recursive: true,
      });
      await fs.mkdir(path.join(envPath, victim), { recursive: true });
      await fs.writeFile(path.join(envPath, victim, "model.malloy"), "mine");
      await Environment.sweepStaleInstallDirs(envPath);
      expect(await model(victim)).toBe("mine");
      expect(await fs.readdir(envPath)).toEqual([victim]);
   });

   it("brings back a package whose name is too long to fit in a retired entry's name", async () => {
      const longName = "p".repeat(240);
      await restoring(longName, "previous");
      await Environment.sweepStaleInstallDirs(envPath);
      expect(await model(longName)).toBe("previous");
   });

   it("keeps an entry it cannot finish for the next boot, and the canonical tree where it stood", async () => {
      const entry = await restoring("../escape", "previous");
      await fs.mkdir(path.join(envPath, "pkg"), { recursive: true });
      await Environment.sweepStaleInstallDirs(envPath);
      expect(
         await fs.readFile(path.join(entry, "tree", "model.malloy"), "utf-8"),
      ).toBe("previous");
   });

   it("removes an entry whose tree never moved in", async () => {
      const entry = path.join(envPath, ".restoring", crypto.randomUUID());
      await fs.mkdir(entry, { recursive: true });
      await fs.writeFile(path.join(entry, "package"), "pkg");
      await Environment.sweepStaleInstallDirs(envPath);
      expect(await fs.readdir(path.join(envPath, ".restoring"))).toEqual([]);
   });

   it("keeps an entry whose tree it cannot read, rather than read it as gone", async () => {
      const entry = await restoring("pkg", "previous");
      const realStat = fsp.stat;
      const stat = spyOn(fsp, "stat").mockImplementation((async (
         target: Parameters<typeof fsp.stat>[0],
         ...rest: unknown[]
      ) => {
         if (String(target) === path.join(entry, "tree")) {
            throw Object.assign(new Error("I/O error"), { code: "EIO" });
         }
         return (realStat as (...a: unknown[]) => unknown)(target, ...rest);
      }) as typeof fsp.stat);
      try {
         await Environment.sweepStaleInstallDirs(envPath);
      } finally {
         stat.mockRestore();
      }
      expect(
         await fs.readFile(path.join(entry, "tree", "model.malloy"), "utf-8"),
      ).toBe("previous");
   });

   it("puts the previous tree back after a crash during the install's bind, before it committed", async () => {
      // The disk as a crash during the candidate's bind leaves it, copied
      // at that moment; the next boot is the sweep over that copy.
      const crashed = path.join(path.dirname(envPath), "crashed");
      const env = await Environment.create("testEnv", envPath, []);
      try {
         await env.installPackage("pkg", async (stagingPath) =>
            writePackageFiles(stagingPath, {
               "model.malloy": `source: x is duckdb.sql("SELECT 1 AS previous")\n`,
            }),
         );
         const internals = Environment.prototype as unknown as {
            prepareServeBindings: (...args: unknown[]) => Promise<unknown>;
         };
         const bind = internals.prepareServeBindings;
         const snapshot = spyOn(
            internals,
            "prepareServeBindings",
         ).mockImplementation(async function (
            this: unknown,
            ...args: unknown[]
         ) {
            await fs.cp(envPath, crashed, { recursive: true });
            return bind.apply(this, args);
         });
         try {
            await env.installPackage("pkg", async (stagingPath) =>
               writePackageFiles(stagingPath, {
                  "model.malloy": `source: x is duckdb.sql("SELECT 2 AS candidate")\n`,
               }),
            );
            expect(snapshot).toHaveBeenCalled();
         } finally {
            snapshot.mockRestore();
         }
         // The install committed: the candidate serves, and nothing is left
         // for a later boot to put back over it.
         expect(await model("pkg")).toContain("candidate");
         expect(
            await fs.readdir(path.join(envPath, ".restoring")).catch(() => []),
         ).toEqual([]);
      } finally {
         await env.closeAllConnections();
      }
      await Environment.sweepStaleInstallDirs(crashed);
      expect(
         await fs.readFile(path.join(crashed, "pkg", "model.malloy"), "utf-8"),
      ).toContain("previous");
      await Environment.sweepStaleInstallDirs(envPath);
      expect(await model("pkg")).toContain("candidate");
   });

   it("drops an unfinished restore once a later install commits, so the next boot keeps the new tree", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      try {
         // An earlier boot could not finish this restore and kept it.
         await restoring("pkg", "previous");
         await env.installPackage("pkg", async (stagingPath) =>
            writePackageFiles(stagingPath, {
               "model.malloy": `source: x is duckdb.sql("SELECT 1 AS n")\n`,
            }),
         );
      } finally {
         await env.closeAllConnections();
      }
      await Environment.sweepStaleInstallDirs(envPath);
      expect(await model("pkg")).toContain("SELECT 1 AS n");
   });

   it("keeps the committed tree when the install could neither retire the previous tree nor remove its entry", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      try {
         await env.installPackage("pkg", async (stagingPath) =>
            writePackageFiles(stagingPath, {
               "model.malloy": `source: x is duckdb.sql("SELECT 1 AS previous")\n`,
            }),
         );
         // The previous tree is busy: it cannot be moved on, or removed.
         const restoringRoot = path.join(envPath, ".restoring");
         const realRename = fsp.rename;
         const realRm = fsp.rm;
         const rename = spyOn(fsp, "rename").mockImplementation((async (
            from: string,
            to: string,
         ) => {
            if (String(from).startsWith(restoringRoot)) {
               throw Object.assign(new Error("busy"), { code: "EBUSY" });
            }
            return realRename(from, to);
         }) as typeof fsp.rename);
         const rm = spyOn(fsp, "rm").mockImplementation((async (
            target: string,
            options?: Parameters<typeof fsp.rm>[1],
         ) => {
            if (String(target).startsWith(restoringRoot)) {
               throw Object.assign(new Error("busy"), { code: "EBUSY" });
            }
            return realRm(target, options);
         }) as typeof fsp.rm);
         try {
            await env.installPackage("pkg", async (stagingPath) =>
               writePackageFiles(stagingPath, {
                  "model.malloy": `source: x is duckdb.sql("SELECT 2 AS candidate")\n`,
               }),
            );
         } finally {
            rm.mockRestore();
            rename.mockRestore();
         }
         expect(await fs.readdir(restoringRoot)).toHaveLength(1);
      } finally {
         await env.closeAllConnections();
      }
      await Environment.sweepStaleInstallDirs(envPath);
      expect(await model("pkg")).toContain("candidate");
      expect(await fs.readdir(path.join(envPath, ".restoring"))).toEqual([]);
   });
});

describe("a boot after an interrupted download of a configured location", () => {
   it("removes the shared download and the archive beside it, whatever location they were hashed from", async () => {
      const envPath = path.join(
         await fs.mkdtemp(path.join(os.tmpdir(), "publisher-temp-")),
         "env",
      );
      try {
         await fs.mkdir(path.join(envPath, ".temp_0123456789abcdef"), {
            recursive: true,
         });
         await fs.writeFile(
            path.join(envPath, ".temp_0123456789abcdef.zip"),
            "PK",
         );
         // Not a download's: a package folder that only starts alike stays.
         await fs.mkdir(path.join(envPath, ".temp_notes"));
         await Environment.sweepStaleInstallDirs(envPath);
         expect(await fs.readdir(envPath)).toEqual([".temp_notes"]);
      } finally {
         await fs.rm(path.dirname(envPath), { recursive: true, force: true });
      }
   });
});
