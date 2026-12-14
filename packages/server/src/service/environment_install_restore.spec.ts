// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An install's rollback puts the previous tree back through its restore name
 * in `.retired/`, so a crash mid-restore never leaves a package with no tree:
 * the next boot's sweep finishes the restore before it removes what is left.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as crypto from "crypto";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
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
      const dir = path.join(
         envPath,
         ".retired",
         `restore-${crypto.randomUUID()}-${packageName}`,
      );
      await fs.mkdir(dir, { recursive: true });
      await fs.writeFile(path.join(dir, "model.malloy"), text);
   }

   const model = (packageName: string) =>
      fs.readFile(path.join(envPath, packageName, "model.malloy"), "utf-8");

   it("puts the tree back when the crash came after the canonical tree was moved aside", async () => {
      await restoring("my-pkg", "previous");
      await Environment.sweepStaleInstallDirs(envPath);
      expect(await model("my-pkg")).toBe("previous");
      expect(await fs.readdir(envPath)).toEqual(["my-pkg"]);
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
      expect(await fs.readdir(envPath)).toEqual(["pkg"]);
   });

   it("leaves a deleted package's retired tree to the sweep", async () => {
      // A delete renames the tree aside with no restore name: never brought back.
      const retired = path.join(
         envPath,
         ".retired",
         `pkg-${crypto.randomUUID()}`,
      );
      await fs.mkdir(retired, { recursive: true });
      await Environment.sweepStaleInstallDirs(envPath);
      expect(await fs.readdir(envPath)).toEqual([]);
   });
});
