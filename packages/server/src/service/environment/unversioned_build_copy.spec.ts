// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A build of an unversioned package runs through the copy that served when
 * it started. A reload that replaced that copy released its connections on
 * the retired-generation drain timer, while the build still ran through
 * them, and the build failed. The replaced copy is now held until the build
 * settles, as a version's copy already is (registerVersionBuild).
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { Environment } from "./environment";
import { parsePackageName } from "../core/identity";
import { writePackageFiles } from "../../test_helpers/temp_package";

const MODEL = `source: base is duckdb.sql("SELECT 1 AS a")\n`;

type Drains = { releaseAllRetiredConnectionGenerations(): Promise<void> };

describe("an unversioned package reloaded while it builds", () => {
   let root: string;
   let env: Environment;

   beforeEach(async () => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "unversioned-build-copy-")),
      );
      const source = path.join(root, "source");
      writePackageFiles(source, { "m.malloy": MODEL }, { name: "pkg" });
      fs.mkdirSync(path.join(root, "env"));
      env = await Environment.create("testEnv", path.join(root, "env"), []);
      await env.installPackage("pkg", async (staging) =>
         fs.cpSync(source, staging, { recursive: true }),
      );
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => {});
      fs.rmSync(root, { recursive: true, force: true });
   });

   it("keeps the copy the build runs through until the build settles", async () => {
      const building = env.peekPackage("pkg")!;
      const released = spyOn(building, "releaseConnections");
      const release = env.registerUnversionedBuild("pkg");

      await env.getPackage(parsePackageName("pkg"), true);
      expect(env.peekPackage("pkg")).not.toBe(building);
      // The drain timer fires (or anything else drains retired copies).
      await (env as unknown as Drains).releaseAllRetiredConnectionGenerations();
      expect(released).not.toHaveBeenCalled();

      release();
      await (env as unknown as Drains).releaseAllRetiredConnectionGenerations();
      expect(released).toHaveBeenCalledTimes(1);
   });

   it("releases a copy held for a running build when the environment closes", async () => {
      const building = env.peekPackage("pkg")!;
      const released = spyOn(building, "releaseConnections");
      const release = env.registerUnversionedBuild("pkg");
      await env.getPackage(parsePackageName("pkg"), true);

      await env.closeAllConnections();
      expect(released).toHaveBeenCalledTimes(1);
      // The build settling afterwards releases nothing more.
      release();
      await (env as unknown as Drains).releaseAllRetiredConnectionGenerations();
      expect(released).toHaveBeenCalledTimes(1);
   });

   it("drains a replaced copy at once when no build runs", async () => {
      const replaced = env.peekPackage("pkg")!;
      const released = spyOn(replaced, "releaseConnections");
      await env.getPackage(parsePackageName("pkg"), true);
      await (env as unknown as Drains).releaseAllRetiredConnectionGenerations();
      expect(released).toHaveBeenCalledTimes(1);
   });
});
