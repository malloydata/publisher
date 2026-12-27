// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An in-place reload (a manifest rebind's recompile) adopts the extract
 * binding its compile ran under only when it installs the models compiled
 * under it. One cancelled after its worker returned, before it installs,
 * leaves the package's binder on the binding the served models were compiled
 * under.
 *
 * Driven on a real Package in a real Environment; the reload's client leaves
 * once its report discovery, a main-thread phase after the compile, starts.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";
import { ExtractBinder, extractBinderOf } from "../extracts/extract_binding";
import { parsePackageName } from "../core/identity";
import { Package } from "./package";
import {
   packageLoadSignal,
   withPackageLoadDeadline,
} from "../sessions/package_load_deadline";

const MODEL = `source: ones is duckdb.sql("SELECT 1 AS x")\n`;

describe("an in-place reload's extract binding", () => {
   let rootDir: string;
   let env: Environment;
   let pkg: Package;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-adopt-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, { "m.malloy": MODEL }),
      );
      pkg = await env.getPackage(parsePackageName("pkg"), false);
      expect(extractBinderOf(pkg.getMalloyConfig())).toBeInstanceOf(
         ExtractBinder,
      );
   });

   afterEach(async () => {
      await env.closeAllConnections().catch(() => {});
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("is adopted when the reload installs its models", async () => {
      const adopt = spyOn(ExtractBinder.prototype, "adopt");
      try {
         await pkg.reloadAllModels({});
         expect(adopt).toHaveBeenCalledTimes(1);
      } finally {
         adopt.mockRestore();
      }
   });

   it("is not adopted by a reload cancelled after its compile, before it installs", async () => {
      const served = pkg.getModel("m.malloy");
      const adopt = spyOn(ExtractBinder.prototype, "adopt");
      // Report discovery runs after the worker returned and before the
      // install: held there until the load is cancelled.
      const proto = Package.prototype as unknown as {
         discoverReportsIn: (...args: unknown[]) => Promise<unknown>;
      };
      const original = proto.discoverReportsIn;
      // A client that leaves once discovery has started: the cancel lands
      // in that phase, however long the compile before it took.
      const client = new AbortController();
      const left = new Error("the client left");
      const discovery = spyOn(proto, "discoverReportsIn").mockImplementation(
         async function (this: unknown, ...args: unknown[]) {
            const signal = packageLoadSignal();
            client.abort(left);
            await new Promise<void>((resolve) => {
               if (!signal || signal.aborted) resolve();
               else signal.addEventListener("abort", () => resolve());
            });
            return original.apply(this, args);
         },
      );
      try {
         const failure = await withPackageLoadDeadline(
            "pkg",
            () => pkg.reloadAllModels({}),
            { disconnect: client.signal },
         ).catch((error: unknown) => error);
         expect(failure).toBe(left);
         expect(discovery).toHaveBeenCalledTimes(1);
         expect(adopt).not.toHaveBeenCalled();
         expect(pkg.getModel("m.malloy")).toBe(served);
      } finally {
         discovery.mockRestore();
         adopt.mockRestore();
      }
   });
});
