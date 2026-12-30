// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";

import { internalErrorToHttpError } from "../../errors";
import { PackageLoadProtocolError } from "../package/load/protocol_decode";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import { Environment } from "./environment";
import { ExtractDeclarationError } from "../extracts/extract_binding";

/**
 * A package-scope compile reads the load worker's failure as a load or
 * publish reads it: an extract declaration the load cannot bind keeps its 400
 * findings, and a protocol mismatch its 500. Only an infrastructure failure
 * reads as a worker outage (503) a retry would clear.
 */
describe("compile scope package reads a load failure as the load does", () => {
   // A pool of this file's own, cleared after it: the spy below leaves the
   // instance it patched with an own loadPackage, which would shadow a later
   // file's spy on PackageLoadPool.prototype.
   const loads = usePackageLoadPool();
   let rootDir: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-cx-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("e", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, {
            "m.malloy": `source: t is duckdb.sql("SELECT 1 AS a")\n`,
         }),
      );
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   /** The status a package-scope compile answers when the load job rejects with `error`. */
   async function statusWhenLoadRejects(error: Error): Promise<unknown> {
      const loadPackage = spyOn(loads.pool, "loadPackage").mockImplementation(
         () => Promise.reject(error),
      );
      try {
         return await env
            .compileSource(
               "pkg",
               "m.malloy",
               undefined,
               false,
               undefined,
               "package",
            )
            .then(
               () => undefined,
               (thrown: unknown) => thrown,
            );
      } finally {
         loadPackage.mockRestore();
      }
   }

   it("an unbindable extract declaration answers its 400 findings, not a 503", async () => {
      const declaration = new ExtractDeclarationError([
         {
            code: "extract-into-invalid",
            modelPath: "m.malloy",
            message:
               "#(extract) on q: into= must name a managed database's connection",
         },
      ] as ConstructorParameters<typeof ExtractDeclarationError>[0]);
      const refused = await statusWhenLoadRejects(declaration);
      expect(refused).toBe(declaration);
      expect(
         internalErrorToHttpError(refused as Error, { log: false }).status,
      ).toBe(400);
   });

   it("a worker protocol mismatch is not reported as a retryable outage", async () => {
      const mismatch = new PackageLoadProtocolError("unexpected shape");
      const refused = await statusWhenLoadRejects(mismatch);
      expect(refused).toBe(mismatch);
   });
});
