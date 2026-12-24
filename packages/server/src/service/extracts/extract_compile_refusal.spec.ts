// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An append-scope compile of a model whose saved text is not the text its
 * extracts were bound from (an edit not yet reloaded) answers the re-root's
 * own 424, naming the file and saying to reload, not a generic 400.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { internalErrorToHttpError } from "../../errors";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";
import {
   ExtractBinder,
   ExtractRerootTextChangedError,
} from "./extract_binding";

describe("an append-scope compile the re-root refuses", () => {
   let rootDir: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(
         path.join(os.tmpdir(), "publisher-extract-compile-"),
      );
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

   it("answers its 424 and reason", async () => {
      // The binder's refusal itself is extract_binding.spec.ts's to prove.
      const reroot = spyOn(
         ExtractBinder.prototype,
         "rerootedText",
      ).mockImplementation(async (modelPath: string) => {
         throw new ExtractRerootTextChangedError(modelPath);
      });
      try {
         const refused = await env
            .compileSource(
               "pkg",
               "m.malloy",
               "query: q is t -> { select: a }",
               false,
               undefined,
               "append",
            )
            .then(
               () => undefined,
               (error: unknown) => error,
            );
         expect(refused).toBeInstanceOf(ExtractRerootTextChangedError);
         expect(
            internalErrorToHttpError(refused as Error, { log: false }),
         ).toEqual({
            status: 424,
            json: {
               code: 424,
               message:
                  "m.malloy is not the text its extracts were bound from, so its extract targets cannot be answered from their copies here, and are never answered live: reload the package",
               retry: "none",
               scope: "all",
            },
         });
      } finally {
         reroot.mockRestore();
      }
   });
});
