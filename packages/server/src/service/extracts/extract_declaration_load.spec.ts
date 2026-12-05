// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package whose extract declarations cannot be bound fails its load as the
 * caller's to fix, a 400, on every surface that reports the load: never as a
 * worker pool outage a retry would clear.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { internalErrorToHttpError } from "../../errors";
import { classifyToolError } from "../../mcp/handler_utils";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment";
import { packageLoadProblems } from "../environment_store";
import { ExtractDeclarationError } from "./extract_binding";

const FILES = {
   "m.malloy": `source: t is duckdb.sql("SELECT 1 AS a")\n`,
   "n.malloynb": `>>>malloy\n#(extract) into="duckdb.x"\nquery: q is duckdb.sql("SELECT 1 AS a") -> { select: * }\n`,
};

const MESSAGE =
   "The package's #(extract) declarations cannot be bound:\n" +
   "n.malloynb: [extract-in-notebook] #(extract) is declared in a notebook, where it is never bound: declare it in a .malloy file";

describe("a package whose extract declarations cannot be bound", () => {
   let rootDir: string;
   let envPath: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(
         path.join(os.tmpdir(), "publisher-extract-load-"),
      );
      envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("e", envPath, []);
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("fails a publish with the declaration error's 400, over REST and MCP", async () => {
      const refused = await env
         .installPackage("pkg", async (stagingPath) =>
            writePackageFiles(stagingPath, FILES),
         )
         .then(
            () => undefined,
            (error: unknown) => error,
         );
      expect(refused).toBeInstanceOf(ExtractDeclarationError);
      expect(
         internalErrorToHttpError(refused as Error, { log: false }),
      ).toEqual({ status: 400, json: { code: 400, message: MESSAGE } });
      expect(
         classifyToolError("reloadPackage", "e/pkg", refused).message,
      ).toContain(MESSAGE);
   });

   it("records a configured package's failed load under /status loadErrors with the declaration's message, not as transient", async () => {
      writePackageFiles(path.join(envPath, "pkg"), FILES);
      env.registerConfiguredPackage("pkg");
      expect(await env.listPackages()).toEqual([]);
      const [entry, ...rest] = packageLoadProblems("e", env);
      expect(rest).toEqual([]);
      expect(entry.package).toBe("pkg");
      expect(entry.message).toContain(MESSAGE);
      expect(entry.message).not.toContain("worker pool");
      expect(entry.transient).toBeUndefined();
   });
});
