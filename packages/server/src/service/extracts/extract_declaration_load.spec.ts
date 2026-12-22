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
import { Environment } from "../environment/environment";
import { parsePackageName } from "../core/identity";
import { packageLoadProblems } from "../server_root/environment_store";
import { ExtractDeclarationError } from "./extract_binding";

const FILES = {
   "m.malloy": `#(extract) into="lake.orders"\nquery: q is duckdb.sql("SELECT 1 AS a") -> { select: * }\n`,
};

const UNCONFIGURED =
   "lake.orders: lake is not a connection this environment configures (it may still be being created): configure the managed database lake, or name one this environment has in into=";

const MESSAGE =
   "The package's #(extract) declarations cannot be bound:\n" +
   `m.malloy:2: [extract-destination-unconfigured] ${UNCONFIGURED}`;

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
      ).toEqual({
         status: 400,
         json: {
            code: 400,
            message: MESSAGE,
            retry: "none",
            scope: "all",
            extractFindings: [
               expect.objectContaining({
                  code: "extract-destination-unconfigured",
                  modelPath: "m.malloy",
                  message: UNCONFIGURED,
               }),
            ],
         },
      });
      expect(
         classifyToolError("reloadPackage", "e/pkg", refused).message,
      ).toContain(MESSAGE);
   });

   it("refuses a typed query_metadata value at its note's line, with the value to write", async () => {
      const refused = await env
         .installPackage("pkg", async (stagingPath) =>
            writePackageFiles(stagingPath, {
               "m.malloy": `source: t is duckdb.sql("SELECT 1 AS a")\n#(extract) into="duckdb.x" query_metadata.cost_center=42\nquery: q is t -> { select: * }\n`,
            }),
         )
         .then(
            () => undefined,
            (error: unknown) => error,
         );
      expect(refused).toBeInstanceOf(ExtractDeclarationError);
      expect((refused as Error).message).toContain(
         'm.malloy:2: [query-metadata-invalid] #(extract) on q: `query_metadata.cost_center` must be a plain name with a string value; write `query_metadata.cost_center="42"`',
      );
   });

   it("records a configured package's failed load under /status loadErrors with the declaration's message, not as transient", async () => {
      writePackageFiles(path.join(envPath, "pkg"), FILES);
      env.registerConfiguredPackage("pkg");
      // The boot loads configured packages; a listing only reports them, and
      // leaves out one whose load failed.
      await env.loadRegisteredPackages();
      expect(await env.listPackages()).toEqual([]);
      const [entry, ...rest] = packageLoadProblems("e", env);
      expect(rest).toEqual([]);
      expect(entry.package).toBe("pkg");
      expect(entry.message).toContain(MESSAGE);
      expect(entry.message).not.toContain("worker pool");
      expect(entry.transient).toBeUndefined();
   });

   it("F-53: an into= naming a connection the environment does not have is extract-destination-unconfigured, naming it in the message, the body and /status", async () => {
      const files = {
         "m.malloy": `#(extract) into="lake.orders"\nquery: q is duckdb.sql("SELECT 1 AS a") -> { select: * }\n`,
      };
      const finding = {
         code: "extract-destination-unconfigured",
         modelPath: "m.malloy",
         line: 2,
         message:
            "lake.orders: lake is not a connection this environment configures (it may still be being created): configure the managed database lake, or name one this environment has in into=",
         connection: "lake",
         into: { connection: "lake", table: "orders" },
      };
      const refused = await env
         .installPackage("pkg", async (stagingPath) =>
            writePackageFiles(stagingPath, files),
         )
         .then(
            () => undefined,
            (error: unknown) => error,
         );
      expect(refused).toBeInstanceOf(ExtractDeclarationError);
      expect(
         internalErrorToHttpError(refused as Error, { log: false }),
      ).toEqual({
         status: 400,
         json: {
            code: 400,
            message:
               "The package's #(extract) declarations cannot be bound:\n" +
               `m.malloy:2: [extract-destination-unconfigured] ${finding.message}`,
            retry: "none",
            scope: "all",
            extractFindings: [finding],
         },
      });
      writePackageFiles(path.join(envPath, "cfg"), files);
      env.registerConfiguredPackage("cfg");
      await env.loadRegisteredPackages();
      const [entry] = packageLoadProblems("e", env);
      expect(entry.package).toBe("cfg");
      expect(entry.extractFindings).toEqual([finding]);
   });

   it("F-53: a reload that fails on a declaration keeps serving, its stale /status entry listing the findings", async () => {
      writePackageFiles(path.join(envPath, "live"), {
         "m.malloy": `source: t is duckdb.sql("SELECT 1 AS a")\n`,
      });
      env.registerConfiguredPackage("live");
      await env.loadRegisteredPackages();
      expect(packageLoadProblems("e", env)).toEqual([]);
      await fs.writeFile(
         path.join(envPath, "live", "m.malloy"),
         `#(extract) into="lake.orders"\nquery: q is duckdb.sql("SELECT 1 AS a") -> { select: * }\n`,
      );
      const refused = await env.getPackage(parsePackageName("live"), true).then(
         () => undefined,
         (error: unknown) => error,
      );
      expect(refused).toBeInstanceOf(ExtractDeclarationError);
      const [entry] = packageLoadProblems("e", env);
      expect(entry).toMatchObject({ package: "live", stale: true });
      expect(entry.extractFindings).toEqual([
         expect.objectContaining({
            code: "extract-destination-unconfigured",
            connection: "lake",
         }),
      ]);
   });

   const DECLARING = `#(extract) into="duckdb.x"\nquery: q is duckdb.sql("SELECT 1 AS a") -> { select: * }\n`;

   for (const [what, files] of [
      [
         "a .txt file",
         { "m.malloy": `import "i.txt"\nsource: t is q\n`, "i.txt": DECLARING },
      ],
      [
         "a dot directory",
         {
            "m.malloy": `import ".hidden/i.malloy"\nsource: t is q\n`,
            ".hidden/i.malloy": DECLARING,
         },
      ],
   ] as const) {
      it(`reads a declaration a model imports from ${what}, never serving its target live`, async () => {
         const refused = await env
            .installPackage("pkg", async (stagingPath) =>
               writePackageFiles(stagingPath, files),
            )
            .then(
               () => undefined,
               (error: unknown) => error,
            );
         expect(refused).toBeInstanceOf(ExtractDeclarationError);
         expect((refused as Error).message).toContain("[extract-into-invalid]");
      });
   }

   it("refuses a model that imports a declaration from outside the package", async () => {
      await fs.writeFile(path.join(envPath, "outside.malloy"), DECLARING);
      const refused = await env
         .installPackage("pkg", async (stagingPath) =>
            writePackageFiles(stagingPath, {
               "m.malloy": `import "../outside.malloy"\nsource: t is q\n`,
            }),
         )
         .then(
            () => undefined,
            (error: unknown) => error,
         );
      expect(refused).toBeInstanceOf(Error);
      expect(String((refused as Error).message)).toContain(
         "imports must stay inside the package",
      );
   });

   for (const line of [
      "import i.malloy",
      'import "i.malloy',
      "import",
      "import `i.txt`",
   ]) {
      it(`fails a model with the malformed import ${JSON.stringify(line)} as Malloy's syntax error, not a retryable 503`, async () => {
         const refused = await env
            .installPackage("pkg", async (stagingPath) =>
               writePackageFiles(stagingPath, {
                  "m.malloy": `${line}\nsource: t is duckdb.sql("SELECT 1 AS a")\n`,
                  "i.malloy": `source: u is duckdb.sql("SELECT 1 AS a")\n`,
               }),
            )
            .then(
               () => undefined,
               (error: unknown) => error,
            );
         const answer = internalErrorToHttpError(refused as Error, {
            log: false,
         });
         expect([line, answer.status]).not.toEqual([line, 503]);
         expect(answer.status).toBeLessThan(500);
         expect(answer.json.message).toContain("m.malloy");
         expect(answer.json.message).toContain("unexpected");
      });
   }
});
