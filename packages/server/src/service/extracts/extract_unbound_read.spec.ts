// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whatever way a compile reaches a file, the file holding an extract note
 * the load did not bind is never compiled: the package's reader refuses it,
 * in the load worker and on the main thread. The scan's own import walk
 * only plans the binding; this is the guarantee.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { MalloyConfig } from "@malloydata/malloy";
import {
   internalErrorToHttpError,
   UnconfiguredConnectionError,
} from "../../errors";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { testImportOf } from "../../test_helpers/test_file_url";
import { compileURL } from "../core/compile_root";
import { Environment } from "../environment/environment";
import { snapshotsChangingTables } from "../materialization/run/extract_catalog";
import {
   createModelRuntime,
   makeHydrationRuntime,
} from "../model/model_runtime";
import { ExtractBinder } from "./extract_binding";
import { NO_EXTRACTS, type ExtractScan } from "./extract_scan";

const DECLARING = `#(extract) into="duckdb.x"\nquery: q is duckdb.sql("SELECT 1 AS a") -> { select: * }\n`;
const REFUSED =
   "i.txt: [extract-invalid] declares an extract the package's load did not bind, so it is never compiled";

/** An import by the package's own folder is refused whatever its file holds. */
const OWN_FOLDER = "the import names the package's own folder";

describe("a file holding an extract note the load did not bind", () => {
   let realDir: string;
   let linkDir: string;
   let env: Environment;

   beforeEach(async () => {
      // The environment under a link, so the package has two spellings.
      realDir = await fs.realpath(
         await fs.mkdtemp(path.join(os.tmpdir(), "publisher-unbound-")),
      );
      linkDir = `${realDir}-link`;
      await fs.symlink(realDir, linkDir);
      const envPath = path.join(linkDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("e", envPath, []);
   });

   afterEach(async () => {
      await fs.rm(linkDir, { force: true }).catch(() => {});
      await fs.rm(realDir, { recursive: true, force: true }).catch(() => {});
   });

   async function refusalOf(files: Record<string, string>) {
      const refused = await env
         .installPackage("pkg", async (stagingPath) =>
            writePackageFiles(stagingPath, files),
         )
         .then(
            () => undefined,
            (error: unknown) => error,
         );
      expect(refused).toBeInstanceOf(Error);
      return internalErrorToHttpError(refused as Error, { log: false });
   }

   it("reads one a model imports in a triple-quoted string as any other", async () => {
      const answer = await refusalOf({
         "m.malloy": `import """i.txt"""\nsource: t is q\n`,
         "i.txt": DECLARING,
      });
      expect(answer.status).toBe(400);
      expect(answer.json.message).toContain(
         "i.txt:2: [extract-into-invalid] #(extract) on q: into= must name",
      );
   });

   it("fails the load when a model imports it through the package's realpath", async () => {
      const answer = await refusalOf({
         "m.malloy": `${testImportOf(path.join(realDir, "env", "pkg", "i.txt"))}\nsource: t is q\n`,
         "i.txt": DECLARING,
      });
      expect(answer.status).toBe(424);
      expect(answer.json.message).toContain(OWN_FOLDER);
   });

   it("fails the load for any declaration the scan missed, however it was reached", async () => {
      const missed = spyOn(ExtractBinder.prototype, "scan").mockImplementation(
         async () => NO_EXTRACTS,
      );
      try {
         const answer = await refusalOf({
            "m.malloy": `import "i.txt"\nsource: t is q\n`,
            "i.txt": DECLARING,
         });
         expect(answer.status).toBe(424);
         expect(answer.json.message).toContain(REFUSED);
      } finally {
         missed.mockRestore();
      }
   });

   /** How a load, or a publish's dry run, whose scan misses every declaration refuses `files`. */
   async function refusalMissed(
      files: Record<string, string>,
      via: "load" | "dry run" = "load",
   ) {
      const missed = spyOn(ExtractBinder.prototype, "scan").mockImplementation(
         async () => NO_EXTRACTS,
      );
      try {
         if (via === "load") return await refusalOf(files);
         const refused = await env
            .dryRunInstall(
               "pkg",
               async (stagingPath) =>
                  writePackageFiles(stagingPath, files, {
                     manifest: { name: "pkg", version: "1.0.0" },
                  }),
               { describe: () => undefined },
            )
            .then(
               () => undefined,
               (error: unknown) => error,
            );
         expect(refused).toBeInstanceOf(Error);
         return internalErrorToHttpError(refused as Error, { log: false });
      } finally {
         missed.mockRestore();
      }
   }

   for (const via of ["load", "dry run"] as const) {
      it(`F-52: the import reader's refusal never escapes a ${via} as a plain error (a 500), even for a model that is the unbound file itself`, async () => {
         const answer = await refusalMissed({ "v.malloy": DECLARING }, via);
         expect(answer).toMatchObject({ status: 424 });
         expect(answer.json.message).toContain(
            "v.malloy: [extract-invalid] declares an extract the package's load did not bind",
         );
      });

      it(`F-52: a ${via} reports an unbound file's own syntax errors as a 424, whether a model imports it or it is one`, async () => {
         const broken = `#(extract) into="duckdb.x"\nsource: v is duckdb.sql("SELECT 1 AS a") -> { where: a > 0 group_by: a aggregate: n is count() as bad }\n`;
         for (const files of [
            { "v.malloy": broken } as Record<string, string>,
            {
               "v.malloy": broken,
               "m.malloy": `import "v.malloy"\nsource: t is v\n`,
            },
         ]) {
            const answer = await refusalMissed(files, via);
            expect(answer).toMatchObject({ status: 424 });
            expect(answer.json.message).toContain(
               "Unsupported keyword 'as'. Use 'is' to name something",
            );
            expect(answer.json.message).not.toContain("[extract-invalid]");
         }
      });
   }

   it("F-52: a file changed since the load scanned it is refused, never compiled as the rewrite of the text it replaced", async () => {
      const note = `#(extract) into="duckdb.x"\n`;
      const scannedText = `${note}query: q is duckdb.sql("SELECT 1 AS a") -> { select: * }\n`;
      const at = scannedText.indexOf("SELECT 1");
      // The text on disk once the scan has read it: the same note, and a
      // syntax error.
      const broken = `${note}query: q is duckdb.sql("SELECT 1 AS a") -> { where: a > 0 group_by: a aggregate: n is count() as bad }\n`;
      let packageDir = "";
      const scan = spyOn(ExtractBinder.prototype, "scan").mockImplementation(
         async function (this: { pkg: { packagePath: string } }) {
            packageDir = this.pkg.packagePath;
            await fs.writeFile(path.join(packageDir, "v.malloy"), broken);
            return {
               declarations: [],
               findings: [],
               texts: new Map([["v.malloy", scannedText]]),
               rewrites: new Map([
                  [
                     "v.malloy",
                     [
                        {
                           start: at,
                           end: at + "SELECT 1".length,
                           text: "SELECT 2",
                        },
                     ],
                  ],
               ]),
            } as unknown as ExtractScan;
         },
      );
      try {
         const answer = await refusalOf({ "v.malloy": scannedText });
         expect(answer).toMatchObject({ status: 424 });
         expect(answer.json.message).toContain(
            "v.malloy changed while the package was loaded",
         );
      } finally {
         scan.mockRestore();
      }
   });

   it("refuses it in a model compiled on the main thread, by its path or through the package's realpath", async () => {
      const pkgDir = path.join(linkDir, "pkg");
      writePackageFiles(pkgDir, {
         "m.malloy": `import "i.txt"\nsource: t is q\n`,
         "real.malloy": `${testImportOf(path.join(realDir, "pkg", "i.txt"))}\nsource: t is q\n`,
         "i.txt": DECLARING,
      });
      const config = new MalloyConfig({ connections: {} });
      new ExtractBinder(
         { packageName: "pkg", packagePath: pkgDir },
         {
            environmentName: "e",
            snapshotsChangingTables,
            destinations: () => [],
            destinationConfig: () => config,
         },
         async (name) => {
            throw new UnconfiguredConnectionError(name ?? "");
         },
      ).register(config);
      for (const [modelPath, message] of [
         ["m.malloy", REFUSED],
         ["real.malloy", OWN_FOLDER],
      ]) {
         const { runtime, modelURL } = await createModelRuntime(
            pkgDir,
            modelPath,
            config,
         );
         await expect(runtime.loadModel(modelURL).getModel()).rejects.toThrow(
            message,
         );
      }
   });

   it("refuses it in an unrestricted compile on a hydrated model's runtime", async () => {
      const pkgDir = path.join(linkDir, "hydrated");
      writePackageFiles(pkgDir, {
         "m.malloy": `source: t is duckdb.sql("SELECT 1 AS a")\n`,
         "i.txt": DECLARING,
      });
      const config = new MalloyConfig({ connections: {} });
      new ExtractBinder(
         { packageName: "hydrated", packagePath: pkgDir },
         {
            environmentName: "e",
            snapshotsChangingTables,
            destinations: () => [],
            destinationConfig: () => config,
         },
         async (name) => {
            throw new UnconfiguredConnectionError(name ?? "");
         },
      ).register(config);
      const runtime = makeHydrationRuntime(pkgDir, config);
      await expect(
         runtime
            .loadModel(`import "i.txt"\nsource: u is q\n`, {
               importBaseURL: new URL("./", compileURL("m.malloy")),
            })
            .getModel(),
      ).rejects.toThrow(REFUSED);
   });
});
