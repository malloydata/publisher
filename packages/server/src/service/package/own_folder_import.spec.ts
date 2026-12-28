// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An import that names the package's own folder is refused when the package is
 * published and when it is loaded, however it is spelled and whatever the
 * package declares, with the path to write.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { pathToFileURL } from "url";
import { internalErrorToHttpError } from "../../errors";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { IMPORT_OUTSIDE_PACKAGE_MESSAGE } from "../../utils";
import { compileURL } from "../core/compile_root";
import { Environment } from "../environment/environment";
import { packageLoadProblems } from "../server_root/environment_store";
import { scanExtracts } from "../extracts/extract_scan";

const BASE = `source: t is duckdb.sql("SELECT 1 AS a")\n`;
const REFUSED =
   "the import names the package's own folder: write the path from the importing file instead (from the package's top folder, \"lib/base.malloy\")";

let root: string;
let envPath: string;
let env: Environment;

beforeEach(async () => {
   root = await fs.mkdtemp(path.join(os.tmpdir(), "own-folder-import-"));
   envPath = path.join(root, "env");
   await fs.mkdir(envPath);
   env = await Environment.create("e", envPath, []);
});

afterEach(async () => {
   await fs.rm(root, { recursive: true, force: true }).catch(() => {});
});

/** Every way to name `lib/base.malloy` by the folder of the package at `folder`. */
const spellings = (folder: string) => {
   const file = path.join(folder, "lib", "base.malloy");
   const name = path.basename(folder);
   return [
      pathToFileURL(file).href,
      pathToFileURL(file).pathname,
      `../${name}/lib/base.malloy`,
      `..\\\\${name}\\\\lib\\\\base.malloy`,
      `%2e%2e/${name}/lib/base.malloy`,
      `../../${path.basename(path.dirname(folder))}/${name}/lib/base.malloy`,
   ];
};

const importing = (spelled: string) =>
   `import "${spelled}"\nsource: s is t extend { dimension: b is a }\n`;

describe("an import that names the package's own folder", () => {
   it("fails the package's load, naming the file and the import", async () => {
      const folder = path.join(envPath, "pkg");
      for (const spelled of spellings(folder)) {
         writePackageFiles(folder, {
            "lib/base.malloy": BASE,
            "m.malloy": importing(spelled),
         });
         env = await Environment.create("e", envPath, []);
         env.registerConfiguredPackage("pkg");
         await env.loadRegisteredPackages();
         expect([spelled, await env.listPackages()]).toEqual([spelled, []]);
         const [problem] = packageLoadProblems("e", env);
         expect(problem.message).toContain(REFUSED);
         expect(problem.message).toContain("FILE: m.malloy");
         expect(problem.transient).toBeUndefined();
      }
   });

   it("fails a publish as the author's to fix", async () => {
      for (const spelled of spellings(path.join(envPath, "pkg"))) {
         const refused = await env
            .installPackage("pkg", async (staging) =>
               writePackageFiles(staging, {
                  "lib/base.malloy": BASE,
                  "m.malloy": importing(spelled),
               }),
            )
            .then(
               () => undefined,
               (error: unknown) => error,
            );
         const answer = internalErrorToHttpError(refused as Error, {
            log: false,
         });
         expect([spelled, answer.status]).toEqual([spelled, 424]);
         expect(answer.json.message).toContain(REFUSED);
      }
   });

   it("is not said to leave the package, and one that does is", async () => {
      writePackageFiles(path.join(envPath, "other"), { "x.malloy": BASE });
      writePackageFiles(path.join(envPath, "pkg"), {
         "m.malloy": importing("../other/x.malloy"),
      });
      env.registerConfiguredPackage("pkg");
      await env.loadRegisteredPackages();
      const [problem] = packageLoadProblems("e", env);
      expect(problem.message).toContain(IMPORT_OUTSIDE_PACKAGE_MESSAGE);
      expect(problem.message).not.toContain("own folder");
   });

   it("leaves the refusal of a query over an extract behind it to the compile", async () => {
      const folder = path.join(envPath, "pkg");
      const declared = `source: t is pg.table('public.t')\n#(extract) into="lake.q"\nquery: q is t -> { select: * }\n`;
      const refined = (spelled: string) =>
         `import "${spelled}"\nquery: r is q + { limit: 1 }\n`;
      for (const spelled of spellings(folder)) {
         writePackageFiles(folder, {
            "lib/base.malloy": declared,
            "m.malloy": refined(spelled),
         });
         const scan = await scanExtracts({ packagePath: folder });
         expect([spelled, scan.findings]).toEqual([spelled, []]);
      }
      // Behind another file's import, too.
      writePackageFiles(folder, {
         "mid.malloy": refined("../pkg/lib/base.malloy"),
         "m.malloy": `import "mid.malloy"\nquery: r2 is q + { limit: 1 }\n`,
      });
      const behind = await scanExtracts({ packagePath: folder });
      expect(behind.findings).toEqual([]);
      await fs.rm(path.join(folder, "mid.malloy"));
      // One that is only missing is still the scan's to refuse.
      writePackageFiles(folder, { "m.malloy": refined("lib/none.malloy") });
      const scan = await scanExtracts({ packagePath: folder });
      expect(scan.findings.map((f) => f.code)).toEqual(["extract-refined"]);
   });

   it("drops no finding for an import that no compile of the file reads, or that stays inside", async () => {
      const folder = path.join(envPath, "pkg");
      const nesting = `source: s is pg.table('public.t') extend {
  #(extract) into="lake.by_a"
  view: by_a is { group_by: a }
}
query: nested is s -> { nest: by_a }
`;
      for (const [name, files] of [
         // The scan reads a file only a comment names; nothing compiles it.
         [
            "a comment",
            {
               "m.malloy": `// import ".old/x.malloy"\n${nesting}`,
               ".old/x.malloy": `import "../../pkg/n.malloy"\n`,
            },
         ],
         [
            "another file",
            { "m.malloy": nesting, "n.malloy": `import "../pkg/o.malloy"\n` },
         ],
         // Spelled oddly, and still in the compile folder.
         [
            "a doubled slash",
            {
               "m.malloy": `import "${compileURL("n.malloy").pathname.replace("/environment/", "//environment/")}"\n${nesting}`,
               "n.malloy": BASE,
            },
         ],
      ] as const) {
         await fs.rm(folder, { recursive: true, force: true });
         writePackageFiles(folder, files);
         const { findings } = await scanExtracts({ packagePath: folder });
         expect([name, findings.map((f) => [f.code, f.modelPath])]).toEqual([
            name,
            [["extract-refined", "m.malloy"]],
         ]);
      }
   });
});
