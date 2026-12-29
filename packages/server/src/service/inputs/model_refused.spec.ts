// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A file that imports one that does not compile is refused too, and says which file is
// at fault (docs/inputs.md, §5). environment/version_model_refused.spec.ts loads such
// a version.
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { afterAll, describe, expect, it } from "bun:test";
import { pathToFileURL } from "url";
import { MalloyConfig } from "@malloydata/malloy";
import { ERROR_TABLE, ModelRefusedError, errorKind } from "../../errors";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import { unrecordedAudit } from "../governance/access_record";
import { importedFileOf } from "../package/package";

usePackageLoadPool();

const temps: { cleanup(): void }[] = [];
afterAll(() => {
   for (const t of temps) t.cleanup();
});

it("says what is wrong in a refused file, and to a file that imports it which one that is", async () => {
   const temp = writeTempPackage(
      {
         "broken.malloy": `source: bad is duckdb.sql("select 1 as a") extend {
   dimension: x is no_such_field
}
`,
         "importer.malloy": `import "broken.malloy"
source: imp is bad extend {}
`,
      },
      { name: "pkg" },
   );
   temps.push(temp);
   const pkg = await packageFromFolder({
      environmentName: "env",
      packageName: "pkg",
      packagePath: temp.dir,
      connections: new MalloyConfig({ connections: {} }),
      versionId: "1.0.0",
   });
   const refusalOf = async (modelPath: string, source: string) => {
      const refused = await pkg
         .getModel(modelPath)!
         .runQuery(unrecordedAudit(), {
            query: `run: ${source} -> { select: a }`,
            filterParams: {},
            responseShape: "compact",
         })
         .catch((e: unknown) => e);
      expect(refused).toBeInstanceOf(ModelRefusedError);
      return refused as ModelRefusedError;
   };
   try {
      const own = await refusalOf("broken.malloy", "bad");
      expect(own.finding.code).toBe("load-model-refused");
      expect(own.finding.why).toContain("no_such_field");
      const row = ERROR_TABLE[errorKind(own)];
      expect([row.status, row.reason]).toEqual([409, "MODEL_REFUSED"]);

      const imported = await refusalOf("importer.malloy", "imp");
      expect(imported.finding.code).toBe("load-import-refused");
      expect(imported.finding.message).toContain("broken.malloy");
   } finally {
      await pkg.releaseConnections();
   }
});

describe("which file a model's compile problems lie in", () => {
   // The package reached through a symlink to its real directory, as /var
   // reaches /private/var on macOS, and a problem located at the real path.
   const real = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "model-refused-real-")),
   );
   const link = `${real}-link`;
   fs.symlinkSync(real, link, "dir");
   fs.writeFileSync(path.join(real, "broken.malloy"), "source: bad is");
   fs.writeFileSync(
      path.join(real, "importer.malloy"),
      'import "broken.malloy"',
   );
   temps.push({
      cleanup: () => {
         fs.rmSync(link, { force: true });
         fs.rmSync(real, { recursive: true, force: true });
      },
   });
   const at = (file: string) => ({
      code: "field-not-found",
      severity: "error",
      at: { url: pathToFileURL(path.join(real, file)).href },
   });

   it("reads a problem in the file itself as its own under a symlinked package path", () => {
      expect(
         importedFileOf([at("broken.malloy")], link, "broken.malloy"),
      ).toBeUndefined();
   });

   it("names the imported file a problem lies in, package-relative", () => {
      expect(
         importedFileOf(
            [at("broken.malloy"), at("importer.malloy")],
            link,
            "importer.malloy",
         ),
      ).toBe("broken.malloy");
   });
});
