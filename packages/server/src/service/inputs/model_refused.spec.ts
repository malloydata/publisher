// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A file is refused only for a compile failure (docs/inputs.md, §5, decided
// item 27): the load of an accepted published version with no previous model
// refuses a model file that does not compile, 409 MODEL_REFUSED with the
// compile error as its finding, and every file that imports it with
// load-import-refused; the rest of the version serves. A failed index.malloy
// refuses the version whole: 422 VERSION_LOAD_REFUSED. Without that load
// (a publish), any compile failure fails the load, as before.
import { MalloyConfig } from "@malloydata/malloy";
import * as fs from "fs";
import { afterAll, describe, expect, it } from "bun:test";
import {
   ERROR_TABLE,
   ModelRefusedError,
   VersionLoadRefusedError,
   errorKind,
} from "../../errors";
import { unrecordedAudit } from "../governance/access_record";
import { packageFromFolder } from "../package/load_package";
import { type Package, importedFileOf } from "../package/package";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";

usePackageLoadPool();

const GOOD = `source: ok is duckdb.sql("select 1 as a")\n`;
const BROKEN = `source: bad is duckdb.sql("select 1 as a") extend {
   dimension: x is no_such_field
}
`;
const IMPORTER = `import "broken.malloy"
source: imp is bad extend {}
`;

const temps: { cleanup(): void }[] = [];
const loaded: Package[] = [];

afterAll(async () => {
   for (const p of loaded) await p.releaseConnections();
   for (const t of temps) t.cleanup();
});

async function load(
   files: Record<string, string>,
   refuseFailedModels: boolean,
): Promise<Package> {
   const temp = writeTempPackage(files, {
      name: "pkg",
      manifest: { name: "pkg", version: "1.0.0" },
   });
   temps.push(temp);
   const pkg = await packageFromFolder({
      environmentName: "env",
      packageName: "pkg",
      packagePath: temp.dir,
      connections: new MalloyConfig({ connections: {} }),
      versionId: "1.0.0",
      inputs: { capture: false, refuseFailedModels },
   });
   loaded.push(pkg);
   return pkg;
}

function run(pkg: Package, modelPath: string, query: string) {
   return pkg.getModel(modelPath)!.runQuery(unrecordedAudit(), {
      query,
      filterParams: {},
      responseShape: "compact",
   });
}

describe("an accepted version's load with a model file that does not compile", () => {
   it("refuses the file and its importers with MODEL_REFUSED, and the rest serves", async () => {
      const pkg = await load(
         {
            "good.malloy": GOOD,
            "broken.malloy": BROKEN,
            "importer.malloy": IMPORTER,
         },
         true,
      );
      const ok = await run(pkg, "good.malloy", "run: ok -> { select: a }");
      expect(ok.compactResult).toEqual([{ a: 1 }]);

      const own = await run(
         pkg,
         "broken.malloy",
         "run: bad -> { select: a }",
      ).catch((e: unknown) => e);
      expect(own).toBeInstanceOf(ModelRefusedError);
      const refused = own as ModelRefusedError;
      expect(refused.finding.code).toBe("load-model-refused");
      expect(refused.finding.why).toContain("no_such_field");
      const row = ERROR_TABLE[errorKind(refused)];
      expect([row.status, row.reason]).toEqual([409, "MODEL_REFUSED"]);

      const imported = (await run(
         pkg,
         "importer.malloy",
         "run: imp -> { select: a }",
      ).catch((e: unknown) => e)) as ModelRefusedError;
      expect(imported).toBeInstanceOf(ModelRefusedError);
      expect(imported.finding.code).toBe("load-import-refused");
      expect(imported.finding.message).toContain("broken.malloy");

      expect(
         pkg
            .getInputFindings()
            .map((f) => [f.code, f.location?.sourceName])
            .sort(),
      ).toEqual([
         ["load-import-refused", "importer.malloy"],
         ["load-model-refused", "broken.malloy"],
      ]);
   });

   it("refuses the version whole with VERSION_LOAD_REFUSED when index.malloy does not compile", async () => {
      const error = await load(
         { "good.malloy": GOOD, "index.malloy": BROKEN },
         true,
      ).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(VersionLoadRefusedError);
      const refused = error as VersionLoadRefusedError;
      expect(refused.findings.map((f) => f.code)).toEqual([
         "load-curation-refused",
      ]);
      const row = ERROR_TABLE[errorKind(refused)];
      expect([row.status, row.reason]).toEqual([422, "VERSION_LOAD_REFUSED"]);
   });

   it("fails the load, as before, when what failed is reading a table rather than the model text", async () => {
      // A schema read that fails (here a file that is not there; a timeout
      // or a dropped connection reads the same) is no compile error of the
      // file: the load fails, and the next load tries again, rather than
      // caching a refusal.
      const error = await load(
         {
            "good.malloy": GOOD,
            "unread.malloy": `source: gone is duckdb.table('data/not_there.parquet')\n`,
            "importer.malloy": `import "unread.malloy"\nsource: imp is gone extend {}\n`,
         },
         true,
      ).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(Error);
      expect(error).not.toBeInstanceOf(ModelRefusedError);
      expect(error).not.toBeInstanceOf(VersionLoadRefusedError);
      expect((error as Error).message).toContain("not_there");
   });

   it("fails the whole load without it, as a publish does", async () => {
      await expect(
         load({ "good.malloy": GOOD, "broken.malloy": BROKEN }, false),
      ).rejects.toThrow(/no_such_field/);
   });
});

describe("which file a model's compile problems lie in", () => {
   // The package reached through a symlink to its real directory, as /var
   // reaches /private/var on macOS, and a problem located at the real path.
   const real = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "model-refused-real-")),
   );
   const link = `${real}-link`;
   fs.symlinkSync(real, link, "dir");
   fs.writeFileSync(path.join(real, "broken.malloy"), BROKEN);
   fs.writeFileSync(path.join(real, "importer.malloy"), IMPORTER);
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
