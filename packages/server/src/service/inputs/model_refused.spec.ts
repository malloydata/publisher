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
import { afterAll, describe, expect, it } from "bun:test";
import {
   ERROR_TABLE,
   ModelRefusedError,
   VersionLoadRefusedError,
   errorKind,
} from "../../errors";
import { unrecordedAudit } from "../access_record";
import { Package } from "../package";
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
   const pkg = await Package.create(
      "env",
      "pkg",
      temp.dir,
      new MalloyConfig({ connections: {} }),
      false,
      {
         versionId: "1.0.0",
         inputs: { capture: false, refuseFailedModels },
      },
   );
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
