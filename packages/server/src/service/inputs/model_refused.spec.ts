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
import { importedFileOf, type Package } from "../package/package";
import { type LoadFinding, setInputCheckModeForTests } from "./binding_check";
import { inputKey } from "../model/ir/column_reads";
import type { VersionContract } from "./contract";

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

describe("an input that only refused model files read", () => {
   /** The version's `inputs`, and its own findings, when `refused` files of one table each no longer compile. */
   async function answer(
      refused: number,
      before?: (pkg: Package) => void,
      added: Record<string, string> = {},
   ) {
      const files = (tail: string) => ({
         "good.malloy": `source: good is duckdb.sql("select 1 as a")\n`,
         ...Object.fromEntries(
            Array.from({ length: refused }, (_, i) => [
               `file_${i}.malloy`,
               `source: shared_${i} is duckdb.sql("select 1 as a")
source: s_${i} is duckdb.sql("select ${i} as b")${tail}\n`,
            ]),
         ),
      });
      const load = async (tail: string, contract?: VersionContract) => {
         const temp = writeTempPackage(
            { ...files(tail), ...(contract && added) },
            { name: "pkg" },
         );
         temps.push(temp);
         return packageFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: temp.dir,
            connections: new MalloyConfig({ connections: {} }),
            versionId: "1.0.0",
            contract,
         });
      };
      const published = await load("");
      const pkg = await load(
         " extend { dimension: x is no_such_field }",
         published.getInputContract(),
      );
      before?.(pkg);
      const inputs = pkg.inputsAnswer().inputs ?? [];
      return {
         unread: inputs.filter((i) => i.verdict === "refused"),
         read: inputs.filter((i) => i.verdict !== "refused"),
         own: pkg.getInputFindings(),
      };
   }

   it.each([
      [1, "model file file_0.malloy was refused"],
      [2, "2 model files were refused: file_0.malloy and file_1.malloy"],
      [
         3,
         "3 model files were refused: file_0.malloy, file_1.malloy and file_2.malloy",
      ],
      [
         5,
         "5 model files were refused: file_0.malloy, file_1.malloy, file_2.malloy and 2 more",
      ],
   ])("carries one finding when %d files are refused", async (count, says) => {
      const { unread, read, own } = await answer(count);
      // The refused files read this one too, and a file that compiled does.
      expect(read).toHaveLength(1);
      expect(read[0].verdict).toBe("bound");
      expect(unread).toHaveLength(count);
      for (const input of unread) {
         expect(input.reason).toBe("refused");
         expect(input.findings).toEqual([
            expect.objectContaining({
               code: "load-model-refused",
               severity: "error",
               message: `No model file that compiled reads this input, and ${says}.`,
            }),
         ]);
      }
      // The package's own findings hold each file's refusal, and not the inputs' one.
      expect(own.map((f) => f.location?.sourceName).sort()).toEqual(
         Array.from({ length: count }, (_, i) => `file_${i}.malloy`),
      );
      expect(own.map((f) => f.id)).not.toContain(unread[0].findings![0].id);
   });

   it("says the same where drift refuses nothing, for the files are refused there too", async () => {
      setInputCheckModeForTests("observe");
      try {
         const { unread, read } = await answer(1);
         expect(unread.map((i) => i.reason)).toEqual(["refused"]);
         expect(read.map((i) => i.verdict)).toEqual([undefined]);
      } finally {
         setInputCheckModeForTests(undefined);
      }
   });

   it("keeps what a host's binding record found of the input, after its own finding", async () => {
      const recorded: LoadFinding = {
         id: "of-the-host",
         code: "load-table-missing",
         severity: "error",
         phase: "load",
         scope: "source",
         cause: "origin",
         message: "The table is gone.",
         why: "It was dropped.",
         detectedAt: "2026-01-01T00:00:00.000Z",
      };
      const { unread } = await answer(1, (pkg) => {
         const lost = pkg
            .inputsAnswer()
            .inputs!.find((i) => i.verdict === "refused")!;
         pkg.applyRecordedVerdicts(
            new Map([
               [
                  inputKey(lost.connectionName, lost.handle),
                  {
                     connectionName: lost.connectionName,
                     handle: lost.handle,
                     verdict: "refused",
                     reason: "refused",
                     findings: [recorded],
                     at: new Date().toISOString(),
                  },
               ],
            ]),
            new Date(),
         );
      });
      expect(unread[0].findings!.map((f) => f.code)).toEqual([
         "load-model-refused",
         "load-table-missing",
      ]);
   });

   it("is called refused only while no other file's input is unread, for that file may read it", async () => {
      const { unread, read } = await answer(1, undefined, {
         "unread.malloy": `source: u is not_configured.table('t')\n`,
      });
      expect(unread).toEqual([]);
      expect(read.map((i) => i.verdict)).toEqual(["bound", "bound"]);
   });

   it("answers no more for each input as more files are refused", async () => {
      const size = async (count: number) =>
         JSON.stringify((await answer(count)).unread[0].findings).length;
      // More digits in its counts and in a file's name are all that is added.
      expect(await size(40)).toBeLessThan((await size(5)) + 10);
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
