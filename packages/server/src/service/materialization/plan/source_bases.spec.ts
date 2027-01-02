// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The steps that a plan saves (`PackagePlan.sourceBases`): what each source is
// written over, one step up, read in the file that declares it.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { makeVersion } from "../../../test_helpers/saved_version";
import { VersionFiles } from "../../compile/saves/version_file";

const STORED = "#(materialize) freshness.window=1h freshness.fallback=refuse";
/** With each source under the name that its file gives it. */
const nameOf = (sourceID: string) => sourceID.split("@")[0];

let root: string;
let duckdb: DuckDBConnection;

beforeEach(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "source-bases-"));
   duckdb = new DuckDBConnection("duckdb", path.join(root, "data.duckdb"));
   await duckdb.runSQL(
      "CREATE TABLE raw AS SELECT 1 AS id, 'a' AS category, 2 AS amount",
   );
});

afterEach(async () => {
   await duckdb.close();
   fs.rmSync(root, { recursive: true, force: true });
});

const made = (files: Record<string, string>) =>
   makeVersion(
      { folder: path.join(root, "one"), directory: path.join(root, "saves") },
      files,
      duckdb,
   );

/** Each source that has steps, with them: `<by> <base>`, `?` after a guess. */
async function stepsOf(files: Record<string, string>) {
   const { storedTables } = await made(files);
   return Object.fromEntries(
      Object.entries(storedTables.plan.sourceBases).map(([id, steps]) => [
         nameOf(id),
         steps.map(
            ({ base, by, inferred }) =>
               `${by} ${nameOf(base)}${inferred ? "?" : ""}`,
         ),
      ]),
   );
}

const BASE = `source: raw is duckdb.table("raw") extend { primary_key: id }
${STORED}
source: s is raw extend { measure: n is count() }
`;

describe("the steps that a plan saves", () => {
   it("reach the live source of a rollup that is refused and holds its queries", async () => {
      expect(
         await stepsOf({
            "a.malloy": `source: raw is duckdb.table("raw") extend { primary_key: id }
source: o is raw extend {
   where: amount > 0 and now > @2020
   #(rollup) grain=[category] freshness.window=1h freshness.fallback=refuse
   measure: total is amount.sum()
}
`,
            "b.malloy": `import "a.malloy"\nsource: ox is o extend { where: id > 0 }\n`,
         }),
      ).toEqual({ ox: ["extend o"] });
   });

   it("holds one step for each source that reaches a stored one, across files, and none for the others", async () => {
      expect(
         await stepsOf({
            "a.malloy": `${BASE}
source: near is s extend { where: id > 0 }
source: fewer is s extend { except: amount }
source: renamed is s
source: result is s -> { group_by: category; aggregate: c is count() }
source: over_stage is s extend { where: id > 0 } -> { group_by: category }
source: unrelated is raw extend { measure: n is count() }
`,
            "b.malloy": `import { t is s } from "a.malloy"
source: x is t extend { where: id > 0 }
`,
            "c.malloy": `import "b.malloy"
source: y is x extend { except: amount }
`,
         }),
      ).toEqual({
         near: ["extend s"],
         fewer: ["extend s"],
         renamed: ["extend s"],
         result: ["query s"],
         over_stage: ["query s"],
         x: ["extend s"],
         y: ["extend x"],
      });
   });

   it("holds the base that the text names, not a sibling with the same fields", async () => {
      expect(
         await stepsOf({
            "a.malloy": `${BASE}
source: like_s is raw extend { measure: n is count() }
source: direct is duckdb.table("raw") extend { primary_key: id; measure: n is count() }
source: over_s is s extend { except: amount }
`,
         }),
      ).toEqual({ over_s: ["extend s"] });
   });

   it("marks a base that only the compiler shows", async () => {
      expect(
         await stepsOf({
            "a.malloy": BASE,
            // An import whose path is not read as text: what s is here is not proven.
            "b.malloy": `import "a\\.malloy"
source: guessed is s extend { where: id > 0 }
`,
         }),
      ).toEqual({ guessed: ["extend s?"] });
   });

   it("holds nothing where nothing is stored", async () => {
      expect(
         await stepsOf({
            "a.malloy": `source: raw is duckdb.table("raw")
source: s is raw extend { where: id > 0 }
`,
         }),
      ).toEqual({});
   });

   it("reads a version file without them as not sound, never as one with no bases", async () => {
      const { version } = await made({ "a.malloy": BASE });
      const versions = new VersionFiles(path.join(root, "saves"));
      const { sourceBases: _none, ...plan } = (
         version.storedTables as unknown as {
            plan: Record<string, unknown>;
         }
      ).plan;
      const key = "0".repeat(64);
      for (const storedTables of [
         { ...version.storedTables, plan },
         { failed: "no plan", refusing: [] },
      ]) {
         await versions.put(key, {
            ...version,
            storedTables: storedTables as never,
         });
         expect(await versions.get(key)).toMatchObject({
            found: false,
            reason: "damaged",
         });
      }
   });

   it("is planned again for a version whose file another release wrote, over the models it kept", async () => {
      const directory = path.join(root, "saves");
      const models = () =>
         fs
            .readdirSync(directory, { withFileTypes: true })
            .filter((entry) => entry.isFile())
            .map(({ name }) => [
               name,
               fs.statSync(path.join(directory, name)).mtimeMs,
            ]);
      const files = {
         "a.malloy": BASE,
         "b.malloy": `import "a.malloy"\nsource: far is s extend { where: id > 0 }\n`,
      };
      const first = await made(files);
      const kept = models();
      expect(kept).toHaveLength(2);
      fs.rmSync(path.join(directory, "versions"), { recursive: true });
      const again = await made(files);
      expect(models()).toEqual(kept);
      expect(Object.keys(again.storedTables.plan.sourceBases)).toHaveLength(1);
      expect(again.storedTables.plan.sourceBases).toEqual(
         first.storedTables.plan.sourceBases,
      );
   });
});
