// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Sources whose builds are the same SQL share one table, in one file and across files.
 * A query of each is judged as what it is: answered from the table where its fields mean
 * what they meant at the build, and live where one of them is declared again, whatever
 * the other sources of the table are.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   makeVersion,
   type ServedVersion,
   servedVersion,
} from "../../../test_helpers/saved_version";
import { logger } from "../../../logger";
import { unrecordedAudit } from "../../governance/access_record";

const FIELDS = `extend { primary_key: id dimension: a is k, b is a + 1 }`;
const AGAIN = "extend { except: a } extend { dimension: a is 100 }";
const same = (name: string, more = "") =>
   `#(materialize) freshness.window=1h${more}\nsource: ${name} is raw ${FIELDS}\n`;
const REFUSE = " freshness.fallback=refuse";

const FILES = {
   "base.malloy": `source: raw is duckdb.table("raw")
source: strict_raw is duckdb.table("strict_raw")
${same("alpha")}${same("beta")}source: alpha_again is alpha ${AGAIN}
source: beta_again is beta ${AGAIN}
#(materialize) freshness.window=1h${REFUSE}
source: strict is strict_raw ${FIELDS}
source: strict_again is strict ${AGAIN}
`,
   // Not imported by base.malloy, nor by each other.
   "other.malloy": `import "base.malloy"
${same("gamma")}source: gamma_again is gamma ${AGAIN}
source: alpha_there is alpha ${AGAIN}
#(materialize) freshness.window=1h${REFUSE}
source: strict_there is strict_raw ${FIELDS}
source: strict_there_again is strict_there ${AGAIN}
`,
   "last.malloy": `import { raw } from "base.malloy"
import { gamma } from "other.malloy"
${same("zz_fourth")}source: fourth_again is zz_fourth ${AGAIN}
source: gamma_there is gamma ${AGAIN}
`,
   // Extensions whose builds are the SQL of their base's, one of them not stored.
   "extended.malloy": `import "base.malloy"
#(materialize) freshness.window=1h
source: wrapped is alpha extend { measure: n is count() }
source: plain is alpha extend { measure: n is count() }
source: wrapped_again is wrapped ${AGAIN}
source: plain_again is plain ${AGAIN}
`,
   // Reaches the sources of the table through an import of an import alone.
   "deep.malloy": `import { gamma_there } from "last.malloy"
source: deep is gamma_there extend { dimension: more is b }
`,
};
const SQL = "SELECT *, k AS a, k + 1 AS b FROM";

const STORED = ["alpha", "beta", "gamma", "wrapped", "zz_fourth"];

describe("sources that share one table", () => {
   let folder: string;
   let duckdb: DuckDBConnection;
   let served: ServedVersion;

   beforeAll(async () => {
      folder = fs.mkdtempSync(path.join(os.tmpdir(), "shared-table-"));
      duckdb = new DuckDBConnection("duckdb", path.join(folder, "d.duckdb"));
      for (const name of ["raw", "strict_raw"]) {
         await duckdb.runSQL(
            `CREATE TABLE ${name} AS SELECT * FROM (VALUES (1, 1), (2, 2)) AS t(id, k)`,
         );
      }
      const made = await makeVersion(
         {
            folder: path.join(folder, "files"),
            directory: path.join(folder, "saves"),
         },
         FILES,
         duckdb,
      );
      const tables = {
         ...Object.fromEntries(STORED.map((name) => [name, `${SQL} raw`])),
         strict: `${SQL} strict_raw`,
         strict_there: `${SQL} strict_raw`,
      };
      const dataAsOf = new Date().toISOString();
      served = await servedVersion(made, tables, {
         entries: Object.fromEntries(
            Object.keys(tables).map((name) => [name, { dataAsOf }]),
         ),
      });
   }, 120_000);

   afterAll(async () => {
      await duckdb?.close();
      fs.rmSync(folder, { recursive: true, force: true });
   });

   async function ask(
      file: string,
      source: string,
      model?: Awaited<ReturnType<ServedVersion["model"]>>,
   ) {
      model ??= await served.model(file);
      const from = (answer: { path?: { servedBy?: { kind: string } } }) =>
         answer.path?.servedBy?.kind ?? "live";
      try {
         const answer = await model.runQuery(unrecordedAudit(), {
            query: `run: ${source} -> { select: id, b; order_by: id }`,
         } as never);
         return {
            b: (answer.compactResult as { b: number }[]).map(({ b }) =>
               Number(b),
            ),
            from: from(answer),
         };
      } catch (error) {
         return { error: String(error).slice(0, 160) };
      }
   }

   it("is one table", () => {
      const at = (name: string) =>
         served.bound.snapshot.bindings.find((b) => b.sourceName === name)
            ?.virtualHandle;
      for (const name of ["beta", "gamma", "zz_fourth"]) {
         expect([name, at(name)]).toEqual([name, at("alpha")]);
      }
      expect(at("strict_there")).toBe(at("strict"));
      expect(at("alpha")).toBeDefined();
   });

   for (const [file, source] of [
      ["base.malloy", "alpha"],
      ["base.malloy", "beta"],
      ["base.malloy", "strict"],
      ["other.malloy", "alpha"],
      ["other.malloy", "gamma"],
      ["other.malloy", "strict_there"],
      ["last.malloy", "gamma"],
      ["extended.malloy", "alpha"],
      ["extended.malloy", "wrapped"],
      ["extended.malloy", "plain"],
      ["last.malloy", "zz_fourth"],
   ]) {
      it(`is read from the table: ${source} in ${file}`, async () => {
         expect(await ask(file, source)).toEqual({
            b: [2, 3],
            from: "materialized",
         });
      });
   }

   for (const [file, source] of [
      ["base.malloy", "alpha_again"],
      ["base.malloy", "beta_again"],
      ["other.malloy", "alpha_there"],
      ["other.malloy", "alpha_again"],
      ["other.malloy", "gamma_again"],
      ["last.malloy", "gamma_there"],
      ["last.malloy", "fourth_again"],
      ["deep.malloy", "deep"],
      ["extended.malloy", "alpha_again"],
      ["extended.malloy", "wrapped_again"],
      ["extended.malloy", "plain_again"],
      ["base.malloy", "strict_again"],
      ["other.malloy", "strict_again"],
      ["other.malloy", "strict_there_again"],
   ]) {
      it(`is read live, a name declared again: ${source} in ${file}`, async () => {
         expect(await ask(file, source)).toEqual({
            b: [101, 101],
            from: "live",
         });
      });
   }

   it("is logged once, with its model, where the save is not of what is bound", async () => {
      const warn = spyOn(logger, "warn");
      const saved = (await served.models.form("other.malloy", 0))!;
      const { copy } = saved.value as { copy: object };
      const form = spyOn(served.models, "form").mockResolvedValue({
         ...saved,
         value: { ...saved.value, copy: { ...copy, builtZones: { map: [] } } },
      });
      try {
         const model = await served.model("other.malloy");
         for (let query = 0; query < 2; query++) {
            expect(await ask("other.malloy", "gamma", model)).toEqual({
               b: [2, 3],
               from: "live",
            });
         }
         const calls = warn.mock.calls as unknown as [string, object][];
         expect(
            calls
               .filter(([said]) => said.startsWith("The saved model over the"))
               .map(([, about]) => about),
         ).toMatchObject([
            {
               packageName: "pkg",
               modelPath: "other.malloy",
               reason: expect.stringContaining("do not agree on the sources"),
            },
         ]);
      } finally {
         form.mockRestore();
         warn.mockRestore();
      }
   });

   it("is logged by its code alone where the save cannot be read for another reason", async () => {
      const warn = spyOn(logger, "warn");
      const form = spyOn(served.models, "form").mockRejectedValue(
         Object.assign(new Error("near 'a value of a row'"), { code: "EIO" }),
      );
      try {
         const model = await served.model("other.malloy");
         await ask("other.malloy", "gamma", model);
         const calls = warn.mock.calls as unknown as [string, object][];
         const said = calls.filter(([text]) =>
            text.startsWith("The saved model over the"),
         );
         expect(said).toHaveLength(1);
         expect(said[0][0]).toEndWith(
            "its materialized sources are not answered from their tables",
         );
         expect(said[0][1]).toMatchObject({
            modelPath: "other.malloy",
            reason: "EIO",
         });
         expect(JSON.stringify(calls)).not.toContain("a value of a row");
      } finally {
         form.mockRestore();
         warn.mockRestore();
      }
   });
});
