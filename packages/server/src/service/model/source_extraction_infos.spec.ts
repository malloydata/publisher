// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
   type ModelDef,
} from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { ModelCompilationError } from "../../errors";
import { testFileURL } from "../../test_helpers/test_file_url";
import { collectSourceInfos } from "./source_extraction";

async function compile(files: Record<string, string>): Promise<ModelDef> {
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(
         new Map(
            Object.entries(files).map(([path, text]) => [
               testFileURL("r", path),
               text,
            ]),
         ),
      ),
      connections: new FixedConnectionMap(
         new Map([["duckdb", new DuckDBConnection("duckdb", ":memory:")]]),
         "duckdb",
      ),
   });
   const model = await runtime
      .loadModel(new URL(testFileURL("r", "m.malloy")))
      .getModel();
   // eslint-disable-next-line @typescript-eslint/no-explicit-any
   return (model as any)._modelDef as ModelDef;
}

const BASE = `source: base is duckdb.sql("select 1 as n")`;

describe("collectSourceInfos", () => {
   it("lists the model's sources and not its named queries", async () => {
      const modelDef = await compile({
         "m.malloy": `${BASE}\nsource: derived is base extend { dimension: m is n + 1 }\nquery: q is base -> { select: n }\n`,
      });
      expect(collectSourceInfos(modelDef).map((s) => s.name)).toEqual([
         "base",
         "derived",
      ]);
   });

   it("lists the sources an import selected, and no other source of that file", async () => {
      const modelDef = await compile({
         "lib.malloy": `${BASE}\nsource: other is base\n`,
         "m.malloy": `import { base } from "lib.malloy"\nsource: mine is base\n`,
      });
      expect(collectSourceInfos(modelDef).map((s) => s.name)).toEqual([
         "base",
         "mine",
      ]);
   });

   it("describes a source with no exports declared", async () => {
      const modelDef = await compile({ "m.malloy": `${BASE}\n` });
      const [info] = collectSourceInfos({ ...modelDef, exports: [] });
      expect(info.name).toBe("base");
      expect(info.schema.fields.map((f) => f.name)).toEqual(["n"]);
   });

   it("refuses a computed parameter default as a compile error", async () => {
      const modelDef = await compile({
         "m.malloy": `##! experimental.parameters\nsource: p(x::string is concat('a', 'b')) is duckdb.sql("select 1 as n")\n`,
      });
      expect(() => collectSourceInfos(modelDef)).toThrow(ModelCompilationError);
   });
});
