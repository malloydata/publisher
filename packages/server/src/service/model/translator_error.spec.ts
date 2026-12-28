// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The translator's plain Error on an author's text is a compile problem on
 * every path that compiles, not a server fault. Through Malloy 0.0.438,
 * `d ~ @2025` threw one ("mysterious error in range computation"); 0.0.439
 * reads it as a range test (malloydata/malloy#3225, #3261), and no known input
 * throws one now, so the classifier is covered with a translator stack here.
 */
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { type Connection, MalloyError } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";

import { modelFromFile } from "../../test_helpers/model_from_file";
import { translatorMalloyError } from "./translator_error";

describe("translator errors", () => {
   let dir: string;
   let duckdb: DuckDBConnection;

   beforeAll(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "translator-error-"));
      duckdb = new DuckDBConnection("duckdb", ":memory:");
   });

   afterAll(async () => {
      await duckdb.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("loads a model whose query tests a date against @2025 with ~, which Malloy 0.0.439 reads as a range test", async () => {
      fs.writeFileSync(
         path.join(dir, "tilde.malloy"),
         `source: s is duckdb.sql("select DATE '2025-03-01' as d") extend {
  measure: n is count()
}
run: s -> { where: d ~ @2025 aggregate: n }
`,
      );
      const model = await modelFromFile({
         packageName: "pkg",
         packagePath: dir,
         modelPath: "tilde.malloy",
         connections: new Map<string, Connection>([["duckdb", duckdb]]),
      });
      expect(model.getCompilationError()).toBeUndefined();
   });

   it("leaves an Error that did not come from the translator alone", () => {
      const refused = new Error("connect ECONNREFUSED 127.0.0.1:5432");
      expect(translatorMalloyError(refused)).toBeUndefined();
      expect(translatorMalloyError("not an error")).toBeUndefined();
      const compileError = new MalloyError("x", []);
      expect(translatorMalloyError(compileError)).toBeUndefined();
   });

   it("reads an Error thrown from the translator as one problem", () => {
      const thrown = new Error("mysterious error in range computation");
      thrown.stack =
         "Error: mysterious error in range computation\n" +
         "    at apply (/app/node_modules/@malloydata/malloy/dist/lang/ast/expressions/range.js:54:19)";
      const error = translatorMalloyError(thrown);
      expect(error).toBeInstanceOf(MalloyError);
      expect(error?.problems).toHaveLength(1);
      expect(error?.problems[0].code).toBe("translator-error");
      expect(error?.problems[0].message).toBe(
         "Malloy could not compile this query: mysterious error in range computation.",
      );
   });
});
