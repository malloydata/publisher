// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one ownership rule (`tableOwnerOf`): which leg owns a source's table,
 * read from its own notes and Malloy's own shape predicate.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   Runtime,
   type URLReader,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { modelDefOf } from "../../governance/ir/compiled_model";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { tableOwnerOf } from "./declaration";

const duckdb = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => duckdb.close());

async function ownersOf(text: string): Promise<Record<string, string>> {
   await duckdb.runSQL("CREATE TABLE IF NOT EXISTS x AS SELECT 1 AS a");
   const url = new URL(testFileURL("owner", "m.malloy"));
   const urlReader: URLReader = { readURL: async () => text };
   const runtime = new Runtime({
      urlReader,
      connections: new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      ),
   });
   const contents = (modelDefOf(await runtime.getModel(url)).contents as unknown ??
      {}) as Record<string, Record<string, unknown>>;
   const out: Record<string, string> = {};
   for (const [name, def] of Object.entries(contents)) {
      if (def.type === "query") continue;
      out[name] = tableOwnerOf(def, contents);
   }
   return out;
}

const T = `source: t is duckdb.sql("SELECT 1 AS a")\n`;
const FLAG = "##! experimental.persistence\n";

describe("tableOwnerOf", () => {
   it("gives an own #@ persist on a query or .sql() source to the persist leg", async () => {
      expect(
         await ownersOf(
            `${FLAG}${T}#@ persist\nsource: q is t -> { select: * }\n#@ persist\nsource: s is duckdb.sql("SELECT 2 AS b")\n`,
         ),
      ).toMatchObject({ t: "none", q: "persist", s: "persist" });
   });

   it("gives an extension that only inherits #@ persist no table of its own", async () => {
      expect(
         await ownersOf(
            `${FLAG}${T}#@ persist\nsource: q is t -> { select: * }\nsource: e is q extend { where: a > 0 }\nsource: r is q\n`,
         ),
      ).toMatchObject({ q: "persist", e: "none", r: "none" });
   });

   it("calls an own #@ persist on a table-shaped source not materializable", async () => {
      expect(
         await ownersOf(
            `${FLAG}source: base is duckdb.table('x')\n#@ persist\nsource: p is base extend { where: a > 0 }\n`,
         ),
      ).toMatchObject({ base: "none", p: "not_materializable" });
   });

   it("gives an own #(materialize) to the materialize leg, and both to neither", async () => {
      expect(
         await ownersOf(
            `${FLAG}${T}#(materialize)\nsource: m is t extend { dimension: c is a + 1 }\n#@ persist\n#(materialize)\nsource: both is t -> { select: * }\nsource: em is m extend { where: a > 0 }\n`,
         ),
      ).toMatchObject({ m: "materialize", both: "both", em: "none" });
   });
});
