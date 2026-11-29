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
import { declaresOwnPersist } from "./addressing";
import type { PersistSource } from "@malloydata/malloy";

const duckdb = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => duckdb.close());

async function contentsOf(
   text: string,
): Promise<Record<string, Record<string, unknown>>> {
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
   return ((modelDefOf(await runtime.getModel(url)).contents as unknown) ??
      {}) as Record<string, Record<string, unknown>>;
}

async function ownersOf(text: string): Promise<Record<string, string>> {
   const contents = await contentsOf(text);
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

   it("keeps an extension's own table when its own #@ note writes a table key under an inherited persist", async () => {
      expect(
         await ownersOf(
            `${FLAG}${T}#@ persist name="q_t"\nsource: q is t -> { select: * }\n#@ name="e_t"\nsource: e is q extend { where: a > 0 }\n#@ storage="lake"\nsource: f is q extend { where: a > 1 }\n`,
         ),
      ).toMatchObject({ q: "persist", e: "persist", f: "persist" });
   });

   it("never counts queryMetadata as claiming a table", async () => {
      expect(
         await ownersOf(
            `${FLAG}${T}#@ queryMetadata.team="ops"\nsource: tq is duckdb.table('x')\n#@ queryMetadata.team="ops"\nsource: qq is t -> { select: * }\n#(materialize)\n#@ queryMetadata.team="ops"\nsource: mq is t extend { dimension: c is a + 1 }\n`,
         ),
      ).toMatchObject({ tq: "none", qq: "none", mq: "materialize" });
   });

   it("keeps a #(materialize) with an own #@ name= the materialize leg's, even under an inherited persist", async () => {
      expect(
         await ownersOf(
            `${FLAG}${T}#@ persist name="q_t"\nsource: q is t -> { select: * }\n#(materialize)\n#@ name="m_t"\nsource: m is q extend { where: a > 0 }\n`,
         ),
      ).toMatchObject({ q: "persist", m: "materialize" });
   });

   it("honours #@ -persist, and counts a line that reads the environment", async () => {
      expect(
         await ownersOf(
            `${FLAG}${T}#@ persist name="q_t"\nsource: q is t -> { select: * }\n#@ -persist\nsource: off is q extend { where: a > 0 }\n#@ persist name=@env.TABLE\nsource: envd is t -> { select: * }\n`,
         ),
      ).toMatchObject({ off: "none", envd: "persist" });
   });
});

describe("declaresOwnPersist: the fold's reading of the ownership rule", () => {
   it("counts a source own by tableOwnerOf as declaring, on either shape, and an inherited-only one as not", async () => {
      const contents = await contentsOf(
         `${FLAG}${T}source: base is duckdb.table('x')\n#@ persist name="q_t"\nsource: q is t -> { select: * }\nsource: e is q extend { where: a > 0 }\n#@ name="n_t"\nsource: n is q extend { where: a > 1 }\n#@ persist\nsource: p is base extend { where: a > 0 }\n#@ queryMetadata.team="ops"\nsource: qm is t -> { select: * }\n`,
      );
      const declares = (name: string) =>
         declaresOwnPersist({
            _sourceDef: contents[name],
            _model: { _modelDef: { contents } },
         } as unknown as PersistSource);
      expect(declares("q")).toBe(true);
      expect(declares("n")).toBe(true);
      expect(declares("p")).toBe(true);
      expect(declares("e")).toBe(false);
      expect(declares("qm")).toBe(false);
   });

   it("does not count an unreadable source as declaring", () => {
      expect(declaresOwnPersist({} as unknown as PersistSource)).toBe(false);
      expect(
         declaresOwnPersist({
            get _sourceDef() {
               throw new Error("unreadable");
            },
         } as unknown as PersistSource),
      ).toBe(false);
   });
});
