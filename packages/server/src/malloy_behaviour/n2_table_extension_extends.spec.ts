// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * N2: Malloy records `extends` on a refined source only when its base is
 * persistable (a `.sql()` or a query). An extension of a table-backed source
 * carries no edge to its base, so a host cannot read the derivation chain from
 * the IR.
 *
 * Malloy issue: none filed yet.
 * When this fails (every refined source names its base), delete Publisher's
 * inference of the edge: `governance/ir/source_graph.ts`
 * (`inferredExtendedSource`, `inferBase` and their helpers), and the text
 * derivation over compiled files (`fileDerivationBases`, `declaredBaseName`).
 */

import { SingleConnectionRuntime } from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

describe("N2: an extension of a table source has no extends", () => {
   it("records the edge for a SQL base and not for a table base", async () => {
      await conn.runSQL("create table t1 as select 1 as id");
      const runtime = new SingleConnectionRuntime({ connection: conn });
      const md = (
         await runtime
            .loadModel(
               `source: base_t is duckdb.sql("select 1 as id")
source: tbl is duckdb.table('t1')
source: tbl_ext is tbl extend { dimension: d2 is id + 1 }
source: orders is base_t extend { dimension: o is 1 }`,
            )
            .getModel()
      )._modelDef;
      const extendsOf = (name: string) =>
         (md.contents[name] as { extends?: string }).extends?.replace(
            /@.*/,
            "",
         );
      expect(md.contents.tbl_ext.type).toBe("table");
      expect(extendsOf("tbl_ext")).toBeUndefined();
      expect(extendsOf("orders")).toBe("base_t");
   });
});
