// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * F3: `#@ persist` on a table-shaped source is silently ignored. An extension
 * of a `duckdb.table(...)` source plans no build target, and nothing reports
 * it: no `unbuildable` entry, no `tagParseLog` line, no model problem. The
 * same extension of a `.sql()` source plans a target, and an extension of a
 * persisted query shares its base's table.
 *
 * Malloy issue: malloydata/malloy#3324.
 * When this fails (Malloy reports a non-persistable `#@ persist`, or lets a
 * host turn native persistence off for one compile), delete
 * `materialization/text/persist_blanking.ts` and the blanked-overlay plumbing
 * in `generated_files.ts`.
 */

import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";
import { testFileURL } from "../test_helpers/test_file_url";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

async function plan(base: string) {
   const model = `##! experimental.persistence
source: base is ${base}
#@ persist name=t_ext
source: t is base extend { dimension: m is n + 1 }
#@ persist name=q
source: q is base -> { group_by: n }
#@ persist name=q_ext
source: q2 is q extend { where: n > 0 }
`;
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(
         new Map([[testFileURL("m.malloy"), model]]),
      ),
      connections: new FixedConnectionMap(
         new Map([["duckdb", conn]]),
         "duckdb",
      ),
   });
   const loaded = await runtime
      .loadModel(new URL(testFileURL("m.malloy")))
      .getModel();
   const targets = await runtime.getBuildTargets(loaded);
   return {
      problems: loaded.problems.map((p) => p.message),
      targets: targets.connections.flatMap((c) =>
         c.targets.map((t) => t.sources.map((s) => s.name)),
      ),
      log: targets.tagParseLog.map((l) => l.message),
      unbuildable: targets.unbuildable.map((u) => u.source.name),
   };
}

describe("F3: #@ persist on a table-shaped source", () => {
   it("plans nothing for a table extension, and says nothing", async () => {
      await conn.runSQL("create or replace table tt as select 1 as n");
      expect(await plan(`duckdb.table("tt")`)).toEqual({
         problems: [],
         targets: [["q", "q2"]],
         log: [],
         unbuildable: [],
      });
   });

   it("plans the same extension of a SQL source", async () => {
      expect(await plan(`duckdb.sql("select 1 as n")`)).toEqual({
         problems: [],
         targets: [["t"], ["q", "q2"]],
         log: [],
         unbuildable: [],
      });
   });
});
