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
 * When Malloy only starts reporting the ignored annotation (the `log` or
 * `unbuildable` below changes), update this pin and delete nothing: Publisher
 * blanks the author's `#@` lines so that Malloy's native persistence does not
 * substitute stored tables inside the compiles Publisher generates, which a
 * warning does not change. Delete `materialization/text/persist_blanking.ts`
 * and the blanked-overlay plumbing in `generated_files.ts` only when Malloy
 * offers a per-compile switch that turns native persistence off, and every
 * compile that blanks today uses it: every caller of `GeneratedFiles.blanked`
 * (the persisted-view, persist and rollup compiles, the rollup and
 * declaring-file serve variants, and extract binding). The last test pins the
 * substitution that blanking prevents.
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

function runtimeOver(model: string): Runtime {
   return new Runtime({
      urlReader: new InMemoryURLReader(
         new Map([[testFileURL("m.malloy"), model]]),
      ),
      connections: new FixedConnectionMap(
         new Map([["duckdb", conn]]),
         "duckdb",
      ),
   });
}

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
   const runtime = runtimeOver(model);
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

   it("substitutes a built table for a persisted source when the manifest has one", async () => {
      const runtime = runtimeOver(`##! experimental.persistence
#@ persist name=q
source: q is duckdb.sql("select 1 as n") -> { group_by: n }
`);
      const materializer = runtime.loadModel(new URL(testFileURL("m.malloy")));
      const targets = await runtime.getBuildTargets(
         await materializer.getModel(),
      );
      const [target] = targets.connections.flatMap((c) => c.targets);
      const sql = await materializer
         .loadQuery("run: q -> { group_by: n }")
         .getSQL({
            buildManifest: {
               entries: { [target.buildId]: { tableName: "built_q" } },
               strict: false,
            },
         });
      expect(sql).toContain("built_q");
   });
});
