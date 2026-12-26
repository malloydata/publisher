// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   addressesOf,
   makeVersion,
   type ServedVersion,
   servedVersion,
} from "../../test_helpers/saved_version";
import { accessPathOf, unrecordedAudit } from "../governance/access_record";

const FILES = {
   "base.malloy": `source: sums is duckdb.table("raw") extend {
   primary_key: id
   #(rollup) grain=["category"]
   measure: total is amount.sum()
   measure: doubled is total * 2
   view: by_cat is { group_by: category; aggregate: total }
   view: whole is { aggregate: total }
   view: page is { aggregate: total; nest: by_cat, whole }
   view: by_whole is whole + { group_by: category }
   view: own_measure is { aggregate: rows is count() }
}
source: named is sums
#(doc) The same source.
source: named_again is named extend {}
source: wider is sums extend { measure: rows is count() }
source: joins is duckdb.table("raw") extend { primary_key: id; join_one: sums with id }
source: some is sums extend { except: doubled }
source: more is some extend { measure: n is count() }
source: over_joins is duckdb.table("raw") extend { primary_key: id; join_one: w is wider with id, s is some with id }
source: deep is duckdb.table("raw") extend { primary_key: id; join_one: j is joins with id }
source: over_q is sums -> { group_by: category; aggregate: total }
source: apart is duckdb.table("raw") extend { measure: n is count(), sums is amount.max() }
query: saved is sums -> by_cat
`,
   "gated.malloy": `##! experimental.givens
import "base.malloy"
given: CATEGORY :: string
#(access_filter) category = $CATEGORY
source: gated is sums extend { except: doubled }
source: over_gated is duckdb.table("raw") extend { primary_key: id; join_one: g is gated with id }
source: over_query is over_gated -> { group_by: g.category; aggregate: t is g.total }
`,
};

describe("what kind of query met a rollup", () => {
   let root: string;
   let duckdb: DuckDBConnection;
   let served: ServedVersion;
   beforeAll(async () => {
      root = fs.mkdtempSync(path.join(os.tmpdir(), "query-kind-"));
      duckdb = new DuckDBConnection("duckdb", path.join(root, "data.duckdb"));
      await duckdb.runSQL(
         "CREATE TABLE raw AS SELECT * FROM (VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 4)) t(id, category, amount)",
      );
      const made = await makeVersion(
         {
            folder: path.join(root, "one"),
            directory: path.join(root, "saves"),
         },
         FILES,
         duckdb,
      );
      const [rollup] = Object.keys(addressesOf(made));
      served = await servedVersion(made, {
         [rollup!]:
            "SELECT category, sum(amount)::HUGEINT AS total__partial FROM raw GROUP BY 1",
      });
   });
   afterAll(async () => {
      await duckdb.close();
      fs.rmSync(root, { recursive: true, force: true });
   });

   /** The rollup that `query` met, in its path and in its access record. */
   async function met(request: Record<string, string>): Promise<unknown[]> {
      const model = await served.model("base.malloy");
      const { path: report } = await model.runQuery(unrecordedAudit(), request);
      const [rollup, ...others] = report!.considered.filter(
         ({ kind }) => kind === "rollup",
      );
      expect(others).toEqual([]);
      const { outcome, queryKind, viewCount } = rollup!;
      expect(
         accessPathOf(report!)!.considered.find(
            ({ kind }) => kind === "rollup",
         ),
      ).toMatchObject({ outcome, queryKind, viewCount });
      return [outcome, queryKind, viewCount];
   }

   const KINDS: [string, string, string, number][] = [
      [
         "sums -> { group_by: category; aggregate: total }",
         "used",
         "no_view",
         0,
      ],
      ["sums -> { aggregate: doubled }", "used", "no_view", 0],
      ["sums -> by_cat", "used", "named_views", 1],
      ["sums -> { aggregate: total; nest: by_cat }", "used", "named_views", 1],
      ["sums -> page", "used", "named_views", 3],
      ["sums -> { aggregate: t2 is total + 1 }", "used", "query_measure", 0],
      ["sums -> { aggregate: c is count() }", "skipped", "query_measure", 0],
      [
         "sums -> { aggregate: total; nest: by_cat; nest: x is { aggregate: c is count() } }",
         "skipped",
         "query_measure",
         1,
      ],
      // The view defines the measure, not the query.
      ["sums -> own_measure", "skipped", "named_views", 1],
      // Of the previous stage's rows, not of the source's.
      [
         "sums -> by_cat -> { aggregate: c is count() }",
         "used",
         "named_views",
         1,
      ],
      ["sums -> { group_by: id }", "skipped", "no_view", 0],
      // Another name, with nothing added, is the source.
      ["named -> by_cat", "used", "named_views", 1],
      ["named_again -> { aggregate: total }", "used", "no_view", 0],
      ["wider -> { aggregate: total }", "skipped", "extension", 0],
      ["wider -> { aggregate: rows }", "skipped", "extension", 0],
      ["joins -> { aggregate: sums.total }", "skipped", "through_join", 0],
      // A measure that the query defines in its stage's own `extend:`.
      [
         "sums -> { extend: { measure: c is count() } aggregate: c }",
         "skipped",
         "query_measure",
         0,
      ],
      [
         "sums -> { extend: { measure: c is count() } aggregate: total }",
         "used",
         "no_view",
         0,
      ],
      [
         "sums -> { extend: { dimension: d is id + 1 } group_by: d }",
         "skipped",
         "no_view",
         0,
      ],
      [
         "sums -> { extend: { measure: c is count() } nest: x is { aggregate: c } }",
         "skipped",
         "query_measure",
         0,
      ],
      // Built on the rollup's source, without holding what it holds.
      ["some -> { aggregate: total }", "skipped", "extension", 0],
      ["more -> { aggregate: n }", "skipped", "extension", 0],
      ["over_q -> { aggregate: n is count() }", "skipped", "extension", 0],
      ["over_joins -> { aggregate: w.total }", "skipped", "through_join", 0],
      ["over_joins -> { aggregate: s.total }", "skipped", "through_join", 0],
      ["deep -> { aggregate: j.sums.total }", "skipped", "through_join", 0],
      // Written in the query.
      [
         "sums extend { measure: c is count() } -> { aggregate: c }",
         "skipped",
         "extension",
         0,
      ],
      [
         "sums extend { except: id } -> { aggregate: total }",
         "skipped",
         "extension",
         0,
      ],
      [
         "apart extend { join_one: w is wider on w.id = id } -> { aggregate: w.total }",
         "skipped",
         "through_join",
         0,
      ],
      [
         "apart extend { join_one: w is sums extend { measure: c is count() } on w.id = id } -> { aggregate: w.c }",
         "skipped",
         "through_join",
         0,
      ],
      [
         "apart -> { extend: { join_one: w is sums on w.id = id } aggregate: w.total }",
         "skipped",
         "through_join",
         0,
      ],
   ];
   /** Each `source: m is …` of a query that runs `m`. */
   const DECLARED: [string, string, string, number][] = [
      ["sums", "{ aggregate: total }", "no_view", 0],
      ["named", "by_cat", "named_views", 1],
      ["sums extend {}", "by_cat", "named_views", 1],
      ["wider", "{ aggregate: total }", "extension", 0],
      [
         "sums extend { measure: c is count() }",
         "{ aggregate: c }",
         "extension",
         0,
      ],
      ["wider extend { except: id }", "{ aggregate: total }", "extension", 0],
      ["some extend { except: id }", "{ aggregate: total }", "extension", 0],
      // Beside a join that the query does not read.
      [
         "sums extend { except: doubled; join_one: w is wider on w.id = id }",
         "{ aggregate: total }",
         "extension",
         0,
      ],
      [
         "some extend { join_one: w is wider on w.id = id }",
         "{ aggregate: total }",
         "extension",
         0,
      ],
      [
         "apart extend { join_one: w is sums extend { except: doubled } on w.id = id; join_one: v is wider on v.id = id }",
         "{ aggregate: w.total }",
         "through_join",
         0,
      ],
      [
         "apart extend { join_one: w is some on w.id = id }",
         "{ aggregate: w.total }",
         "through_join",
         0,
      ],
   ];
   for (const [query, ...expected] of KINDS) {
      it(`run: ${query}: ${expected.join(" ")}`, async () => {
         expect(await met({ query: `run: ${query}` })).toEqual(expected);
      });
   }

   for (const [base, run, ...expected] of DECLARED) {
      it(`source: m is ${base}, run: m -> ${run}: ${expected.join(" ")}`, async () => {
         const query = `source: m is ${base}\nrun: m -> ${run}`;
         expect(await met({ query })).toEqual(["skipped", ...expected]);
      });
   }

   it("names no grain past a gate, on the source or on one that it joins", async () => {
      const model = await served.model("gated.malloy");
      const reported = async (query: string) => {
         const { path: report } = await model.runQuery(unrecordedAudit(), {
            query,
            givens: { CATEGORY: "a" },
         });
         return report!.considered;
      };
      const grainOf = async (query: string) =>
         (await reported(query)).map(({ grain }) => grain);
      expect(await grainOf("run: sums -> { aggregate: total }")).toEqual([
         ["category"],
      ]);
      expect(await grainOf("run: gated -> { aggregate: total }")).toEqual([
         undefined,
      ]);
      expect(
         await grainOf("run: over_gated -> { aggregate: g.total }"),
      ).toEqual([undefined]);
      expect(
         await grainOf(
            "run: apart extend { join_one: g is gated extend { measure: c is count() } on g.id = id } -> { aggregate: g.c }",
         ),
      ).toEqual([undefined]);
      // The join is inside the query that the source is.
      expect(await reported("run: over_query -> { select: t }")).toEqual([]);
   });

   it("follows a source through the others that the query declares", async () => {
      const query = `# "é 😀"
source: a is sums extend { except: doubled }
source: \`b 2\` is a extend { measure: c is count() }
source: m is apart extend { join_one: w is \`b 2\` on w.category = category }
run: `;
      expect(
         await met({ query: `${query}\`b 2\` -> { aggregate: c }` }),
      ).toEqual(["skipped", "extension", 0]);
      expect(await met({ query: `${query}m -> { aggregate: w.c }` })).toEqual([
         "skipped",
         "through_join",
         0,
      ]);
   });

   it("lists no rollup that the query does not reach", async () => {
      const model = await served.model("base.malloy");
      for (const query of [
         "run: apart -> { aggregate: n }",
         // A field of that name.
         "run: apart -> { aggregate: sums }",
         // A join that it does not read.
         "run: joins -> { aggregate: n is count() }",
         "run: over_joins -> { aggregate: n is count() }",
         "run: deep -> { aggregate: n is count() }",
         "run: apart extend { join_one: w is wider on w.id = id } -> { aggregate: n }",
         "source: m is apart extend { join_one: w is sums extend { except: id } on w.category = category }\nrun: m -> { aggregate: n }",
         // The text names `sums`, which `m` is not built on.
         "source: m is apart extend { measure: c is count() }\nrun: m -> { aggregate: sums is c }",
         "source: other is sums extend { except: id }\nsource: m is apart extend { measure: c is count() }\nrun: m -> { aggregate: c }",
      ]) {
         const { path: report } = await model.runQuery(unrecordedAudit(), {
            query,
         });
         expect([query, report!.considered]).toEqual([query, []]);
      }
   });

   it("reads a view that the request names, and one that a named query runs", async () => {
      const named = { sourceName: "sums", queryName: "page" };
      expect(await met(named)).toEqual(["used", "named_views", 3]);
      expect(
         await met({ queryName: "own_measure", sourceName: "sums" }),
      ).toEqual(["skipped", "named_views", 1]);
   });
});
