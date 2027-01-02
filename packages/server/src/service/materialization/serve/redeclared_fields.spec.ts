// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A query that reads a stored field over a name which is declared again in its scope
 * (`redeclared_fields.ts`): it gives what it gives live, and a query whose fields all
 * mean what they meant at the build is still answered from the table.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   makeVersion,
   type ServedVersion,
   servedVersion,
} from "../../../test_helpers/saved_version";
import { unrecordedAudit } from "../../governance/access_record";

const STORED = `#(materialize) freshness.window=1h`;
const BASE = `##! experimental { givens access_modifiers }
source: raw is duckdb.table("raw")
source: one is duckdb.table("one") extend { primary_key: k }
source: two is duckdb.table("two") extend { primary_key: k }
${STORED}
source: s is raw extend {
   primary_key: id
   dimension: a is k, b is a + 1, c is b * 10
   measure: mb is b.sum()
}
${STORED}
source: j is raw extend {
   primary_key: id
   join_one: d is one with k
   dimension: own is d.name
}
${STORED}
source: o is raw extend {
   primary_key: id
   dimension: owner is org, who is owner, tag is concat('t', owner)
   measure: n is count()
}
${STORED}
source: own_filter is raw extend {
   primary_key: id
   dimension: owner is org, who is owner
   where: who = 'x'
}
${STORED}
source: grouped is raw -> { group_by: k, org } extend {
   dimension: a is k, b is a + 1
}
`;
const STRICT = `
source: child is duckdb.table("child")
${STORED}
source: keyed is raw extend {
   dimension: a is id, pid is a + 1
   primary_key: pid
   measure: n is count(), total is k.sum()
}
${STORED} freshness.fallback=refuse
source: strict is raw extend { primary_key: id dimension: a is k, b is a + 1 }
`;
const A = "extend { except: a } extend { dimension: a is 100 }";
const MODEL = `##! experimental { givens access_modifiers }
import "base.malloy"
#(secure)
given: OWNER :: string
#(secure)
given: TAG :: string
#(secure)
given: RAW :: string
source: again is s ${A}
source: unflagged is s include { *; except: a } extend { dimension: a is 100 }
source: renamed is s extend { rename: z is a } extend { dimension: a is 100 }
source: column is s extend { except: k } extend { dimension: k is 7 }
source: unflagged_base is s extend { except: a }
source: later is unflagged_base extend { dimension: e is 1 } extend { dimension: a is 100 }
source: same_text is s extend { except: a, b } extend { dimension: a is 100, b is a + 1 }
source: nearer is s extend { except: a, b, c } extend { dimension: a is 100, b is a + 1, c is b * 10 }
source: joins is raw extend { join_one: x is again on id = x.id }
source: over is again -> { group_by: b; aggregate: rows is count() }
source: of_group is grouped ${A}
source: other_join is j extend { except: d } extend { join_one: d is two with k }
source: other_key is j extend { except: k } extend { dimension: k is 1 }
source: left_out is s extend { except: a }
source: left_then is left_out extend { dimension: a is 100 where: b = 3 }
source: own_left is own_filter include { *; except: owner } extend { dimension: owner is 'z' }
source: rekeyed is keyed ${A}
source: fans is rekeyed extend { join_many: child on child.k = k }
source: fanned is child extend { join_one: z is rekeyed on z.k = k }
source: fanned_same is child extend { join_one: z is keyed on z.k = k }
source: of_strict is strict ${A}

source: filtered is o extend { where: who = 'x' }
source: computed_filter is o extend { where: tag = 'tx' }
source: given_filter is o extend { where: who = $OWNER }
#(access_filter) who = $OWNER
source: ruled is o extend {}
#(access_filter) org = $RAW
source: ruled_raw is o extend { except: owner } extend { dimension: owner is 'z' }
#(access_filter) who = $OWNER
source: ruled_again is o extend { except: owner } extend { dimension: owner is 'z' }
#(access_filter) tag = $TAG
source: ruled_computed is o extend { except: owner } extend { dimension: owner is 'z' }
source: where_again is o extend { except: owner } extend { dimension: owner is 'z' where: who = $OWNER }
source: where_raw is o extend { except: owner } extend { dimension: owner is 'z' where: org = $RAW }
source: where_computed is o extend { except: owner } extend { dimension: owner is 'z' where: tag = $TAG }
source: fixed_again is o extend { except: owner } extend { dimension: owner is 'z' where: who = 'x' }

#(filter) dimension=who type=equal required
source: asked is o extend {}
#(filter) dimension=who type=equal required
source: asked_again is o extend { except: owner } extend { dimension: owner is 'z' }
#(filter) dimension=tag type=in required
source: asked_computed is o extend { except: owner } extend { dimension: owner is 'z' }
#(filter) dimension=own type=equal required
source: asked_join is j extend {}
#(filter) dimension=own type=equal required
source: asked_join_again is j extend { except: d } extend { join_one: d is two with k }
`;
const DEEP = `##! experimental { givens access_modifiers }
import "middle.malloy"
source: far is again_far ${A}
source: far_same is again_far extend { dimension: more is b }
`;
const MIDDLE = `import "base.malloy"
source: again_far is s extend { dimension: q is 1 }
`;

const TABLES = {
   s: "SELECT *, k AS a, k + 1 AS b, (k + 1) * 10 AS c FROM raw",
   j: "SELECT raw.*, one.k AS d__k, one.name AS d__name, one.name AS own FROM raw LEFT JOIN one USING (k)",
   o: "SELECT *, org AS owner, org AS who, 't' || org AS tag FROM raw",
   own_filter: "SELECT *, org AS owner, org AS who FROM raw WHERE org = 'x'",
   grouped: "SELECT DISTINCT k, org, k AS a, k + 1 AS b FROM raw",
   keyed: "SELECT *, id AS a, id + 1 AS pid FROM raw",
   strict: "SELECT *, k AS a, k + 1 AS b FROM raw",
};
const GIVENS = { OWNER: "x", TAG: "tx", RAW: "x" };
const IDS = "-> { select: id; order_by: id }";

interface Answer {
   rows?: unknown;
   error?: string;
   message?: string;
   from: string | null;
   sql?: string;
}

describe("a stored field over a name that is declared again", () => {
   let root: string;
   let database: DuckDBConnection;
   let live: ServedVersion;
   let stored: ServedVersion;

   beforeAll(async () => {
      root = fs.mkdtempSync(path.join(os.tmpdir(), "redeclared-"));
      database = new DuckDBConnection("duckdb", path.join(root, "d.duckdb"));
      for (const [name, columns, rows] of [
         ["raw", "id, k, org", "(1, 1, 'x'), (2, 2, 'y'), (3, 3, 'x')"],
         ["one", "k, name", "(1, 'one'), (2, 'two'), (3, 'three')"],
         ["child", "cid, k", "(1, 1), (2, 1), (3, 2), (4, 3), (5, 3)"],
         ["two", "k, name", "(1, 'un'), (2, 'deux'), (3, 'trois')"],
      ]) {
         await database.runSQL(
            `CREATE TABLE ${name} AS SELECT * FROM (VALUES ${rows}) t(${columns})`,
         );
      }
      const made = await makeVersion(
         {
            folder: path.join(root, "files"),
            directory: path.join(root, "saves"),
         },
         {
            "base.malloy": BASE + STRICT,
            "m.malloy": MODEL,
            "middle.malloy": MIDDLE,
            "deep.malloy": DEEP,
         },
         database,
      );
      const dataAsOf = new Date().toISOString();
      live = await servedVersion(made, {}, { build: "none" });
      stored = await servedVersion(made, TABLES, {
         build: "all",
         entries: Object.fromEntries(
            Object.keys(TABLES).map((name) => [name, { dataAsOf }]),
         ),
      });
   }, 60_000);

   afterAll(async () => {
      await database?.close();
      fs.rmSync(root, { recursive: true, force: true });
   });

   async function ask(
      served: ServedVersion,
      query: string,
      file: string,
      filterParams?: Record<string, string>,
   ): Promise<Answer> {
      // A package holds the files that a model imports too.
      await served.model("base.malloy");
      const model = await served.model(file);
      try {
         const answer = await model.runQuery(unrecordedAudit(), {
            query,
            givens: file === "m.malloy" ? GIVENS : undefined,
            filterParams,
         } as Parameters<typeof model.runQuery>[1]);
         return {
            rows: JSON.parse(
               JSON.stringify(answer.compactResult, (_, value) =>
                  typeof value === "bigint" ? Number(value) : value,
               ),
            ),
            from: answer.servedFrom,
            sql: (answer.result as { sql?: string }).sql,
         };
      } catch (error) {
         const message = String(error);
         return { error: message.split(":")[0], message, from: null };
      }
   }

   /** What `query` gives with the tables, which is what it gives live. */
   async function both(
      query: string,
      file = "m.malloy",
      filterParams?: Record<string, string>,
   ): Promise<Answer> {
      const [without, withTables] = [
         await ask(live, query, file, filterParams),
         await ask(stored, query, file, filterParams),
      ];
      expect({ query, ...withTables, message: 0, from: 0, sql: 0 }).toEqual({
         query,
         ...without,
         message: 0,
         from: 0,
         sql: 0,
      });
      return withTables;
   }

   const ABC = "-> { select: id, a, b, c; order_by: id }";
   const changed: Record<string, string> = {
      "a dimension": `run: again ${ABC}`,
      "by include": `run: unflagged ${ABC}`,
      "after a rename": `run: renamed ${ABC}`,
      "a column": "run: column -> { select: id, k, a, b; order_by: id }",
      "two levels below": `run: later ${ABC}`,
      "with the text that it had, over another name": `run: same_text ${ABC}`,
      "under a measure": "run: again -> { aggregate: mb }",
      "under a condition": "run: again -> { where: b = 2; select: id }",
      "through a join": "run: joins -> { select: id, y is x.b; order_by: id }",
      "in a query's source": "run: over -> { select: b, rows }",
      "in a nest": "run: again -> { nest: z is { group_by: b } }",
      "an inlined join":
         "run: other_join -> { select: id, own, z is d.name; order_by: id }",
      "what an inlined join is on":
         "run: other_key -> { select: id, own; order_by: id }",
      "left out, and declared again in a later extension":
         "run: left_then -> { select: id, a, b; order_by: id }",
      "left out, and declared again in the query":
         "run: left_out extend { dimension: a is 100 } -> { where: b = 3; select: id, b; order_by: id }",
      "left out, and declared again in the query's stage":
         "run: left_out -> { extend: { dimension: a is 100 } where: b = 3; select: id, a, b; order_by: id }",
      "the primary key, under a join to many":
         "run: fans -> { aggregate: n, total, children is child.count() }",
      "the primary key of a joined source":
         "run: fanned -> { aggregate: m is z.count(), t is z.k.sum() }",
      "over the output of a query":
         "run: of_group -> { select: k, a, b; order_by: k }",
      "by a query": `run: s ${A} ${ABC}`,
      "by a query's stage":
         "run: s extend { except: a } -> { extend: { dimension: a is 100 } select: id, a, b; order_by: id }",
      "by the stage that a view is refined with":
         "run: s extend { except: a view: v is { aggregate: mb } } -> v + { extend: { dimension: a is 100 } }",
   };
   for (const [name, query] of Object.entries(changed)) {
      it(`is read live: ${name}`, async () => {
         const { from, rows } = await both(query);
         expect(rows).toBeDefined();
         expect(from).not.toBe("database");
      });
   }

   const same: Record<string, string> = {
      "nothing is declared again": `run: s ${ABC}`,
      "a field that reads none of it":
         "run: again -> { select: id, k; order_by: id }",
      "the new field itself": "run: again -> { select: id, a; order_by: id }",
      "what an extension declares over its own": `run: nearer ${ABC}`,
      "its primary key, with no join":
         "run: rekeyed -> { aggregate: n, total }",
      "the primary key of a joined source that is as it was":
         "run: fanned_same -> { aggregate: m is z.count(), t is z.k.sum() }",
      "another source of the query": `run: s -> { select: id, b } -> { extend: { dimension: a is b } select: id, a; order_by: id }`,
   };
   for (const [name, query] of Object.entries(same)) {
      it(`is read from the table: ${name}`, async () => {
         expect((await both(query)).from).toBe("database");
      });
   }

   it("is read from the table where a name is left out and not declared again", async () => {
      for (const query of [
         "run: left_out -> { select: id, b; order_by: id }",
         "run: s extend { rename: z is a } -> { select: id, b; order_by: id }",
      ]) {
         const { rows, from } = await ask(stored, query, "m.malloy");
         expect({ rows, from }).toEqual({
            rows: [
               { id: 1, b: 2 },
               { id: 2, b: 3 },
               { id: 3, b: 4 },
            ],
            from: "database",
         });
      }
   });

   it("is refused where the stored source's own filter reads the name", async () => {
      for (const reads of [
         "select: id, who; order_by: id",
         "select: id; order_by: id",
         "aggregate: rows is count()",
      ]) {
         const { error } = await both(`run: own_left -> { ${reads} }`);
         expect([reads, error]).toEqual([reads, "AccessDeniedError"]);
      }
   });

   it("is read live of a source that refuses to be without its table", async () => {
      const query = "run: of_strict -> { select: id, b; order_by: id }";
      const { rows, from } = await ask(stored, query, "m.malloy");
      expect({ rows, from }).toEqual({
         rows: [1, 2, 3].map((id) => ({ id, b: 101 })),
         from: null,
      });
   });

   it("is found in a file that is reached through two imports", async () => {
      const far = await both(`run: far ${ABC}`, "deep.malloy");
      expect(far.from).not.toBe("database");
      const same = await both(`run: far_same ${ABC}`, "deep.malloy");
      expect(same.from).toBe("database");
   });

   it("judges a filter on a plain, a renamed and a computed column", async () => {
      const ids = (...some: number[]) => some.map((id) => ({ id }));
      for (const [source, rows] of [
         ["ruled_raw", ids(1, 3)],
         ["ruled_again", ids()],
         ["ruled_computed", ids()],
         ["where_raw", ids(1, 3)],
         ["where_again", ids()],
         ["where_computed", ids()],
         ["fixed_again", ids()],
      ] as const) {
         const answer = await both(`run: ${source} ${IDS}`);
         expect([source, answer.rows]).toEqual([source, rows]);
      }
   });

   it("judges a #(filter) of an extension by what its field means there", async () => {
      const ids = (...some: number[]) => some.map((id) => ({ id }));
      for (const [source, value, rows, from] of [
         ["asked", { who: "x" }, ids(1, 3), "database"],
         ["asked_again", { who: "x" }, ids(), null],
         ["asked_again", { who: "z" }, ids(1, 2, 3), null],
         ["asked_computed", { tag: "tx" }, ids(), null],
         ["asked_computed", { tag: "tz" }, ids(1, 2, 3), null],
         ["asked_join", { own: "one" }, ids(1), "database"],
         ["asked_join_again", { own: "one" }, ids(), null],
         ["asked_join_again", { own: "un" }, ids(1), null],
      ] as const) {
         const query = `run: ${source} ${IDS}`;
         const answer = await both(query, "m.malloy", value);
         expect([source, value, answer.rows, answer.from]).toEqual([
            source,
            value,
            rows,
            from,
         ]);
         // Without its value, it is refused with the table and without.
         const { rows: none, message } = await both(query);
         expect([source, none, message]).toEqual([
            source,
            undefined,
            expect.stringContaining("Required filter"),
         ]);
      }
   });

   const FILTERED = [
      "filtered",
      "computed_filter",
      "given_filter",
      "ruled",
      "own_filter",
   ];
   const OWNER = "extend { except: owner } extend { dimension: owner is 'x' }";
   const AGAIN: Record<string, (source: string) => string> = {
      "declared again": (f) => `run: ${f} ${OWNER} ${IDS}`,
      "the column declared again": (f) =>
         `run: ${f} extend { except: org } extend { dimension: org is 'x' } ${IDS}`,
      "the filter's own": (f) =>
         `run: ${f} extend { except: who } extend { dimension: who is 'x' } ${IDS}`,
      "after a rename": (f) =>
         `run: ${f} extend { rename: z is owner } extend { dimension: owner is 'x' } ${IDS}`,
      "another column in its place": (f) =>
         `run: ${f} extend { rename: z is owner } extend { rename: owner is org } ${IDS}`,
      "a join": (f) =>
         `run: raw extend { join_one: y is ${f} ${OWNER} on id = y.id } -> { select: id, z is y.id; order_by: id }`,
      "a cross join": (f) =>
         `run: raw extend { join_cross: y is ${f} ${OWNER} on true } -> { group_by: z is y.id; order_by: z }`,
      "a second stage": (f) =>
         `run: ${f} ${OWNER} -> { select: id, owner } ${IDS}`,
      "a nest": (f) =>
         `run: ${f} ${OWNER} -> { nest: z is { group_by: id; order_by: id } }`,
      "a source over it": (f) =>
         `source: q is ${f} ${OWNER} -> { group_by: id } run: q ${IDS}`,
      "in a stage": (f) =>
         `run: ${f} extend { except: owner } -> { extend: { dimension: owner is 'x' } select: id; order_by: id }`,
      "in a stage, after a rename": (f) =>
         `run: ${f} extend { rename: z is owner } -> { extend: { dimension: owner is 'x' } select: id; order_by: id }`,
      "in the stage of a nest": (f) =>
         `run: ${f} extend { except: owner } -> { nest: z is { extend: { dimension: owner is 'x' } group_by: id; order_by: id } }`,
      "in a stage over a join": (f) =>
         `run: raw extend { join_one: y is ${f} extend { except: owner } on id = y.id } -> { extend: { dimension: owner is 'x' } select: id, z is y.id; order_by: id }`,
      "in a stage of a source over it": (f) =>
         `source: q is ${f} extend { except: owner } -> { extend: { dimension: owner is 'x' } group_by: id } run: q ${IDS}`,
      "in a view": (f) =>
         `run: ${f} extend { except: owner view: v is { extend: { dimension: owner is 'x' } group_by: id; order_by: id } } -> v`,
      "in a refinement": (f) =>
         `run: ${f} extend { except: owner view: v is { group_by: id; order_by: id } } -> v + { extend: { dimension: owner is 'x' } }`,
      "a join of that name in a stage": (f) =>
         `run: ${f} extend { except: owner } -> { extend: { join_one: owner is raw on true } select: id; order_by: id }`,
      "a later stage": (f) =>
         `run: ${f} extend { except: owner } -> { select: id, who } -> { extend: { dimension: owner is 'x' } select: id; order_by: id }`,
   };
   /** Each id in what a query gave. */
   const idsIn = (rows: unknown): number[] =>
      [...JSON.stringify(rows).matchAll(/"(?:id|z)":(\d+)/g)].map(([, id]) =>
         Number(id),
      );
   for (const [name, query] of Object.entries(AGAIN)) {
      it(`gives what live gives over a source with a filter: ${name}`, async () => {
         for (const source of FILTERED) {
            const { rows } = await both(query(source));
            // The join's own row 2 has no match.
            if (rows && !name.includes("join")) {
               expect(idsIn(rows)).not.toContain(2);
            }
            if (rows && name.includes("join")) {
               expect(JSON.stringify(rows)).not.toContain('"z":2');
            }
         }
      });
   }

   it("applies a filter in the SQL that runs, where a name that it reads is left out", async () => {
      const OUT = [
         "extend { except: owner }",
         "extend { except: org }",
         "extend { rename: z9 is owner }",
      ];
      const shapes = {
         plain: (f: string) => `run: ${f} ${IDS}`,
         stage: (f: string) => `run: ${f} -> { select: id, tag } ${IDS}`,
         nest: (f: string) =>
            `run: ${f} -> { nest: z is { group_by: id; order_by: id } }`,
         join: (f: string) =>
            `run: raw extend { join_one: y is ${f} on id = y.id } -> { select: z is y.id; order_by: z }`,
         over: (f: string) =>
            `source: q is ${f} -> { group_by: id } run: q ${IDS}`,
      };
      for (const [source, condition] of [
         ["filtered", /"who"\s*=\s*'x'/],
         ["computed_filter", /"tag"\s*=\s*'tx'/],
      ] as const) {
         for (const out of OUT) {
            for (const [shape, text] of Object.entries(shapes)) {
               const query = text(`${source} ${out}`);
               const answer = await ask(stored, query, "m.malloy");
               const at = [query, shape];
               if (answer.error) {
                  expect([...at, answer.error]).toEqual([
                     ...at,
                     "AccessDeniedError",
                  ]);
                  continue;
               }
               expect([...at, answer.sql]).toEqual([
                  ...at,
                  expect.stringMatching(condition),
               ]);
               expect([...at, new Set(idsIn(answer.rows))]).toEqual([
                  ...at,
                  new Set([1, 3]),
               ]);
            }
         }
      }
   });
});
