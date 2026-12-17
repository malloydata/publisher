import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   type ModelMaterializer,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { postgresJudged } from "../domain/collation";
import { queryFilterReadsOfQuery } from "./gate_reads";
import { type ResultReads, resultReadsOfQuery } from "./result_reads";

const MODEL = `
source: k is duckdb.sql("SELECT 'books' AS kname, 1 AS w") extend {
  primary_key: kname
}
source: t is duckdb.sql("SELECT 1 AS id, 'books' AS category, 'toys' AS category2, 2 AS amt, DATE '2020-01-01' AS d") extend {
  primary_key: id
  join_one: kk is k with category
  measure: c is count()
  measure: mx is max(category)
  measure: lo is min(lc)
  dimension: late is category > 'M'
  dimension: lc is lower(category)
  dimension: len is length(category)
  dimension: cst is cast(amt - 75 as string)
  view: by_cat is { group_by: category; aggregate: c; order_by: category }
  view: by_n is { group_by: category; aggregate: c }
  view: by_len is { group_by: l is length(category); aggregate: c }
}
source: qs is t -> { group_by: category; aggregate: c }
source: qs_r is qs extend { rename: kind is category }
source: qg is t -> { group_by: id, category }
source: jq is k extend { join_one: g is qg on w = g.id }
`;

let conn: DuckDBConnection;
let model: ModelMaterializer;

beforeAll(() => {
   conn = new DuckDBConnection("duckdb", ":memory:");
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(new Map()),
      connections: new FixedConnectionMap(
         new Map([["duckdb", conn]]),
         "duckdb",
      ),
   });
   model = runtime.loadModel(MODEL);
});

afterAll(async () => {
   await conn.close();
});

async function reads(
   query: string,
   options: { fromStage?: number; orderOnly?: number; stored?: string[] } = {},
): Promise<ResultReads> {
   const r = await resultReadsOfQuery(
      model.loadQuery(query),
      new Set(options.stored ?? []),
      {
         fromStage: options.fromStage ?? 0,
         ...(options.orderOnly !== undefined
            ? { orderOnly: options.orderOnly }
            : {}),
      },
   );
   expect(r).toBeDefined();
   return r!;
}

const paths = (r: ResultReads["ordered"]) =>
   r.entryPaths.map((p) => p.join(".")).sort();

describe("resultReadsOfQuery: what a result orders and groups strings by", () => {
   it("reads Malloy's implicit ordering: a group_by alone orders by it", async () => {
      const r = await reads("run: t -> { group_by: category }");
      expect(paths(r.ordered)).toEqual(["category"]);
      expect(paths(r.grouped)).toEqual(["category"]);
      expect(r.ordered.equalityOnly).toBe(false);
      expect(r.grouped.equalityOnly).toBe(true);
      expect(r.stringCollation).toBe("instance");
   });

   it("orders by the first measure when there is one, so a group_by is only grouped", async () => {
      const r = await reads("run: t -> { group_by: category; aggregate: c }");
      expect(r.ordered.comparesNoString).toBe(true);
      expect(paths(r.grouped)).toEqual(["category"]);
      const top = await reads(
         "run: t -> { group_by: category; aggregate: c; limit: 2 }",
      );
      expect(top.ordered.comparesNoString).toBe(true);
   });

   it("orders by the first time field, descending, before a string", async () => {
      const r = await reads("run: t -> { group_by: category, d }");
      expect(r.ordered.comparesNoString).toBe(true);
      expect(paths(r.grouped)).toEqual(["category"]);
   });

   it("reads an explicit order_by, by name and by position, and a top-N", async () => {
      expect(
         paths(
            (
               await reads(
                  "run: t -> { group_by: category; aggregate: c; order_by: category; limit: 2 }",
               )
            ).ordered,
         ),
      ).toEqual(["category"]);
      const r = await reads(
         "run: t -> { select: category, id; order_by: 1 desc }",
      );
      expect(paths(r.ordered)).toEqual(["category"]);
      // A select groups nothing.
      expect(r.grouped.comparesNoString).toBe(true);
   });

   it("reads nothing for a select with no ordering, or a numeric one", async () => {
      for (const q of [
         "run: t -> { select: category, id }",
         "run: t -> { select: category, id; order_by: id }",
         "run: t -> { group_by: amt; aggregate: c }",
         "run: t -> { aggregate: c }",
      ]) {
         const r = await reads(q);
         expect(r.ordered.comparesNoString, q).toBe(true);
         expect(r.grouped.comparesNoString, q).toBe(true);
      }
   });

   it("reads min and max of a string, inline, named or derived, as ordered", async () => {
      for (const q of [
         "run: t -> { aggregate: mx }",
         "run: t -> { aggregate: lo }",
         "run: t -> { aggregate: m is min(upper(category)) }",
         "run: t -> { group_by: amt; aggregate: m is category.max() }",
      ]) {
         expect(paths((await reads(q)).ordered), q).toEqual(["category"]);
      }
   });

   it("reads a distinct count as grouped, not ordered", async () => {
      const r = await reads("run: t -> { aggregate: n is count(category) }");
      expect(r.ordered.comparesNoString).toBe(true);
      expect(paths(r.grouped)).toEqual(["category"]);
   });

   it("reads a derived string as the column it is derived from", async () => {
      for (const q of [
         "run: t -> { group_by: lc }",
         "run: t -> { group_by: l is concat(category, '!') }",
         "run: t -> { group_by: s is substr(category, 1, 2) }",
         "run: t -> { group_by: p is pick 'x' when amt > 1 else category }",
         "run: t -> { group_by: g is greatest(category, 'm'); aggregate: c }",
      ]) {
         expect(paths((await reads(q)).ordered), q).toEqual(["category"]);
      }
   });

   it("reads a literal value that is ordered as compared under the database's default", async () => {
      const lit = await reads(
         "run: t -> { group_by: s is pick 'Hi' when amt > 1 else 'lo' }",
      );
      expect(lit.ordered.comparesNoString).toBe(false);
      expect(lit.ordered.entryPaths).toEqual([]);
      expect(lit.ordered.comparesOnlyColumns).toBe(false);
      const col = await reads("run: t -> { group_by: category }");
      expect(col.ordered.comparesOnlyColumns).toBe(true);
   });

   it("reads a string made from no string column as compared under the database's default", async () => {
      for (const q of [
         "run: t -> { group_by: cst }",
         "run: t -> { group_by: c is chr(65 + amt) }",
         "run: t -> { group_by: k is concat(cast(amt as string), '!') }",
      ]) {
         const r = await reads(q);
         expect(r.ordered.comparesNoString, q).toBe(false);
         expect(r.ordered.entryPaths, q).toEqual([]);
         expect(r.ordered.comparesOnlyColumns, q).toBe(false);
      }
   });

   it("reads a column's collation over a literal's where both make one value", async () => {
      for (const q of [
         "run: t -> { group_by: l is concat(category, '!') }",
         "run: t -> { group_by: p is pick 'x' when amt > 1 else category }",
         "run: t -> { group_by: k is concat(category, cast(amt as string)) }",
         "run: t -> { group_by: late; aggregate: c }",
      ]) {
         const r = await reads(q);
         expect(paths(r.ordered), q).toEqual(["category"]);
         expect(r.ordered.comparesOnlyColumns, q).toBe(true);
      }
      // A comparison of literals alone compares under the default.
      const lit = await reads(
         "run: t -> { group_by: b is pick 'y' when 'B' < 'a' else 'n'; aggregate: c }",
      );
      expect(lit.ordered.comparesOnlyColumns).toBe(false);
   });

   // Each mirrors what Postgres's `pg_collation_for` says of the value: a
   // `when:`'s, a join key's or a non-string step's column gives the value
   // made from literals no collation of its own, so it is the default's.
   it("derives a value's collation bottom-up, as Postgres does", async () => {
      const cases: [string, string[], boolean][] = [
         // pg_collation_for(concat(CASE WHEN c > 'b' THEN 'a' ELSE 'B' END, '')) = default
         [
            "run: t -> { aggregate: x is max(concat(pick 'a' when category > 'b' else 'B', '')) }",
            ["category"],
            false,
         ],
         // pg_collation_for(cast(length(c) - 6 as text)) = default
         [
            "run: t -> { group_by: s is cast(length(category) - 6 as string) }",
            [],
            false,
         ],
         [
            "run: t -> { select: id, s is cast(strpos(category, 'a') - 2 as string); order_by: s }",
            [],
            false,
         ],
         [
            "run: t -> { aggregate: x is max(concat(pick 'a' when kk.w > 0 else 'B', '')) }",
            [],
            false,
         ],
         [
            "run: t -> { group_by: g is coalesce(pick 'a' when category = 'x' else null, 'B') > 'M'; aggregate: c }",
            [],
            false,
         ],
         // pg_collation_for(concat(c, '!')) = c's; c > 'M' compares under c's
         [
            "run: t -> { group_by: l is concat(category, '!') }",
            ["category"],
            true,
         ],
         [
            "run: t -> { group_by: g is category > 'M'; aggregate: c }",
            ["category"],
            true,
         ],
         [
            "run: t -> { group_by: s is substr(category, 1, 2) }",
            ["category"],
            true,
         ],
      ];
      for (const [q, ordered, onlyColumns] of cases) {
         const r = await reads(q);
         expect(r.ordered.comparesNoString, q).toBe(false);
         expect(paths(r.ordered), q).toEqual(ordered);
         expect(r.ordered.comparesOnlyColumns, q).toBe(onlyColumns);
      }
      const strpos = await reads(
         "run: t -> { select: id, s is cast(strpos(category, 'a') - 2 as string); order_by: s }",
      );
      expect(paths(strpos.grouped)).toEqual(["category"]);
   });

   it("groups the columns one value combines, which must share a collation", async () => {
      const eq = await reads(
         "run: t -> { group_by: e is category = category2; aggregate: c }",
      );
      expect(eq.grouped.sameCollation).toEqual([[["category"], ["category2"]]]);
      const cat = await reads(
         "run: t -> { group_by: s is concat(category, category2) }",
      );
      expect(cat.ordered.sameCollation).toEqual([
         [["category"], ["category2"]],
      ]);
      const one = await reads(
         "run: t -> { group_by: l is concat(category, '!') }",
      );
      expect(one.ordered.sameCollation).toBeUndefined();
   });

   it("reads a number made from a string's length as no string read", async () => {
      for (const q of [
         "run: t -> { aggregate: m is max(length(category)) }",
         "run: t -> { group_by: l is length(category); aggregate: c }",
      ]) {
         const r = await reads(q);
         expect(r.ordered.comparesNoString, q).toBe(true);
         expect(r.grouped.comparesNoString, q).toBe(true);
      }
   });

   it("reads a window min or max over its frame as ordered", async () => {
      for (const f of [
         "min_window",
         "max_window",
         "min_cumulative",
         "max_cumulative",
      ]) {
         const r = await reads(
            `run: t -> { group_by: category; aggregate: c; calculate: w is ${f}(category) }`,
         );
         expect(paths(r.ordered), f).toEqual(["category"]);
      }
   });

   it("reads nullif and a substring search as grouped", async () => {
      for (const q of [
         "run: t -> { aggregate: x is sum(pick 1 when nullif(category, 'apple') = null else 0) }",
         "run: t -> { select: s is starts_with(category, 'a') }",
         "run: t -> { select: s is replace(category, 'a', 'b') }",
      ]) {
         expect(paths((await reads(q)).grouped), q).toEqual(["category"]);
      }
   });

   it("reads a range comparison inside a field as ordered, an equality as grouped", async () => {
      const late = await reads("run: t -> { group_by: late; aggregate: c }");
      expect(paths(late.ordered)).toEqual(["category"]);
      const eq = await reads(
         "run: t -> { group_by: b is category = 'books'; aggregate: c }",
      );
      expect(eq.ordered.comparesNoString).toBe(true);
      expect(paths(eq.grouped)).toEqual(["category"]);
      const pick = await reads(
         "run: t -> { group_by: p is category ? pick 'b' when 'books' else 'o'; aggregate: c }",
      );
      expect(pick.ordered.comparesNoString).toBe(true);
      expect(paths(pick.grouped)).toEqual(["category"]);
   });

   // A condition is judged by the gate walk's rule (`string_uses.ts`), which
   // fails closed: a string it compares by anything but equality, or through
   // a value an expression computed from it, is ordered. These terms were
   // read as grouped (or as no string read) before the two walks shared that
   // rule; a deterministic-collation copy now declines them, and they are
   // answered live.
   it("reads a condition that compares a string by anything but equality as ordered", async () => {
      for (const term of [
         "length(category) > 3",
         "lower(category) = 'x'",
         "upper(category) = 'B'",
         "concat(category, 'y') = 'y'",
         "starts_with(category, 'b')",
         "category ~ 'b%'",
         "amt > 1 and category = 'x'",
         "lc = 'x'",
         "len > 3",
      ]) {
         const r = await reads(
            `run: t -> { where: ${term}; group_by: amt; aggregate: c }`,
         );
         expect(paths(r.ordered), term).toEqual(["category"]);
      }
      const having = await reads(
         "run: t -> { group_by: amt, l is lower(category); aggregate: c; having: l = 'x' }",
      );
      expect(paths(having.ordered)).toEqual(["category"]);
   });

   it("orders a condition's strings exactly where the gate walk reads it as not equality-only", async () => {
      for (const term of [
         "length(category) > 3",
         "lower(category) = 'x'",
         "category ~ 'b%'",
         "amt > 1 and category = 'x'",
         "lc = 'x'",
         "len > 3",
         "category = 'x'",
         "category = category2",
         "amt > 1",
      ]) {
         const query = `run: t -> { where: ${term}; group_by: amt; aggregate: c }`;
         const gate = await queryFilterReadsOfQuery(
            model.loadQuery(query),
            new Set(),
            { fromStage: 0, namedMeasures: true },
         );
         const ordersAString = !gate!.comparesNoString && !gate!.equalityOnly;
         expect((await reads(query)).ordered.comparesNoString, term).toBe(
            !ordersAString,
         );
      }
   });

   it("reads a condition that compares strings only by equality as grouped", async () => {
      for (const term of [
         "category = 'x'",
         "category != 'x'",
         "category = 'x' or category = 'y'",
         "amt = 2 and category = 'x'",
         "category = category2",
      ]) {
         const r = await reads(
            `run: t -> { where: ${term}; group_by: amt; aggregate: c }`,
         );
         expect(r.ordered.comparesNoString, term).toBe(true);
         expect(paths(r.grouped), term).toContain("category");
      }
      // A condition comparing no string orders none.
      const none = await reads(
         "run: t -> { where: amt > 1; group_by: amt; aggregate: c }",
      );
      expect(none.ordered.comparesNoString).toBe(true);
   });

   it("reads a window's own order_by as ordered and its partition_by as grouped", async () => {
      const own = await reads(
         "run: t -> { group_by: category; aggregate: c; calculate: r is rank() { order_by: category } }",
      );
      expect(paths(own.ordered)).toEqual(["category"]);
      const part = await reads(
         "run: t -> { group_by: category, amt; aggregate: c; calculate: r is rank() { partition_by: category; order_by: c desc } }",
      );
      expect(part.ordered.comparesNoString).toBe(true);
      expect(paths(part.grouped)).toEqual(["category"]);
   });

   it("reads a window that follows the stage's order through an intermediate stage", async () => {
      // An intermediate stage's order is dropped unless a window follows it.
      const dropped = await reads(
         "run: t -> { group_by: category } -> { aggregate: n is count() }",
      );
      expect(dropped.ordered.comparesNoString).toBe(true);
      const followed = await reads(
         "run: t -> { group_by: category; calculate: p is lag(category) } -> { aggregate: n is count() }",
      );
      expect(paths(followed.ordered)).toEqual(["category"]);
   });

   it("traces a later stage's ordering back to the entry point's column", async () => {
      const r = await reads(
         "run: t -> { group_by: category; aggregate: c } -> { select: category, c; order_by: category }",
      );
      expect(paths(r.ordered)).toEqual(["category"]);
      const byCount = await reads(
         "run: t -> { group_by: category; aggregate: c } -> { select: category, c; order_by: c desc }",
      );
      expect(byCount.ordered.comparesNoString).toBe(true);
   });

   it("reads a nest's ordering: its rows are an ordered array", async () => {
      const r = await reads(
         "run: t -> { group_by: amt; nest: n is { group_by: category } }",
      );
      expect(paths(r.ordered)).toEqual(["category"]);
   });

   it("reads a join's on and its keys as grouped, wherever the join is reached", async () => {
      const r = await reads("run: t -> { group_by: kk.w; aggregate: c }");
      expect(paths(r.grouped)).toEqual(["category", "kk.kname"]);
      const filtered = await reads(
         "run: t -> { where: kk.w > 0; aggregate: c }",
      );
      expect(paths(filtered.grouped)).toEqual(["category", "kk.kname"]);
   });

   it("judges a joined query-shaped source's own stages when the join is reached", async () => {
      // The joined source's query runs when the answer is read: its
      // `group_by: category` groups that string, as any stage's does.
      const r = await reads("run: jq -> { select: kname, gid is g.id }");
      expect(r.grouped.elsewhereColumns?.map((c) => c.names)).toEqual([
         ["category"],
      ]);
      expect(r.grouped.entryPathsComplete).toBe(false);
   });

   it("on a stored result, judges only the ordering its read applies again, then the later stages", async () => {
      const exact = await reads("run: t -> by_cat", {
         fromStage: 1,
         orderOnly: 0,
      });
      expect(paths(exact.ordered)).toEqual(["category"]);
      expect(exact.grouped.comparesNoString).toBe(true);
      const byCount = await reads("run: t -> by_n", {
         fromStage: 1,
         orderOnly: 0,
      });
      expect(byCount.ordered.comparesNoString).toBe(true);
      expect(byCount.grouped.comparesNoString).toBe(true);
      const later = await reads(
         "run: t -> by_n -> { group_by: category; aggregate: s is c.sum() }",
         { fromStage: 1, orderOnly: 0 },
      );
      expect(later.ordered.comparesNoString).toBe(true);
      expect(paths(later.grouped)).toEqual(["category"]);
   });

   it("reads a stored stage's output by its own type, not by the expression its build computed it with", async () => {
      // The view's table holds `l`, a number: a later filter on it
      // compares no string, whatever `length(category)` read at build time.
      const stored = { fromStage: 1, orderOnly: 0 };
      const onLength = await reads(
         "run: t -> by_len -> { where: l = 5; select: l, c }",
         stored,
      );
      expect(onLength.ordered.comparesNoString).toBe(true);
      expect(onLength.grouped.comparesNoString).toBe(true);
      // A later stage evaluated when the table is read reads it as well.
      const through = await reads(
         "run: t -> by_len -> { group_by: m is l + 1; aggregate: s is c.sum() } -> { where: m = 6; select: m, s }",
         stored,
      );
      expect(through.ordered.comparesNoString).toBe(true);
      expect(through.ordered.unresolved).toBe(false);
   });

   it("still follows a stage evaluated when the table is read, and a stored string", async () => {
      // Not stored: the stage computes `length(category)` at read time.
      const live = await reads(
         "run: t -> by_len -> { where: l = 5; select: l, c }",
      );
      expect(paths(live.ordered)).toEqual(["category"]);
      const stored = { fromStage: 1, orderOnly: 0 };
      // A stored string compared by a computation over it.
      const computed = await reads(
         "run: t -> by_n -> { where: length(category) > 3; select: category, c }",
         stored,
      );
      expect(paths(computed.ordered)).toEqual(["category"]);
      // A number computed from a stored string by a later, read-time stage.
      const later = await reads(
         "run: t -> by_n -> { group_by: n is length(category); aggregate: s is c.sum() } -> { where: n = 5; select: n, s }",
         stored,
      );
      expect(paths(later.ordered)).toEqual(["category"]);
      // A stored string compared by order.
      const ranged = await reads(
         "run: t -> by_n -> { where: category > 'b'; select: category, c }",
         stored,
      );
      expect(paths(ranged.ordered)).toEqual(["category"]);
   });

   it("judges a query-shaped source's own query, unless its table is stored", async () => {
      const r = await reads("run: qs -> { select: category, c; order_by: c }");
      // The inner group_by reads its base, which has no path from `qs`.
      expect(r.grouped.comparesNoString).toBe(false);
      expect(r.grouped.entryPathsComplete).toBe(false);
      // Read whatever the outer query reads of it: its groups are its rows.
      const counted = await reads("run: qs -> { aggregate: k is count() }");
      expect(counted.grouped.comparesNoString).toBe(false);
      const prepared = (await model
         .loadQuery("run: qs -> { select: c }")
         .getPreparedQuery()) as unknown as {
         _modelDef: { contents: Record<string, { sourceID?: string }> };
      };
      const id = prepared._modelDef.contents.qs.sourceID!;
      const stored = await reads(
         "run: qs -> { select: category, c; order_by: c }",
         { stored: [id] },
      );
      expect(stored.grouped.comparesNoString).toBe(true);
      expect(stored.ordered.comparesNoString).toBe(true);
   });

   it("reads an index query's fields as ordered", async () => {
      const r = await reads("run: t -> { index: category, amt }");
      expect(r.ordered.unresolved).toBe(false);
      expect(paths(r.ordered)).toEqual(["category"]);
   });

   it("writes a stored query's JSON once, however many results are read", async () => {
      const id = (
         (await model.getModel()) as unknown as {
            _modelDef: { contents: Record<string, { sourceID?: string }> };
         }
      )._modelDef.contents.qs.sourceID!;
      // Every query written as JSON while the results are read.
      const write = JSON.stringify;
      let written = 0;
      JSON.stringify = ((value: unknown, ...rest: []) => {
         const v = value as { pipeline?: unknown; structRef?: unknown } | null;
         if (v?.pipeline !== undefined && v.structRef !== undefined) written++;
         return write(value, ...rest);
      }) as typeof JSON.stringify;
      try {
         for (let i = 0; i < 20; i++) {
            const r = await reads("run: qs_r -> { group_by: kind }", {
               stored: [id],
            });
            expect(r.grouped.comparesNoString).toBe(false);
         }
      } finally {
         JSON.stringify = write;
      }
      expect(written).toBeLessThanOrEqual(1);
   });

   it("follows a rename of a stored query-shaped source's output", async () => {
      const prepared = (await model
         .loadQuery("run: qs -> { select: c }")
         .getPreparedQuery()) as unknown as {
         _modelDef: { contents: Record<string, { sourceID?: string }> };
      };
      const id = prepared._modelDef.contents.qs.sourceID!;
      const r = await reads("run: qs_r -> { group_by: kind }", {
         stored: [id],
      });
      expect(r.ordered.unresolved).toBe(false);
      expect(paths(r.ordered)).toEqual(["kind"]);
      const live = await reads("run: qs_r -> { group_by: kind }");
      expect(live.ordered.unresolved).toBe(false);
      expect(live.ordered.entryPathsComplete).toBe(false);
   });

   it("reads undefined from a compile it cannot read", async () => {
      expect(
         await resultReadsOfQuery(
            {
               getPreparedQuery: async () => {
                  throw new Error("no compile");
               },
            } as never,
            new Set(),
            { fromStage: 0 },
         ),
      ).toBeUndefined();
   });
});

describe("postgresJudged", () => {
   it("judges C, POSIX and the builtin provider binary", () => {
      expect(postgresJudged({ name: "C", det: true, prov: "c", cc: "C" })).toBe(
         "binary",
      );
      for (const name of ["pg_c_utf8", "ucs_basic", "pg_unicode_fast"]) {
         expect(postgresJudged({ name, det: true, prov: "b", cc: "C" })).toBe(
            "binary",
         );
      }
      expect(postgresJudged({ name: "default", dbp: "b", dbc: "C" })).toBe(
         "binary",
      );
      for (const cc of ["C.UTF-8", "C.utf8", "C.UTF8"]) {
         expect(postgresJudged({ name: cc, det: true, prov: "c", cc })).toBe(
            "binary",
         );
         expect(postgresJudged({ name: "default", dbp: "c", dbc: cc })).toBe(
            "binary",
         );
      }
      for (const cc of ["C.UTF-16", "c.utf8"]) {
         expect(postgresJudged({ name: "x", det: true, prov: "c", cc })).toBe(
            "deterministic",
         );
      }
   });

   it("judges libc and ICU locales deterministic, a nondeterministic one unknown", () => {
      expect(
         postgresJudged({
            name: "en_US",
            det: true,
            prov: "c",
            cc: "en_US.utf8",
         }),
      ).toBe("deterministic");
      expect(
         postgresJudged({ name: "und-x-icu", det: true, prov: "i", cc: "und" }),
      ).toBe("deterministic");
      expect(
         postgresJudged({ name: "default", dbp: "c", dbc: "en_US.utf8" }),
      ).toBe("deterministic");
      expect(postgresJudged({ name: "default", dbp: "i", dbc: "C" })).toBe(
         "deterministic",
      );
      expect(
         postgresJudged({ name: "ci", det: false, prov: "i", cc: "und" }),
      ).toBe("unknown");
      expect(postgresJudged(undefined)).toBe("unknown");
   });
});

/**
 * A column a result reads through a query-shaped base's own pipeline has no
 * path from the entry point: it is listed in `elsewhereColumns`, with the
 * stored upstream it resolves to and whether every read of it is a plain
 * read of its owner's column, which admission's stored side judges by that
 * upstream's contract (`admission_lookup.ts`).
 */
describe("resultReadsOfQuery: a column read through a query-shaped base", () => {
   const UP_MODEL = `
source: up is duckdb.sql("SELECT 1 AS id, 'books' AS region") extend {
  primary_key: id
}
source: ids is duckdb.sql("SELECT 1 AS id")
source: base is up -> { group_by: region, id }
source: base_upper is up -> { group_by: region_u is upper(region), id }
source: base_join is ids extend { join_one: u is up on u.id = id } -> {
  group_by: u.region, id
}
`;
   let upModel: ModelMaterializer;
   let upID: string;

   beforeAll(async () => {
      const runtime = new Runtime({
         urlReader: new InMemoryURLReader(new Map()),
         connections: new FixedConnectionMap(
            new Map([["duckdb", conn]]),
            "duckdb",
         ),
      });
      upModel = runtime.loadModel(UP_MODEL);
      const contents = (
         (await upModel.getModel())._modelDef as {
            contents: Record<string, { sourceID?: string }>;
         }
      ).contents;
      upID = contents.up.sourceID!;
   });

   const elsewhere = async (query: string, upstreams?: string[]) => {
      const r = await resultReadsOfQuery(
         upModel.loadQuery(query),
         new Set(["a_rollup@m"]),
         {
            fromStage: 0,
            ...(upstreams ? { upstreams: new Set(upstreams) } : {}),
         },
      );
      expect(r).toBeDefined();
      expect(r!.grouped.entryPathsComplete).toBe(false);
      return r!.grouped.elsewhereColumns;
   };

   it("lists a plain read of the base's column, resolved to an upstream the answer's tables were built over", async () => {
      expect(
         await elsewhere("run: base -> { group_by: region }", [upID]),
      ).toEqual([
         { names: ["region"], held: ["region"], upstream: upID, plain: true },
      ]);
   });

   it("resolves no upstream the answer's tables were not built over", async () => {
      const [c] = (await elsewhere("run: base -> { group_by: region }")) ?? [];
      expect(c?.upstream).toBeUndefined();
      expect(c?.plain).toBe(true);
   });

   it("is not plain when an expression computes it or a join reaches it", async () => {
      for (const query of [
         "run: base_upper -> { group_by: region_u }",
         "run: base_join -> { group_by: region }",
      ]) {
         const listed = (await elsewhere(query, [upID])) ?? [];
         expect(listed.length).toBeGreaterThan(0);
         expect(listed.every((c) => c.plain === undefined)).toBe(true);
      }
   });
});
