// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which conditions of a query read a number that the record of an inlined join does not
 * give exactly, by the types that the table's contract records: on each dialect, with no
 * database of it. Postgres's answers are in stored_join_numbers.component.spec.ts.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { InMemoryURLReader, type ModelDef, Runtime } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { modelDefOf } from "../../model/ir/compiled_model";
import type { ColumnContract } from "../domain/column_contract";
import { inexactMembersRead } from "./inexact_members";

const MODEL = `##! experimental { givens access_modifiers }
given: MINE :: number
source: region is duckdb.sql("SELECT 1 AS rk, 1 AS big") extend {
  primary_key: rk
  dimension: seen is pick 1 when big = $MINE else 0
  measure: one is count() { where: big = 1 }
}
source: acc is duckdb.sql("SELECT 1 AS k, 1 AS rk, 1 AS big, 1 AS small, 'x' AS name") extend {
  primary_key: k
  join_one: region with rk
  dimension: less is big - 1
}
source: s is duckdb.sql("SELECT 1 AS id, 1 AS k") extend {
  join_one: acc with k
  join_one: other is acc with k
  dimension: own is acc.big
}
#(access_filter) acc.big = $MINE
source: ruled is s extend {}
#(access_filter) own = $MINE
source: ruled_on_own is s extend {}
source: extended is s extend { where: acc.big = $MINE }
source: redefined is s include { *; except: own } extend { dimension: own is acc.big }
source: joined is s extend {
  join_one: g is duckdb.sql("SELECT 1 AS tid, 'x' AS who") on g.tid = acc.big
}
source: above is duckdb.sql("SELECT 1 AS id") extend { join_one: s on s.id = id }
source: flagged is s extend { dimension: flag is acc.big = $MINE }
source: u is duckdb.sql("SELECT 1 AS id, true AS flag, 1 AS name") extend {}
source: both is flagged extend { join_one: u on u.id = id where: flag }
source: renamed is s -> { select: id is acc.big }
source: embeds is duckdb.sql("""SELECT big FROM (%{ s -> { select: acc.big } }) q""")
source: embeds_filter is duckdb.sql("""SELECT id FROM (%{ s -> { where: acc.big = 1; select: id } }) q""")
source: embeds_twice is duckdb.sql("""SELECT id FROM (%{ embeds_filter -> { select: id } }) q""")
source: embeds_small is duckdb.sql("""SELECT id FROM (%{ s -> { select: id, acc.small } }) q""")
`;

const NOTHING = {
   gate: false,
   scope: false,
   query: false,
   output: false,
   redeclared: false,
};

describe("the conditions that read an inexact number of a record", () => {
   const connection = new DuckDBConnection("duckdb", ":memory:");
   afterAll(() => connection.close());

   async function read(
      query: string,
      dialect = "snowflake",
      bigType = "NUMBER(38,0)",
      {
         rerooted = ["s"],
         left = "",
         hasContract = true,
         unseen = [] as string[],
         siblingModelDef = (_url: string): unknown => undefined,
      } = {},
   ) {
      const url = new URL(testFileURL("m.malloy"));
      const runtime = new Runtime({
         urlReader: new InMemoryURLReader(new Map([[url.href, MODEL]])),
         connection,
      });
      const model = runtime.loadModel(url);
      const { contents } = modelDefOf(await model.getModel()) as ModelDef;
      const column = (name: string, nativeType: string) => ({
         name,
         nativeType,
         gateExact: true,
      });
      const idOf = (name: string) =>
         (contents[name] as { sourceID?: string }).sourceID!;
      const columns = [
         column("id", "NUMBER(9,0)"),
         column("own", bigType),
         column("acc__big", bigType),
         column("acc__region__big", bigType),
         column("acc__k", "NUMBER(9,0)"),
         column("acc__rk", "NUMBER(9,0)"),
         column("acc__region__rk", "NUMBER(9,0)"),
         column("acc__small", "NUMBER(9,0)"),
         column("acc__name", "TEXT"),
      ].filter(({ name }) => name !== left);
      const contractOf = (of: unknown[]) =>
         ({ dialect, columns: of }) as unknown as ColumnContract;
      const other = ["id", "flag", "name"].map((name) => column(name, "TEXT"));
      return inexactMembersRead(
         model.loadQuery(query),
         {},
         [
            {
               virtualHandle: "t",
               sourceIDs: [...rerooted.map(idOf), ...unseen],
            },
            { virtualHandle: "u", sourceIDs: [idOf("u")] },
         ] as never,
         new Map([
            ...(hasContract ? [["t", contractOf(columns)] as const] : []),
            ["u", contractOf(other)],
         ]),
         siblingModelDef,
      );
   }

   const cases: Record<string, [string, Partial<typeof NOTHING>]> = {
      "a filter": [
         "run: s -> { where: acc.big = 1; select: id }",
         { query: true },
      ],
      "a filter on a small number": [
         "run: s -> { where: acc.small = 1; select: id }",
         {},
      ],
      "a filter on a string": [
         "run: s -> { where: acc.name = 'x'; select: id }",
         {},
      ],
      "a filter on a field computed from it": [
         "run: s -> { where: acc.less = 1; select: id }",
         { query: true },
      ],
      "a filter on the source's own column of it": [
         "run: s -> { where: own = 1; select: id }",
         {},
      ],
      "a filter on a redefined field": [
         "run: redefined -> { where: own = 1; select: id }",
         { query: true },
      ],
      "a having": [
         "run: s -> { group_by: id; aggregate: m is max(acc.big); having: m = 1 }",
         { query: true },
      ],
      "a second stage's filter": [
         "run: s -> { select: t is acc.big } -> { where: t = 1; select: t }",
         { query: true },
      ],
      "a mask by a given": [
         "run: s -> { select: x is pick 1 when acc.big = $MINE else 0 }",
         { query: true },
      ],
      "a mask of a nested join, after the same one of a live join": [
         "run: s -> { select: a is other.region.seen, b is acc.region.seen }",
         { query: true },
      ],
      "a measure's filter there": [
         "run: s -> { aggregate: a is other.region.one, b is acc.region.one }",
         { query: true },
      ],
      "the live join's alone": [
         "run: s -> { select: a is other.region.seen }",
         {},
      ],
      "an output that no condition reads": [
         "run: s -> { select: acc.big }",
         {},
      ],
      "a rule": ["run: ruled -> { select: id }", { gate: true }],
      "a rule on the source's own column": [
         "run: ruled_on_own -> { select: id }",
         {},
      ],
      "a source's where:": [
         "run: extended -> { select: id }",
         { scope: true, query: true },
      ],
      "a live join's key": [
         "run: joined -> { where: g.who = 'x'; select: id }",
         { query: true },
      ],
      "a field that another stored source has a column of the name of": [
         "run: both -> { select: id, f is u.flag }",
         { scope: true, query: true },
      ],
      "a query source's output, named as a stored column": [
         "run: renamed -> { where: id = 1; select: id }",
         { query: true },
      ],
      "what a text of SQL embeds": [
         "run: embeds -> { select: big }",
         { scope: true, query: true },
      ],
      "a filter that a text of SQL embeds": [
         "run: embeds_filter -> { select: id }",
         { scope: true, query: true },
      ],
      "a text of SQL that embeds such a text": [
         "run: embeds_twice -> { select: id }",
         { scope: true, query: true },
      ],
      "small numbers that a text of SQL embeds": [
         "run: embeds_small -> { select: id }",
         {},
      ],
      "a filter through a join of the stored source": [
         "run: above -> { where: s.acc.big = 1; select: id }",
         { query: true },
      ],
   };
   for (const [name, [query, expected]] of Object.entries(cases)) {
      it(name, async () => {
         expect(await read(query)).toEqual({ ...NOTHING, ...expected });
      });
   }

   it("asks what an output reads on Postgres alone", async () => {
      const outputs = {
         "run: s -> { select: acc.big }": true,
         "run: s -> { select: acc.less }": true,
         "run: s -> { aggregate: m is acc.big.max() }": true,
         "run: s -> { aggregate: n is count(); nest: z is { group_by: acc.big } }": true,
         "run: s -> { select: acc.small, acc.name, own }": false,
      };
      for (const [query, isRead] of Object.entries(outputs)) {
         const onPostgres = await read(query, "postgres", "bigint");
         expect([query, onPostgres]).toEqual([
            query,
            { ...NOTHING, output: isRead },
         ]);
         expect(await read(query)).toEqual(NOTHING);
      }
   });

   const FILTER = "run: s -> { where: acc.big = 1; select: id }";
   it("goes by the type and the dialect", async () => {
      for (const [dialect, type, isRead] of [
         ["mysql", "decimal(38,0)", true],
         ["postgres", "bigint", true],
         // A domain: Malloy does not know what it is over.
         ["postgres", "app.tenant", true],
         ["snowflake", "NUMBER(15,0)", false],
         ["duckdb", "BIGINT", false],
         ["standardsql", "INT64", false],
      ] as const) {
         const found = await read(FILTER, dialect, type);
         expect([dialect, found?.query ?? false]).toEqual([dialect, isRead]);
      }
   });

   it("does not answer from the table of a source that no model holds", async () => {
      const url = testFileURL("other.malloy");
      const unseen = [`far@${url}`];
      const query = "run: s -> { select: id }";
      const unknown = { ...NOTHING, redeclared: true };
      expect(await read(query, "duckdb", "BIGINT", { unseen })).toEqual(
         unknown,
      );
      const far = {
         type: "table",
         name: "far",
         sourceID: unseen[0],
         fields: [],
      };
      const siblingModelDef = (at: string) =>
         at === url ? { contents: { far } } : undefined;
      expect(
         await read(query, "duckdb", "BIGINT", { unseen, siblingModelDef }),
      ).toBeUndefined();
   });

   it("counts what no contract records as not exact", async () => {
      const small = "run: s -> { where: acc.small = 1; select: id }";
      const type = "NUMBER(9,0)";
      const left = await read(small, "snowflake", type, { left: "acc__small" });
      expect(left).toEqual({ ...NOTHING, query: true });
      expect(await read(small, "snowflake", type)).toBeUndefined();
      const none = await read(small, "duckdb", type, { hasContract: false });
      expect(none).toEqual({
         gate: true,
         scope: true,
         query: true,
         output: true,
         redeclared: false,
      });
   });
});
