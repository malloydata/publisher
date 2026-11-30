// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `chainBuildStringReads` over a DuckDB source, judged against the stored
 * upstreams' contracts (`stringReadsRefusal`): a chained `storage=` build
 * computed over its stored upstream compares strings byte-exact, so it may
 * stack only where each string it groups, compares or orders is recorded as
 * compared there as live compares it. The upstream over a `NOCASE` column
 * records it `none`; a build that compares no string, or one over a
 * byte-exact column (`exact`), may stack. The Postgres cases run end to end
 * in tests/component/r4/stacked_storage_collation.component.spec.ts.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import type { ColumnContract } from "../domain/column_contract";
import { stringReadsRefusal } from "../domain/string_reads";
import {
   chainBuildStringReads,
   INLINE_RAW_SQL,
   SQL_SOURCE,
   inlineUnstoredJoin,
   UNNAMED_BASE,
} from "./chain_string_reads";

/** An upstream's contract, `v` compared as `compare`. */
const contract = (compare: "exact" | "equality" | "none"): ColumnContract => ({
   v: 1,
   dialect: "duckdb",
   columns: [
      {
         name: "id",
         nativeType: "BIGINT",
         collation: null,
         compare: "exact",
         gateExact: true,
      },
      {
         name: "v",
         nativeType: "VARCHAR",
         collation: "binary",
         compare,
         gateExact: true,
      },
   ],
});

const rows = (collate: string) => `duckdb.sql("""
  SELECT CAST(id AS BIGINT) AS id, v${collate} AS v
  FROM (VALUES (1, 'apple'), (2, 'Apple'), (3, 'banana')) AS t(id, v)
""")`;

/** `v` nested in 40 `concat`s: deeper than the traceability check reads. */
const DEEP = Array.from({ length: 40 }).reduce<string>(
   (e) => `concat(${e}, '')`,
   "v",
);

const MODEL = `##! experimental.sql_functions
source: nocase is ${rows(" COLLATE NOCASE")} -> { select: id, v }
source: nocase_group is nocase -> { group_by: v; aggregate: n is count() }
source: nocase_where is nocase -> { where: v = 'apple'; select: id }
source: nocase_mf is nocase -> { aggregate: n is count() { where: v = 'apple' } }
source: nocase_only is nocase extend { where: v = 'apple' }
source: nocase_base_where is nocase_only -> { aggregate: n is count() }
source: nocase_number is nocase -> { group_by: odd is id % 2; aggregate: n is count() }
source: bytes is ${rows("")} -> { select: id, v } extend {
  measure: lo is min(v)
}
source: bytes_group is bytes -> { group_by: v; aggregate: n is count() }
source: bytes_inline is bytes extend { dimension: w is v } -> { group_by: w }
source: bytes_named_base is bytes extend { dimension: w is v }
source: bytes_over_named is bytes_named_base -> { group_by: w }

// Inline extends of a stored base, each beside its named-base twin.
source: nocase_lower_base is nocase extend { dimension: w is lower(v) }
source: nocase_lower_named is nocase_lower_base -> { group_by: w }
source: nocase_lower_inline is nocase extend { dimension: w is lower(v) } -> { group_by: w }
source: bytes_top_base is bytes extend { dimension: w is upper(v) }
source: bytes_top_named is bytes_top_base -> {
  group_by: w; aggregate: n is count(); order_by: w; limit: 1
}
source: bytes_top_inline is bytes extend { dimension: w is upper(v) } -> {
  group_by: w; aggregate: n is count(); order_by: w; limit: 1
}
source: nocase_mf_inline is nocase extend {
  measure: apples is count() { where: v = 'apple' }
} -> { aggregate: apples }
source: bytes_mf_inline is bytes extend {
  measure: apples is count() { where: v = 'apple' }
} -> { aggregate: apples }
source: nocase_where_inline is nocase extend { where: v = 'apple' } -> {
  aggregate: n is count()
}
source: nocase_number_inline is nocase extend { dimension: odd is id % 2 } -> {
  group_by: odd; aggregate: n is count()
}

// Inline extends whose reads cannot be traced: refused as an unnamed base.
source: unstored is duckdb.sql("SELECT CAST(1 AS BIGINT) AS id, 'x' AS tag")
source: sql_inline is bytes extend { dimension: w is sql_string("lower(\${v})") } -> { group_by: w }
source: raw_fn_inline is bytes extend { dimension: w is lower!string(v) } -> { group_by: w }
source: sql_where_inline is bytes extend { where: sql_boolean("\${v} = 'apple'") } -> {
  aggregate: n is count()
}
source: join_inline is bytes extend { join_one: u is unstored on id = u.id } -> {
  group_by: t is u.tag
}
source: deep_inline is bytes extend { dimension: w is ${DEEP} } -> { group_by: w }
source: join_elsewhere_inline is bytes extend { join_one: o is nocase on id = o.id } -> {
  group_by: t is o.v
}
source: joined_sql_inline is bytes extend {
  join_one: t is bytes extend { dimension: q is sql_string("v") } on id = t.id
} -> { group_by: q is t.q }
source: bytes_raw_base is bytes extend { dimension: q is sql_string("v") }
source: raw_named is bytes_raw_base -> { group_by: q }
source: unnamed_inline is (bytes -> { select: id, v }) extend { dimension: w is v } -> {
  group_by: w
}
source: sql_over_stored is duckdb.sql("""SELECT v, count(*) AS n FROM %{ bytes } GROUP BY v""")
`;

describe("chainBuildStringReads over a DuckDB source", () => {
   const connection = new DuckDBConnection("duckdb");
   const runtime = new SingleConnectionRuntime({ connection } as never);
   const model = runtime.loadModel(MODEL);
   const load = (query: string) => model.loadQuery(query);
   /** The upstreams stored, by sourceID, as a run names them. */
   let stored: Set<string> | undefined;
   const storedIDs = async () => {
      if (stored) return stored;
      const m = await model.getModel();
      const contents = (
         m as unknown as {
            _modelDef: { contents: Record<string, { sourceID?: string }> };
         }
      )._modelDef.contents;
      stored = new Set(["nocase", "bytes"].map((n) => contents[n].sourceID!));
      return stored;
   };
   /** Each stored upstream's contract, by its sourceID. */
   const contracts = async (
      nocase: ColumnContract | undefined,
      bytes: ColumnContract | undefined,
   ) => {
      const [n, b] = [...(await storedIDs())];
      return new Map([
         [n, nocase],
         [b, bytes],
      ]);
   };
   const refusal = async (
      downstream: string,
      rollup?: { baseName: string; grain: string[]; measures: string[] },
   ) => {
      const stored = [...(await storedIDs())];
      const reads = await chainBuildStringReads(
         load,
         rollup ? { rollup, stored } : { downstream, stored },
      );
      // The upstream over a NOCASE column records it compared unlike live.
      return stringReadsRefusal(
         reads,
         await contracts(contract("none"), contract("exact")),
      );
   };

   afterAll(async () => {
      await connection.close();
   });

   it("refuses a build that groups or compares a NOCASE string", async () => {
      expect(await refusal("nocase_group")).toBeString();
      expect(await refusal("nocase_where")).toBeString();
      // A filtered measure's filter, and its base's own `where:`.
      expect(await refusal("nocase_mf")).toBeString();
      expect(await refusal("nocase_base_where")).toBeString();
   });

   it("stacks a build over a NOCASE source that compares no string", async () => {
      expect(await refusal("nocase_number")).toBeUndefined();
   });

   it("stacks a build that groups a byte-exact string", async () => {
      expect(await refusal("bytes_group")).toBeUndefined();
   });

   it("judges a rollup by its grain and its measures", async () => {
      expect(
         await refusal("nocase_rollup", {
            baseName: "nocase",
            grain: ["v"],
            measures: [],
         }),
      ).toBeString();
      expect(
         await refusal("bytes_rollup", {
            baseName: "bytes",
            grain: ["v"],
            measures: ["lo"],
         }),
      ).toBeUndefined();
   });

   /** The strings `downstream`'s build compares, as recorded at plan. */
   const readsOf = async (downstream: string) =>
      chainBuildStringReads(load, {
         downstream,
         stored: [...(await storedIDs())],
      });

   it("follows a field an inline extend declares to its base's column, as a named base", async () => {
      expect(await refusal("bytes_inline")).toBeUndefined();
      expect(await readsOf("bytes_inline")).toEqual(
         await readsOf("bytes_over_named"),
      );
      const reads = await readsOf("bytes_inline");
      expect("reads" in reads && reads.reads.map((r) => r.names)).toEqual([
         ["v", "w"],
      ]);
   });

   it("judges a read through an inline extend as through a named base", async () => {
      // `lower(v)` of a NOCASE column: refused, for the same reason.
      const why = await refusal("nocase_lower_inline");
      expect(why).toContain("groups or compares 'w'");
      expect(why).toBe(await refusal("nocase_lower_named"));
      expect(await readsOf("nocase_lower_inline")).toEqual(
         await readsOf("nocase_lower_named"),
      );
      // An ordering through it needs the column compared `exact`.
      expect(await readsOf("bytes_top_inline")).toEqual(
         await readsOf("bytes_top_named"),
      );
      const reads = await readsOf("bytes_top_inline");
      expect(
         "reads" in reads && reads.reads.some((r) => r.need === "exact"),
      ).toBe(true);
      expect(await refusal("bytes_top_inline")).toBeUndefined();
   });

   it("judges what an inline extend's filters compare", async () => {
      // A filtered measure it declares, and its own `where:`.
      expect(await refusal("nocase_mf_inline")).toBeString();
      expect(await refusal("nocase_where_inline")).toBeString();
      expect(await refusal("bytes_mf_inline")).toBeUndefined();
      // A build that compares no string stacks over the NOCASE base.
      expect(await refusal("nocase_number_inline")).toBeUndefined();
   });

   it("refuses an inline extend that declares raw SQL, saying no build carries it", async () => {
      for (const downstream of [
         // Author SQL, and a function Malloy does not define.
         "sql_inline",
         "raw_fn_inline",
         "sql_where_inline",
         // Raw SQL in the source a declared join joins.
         "joined_sql_inline",
      ]) {
         expect([downstream, await readsOf(downstream)]).toEqual([
            downstream,
            { refused: INLINE_RAW_SQL },
         ]);
      }
      expect(INLINE_RAW_SQL).toContain("write it in Malloy instead");
      expect(INLINE_RAW_SQL).not.toContain("by name");
   });

   it("refuses a string read through an inline extend's join to an unstored source, saying to join one stored in its destination", async () => {
      expect(await readsOf("join_inline")).toEqual({
         refused: inlineUnstoredJoin("t"),
      });
      expect(inlineUnstoredJoin("t")).toContain(
         "it reads 't' through a join its inline `extend` declares to a source not stored in this downstream's destination",
      );
      expect(inlineUnstoredJoin("t")).toContain(
         "join a source stored in the same destination instead",
      );
   });

   it("refuses a string read through a join to a source stored in another destination the same way", async () => {
      // `nocase` is stored, but not in this build's destination: the plan
      // hands only the upstreams stored there.
      const ids = [...(await storedIDs())];
      const [, bytesID] = ids;
      expect(
         await chainBuildStringReads(load, {
            downstream: "join_elsewhere_inline",
            stored: [bytesID],
         }),
      ).toEqual({ refused: inlineUnstoredJoin("t") });
   });

   it("refuses an inline extend too deep to trace as untraced, never as raw SQL", async () => {
      expect(await readsOf("deep_inline")).toEqual({ refused: UNNAMED_BASE });
   });

   it("refuses a .sql() source as one whose strings no walk reads, never asking to name a base", async () => {
      expect(await readsOf("sql_over_stored")).toEqual({
         refused: SQL_SOURCE,
      });
      expect(SQL_SOURCE).not.toContain("by name");
   });

   it("refuses a query over a base with no name of its own, saying to name it", async () => {
      expect(await readsOf("unnamed_inline")).toEqual({
         refused: UNNAMED_BASE,
      });
      expect(UNNAMED_BASE).toContain(
         "declare that base as a source of its own",
      );
   });

   it("refuses raw SQL that interpolates no field, which may name a column in its text", async () => {
      expect(await readsOf("raw_named")).toEqual({
         refused:
            "a string it compares could not be followed to a column of an " +
            "upstream's table, so nothing shows its strings compare in its " +
            "storage= destination as live does; drop storage= here and on " +
            "the upstreams it reads so the chain builds in the warehouse",
      });
   });

   it("refuses a downstream it cannot find", async () => {
      expect(await refusal("no_such_source")).toBeString();
   });

   it("refuses a build whose ordered string is recorded equality only", async () => {
      const stored = [...(await storedIDs())];
      const reads = await chainBuildStringReads(load, {
         rollup: { baseName: "bytes", grain: [], measures: ["lo"] },
         stored,
      });
      expect(
         stringReadsRefusal(
            reads,
            await contracts(contract("none"), contract("equality")),
         ),
      ).toBeString();
      expect(
         stringReadsRefusal(
            reads,
            await contracts(contract("none"), contract("exact")),
         ),
      ).toBeUndefined();
   });

   it("refuses over an upstream with no contract", async () => {
      const stored = [...(await storedIDs())];
      const reads = await chainBuildStringReads(load, {
         downstream: "bytes_group",
         stored,
      });
      expect(
         stringReadsRefusal(
            reads,
            await contracts(contract("none"), undefined),
         ),
      ).toBeString();
   });
});

/**
 * Two upstreams stored in one destination that both hold a `name` column:
 * `a.name` byte-exact (recorded `exact`), `b.name` NOCASE (recorded
 * `none`). A build over `aj is a extend { join_one: b … }` must judge each
 * read against the contract of the upstream whose column it reads, in
 * whatever order the upstreams' contracts arrive: one that groups `b.name`
 * would merge 'X' and 'x' live and split them byte-exact.
 */
describe("chainBuildStringReads over two upstreams sharing a column name", () => {
   const connection = new DuckDBConnection("duckdb");
   const runtime = new SingleConnectionRuntime({ connection } as never);
   const model = runtime.loadModel(`
source: a is duckdb.sql("""
  SELECT CAST(1 AS BIGINT) AS id, 'X' AS name, CAST(1 AS BIGINT) AS bid
""") -> { select: id, name, bid }
source: b is duckdb.sql("""
  SELECT CAST(1 AS BIGINT) AS id, 'X' COLLATE NOCASE AS name
""") -> { select: id, name }
source: aj is a extend { join_one: b on bid = b.id }
source: by_b is aj -> { group_by: bn is b.name; aggregate: n is count() }
source: by_a is aj -> { group_by: an is name; aggregate: n is count() }
source: by_both is aj -> { group_by: name, bn is b.name; aggregate: n is count() }
`);
   const load = (query: string) => model.loadQuery(query);
   const named = (name: string, compare: "exact" | "none"): ColumnContract => ({
      v: 1,
      dialect: "duckdb",
      columns: [
         {
            name: "id",
            nativeType: "BIGINT",
            collation: null,
            compare: "exact",
            gateExact: true,
         },
         {
            name,
            nativeType: "VARCHAR",
            collation: "binary",
            compare,
            gateExact: true,
         },
         ...(compare === "exact"
            ? [
                 {
                    name: "bid",
                    nativeType: "BIGINT",
                    collation: null,
                    compare: "exact" as const,
                    gateExact: true,
                 },
              ]
            : []),
      ],
   });
   const ids = async () => {
      const contents = (
         (await model.getModel()) as unknown as {
            _modelDef: { contents: Record<string, { sourceID?: string }> };
         }
      )._modelDef.contents;
      return { a: contents.a.sourceID!, b: contents.b.sourceID! };
   };
   /** The refusal for `downstream` with the contracts in either order. */
   const refusals = async (downstream: string) => {
      const { a, b } = await ids();
      const reads = await chainBuildStringReads(load, {
         downstream,
         stored: [a, b],
      });
      const ca = named("name", "exact");
      const cb = named("name", "none");
      return [
         stringReadsRefusal(
            reads,
            new Map([
               [a, ca],
               [b, cb],
            ]),
         ),
         stringReadsRefusal(
            reads,
            new Map([
               [b, cb],
               [a, ca],
            ]),
         ),
      ];
   };

   afterAll(async () => {
      await connection.close();
   });

   it("refuses a build that groups the NOCASE upstream's column, whatever the order", async () => {
      for (const why of await refusals("by_b")) {
         expect(why).toContain("'bn'");
      }
      for (const why of await refusals("by_both")) expect(why).toBeString();
   });

   it("stacks a build that groups only the byte-exact upstream's column, whatever the order", async () => {
      expect(await refusals("by_a")).toEqual([undefined, undefined]);
   });

   it("refuses a read followed to no upstream it was told is stored", async () => {
      const { a } = await ids();
      const reads = await chainBuildStringReads(load, {
         downstream: "by_b",
         stored: [a],
      });
      expect(
         stringReadsRefusal(reads, new Map([[a, named("name", "exact")]])),
      ).toContain(
         "from a warehouse table that no upstream stored in its storage= " +
            "destination holds",
      );
   });
});

/**
 * One stored upstream with a NOCASE column `ci` (recorded `none`) beside a
 * byte-exact `cc` (recorded `exact`). A downstream that gives `ci`'s value
 * the name `cc` (a dimension that shadows it, a stage output's name) still
 * reads `ci`, so it is judged by `ci`'s record, never by the other column
 * the table holds under that name.
 */
describe("chainBuildStringReads over a value named like another stored column", () => {
   const connection = new DuckDBConnection("duckdb");
   const runtime = new SingleConnectionRuntime({ connection } as never);
   const model = runtime.loadModel(`
source: two is duckdb.sql("""
  SELECT CAST(id AS BIGINT) AS id, v COLLATE NOCASE AS ci, v AS cc
  FROM (VALUES (1, 'apple'), (2, 'Apple'), (3, 'banana')) AS t(id, v)
""") -> { select: id, ci, cc } extend { dimension: ci_t is trim(ci) }
source: two_shadow is two extend { except: cc; dimension: cc is ci_t }
source: shadow_named is two_shadow -> { group_by: cc; aggregate: n is count() }
source: shadow_inline is two extend { except: cc; dimension: cc is ci_t } -> {
  group_by: cc; aggregate: n is count()
}
source: output_alias is two -> { group_by: cc is ci; aggregate: n is count() }
source: by_cc is two -> { group_by: cc; aggregate: n is count() }
source: cc_renamed is two -> { group_by: ci is cc; aggregate: n is count() }
`);
   const load = (query: string) => model.loadQuery(query);
   const contract: ColumnContract = {
      v: 1,
      dialect: "duckdb",
      columns: [
         {
            name: "id",
            nativeType: "BIGINT",
            collation: null,
            compare: "exact",
            gateExact: true,
         },
         {
            name: "ci",
            nativeType: "VARCHAR",
            collation: "nocase",
            compare: "none",
            gateExact: true,
         },
         {
            name: "cc",
            nativeType: "VARCHAR",
            collation: "binary",
            compare: "exact",
            gateExact: true,
         },
      ],
   };
   const refusal = async (downstream: string) => {
      const contents = (
         (await model.getModel()) as unknown as {
            _modelDef: { contents: Record<string, { sourceID?: string }> };
         }
      )._modelDef.contents;
      const id = contents.two.sourceID!;
      const reads = await chainBuildStringReads(load, {
         downstream,
         stored: [id],
      });
      return stringReadsRefusal(reads, new Map([[id, contract]]));
   };

   afterAll(async () => {
      await connection.close();
   });

   it("judges a value by the column it reads, not one sharing a name it is given downstream", async () => {
      for (const downstream of [
         "shadow_inline",
         "shadow_named",
         "output_alias",
      ]) {
         expect([downstream, await refusal(downstream)]).toEqual([
            downstream,
            expect.stringContaining("compared unlike byte order"),
         ]);
      }
   });

   it("stacks a read of the byte-exact column, whatever it is named downstream", async () => {
      expect(await refusal("by_cc")).toBeUndefined();
      expect(await refusal("cc_renamed")).toBeUndefined();
   });
});
