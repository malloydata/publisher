// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A database persisted view or named query over a database `#(materialize)`
 * source (or its `#(materialize)` synonym) is compiled a second time over a copy
 * of the model that re-roots that source on its build source, so its build
 * reads the source's table.
 */

import { describe, expect, it } from "bun:test";
import { Manifest } from "@malloydata/malloy";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import {
   buildSQLOf,
   compilerBuildId,
   computeSourceEntityId,
} from "./addressing";

const RAW = `##! experimental { persistence }
source: raw is duckdb.sql("""
  select * from (values ('a', 1.5), ('b', 2.5)) as t(cat, amt)
""")
`;

const packages = planPackages();

describe("a persisted view or query compiled over its upstream's table", () => {
   // `a` is query-shaped: its stored copy renames its build source
   // (`source: a is a__mat`), which Malloy names in the build source's
   // place. `#(materialize)` on it is `#(materialize)`'s synonym, and the two
   // spellings plan alike.
   for (const spelling of ["#(materialize)", "#(materialize)"]) {
      it(`re-roots a query-shaped ${spelling} source for a view and a query over it`, async () => {
         const { c } = await packages.plan({
            "m.malloy": `${RAW}
${spelling} name="os_a"
source: a is raw -> { select: cat, amt }

source: s is a extend {
  #(materialize) name="os_v"
  view: by_cat is { group_by: cat; aggregate: total is amt.sum() }
}

#(materialize) name="os_q"
query: q is a -> { group_by: cat; aggregate: total is amt.sum() }
`,
         });
         const a = Object.values(c.tables).find((t) => t.source.name === "a")!;
         const aAddress = computeSourceEntityId(a.source, c.connectionDigests);
         const manifest = new Manifest();
         manifest.update(aAddress, { tableName: "os_a_table" });
         manifest.update(compilerBuildId(a.source), {
            tableName: "os_a_table",
         });
         for (const name of ["s__by_cat__view", "q__query"]) {
            const table = Object.values(c.tables).find(
               (t) => t.source.name === name,
            )!;
            expect(table.kind).toBe("view");
            const variant = (
               table as {
                  overStoredBase?: {
                     source: Parameters<typeof buildSQLOf>[0];
                     baseBuildSource?: unknown;
                     upstreamSourceIDs: string[];
                  };
               }
            ).overStoredBase!;
            expect(variant.baseBuildSource).toBeDefined();
            expect(variant.upstreamSourceIDs).toEqual([a.source.sourceID]);
            // The variant reads a's stored table; the planned source, built
            // from its definition, never does.
            expect(
               buildSQLOf(variant.source, manifest.buildManifest),
            ).toContain("os_a_table");
            expect(
               buildSQLOf(table.source, manifest.buildManifest, table.target),
            ).not.toContain("os_a_table");
         }
      });
   }

   it("re-roots a database #(materialize) source, and refuses one read in another zone", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${RAW}
#(materialize)
source: a is raw extend { dimension: cat2 is cat }

source: s is a extend {
  #(materialize) name="os_v"
  view: by_cat is { group_by: cat; aggregate: total is amt.sum() }
}

source: z is a extend {
  timezone: 'America/New_York'
  #(materialize) name="os_z"
  view: by_cat is { group_by: cat; aggregate: total is amt.sum() }
}
`,
      });
      const tableOf = (name: string) =>
         Object.values(c.tables).find((t) => t.source.name === name) as
            | {
                 overStoredBase?: {
                    baseBuildSource?: unknown;
                    rerootedSourceID?: string;
                 };
              }
            | undefined;
      const a = Object.values(c.tables).find((t) => t.source.name === "a")!;
      const s = tableOf("s__by_cat__view")!.overStoredBase!;
      expect(s.baseBuildSource).toBeDefined();
      expect(s.rerootedSourceID).toBe(a.source.sourceID);
      // Another zone would truncate the stored values again: refused at
      // plan, never built from its definition.
      expect(tableOf("z__by_cat__view")).toBeUndefined();
      expect(
         (c.annotationFindings ?? []).some(
            (f: { refused?: { reason?: string }; message: string }) =>
               f.refused?.reason === "upstream_table_unusable" &&
               /another time zone/.test(f.message),
         ),
      ).toBe(true);
   });

   it("re-roots a #(materialize) pair table (an inlined join_many) with its join put back, and records the leaf key it relies on", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${RAW}
source: picks is duckdb.sql("""select 'a' as cat, 1 as pick_id, 2.0 as w""") extend {
  primary_key: pick_id
}

#(materialize) inline=["p"]
source: a is raw extend {
  primary_key: cat
  join_many: p is picks on p.cat = cat
}

source: s is a extend {
  #(materialize) name="os_v"
  view: by_cat is {
    group_by: cat
    aggregate: total is amt.sum(), picks is p.count(), w is p.w.sum()
  }
}
`,
      });
      const a = Object.values(c.tables).find((t) => t.source.name === "a")!;
      expect(a.kind).toBe("pair");
      const view = Object.values(c.tables).find(
         (t) => t.source.name === "s__by_cat__view",
      ) as
         | {
              overStoredBase?: {
                 source: Parameters<typeof buildSQLOf>[0];
                 rerootedSourceID?: string;
                 pairLeafKeys?: string[];
              };
           }
         | undefined;
      // Decided and recorded at plan time: over the pair table, never
      // recomputed from raw.
      const variant = view!.overStoredBase!;
      expect(variant.rerootedSourceID).toBe(a.source.sourceID);
      expect(variant.pairLeafKeys).toEqual(["leaf:p.pick_id"]);
      const aAddress = computeSourceEntityId(a.source, c.connectionDigests);
      const manifest = new Manifest();
      manifest.update(aAddress, { tableName: "os_pair_table" });
      manifest.update(compilerBuildId(a.source), {
         tableName: "os_pair_table",
      });
      const sql = buildSQLOf(variant.source, manifest.buildManifest);
      // The parent rows and the join both read the one stored table.
      expect(sql.match(/os_pair_table/g)?.length).toBe(2);
      expect(sql).toContain("__parent_row");
      // Neither raw source is read.
      expect(sql).not.toMatch(/values|as pick_id/i);
   });

   it("leaves a rollup over a pair table on its definition: only views and queries put the join back", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${RAW}
source: picks is duckdb.sql("""select 'a' as cat, 1 as pick_id""") extend {
  primary_key: pick_id
}

#(materialize) inline=["p"]
source: a is raw extend {
  primary_key: cat
  join_many: p is picks on p.cat = cat
}

source: rolled is a extend {
  #(rollup) grain=["cat"]
  measure: total is amt.sum()
}
`,
      });
      const rollup = Object.values(c.tables).find(
         (t) => t.kind === "rollup",
      ) as { overStoredBase?: unknown } | undefined;
      if (rollup) expect(rollup.overStoredBase).toBeUndefined();
   });

   it("decides each query alone: one refused does not stop another reading the table", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${RAW}
#(materialize)
source: a is raw extend { dimension: cat2 is cat }

source: s is a extend {
  view: by_cat is { group_by: cat; aggregate: total is amt.sum() }
}

#(materialize) name="os_q1"
query: q1 is s -> by_cat

#(materialize) name="os_q2"
query: q2 is s -> { timezone: 'America/New_York'; group_by: cat; aggregate: total is amt.sum() }
`,
      });
      const over = (name: string) =>
         (
            Object.values(c.tables).find((t) => t.source.name === name) as
               | { overStoredBase?: unknown }
               | undefined
         )?.overStoredBase;
      expect(over("q1__query")).toBeDefined();
      // Another zone: refused alone at plan, never built from its definition.
      expect(
         Object.values(c.tables).some((t) => t.source.name === "q2__query"),
      ).toBe(false);
      expect(
         (c.annotationFindings ?? []).some(
            (f: { refused?: { reason?: string }; message: string }) =>
               f.refused?.reason === "upstream_table_unusable" &&
               /another time zone/.test(f.message),
         ),
      ).toBe(true);
   });

   it("decides each view alone: two views on the same source each read the table", async () => {
      packages.settings({});
      const { c } = await packages.plan({
         "m.malloy": `${RAW}
#(materialize)
source: a is raw extend { dimension: cat2 is cat }

source: s is a extend {
  #(materialize) name="os_first"
  view: a_first is { group_by: cat; aggregate: total is amt.sum() }
  #(materialize) name="os_db"
  view: b_second is { group_by: cat; aggregate: n is count() }
}
`,
      });
      for (const name of ["s__a_first__view", "s__b_second__view"]) {
         const db = Object.values(c.tables).find(
            (t) => t.source.name === name,
         ) as { overStoredBase?: unknown } | undefined;
         expect(db?.overStoredBase).toBeDefined();
      }
      expect(
         (c.annotationFindings ?? []).filter(
            (f) => f.refused?.reason === "generated_build_failed",
         ),
      ).toEqual([]);
   });
});

describe("persisted results grouped by the stored bases they read", () => {
   // `a__b` is one stored base; `a` joined to `b` is two. Joined by name,
   // their keys were both `a__b`, and the second group compiled over the
   // first one's copy.
   it("keeps a view over `a__b` apart from one over `a` joined to `b`", async () => {
      const { c } = await packages.plan({
         "m.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS k, 2 AS v")
#(materialize) name="gk_a"
source: a is raw -> { select: k, v }
#(materialize) name="gk_b"
source: b is raw -> { select: k, w is v + 1 } extend { primary_key: k }
#(materialize) name="gk_ab"
source: a__b is raw -> { select: k, v }
source: j is a extend {
  join_one: b with k
  #(materialize) name="gk_v1"
  view: v1 is { group_by: k; aggregate: t is b.w.sum() }
}
source: s is a__b extend {
  #(materialize) name="gk_v2"
  view: v2 is { group_by: k; aggregate: t is v.sum() }
}
`,
      });
      const upstreams = (name: string) =>
         (
            Object.values(c.tables).find((t) => t.source.name === name) as
               | { overStoredBase?: { upstreamSourceIDs?: string[] } }
               | undefined
         )?.overStoredBase?.upstreamSourceIDs?.map((id) => id.split("@")[0]);
      // Both views keep their own stored inputs: a and b joined, a__b alone.
      expect(upstreams("j__v1__view")).toEqual(["a", "b"]);
      expect(upstreams("s__v2__view")).toEqual(["a__b"]);
   });
});

describe("a downstream over a join of two stored sources of one build", () => {
   // `a` and `b` are built by the same SQL, so they share the key Malloy
   // reads a table by (and, at their default names, their address). The
   // proof wrote both into one manifest under that key, the second
   // overwrote the first, and it refused each downstream as
   // `generated_build_failed`, "a Publisher bug worth reporting". At one
   // address they are one table, which each downstream reads. Placed apart
   // by `name=`, a build could read only one of the two tables in both
   // places: each downstream is refused, naming them.
   for (const [label, keys, apart] of [
      ["at one address", { a: "", b: "" }, false],
      ["placed apart by name=", { a: ` name="sb_a"`, b: ` name="sb_b"` }, true],
   ] as const) {
      it(`${apart ? "refuses" : "builds"} a view, a query and a rollup over both tables, ${label}`, async () => {
         const { c } = await packages.plan({
            "m.malloy": `${RAW}
#(materialize)${keys.a}
source: a is raw -> { select: cat, amt }
#(materialize)${keys.b}
source: b is raw -> { select: cat, amt }

source: j is a extend {
  join_one: b on b.cat = cat
  #(materialize)
  view: by_cat is { group_by: cat; aggregate: t is amt.sum(), t2 is b.amt.sum() }
}

#(materialize)
query: q is j -> { group_by: cat; aggregate: t is amt.sum(), t2 is b.amt.sum() }

source: r is a extend {
  join_one: b on b.cat = cat
  #(rollup) grain=["cat"]
  measure: t2 is b.amt.sum()
}

#(materialize)
source: jm is a extend { join_one: b on b.cat = cat }
`,
         });
         const name = (id: string) =>
            c.tables[id]?.source.name ?? id.split("@")[0];
         const over = (pattern: RegExp) =>
            (
               Object.values(c.tables).find((t) =>
                  pattern.test(t.source.name),
               ) as
                  | { overStoredBase?: { upstreamSourceIDs?: string[] } }
                  | undefined
            )?.overStoredBase;
         for (const pattern of [
            /^j__by_cat__view$/,
            /^q__query$/,
            /^r__rollup__/,
         ]) {
            expect([
               String(pattern),
               (over(pattern)?.upstreamSourceIDs ?? []).map(name).sort(),
            ]).toEqual([String(pattern), apart ? [] : ["a", "b"]]);
         }
         // A #(materialize) source over the join at one address reads the
         // one table. Placed apart, its build reads one table in both places
         // too: a known gap, not pinned here (sameBuildStoredApart refuses
         // only views, queries and rollups).
         if (!apart) {
            expect(
               Object.values(c.tables).some((t) => t.source.name === "jm"),
            ).toBe(true);
         }
         expect(
            (c.annotationFindings ?? [])
               // The fixture's bare `#(materialize)` lines are deprecated; that is not what this pins.
               .filter((f) => f.code !== "deprecated-persist")
               .map((f) => ({
                  subject: (f.subject ?? "").replace(/__[0-9a-f]{8}$/, ""),
                  reason: f.refused?.reason,
                  names: /'a', 'b', built by the same SQL but stored as separate tables/.test(
                     f.message,
                  ),
               })),
         ).toEqual(
            apart
               ? [
                    {
                       subject: "j -> by_cat",
                       reason: "upstream_table_unusable",
                       names: true,
                    },
                    {
                       subject: "q",
                       reason: "upstream_table_unusable",
                       names: true,
                    },
                    {
                       subject: "r__rollup__cat",
                       reason: "upstream_table_unusable",
                       names: true,
                    },
                 ]
               : [],
         );
      });
   }
});

describe("a persisted view over two stored sources that share one table", () => {
   // `a` and `b` have one build SQL and no `name=`: one physical table.
   it("is proven over that table once, never refused", async () => {
      const { c } = await packages.plan({
         "m.malloy": `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS k, 2 AS v")
#(materialize)
source: a is raw -> { select: k, v }
#(materialize)
source: b is raw -> { select: k, v } extend { primary_key: k }
source: j is a extend {
  join_one: b with k
  #(materialize) name="sh_v1"
  view: v1 is { group_by: k; aggregate: t is b.v.sum() }
}
`,
      });
      const v1 = Object.values(c.tables).find(
         (t) => t.source.name === "j__v1__view",
      ) as { overStoredBase?: { upstreamSourceIDs?: string[] } } | undefined;
      expect(
         v1?.overStoredBase?.upstreamSourceIDs?.map((id) => id.split("@")[0]),
      ).toEqual(["a", "b"]);
   });
});
