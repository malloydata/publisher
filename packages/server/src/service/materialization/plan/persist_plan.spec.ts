// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Characterization of the persist leg's planning before any compile
 * (`persist_plan.ts`): which of a file's sources the leg owns and the
 * findings selection alone raises (`selectPersistSources`), the stored
 * upstreams a persist build reads (`nearestPersistUpstreams`, the persist
 * leg's build edges), and the source whose table a chain reads as its own
 * (`persistOwnerAlongChain`). Each case pins what the code does today, so a
 * refactor of the upstream read set shows any change as a failing row.
 */

import type { ModelDef } from "@malloydata/malloy";
import { beforeAll, describe, expect, it } from "bun:test";
import { materializationFixture } from "../../../test_helpers/materialization_fixture";
import { testFileURL, testSourceID } from "../../../test_helpers/test_file_url";
import { tableOwnerOf } from "./declaration";
import {
   nearestPersistUpstreams,
   persistOwnerAlongChain,
   selectPersistSources,
} from "./persist_plan";

const fx = materializationFixture();
const FLAG = "##! experimental { persistence }\n";
const ROOT = testFileURL("pkg/");
const RAW = `source: raw is duckdb.sql("""
  select * from (values ('a', 1.5)) as t(cat, amt)
""")
`;

type Contents = Record<string, Record<string, unknown>>;
const contentsOf = (md: ModelDef) => md.contents as unknown as Contents;
const idOf = (md: ModelDef, name: string) =>
   contentsOf(md)[name].sourceID as string;

/** Which leg owns each source of `md`, as the build plan asks it. */
function ownsIn(
   md: ModelDef,
): (id: string) => "persist" | "materialize" | undefined {
   const contents = contentsOf(md);
   return (id) => {
      for (const def of Object.values(contents)) {
         if (def.sourceID !== id || def.type === "query") continue;
         const owner = tableOwnerOf(def, contents);
         return owner === "persist" || owner === "materialize"
            ? owner
            : undefined;
      }
      return undefined;
   };
}

/** `nearestPersistUpstreams` of `name`, as source names. */
function upstreamsOf(
   md: ModelDef,
   name: string,
   materialized?: (id: string) => boolean,
): string[] {
   const nameOf = (id: string) => id.slice(0, id.indexOf("@"));
   return nearestPersistUpstreams(
      md,
      idOf(md, name),
      ownsIn(md),
      materialized,
   ).map(nameOf);
}

const SHAPES = `${FLAG}${RAW}
#@ persist name="pp_a"
source: a is raw -> { select: cat, amt }

source: a2 is a extend { dimension: c2 is cat }

#@ persist
source: b is a2 -> { group_by: cat }

#@ persist
source: a3 is a extend { dimension: c3 is cat }

#@ persist
source: tb is duckdb.table('pp_tbl') extend { dimension: c4 is cat }

#@ persist
source: filt is raw extend { where: amt > 0 }

#(materialize)
source: m is raw extend { dimension: c5 is cat }

#@ persist
source: overm is m -> { group_by: cat }

#@ persist name=
source: bad is raw -> { select: cat }

#@ persist
query: q is a -> { group_by: cat }
`;

let shapes: ModelDef;
beforeAll(async () => {
   await fx.duckdb.runSQL(
      "CREATE TABLE IF NOT EXISTS pp_tbl AS SELECT 'a' AS cat, 1.5 AS amt",
   );
   shapes = await fx.compile(SHAPES, { root: ROOT });
});

describe("selectPersistSources", () => {
   it("selects the file's own query- and SQL-shaped #@ persist sources, by name", () => {
      const { selected } = selectPersistSources(
         contentsOf(shapes),
         () => true,
         "m.malloy",
      );
      // An extension with its own `#@ persist` is selected; one that only
      // inherits it (`a2`) is not; a named query is never a source.
      expect(selected.map((s) => s.sourceName)).toEqual([
         "a",
         "a3",
         "b",
         "filt",
         "overm",
      ]);
      for (const s of selected) {
         expect(s.sourceID).toBe(testSourceID(s.sourceName, "pkg", "m.malloy"));
      }
   });

   it("raises a finding for a table with only added fields, and for a line that does not parse", () => {
      const { findings } = selectPersistSources(
         contentsOf(shapes),
         () => true,
         "m.malloy",
      );
      expect(
         findings.map((f) => ({
            code: f.code,
            tier: f.tier,
            subject: f.subject,
         })),
      ).toEqual([
         // The unparseable line names no subject: the source is not planned.
         { code: "persist-unparseable", tier: "malformed", subject: undefined },
         {
            code: "persist-not-materializable",
            tier: "malformed",
            subject: "tb",
         },
      ]);
      const unparseable = findings[0];
      expect(unparseable.message).toContain("does not parse");
      expect(unparseable.model).toBe("m.malloy");
      expect(findings[1].message).toContain(
         'source "tb" is not a source Malloy can materialize',
      );
   });

   it("selects nothing declared in another file", () => {
      const { selected, findings } = selectPersistSources(
         contentsOf(shapes),
         () => false,
         "m.malloy",
      );
      expect(selected).toEqual([]);
      expect(findings).toEqual([]);
   });
});

describe("persistOwnerAlongChain", () => {
   it("names the source itself, or the persisted source a chain only inherits from", () => {
      const owner = (name: string) =>
         persistOwnerAlongChain(shapes, idOf(shapes, name));
      expect(owner("a")).toBe(idOf(shapes, "a"));
      // `a2` only inherits `a`'s `#@ persist`: it reads `a`'s table.
      expect(owner("a2")).toBe(idOf(shapes, "a"));
      expect(owner("a3")).toBe(idOf(shapes, "a3"));
      expect(owner("filt")).toBe(idOf(shapes, "filt"));
      // Another leg's source, and an invalid declaration, own none.
      expect(owner("m")).toBeUndefined();
      expect(owner("tb")).toBeUndefined();
      // A source with no `#@ persist` anywhere on its chain.
      expect(owner("raw")).toBeUndefined();
   });
});

describe("nearestPersistUpstreams", () => {
   it("stops at the persisted source an extension stands for", () => {
      expect(upstreamsOf(shapes, "b")).toEqual(["a"]);
   });

   it("records nothing for a source whose build is only its base's query", () => {
      // `a3` extends `a`: its build is `a`'s query, so it reads no table.
      expect(upstreamsOf(shapes, "a3")).toEqual([]);
      expect(upstreamsOf(shapes, "a")).toEqual([]);
      expect(upstreamsOf(shapes, "filt")).toEqual([]);
   });

   it("names a #(materialize) upstream only when the caller accepts it", () => {
      expect(upstreamsOf(shapes, "overm")).toEqual([]);
      expect(upstreamsOf(shapes, "overm", () => true)).toEqual(["m"]);
   });

   // A `#@ persist` source over a `->` stage whose table or SQL source
   // declares a join to a persisted source (the funnel shape): the edge to
   // the joined source, in its own file or imported from another.
   const CRM = `${FLAG}source: crm_raw is duckdb.sql("""
  select * from (values ('a', 'east', 1.5)) as t(category, region, amount)
""")

#@ persist name="pp_crm_current"
source: crm_current is crm_raw -> {
  group_by: category, region
  aggregate: amt is amount.sum()
}
`;
   const DEALS = `
source: d_raw is duckdb.sql("""
  select * from (values ('a', 'east', 3.0)) as t(category, region, amount)
""") extend {
  join_one: cur is crm_current on category = cur.category and region = cur.region
}

source: d11_incl is d_raw -> {
  group_by: category, region, cur_amt is cur.amt
  aggregate: amt is amount.sum()
}

#@ persist name="pp_deals11"
source: deals11 is d11_incl extend { where: amt > 0 }

#@ persist name="pp_src"
source: src is duckdb.sql("""
  select * from (values ('a', 'east', 3.0)) as t(category, region, amount)
""") extend {
  join_one: cur is crm_current on category = cur.category and region = cur.region
}

#@ persist name="pp_p"
source: p is src -> { group_by: category, c is cur.amt }
`;
   for (const [label, files] of [
      [
         "in the same file",
         { "m.malloy": `${CRM}\n${DEALS}` } as Record<string, string>,
      ],
      [
         "imported from another file",
         {
            "deals.malloy": `${FLAG}import "crm.malloy"\n${DEALS}`,
            "crm.malloy": CRM,
         } as Record<string, string>,
      ],
   ] as const) {
      it(`follows a stage's table or SQL source's join to a persisted source, ${label}`, async () => {
         const md = await fx.compile(files, { root: ROOT });
         expect(upstreamsOf(md, "deals11")).toEqual(["crm_current"]);
         // The root's own join is applied when it is read, not by its build.
         expect(upstreamsOf(md, "src")).toEqual([]);
         expect(upstreamsOf(md, "p")).toEqual(["crm_current", "src"]);
      });
   }
});
