// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A query source whose input is written in place over a `#@ persist` source
 * (`pq is pa extend { … } -> { … }`) builds over that source's table, as a
 * query over it named (`pq is pa -> { … }`) or over a named refinement of
 * it does: the build depends on it and reads its table, so a change to any
 * source further up its chain reaches `pq` through `pa`'s build. The
 * definitions written in place are the declaration's own text, so the walk
 * carries none of them, and it goes on through a query source that is not
 * stored, written in place too, to the stored source above it.
 *
 * Its edges also name `py`: Malloy's target for a refinement written in
 * place may list the stored sources that refinement's definition reaches, and
 * the edges keep what the definition reaches (plan/table_reads.ts). The
 * build reads `pa`'s table alone; the edge only orders the run after `py`,
 * which `pa` already waits on.
 */

import { describe, expect, it } from "bun:test";
import { Manifest } from "@malloydata/malloy";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import {
   sourcesIn,
   targetsIn,
} from "../../../test_helpers/materialization_test_fixtures";
import {
   buildSQLOf,
   compilerBuildId,
   computeSourceEntityId,
} from "./addressing";

const packages = planPackages();

const HEADER = "##! experimental.persistence";

const RAW = `source: raw is duckdb.sql("""
  select * from (values (1, 'x', 'Uptown Station'), (2, 'y', 'Downtown Station')) as t(id, c, label)
""")
source: raw2 is duckdb.sql("""
  select * from (values (1, 'e1'), (2, 'e2')) as t(id, e)
""")`;

/** `pa` is derived from a stored `py`; `pq` refines `pa` in place. */
const chain = (py: string) => `#@ persist name="py"
source: py is ${py}

#@ persist name="pz"
source: pz is raw2 -> { group_by: id, e }

#@ persist name="pa"
source: pa is py extend { dimension: c2 is upper(c) } -> { group_by: id, c2, label }

#@ persist name="pq"
source: pq is pa extend {
  join_one: pz on pz.id = id
} -> { group_by: c2, e is pz.e; aggregate: n is count() }`;

const PY = `raw -> { group_by: id, c, label }`;

/** A query source that is not stored, written in place, between them. */
const THROUGH_UNSTORED = `#@ persist name="py"
source: py is ${PY}

source: mid is py extend { dimension: c3 is upper(c) } -> { group_by: id, c3, label }

#@ persist name="pw"
source: pw is mid extend { dimension: c4 is lower(c3) } -> { group_by: c4, label }`;

async function planned(model: string | Record<string, string>) {
   const { c } = await packages.plan(
      typeof model === "string"
         ? { "m.malloy": [HEADER, RAW, model].join("\n\n") }
         : model,
   );
   const idOf = (name: string) => {
      const id = Object.keys(c.tables).find(
         (k) => c.tables[k].source.name === name,
      );
      if (id === undefined) throw new Error(`no table for ${name}`);
      return id;
   };
   const nameOf = (id: string) => c.tables[id]?.source.name ?? id;
   const dependsOn = (name: string) =>
      c.builds.flatMap((b) => b.dependsOn[idOf(name)] ?? []).map(nameOf);
   /** Every source `name`'s build waits on, through every edge. */
   const upstreamClosure = (name: string) => {
      const out = new Set<string>();
      const pending = dependsOn(name);
      while (pending.length > 0) {
         const next = pending.pop()!;
         if (out.has(next)) continue;
         out.add(next);
         pending.push(...dependsOn(next));
      }
      return [...out].sort();
   };
   const address = (name: string) =>
      computeSourceEntityId(
         sourcesIn(c)[idOf(name)],
         c.connectionDigests,
         targetsIn(c)?.[idOf(name)],
      );
   /** `reader`'s build SQL with `stored`'s table in the build manifest. */
   const buildSQL = (reader: string, stored: string) => {
      const source = sourcesIn(c)[idOf(stored)];
      const target = targetsIn(c)?.[idOf(stored)];
      const manifest = new Manifest();
      manifest.update(compilerBuildId(source, target), {
         tableName: `${stored}_tbl`,
      });
      manifest.update(address(stored), { tableName: `${stored}_tbl` });
      return buildSQLOf(
         sourcesIn(c)[idOf(reader)],
         manifest.buildManifest,
         targetsIn(c)?.[idOf(reader)],
      );
   };
   return { dependsOn, upstreamClosure, address, buildSQL };
}

describe("a query source whose input is written in place over a stored source", () => {
   it(
      "depends on that source, after which its chain reaches every stored ancestor",
      async () => {
         const p = await planned(chain(PY));
         expect(p.dependsOn("pq")).toEqual(["pa", "py", "pz"]);
         expect(p.dependsOn("pa")).toEqual(["py"]);
         expect(p.upstreamClosure("pq")).toEqual(["pa", "py", "pz"]);
      },
      { timeout: 30000 },
   );

   it(
      "reads that source's table rather than recomputing it",
      async () => {
         const p = await planned(chain(PY));
         const sql = p.buildSQL("pq", "pa");
         expect(sql).toContain("pa_tbl");
         expect(sql).not.toContain("Uptown Station");
      },
      { timeout: 30000 },
   );

   it(
      "re-plans it when an ancestor two levels up changes",
      async () => {
         const before = await planned(chain(PY));
         const after = await planned(
            chain(`raw -> { group_by: id, c, label; where: id > 0 }`),
         );
         // The change moves `py`, then `pa`, which reads it, then `pq`, which
         // reads `pa`, and `pq` still waits on `py` through `pa`.
         expect(after.address("py")).not.toBe(before.address("py"));
         expect(after.address("pa")).not.toBe(before.address("pa"));
         expect(after.address("pq")).not.toBe(before.address("pq"));
         expect(after.address("pz")).toBe(before.address("pz"));
         expect(after.upstreamClosure("pq")).toEqual(["pa", "py", "pz"]);
      },
      { timeout: 30000 },
   );

   it(
      "reads that source's table when it is declared in another file",
      async () => {
         const p = await planned({
            "a.malloy": [
               HEADER,
               RAW,
               `#@ persist name="py"\nsource: py is ${PY}`,
            ].join("\n\n"),
            "b.malloy": [
               HEADER,
               'import "a.malloy"',
               `#@ persist name="pq"
source: pq is py extend { dimension: c2 is upper(c) } -> { group_by: c2, label }`,
            ].join("\n\n"),
         });
         expect(p.dependsOn("pq")).toEqual(["py"]);
         const sql = p.buildSQL("pq", "py");
         expect(sql).toContain("py_tbl");
         expect(sql).not.toContain("Uptown Station");
      },
      { timeout: 30000 },
   );

   it(
      "goes on through a query source that is not stored to the stored one above it",
      async () => {
         const p = await planned(THROUGH_UNSTORED);
         expect(p.dependsOn("pw")).toEqual(["py"]);
         const sql = p.buildSQL("pw", "py");
         expect(sql).toContain("py_tbl");
         expect(sql).not.toContain("Uptown Station");
      },
      { timeout: 30000 },
   );

   it(
      "depends on a stored source that is not query-shaped, refined in place",
      async () => {
         const p = await planned(`#@ persist name="pa"
source: pa is raw extend { dimension: c2 is upper(c) }

#@ persist name="pq"
source: pq is pa extend { dimension: c3 is lower(c2) } -> { group_by: c3 }`);
         expect(p.dependsOn("pq")).toEqual(["pa"]);
         expect(p.buildSQL("pq", "pa")).toContain("pa_tbl");
      },
      { timeout: 30000 },
   );

   it(
      "stops at a source that opts out with #@ -persist",
      async () => {
         const p = await planned(
            THROUGH_UNSTORED.replace("source: mid", "#@ -persist\nsource: mid"),
         );
         expect(p.dependsOn("pw")).toEqual([]);
         const sql = p.buildSQL("pw", "py");
         expect(sql).toContain("Uptown Station");
         expect(sql).not.toContain("py_tbl");
      },
      { timeout: 30000 },
   );

   it(
      "still builds from the warehouse over a #(materialize) source",
      async () => {
         const p = await planned(`#(materialize) name="pa"
source: pa is raw -> { group_by: id, c }

#@ persist name="pq"
source: pq is pa extend { dimension: c2 is upper(c) } -> { group_by: c2 }`);
         expect(p.dependsOn("pq")).toEqual([]);
         const sql = p.buildSQL("pq", "pa");
         expect(sql).toContain("Uptown Station");
         expect(sql).not.toContain("pa_tbl");
      },
      { timeout: 30000 },
   );

   it(
      "goes on through an unstored source refined in place in the imported file",
      async () => {
         const p = await planned({
            "a.malloy": [
               HEADER,
               RAW,
               `#@ persist name="py"
source: py is ${PY}

source: mid is py extend { dimension: c2 is upper(c) } -> { group_by: id, c2, label }`,
            ].join("\n\n"),
            "b.malloy": [
               HEADER,
               'import "a.malloy"',
               `#@ persist name="pw"
source: pw is mid -> { group_by: c2 }`,
            ].join("\n\n"),
         });
         expect(p.dependsOn("pw")).toEqual(["py"]);
         const sql = p.buildSQL("pw", "py");
         expect(sql).toContain("py_tbl");
         expect(sql).not.toContain("Uptown Station");
      },
      { timeout: 30000 },
   );

   it(
      "goes on through an unstored source refined in place in the importing file",
      async () => {
         const p = await planned({
            "a.malloy": [
               HEADER,
               RAW,
               `#@ persist name="py"\nsource: py is ${PY}`,
            ].join("\n\n"),
            "b.malloy": [
               HEADER,
               'import "a.malloy"',
               `source: mid is py extend { dimension: c2 is upper(c) } -> { group_by: id, c2, label }

#@ persist name="pw"
source: pw is mid extend { dimension: c3 is lower(c2) } -> { group_by: c3, label }`,
            ].join("\n\n"),
         });
         expect(p.dependsOn("pw")).toEqual(["py"]);
         const sql = p.buildSQL("pw", "py");
         expect(sql).toContain("py_tbl");
         expect(sql).not.toContain("Uptown Station");
      },
      { timeout: 30000 },
   );

   it(
      "depends on that source when the reader is #(materialize)",
      async () => {
         const p = await planned(`#@ persist name="pa"
source: pa is raw -> { group_by: id, c, label }

#(materialize) name="pq"
source: pq is pa extend { dimension: c2 is upper(c) } -> { group_by: c2 }`);
         expect(p.dependsOn("pq")).toEqual(["pa"]);
         expect(p.buildSQL("pq", "pa")).toContain("pa_tbl");
      },
      { timeout: 30000 },
   );

   it(
      "stops at a source that opts out with #@ -persist in the importing file",
      async () => {
         const p = await planned({
            "a.malloy": [
               HEADER,
               RAW,
               `#@ persist name="py"\nsource: py is ${PY}`,
            ].join("\n\n"),
            "b.malloy": [
               HEADER,
               'import "a.malloy"',
               `#@ -persist
source: mid is py extend { dimension: c2 is upper(c) } -> { group_by: id, c2, label }

#@ persist name="pw"
source: pw is mid extend { dimension: c3 is lower(c2) } -> { group_by: c3, label }`,
            ].join("\n\n"),
         });
         expect(p.dependsOn("pw")).toEqual([]);
         const sql = p.buildSQL("pw", "py");
         expect(sql).toContain("Uptown Station");
         expect(sql).not.toContain("py_tbl");
      },
      { timeout: 30000 },
   );
});
