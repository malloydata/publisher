// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The retired `storage=` declarations, each failing the load as
 * the route's `-retired-key` with the `#(extract)` to write in its place
 * (docs/extracts.md, "Retired `storage=` declarations"), and the
 * hand-written `#(extract)` sources copied as a query.
 */

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { scanExtracts } from "./extract_scan";
import { generatedTableName, STORAGE_RETIRED_CODES } from "./storage_rewrite";
import type { SourceRoot } from "../model/ir/source_root";

const dirs: string[] = [];

function pkg(files: Record<string, string>): string {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "storage-rewrite-"));
   dirs.push(dir);
   for (const [rel, text] of Object.entries(files)) {
      fs.mkdirSync(path.dirname(path.join(dir, rel)), { recursive: true });
      fs.writeFileSync(path.join(dir, rel), text);
   }
   return dir;
}

afterEach(() => {
   for (const dir of dirs.splice(0)) {
      fs.rmSync(dir, { recursive: true, force: true });
   }
});

/**
 * `lake` is a destination over `credible`'s catalog; `orphan` over none.
 * Each source's compiled root is `roots`' (a binder compiles it), and a
 * file it names none in did not compile.
 */
const storageOf = (roots: Record<string, Record<string, SourceRoot>> = {}) => ({
   managedOver: (d: string) => (d === "lake" ? "credible" : undefined),
   sourceRoots: async (files: readonly { modelPath: string }[]) =>
      new Map(
         files
            .filter((f) => roots[f.modelPath])
            .map((f) => [
               f.modelPath,
               new Map(Object.entries(roots[f.modelPath])),
            ]),
      ),
});

const scan = (
   files: Record<string, string>,
   roots?: Record<string, Record<string, SourceRoot>>,
) => scanExtracts({ packagePath: pkg(files), storage: storageOf(roots) });

const hex = (modelPath: string) =>
   generatedTableName(modelPath, { name: "x" }).slice(-4);

/** Each retired `storage=` finding of a scan of `files`, as `[line, message]`. */
async function retired(files: Record<string, string>) {
   const s = await scan(files);
   expect(s.declarations).toEqual([]);
   // The text is never rewritten.
   for (const [rel, text] of Object.entries(files)) {
      expect(s.texts?.get(rel) ?? text).toBe(text);
   }
   return s.findings
      .filter((f) =>
         (Object.values(STORAGE_RETIRED_CODES) as string[]).includes(f.code),
      )
      .map((f) => [f.line, f.message] as const);
}

const RAW = "source: raw is pg.table('public.orders')";

describe("a retired storage= declaration fails the load with its rewrite", () => {
   it("names the #(extract) to write in place of #(materialize) storage= on a query-shaped source", async () => {
      expect(
         await retired({
            "m.malloy": `${RAW}

#(materialize) storage="lake" freshness.window="1h"
source: orders is raw -> { select: id, name } extend {
  measure: n is count()
}
`,
         }),
      ).toEqual([
         [
            3,
            `#(materialize) storage="lake" on orders is retired: write \`#(extract) into="credible.m__orders__${hex("m.malloy")}" freshness.window="1h"\` in its place.`,
         ],
      ]);
   });

   it("reads #@ persist storage=, inside persist { … } too, its name= naming the table", async () => {
      for (const [note, table] of [
         ['#@ persist storage="lake"', `m__orders__${hex("m.malloy")}`],
         ['#@ persist { storage="lake" }', `m__orders__${hex("m.malloy")}`],
         [
            '#@ persist { storage="lake" name="analytics.order_names" }',
            "order_names",
         ],
      ]) {
         const [[, message]] = await retired({
            "m.malloy": `${RAW}\n\n${note}\nsource: orders is raw -> { select: id, name }\n`,
         });
         expect(message).toStartWith(
            `#@ persist storage="lake" on orders is retired: write \`#(extract) into="credible.${table}"\``,
         );
      }
   });

   it("tells a source not written as a query to write itself as one", async () => {
      const [[, built]] = await retired({
         "m.malloy": `${RAW}\n#(materialize) storage="lake"\nsource: orders is raw extend { dimension: x is 1 }\n`,
      });
      expect(built).toContain(
         "and write orders as a query, as source: orders is raw -> { select: * } …, naming the columns it needs",
      );
      const [[, table]] = await retired({
         "m.malloy": `#(materialize) storage="lake"\nsource: orders is pg.table('public.orders')\n`,
      });
      expect(table).toContain(
         "and write orders as a query that selects the columns it needs",
      );
   });

   it("carries the keys an extract reads, and names each it does not as one to drop", async () => {
      const [[, message]] = await retired({
         "m.malloy": `${RAW}
#(materialize) storage="lake" freshness.window="1h" freshness.max="6h" freshness.fallback="live" refresh="incremental" watermark="seq" merge_key="id" query_metadata.team="x"
source: orders is raw -> { select: id, seq }
`,
      });
      expect(message).toContain(
         `write \`#(extract) into="credible.m__orders__${hex("m.malloy")}" freshness.window="1h" freshness.max="6h" refresh="incremental" watermark="seq" merge_key=["id"] query_metadata.team="x"\` in its place`,
      );
      expect(message).toContain(
         'freshness.fallback="live" is dropped: an extract is never answered live, so remove it',
      );
      expect(message).toContain('merge_key="id" is carried onto its extract');
   });

   it("names the managed connection it cannot find, and an inline= the extract cannot carry", async () => {
      const [[, orphan]] = await retired({
         "m.malloy": `${RAW}\n#(materialize) storage="orphan"\nsource: orders is raw -> { select: id }\n`,
      });
      expect(orphan).toContain(
         `write \`#(extract) into="<the managed DuckLake connection over orphan>.m__orders__${hex("m.malloy")}"\``,
      );
      const [[, inline]] = await retired({
         "m.malloy": `${RAW}\n#(materialize) storage="lake" inline=["c"]\nsource: orders is raw -> { select: id }\n`,
      });
      expect(inline).toContain("its inline= has no extract form");
   });

   it("fails a rollup's storage=, which is built in its base's own warehouse", async () => {
      expect(
         await retired({
            "m.malloy": `source: orders is pg.table('public.orders') extend {
  #(rollup) grain=["status"] storage="lake"
  measure: n is count()
}
`,
         }),
      ).toEqual([
         [
            1,
            'a rollup on orders: storage="lake" on a rollup is retired: remove it, and the rollup is built in its base\'s own warehouse',
         ],
      ]);
   });

   it("leaves a package with no storage= declaration, and a database-tier one, as they are", async () => {
      expect(
         await retired({
            "m.malloy": `${RAW}\n#(materialize)\nsource: orders is raw -> { select: id }\n`,
         }),
      ).toEqual([]);
   });
});

describe("a hand-written #(extract) source not written as a query", () => {
   it("copies a .sql() root as a query, by its text alone", async () => {
      const text = `#(extract) into="credible.raw_orders"
source: raw_orders is pg.sql("SELECT id, name FROM public.orders") extend {
  measure: n is count()
}
`;
      const s = await scan({ "m.malloy": text });
      expect(s.findings).toEqual([]);
      expect(s.declarations).toHaveLength(1);
      expect(s.declarations[0]).toMatchObject({
         queryName: "raw_orders",
         targetKind: "source",
         target: "raw_orders",
      });
      expect(s.texts?.get("m.malloy")?.split("\n")[1]).toBe(
         `source: raw_orders is pg.sql("SELECT id, name FROM public.orders") -> { select: * } extend {`,
      );
      expect(s.originals?.get("m.malloy")).toBe(text);
   });

   it("copies a source built on a query-rooted name as a query, when its compiled root is one", async () => {
      const s = await scan(
         {
            "m.malloy": `source: q is pg.table('public.orders') -> { select: id, name }

#(extract) into="credible.b"
source: b is q extend {
  dimension: upper_name is upper(name)
}
`,
         },
         { "m.malloy": { b: { query: true } } },
      );
      expect(s.findings).toEqual([]);
      expect(s.declarations.map((d) => d.queryName)).toEqual(["b"]);
      expect(s.texts?.get("m.malloy")?.split("\n")[3]).toBe(
         "source: b is q -> { select: * } extend {",
      );
      expect(s.declarations[0].shapeUndecided).toBeUndefined();
   });

   it("still refuses a source built on a table-rooted name (extract-not-query)", async () => {
      const s = await scan(
         {
            "m.malloy": `source: t is pg.table('public.orders')

#(extract) into="credible.b"
source: b is t extend { dimension: x is 1 }
`,
         },
         {
            "m.malloy": {
               b: { connection: "pg", table: "public.orders" },
            },
         },
      );
      expect(s.declarations).toEqual([]);
      expect(s.findings.map((f) => [f.code, f.line])).toEqual([
         ["extract-not-query", 3],
      ]);
   });

   it("refuses, once, a source whose query-rooted head holds what a copy cannot carry", async () => {
      const s = await scan(
         {
            "m.malloy": `source: q is pg.table('public.orders') -> { select: id } extend {
  measure: n is count()
}

#(extract) into="credible.b"
source: b is q
`,
         },
         {
            "m.malloy": {
               b: { query: true, uncarried: [{ kind: "measures", name: "n" }] },
            },
         },
      );
      expect(s.declarations).toEqual([]);
      expect(s.findings).toEqual([
         {
            code: "extract-not-query",
            modelPath: "m.malloy",
            line: 5,
            message:
               "#(extract) on source b: it builds on q, whose measures (n) a copy of its rows cannot carry: write b as a query that selects the columns it needs, then extend it",
         },
      ]);
   });

   it("never fails the load on an origin that could not be reached: copied from its text, undecided", async () => {
      const s = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `source: q is pg.table('public.orders') -> { select: id }

#(extract) into="credible.b"
source: b is q
`,
         }),
         storage: {
            managedOver: () => undefined,
            sourceRoots: async () =>
               new Map([
                  ["m.malloy", { unreachable: "pg: connect ECONNREFUSED" }],
               ]),
         },
      });
      expect(s.findings).toEqual([]);
      expect(s.declarations).toHaveLength(1);
      expect(s.declarations[0].shapeUndecided).toEqual({
         code: "extract-origin-unreachable",
         message:
            "pg: connect ECONNREFUSED: whether b, built on q, is a query could not be decided at load",
      });
      expect(s.texts?.get("m.malloy")?.split("\n")[3]).toBe(
         "source: b is q -> { select: * }",
      );
   });
});
