// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The retired `storage=` declarations rewritten into generated extracts at
 * load (docs/extracts.md, "Rewritten `storage=` declarations"): the text the
 * extract scan reads, each failure that fails the load, what the rewrite
 * infers from an origin's describe, and its warning.
 */

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { scanExtracts } from "./extract_scan";
import {
   generatedTableName,
   inferFromDescribe,
   storageRewrittenWarning,
   type StorageRewritten,
} from "./storage_rewrite";
import type { SourceRoot } from "../model/ir/source_root";
import {
   MATERIALIZE_KEYS,
   PERSIST_KEYS,
} from "../core/annotations/annotation_reader";
import { FRESHNESS_KEYS } from "../materialization/domain/freshness";
import { planModelMaterialize } from "../materialization/plan/materialize_plan";
import { testFileURL, testSourceID } from "../../test_helpers/test_file_url";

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
 * Each source's compiled root is `roots`' (a binder compiles it; see
 * storage_rewrite_binding.spec.ts), and a file it names none in did not
 * compile.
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

describe("the storage= rewrite", () => {
   it("rewrites #(materialize) storage= on a query-shaped source into an extract, in place", async () => {
      const text = `source: raw is pg.table('public.orders')

#(materialize) storage="lake" freshness.window="1h"
source: orders is raw -> { select: id, name } extend {
  measure: n is count()
}
`;
      const s = await scan({ "m.malloy": text });
      expect(s.findings).toEqual([]);
      expect(s.declarations).toHaveLength(1);
      const [d] = s.declarations;
      expect(d).toMatchObject({
         queryName: "orders",
         targetKind: "source",
         connection: "credible",
         target: `m__orders__${hex("m.malloy")}`,
         freshnessWindow: "1h",
         generatedFrom: {
            modelPath: "m.malloy",
            annotation: "materialize",
            sourceName: "orders",
         },
      });
      // Never on disk: the scan keeps the file's own text beside it.
      expect(s.originals?.get("m.malloy")).toBe(text);
      const rewritten = s.texts?.get("m.malloy") ?? "";
      expect(rewritten.split("\n")[2]).toBe(
         `#(extract) into="credible.m__orders__${hex("m.malloy")}" freshness.window="1h"`,
      );
      // No line moves.
      expect(rewritten.split("\n").length).toBe(text.split("\n").length);
      expect(s.storageRewritten).toEqual([
         expect.objectContaining({
            subject: "orders",
            destination: "lake",
            into: `credible.m__orders__${hex("m.malloy")}`,
            notApplied: [],
         }),
      ]);
   });

   it("rewrites a source's storage= written inside #@ persist { … }, its name= there naming the table", async () => {
      for (const [note, table] of [
         ['#@ persist { storage="lake" }', `m__orders__${hex("m.malloy")}`],
         [
            '#@ persist { storage="lake" name="analytics.order_names" }',
            "order_names",
         ],
      ]) {
         const s = await scan({
            "m.malloy": `source: raw is pg.table('public.orders')\n\n${note}\nsource: orders is raw -> { select: id, name }\n`,
         });
         expect(s.findings).toEqual([]);
         expect(s.texts?.get("m.malloy")?.split("\n")[2]).toBe(
            `#(extract) into="credible.${table}"`,
         );
      }
   });

   it("never rewrites #@ persist storage= on a view or a named query: the plan fails the load there (persist-retired-key)", async () => {
      const s = await scan({
         "sub/m.malloy": `source: raw is pg.table('public.orders') extend {
  #@ persist storage="lake"
  view: by_name is { group_by: name; aggregate: n is count() }
}

#@ persist { storage="lake" name="analytics.order_names" }
query: names is raw -> { group_by: name }
`,
      });
      expect(s.findings).toEqual([]);
      expect(s.declarations).toEqual([]);
      expect(s.storageRewritten ?? []).toEqual([]);
   });

   it("copies a source rooted on a query as a query over the name it starts from, or over its own .sql() read", async () => {
      const s = await scan(
         {
            "m.malloy": `#(materialize) storage="lake"
source: orders is pg.sql("select 1 as id") extend {
  measure: n is count()
}

#(materialize) storage="lake"
source: more is orders include { except: n }
`,
         },
         { "m.malloy": { orders: { query: true }, more: { query: true } } },
      );
      expect(s.findings).toEqual([]);
      const lines = s.texts?.get("m.malloy")?.split("\n") ?? [];
      expect(lines[1]).toBe(
         `source: orders is pg.sql("select 1 as id") -> { select: * } extend {`,
      );
      expect(lines[6]).toBe(
         "source: more is orders -> { select: * } include { except: n }",
      );
      expect(s.declarations.map((d) => [d.queryName, d.queryText])).toEqual([
         ["more", "__publisher_extract_query is orders -> { select: * }"],
         [
            "orders",
            `__publisher_extract_query is pg . sql ( "select 1 as id" ) -> { select: * }`,
         ],
      ]);
      // A chained extract: more's query reads orders' copy, never its query.
      const [more] = s.declarations;
      expect(more.compileText).toContain(
         `source: orders is credible.table('m__orders__${hex("m.malloy")}') extend {`,
      );
      expect(more.compileText).not.toContain("pg . sql");
      expect(more.readsConnections).toEqual(["credible"]);
   });

   it("never decides from the text: a declaration whose file does not compile fails the load", async () => {
      const s = await scan({
         "m.malloy": `#(materialize) storage="lake"
source: orders is raw extend { measure: n is count() }

#(materialize) storage="lake"
source: t is pg.table('public.t') extend { measure: n is count() }
`,
      });
      expect(s.texts?.get("m.malloy")?.split("\n")[1]).toBe(
         "source: orders is raw extend { measure: n is count() }",
      );
      expect(s.findings).toEqual(
         (
            [
               [1, "orders"],
               [4, "t"],
            ] as const
         ).map(([line, name]) => ({
            code: "extract-invalid",
            modelPath: "m.malloy",
            line,
            message: `${name}'s storage="lake" is retired, and m.malloy does not compile as written, so whether ${name} is a query cannot be decided: fix the file, or drop storage=`,
         })),
      );
   });

   it("writes the extract in the style rule's forms: a list, a number unquoted", async () => {
      const text = `source: raw is pg.table('public.orders')

#(materialize) storage="lake" refresh="incremental" watermark="seq" merge_key=["id"] lookback=100
source: orders is raw -> { select: id, seq }
`;
      const s = await scan({ "m.malloy": text });
      const rewritten = s.texts?.get("m.malloy") ?? "";
      expect(rewritten.split("\n")[2]).toBe(
         `#(extract) into="credible.m__orders__${hex("m.malloy")}" refresh="incremental" watermark="seq" merge_key=["id"] lookback=100`,
      );
   });

   it("carries the incremental keys and query_metadata, and drops freshness.fallback with a warning", async () => {
      const s = await scan({
         "m.malloy": `#(materialize) storage="lake" refresh="incremental" watermark="updated_at" freshness.window="1h" freshness.fallback="live" query_metadata.team="x"
source: orders is pg.table('public.orders') -> { select: id, updated_at }

#@ -persist
source: fresh is orders extend { dimension: two is id * 2 }
`,
      });
      expect(s.findings).toEqual([]);
      expect(s.declarations[0]).toMatchObject({
         incrementalBuild: { watermark: "updated_at" },
         freshnessWindow: "1h",
         queryMetadata: { team: "x" },
      });
      expect(s.texts?.get("m.malloy")?.split("\n")[0]).toBe(
         `#(extract) into="credible.m__orders__${hex("m.malloy")}" freshness.window="1h" refresh="incremental" watermark="updated_at" query_metadata.team="x"`,
      );
      expect(s.storageRewritten?.[0].notApplied).toEqual([
         "#@ -persist on fresh is not applied: fresh reads the copy",
      ]);
      expect(s.storageWarnings).toEqual([
         {
            code: "storage-rewritten-key",
            modelPath: "m.malloy",
            subject: "orders",
            message:
               'm.malloy:1: [storage-rewritten-key] orders: on #(materialize) storage="lake", freshness.fallback="live" is dropped: an extract is never answered live, so remove it.',
         },
      ]);
   });
   it("fails the load, on its own route, for a fallback outside live and refuse, before the rewrite", async () => {
      const s = await scan({
         "m.malloy": `#@ persist storage="lake" freshness.fallback="fail"
source: retired_rows is pg.table('public.orders') -> { select: id }

#(materialize) storage="lake" freshness.fallback="bogus"
source: bogus_rows is pg.table('public.orders') -> { select: id }

#(materialize) storage="lake" freshness.fallback="stale_ok"
source: kept is pg.table('public.orders') -> { select: id }
`,
      });
      expect(s.findings.map((f) => [f.code, f.line, f.message])).toEqual([
         [
            "persist-invalid",
            1,
            '#@ persist on retired_rows: `freshness.fallback="fail"` is no longer supported: remove it, or use "live" or "refuse"',
         ],
         [
            "materialize-invalid",
            4,
            "#(materialize) on bogus_rows: has a freshness.fallback= that is not one of live, refuse",
         ],
      ]);
   });

   it("#12: fails the load for what it cannot convert, one line per declaration", async () => {
      const s = await scan(
         {
            "m.malloy": `source: raw is pg.table('public.orders')

#(materialize) storage="orphan"
source: a is raw -> { select: id }

#(materialize) storage="lake" inline=["c"]
source: b is raw -> { select: id }

#(materialize) storage="lake"
source: c is raw extend { measure: n is count() }
`,
         },
         {
            "m.malloy": {
               a: { query: true },
               b: { query: true },
               c: { connection: "pg", table: "public.orders" },
            },
         },
      );
      expect(s.declarations).toEqual([]);
      expect(s.findings).toEqual([
         {
            code: "extract-destination-unconfigured",
            modelPath: "m.malloy",
            line: 3,
            message:
               "orphan has no managed DuckLake connection over its catalog: add one",
         },
         {
            code: "extract-invalid",
            modelPath: "m.malloy",
            line: 6,
            message:
               'b\'s storage="lake" is retired, and its inline= has no extract form: drop inline= and join the source to an extract of its own, or drop storage=',
         },
         {
            code: "extract-not-query",
            modelPath: "m.malloy",
            line: 9,
            message:
               "c's storage=\"lake\" is retired, and c is not a query: write it as a query, e.g. source: c is pg.table('public.orders') -> { select: id, amount } extend { … }, naming the columns it needs (select: * also copies a column an extract cannot hold, such as a GEOGRAPHY), or drop storage=",
         },
      ]);
   });

   it("fails the load when two generated targets collide", async () => {
      const s = await scan({
         "m.malloy": `#(materialize) storage="lake" name="t"
source: a is pg.table('public.a') -> { select: id }

#(materialize) storage="lake" name="s.t"
source: b is pg.table('public.b') -> { select: id }
`,
      });
      expect(s.findings.map((f) => [f.code, f.line])).toEqual([
         ["extract-target-duplicate", 1],
         ["extract-target-duplicate", 4],
      ]);
   });

   it("refuses a rollup over a rewritten source alone, and drops storage= from one over a source that is not", async () => {
      const s = await scan({
         "m.malloy": `#(materialize) storage="lake"
source: orders is pg.table('public.orders') -> { select: id, amount } extend {
  #(rollup) grain=[id]
  measure: total is amount.sum()
}

source: other is pg.table('public.other') extend {
  #(rollup) grain=[id] storage="lake"
  measure: total is amount.sum()
}
`,
      });
      expect(s.findings).toEqual([]);
      expect(s.readerStored).toEqual([
         {
            modelPath: "m.malloy",
            sourceName: "orders",
            line: 1,
            message: `orders stores a table over orders, which reads the extract into credible.m__orders__${hex("m.malloy")}: an extract's refresh would not rebuild it. Drop the rollup, or drop storage= from orders`,
         },
      ]);
      expect(s.texts?.get("m.malloy")?.split("\n")[7]).toBe(
         `  #(rollup) grain=[id]${" ".repeat(' storage="lake"'.length)}`,
      );
      expect(s.storageWarnings).toEqual([
         {
            code: "storage-rewritten",
            modelPath: "m.malloy",
            subject: "other",
            message: `m.malloy:8: [storage-rewritten] a rollup on other: \`storage="lake"\` on a rollup is retired and is dropped: the rollup is built in its base's own warehouse. Remove it. This will fail the load in a future release.`,
         },
      ]);
   });

   // Three rollups over storage=: at load the rewrite runs first, and these
   // are what it makes of them.
   const ORDERS_RAW = `source: orders_raw is pg.table('public.orders')\n`;

   it("drops storage= from a rollup that also names name=, keeping name= (name-with-storage)", async () => {
      const s = await scan({
         "m.malloy":
            ORDERS_RAW +
            `source: orders is orders_raw extend {
  measure:
    #(rollup) grain=["category"] name="ns_a.by_category" storage="lake"
    total is amount.sum()
}
`,
      });
      expect(s.findings).toEqual([]);
      expect(s.declarations).toEqual([]);
      expect(s.readerStored ?? []).toEqual([]);
      expect(s.storageWarnings).toEqual([
         {
            code: "storage-rewritten",
            modelPath: "m.malloy",
            subject: "orders",
            message: `m.malloy:4: [storage-rewritten] a rollup on orders: \`storage="lake"\` on a rollup is retired and is dropped: the rollup is built in its base's own warehouse. Remove it. This will fail the load in a future release.`,
         },
      ]);
      expect(s.texts?.get("m.malloy")?.split("\n")[3]).toBe(
         `    #(rollup) grain=["category"] name="ns_a.by_category"${" ".repeat(' storage="lake"'.length)}`,
      );
   });

   it("drops storage= from each of two rollups at one grain that name different destinations (conflicting-destinations-at-one-grain)", async () => {
      const s = await scan({
         "m.malloy":
            ORDERS_RAW +
            `source: orders is orders_raw extend {
  measure:
    #(rollup) grain=["category"] storage="lake"
    total is amount.sum()
    #(rollup) grain=["category"] storage="other"
    n is count()
}
`,
      });
      expect(s.findings).toEqual([]);
      expect(s.declarations).toEqual([]);
      expect(s.readerStored ?? []).toEqual([]);
      // Each dropped, a destination or not: both are built in the warehouse,
      // as one rollup at the grain.
      expect(s.storageWarnings).toEqual([
         {
            code: "storage-rewritten",
            modelPath: "m.malloy",
            subject: "orders",
            message: `m.malloy:4: [storage-rewritten] a rollup on orders: \`storage="lake"\` on a rollup is retired and is dropped: the rollup is built in its base's own warehouse. Remove it. This will fail the load in a future release.`,
         },
         {
            code: "storage-rewritten",
            modelPath: "m.malloy",
            subject: "orders",
            message: `m.malloy:6: [storage-rewritten] a rollup on orders: \`storage="other"\` on a rollup is retired and is dropped: the rollup is built in its base's own warehouse. Remove it. This will fail the load in a future release.`,
         },
      ]);
      const lines = s.texts?.get("m.malloy")?.split("\n") ?? [];
      expect([lines[3].trimEnd(), lines[5].trimEnd()]).toEqual([
         `    #(rollup) grain=["category"]`,
         `    #(rollup) grain=["category"]`,
      ]);
   });

   it("rewrites a persisted base with storage= into an extract, and refuses the rollup over it alone (a-base-persisted-with-storage)", async () => {
      const s = await scan({
         "m.malloy":
            ORDERS_RAW +
            `#@ persist storage="lake"
source: orders is orders_raw -> { select: * } extend {
  measure:
    #(rollup) grain=["category"] name="ns_a.by_category"
    total is amount.sum()
}
`,
      });
      expect(s.findings).toEqual([]);
      expect(s.declarations.map((d) => [d.queryName, d.generatedFrom])).toEqual(
         [
            [
               "orders",
               {
                  modelPath: "m.malloy",
                  annotation: "persist",
                  sourceName: "orders",
               },
            ],
         ],
      );
      expect(s.texts?.get("m.malloy")?.split("\n")[1]).toBe(
         `#(extract) into="credible.m__orders__${hex("m.malloy")}"`,
      );
      expect(s.readerStored).toEqual([
         {
            modelPath: "m.malloy",
            sourceName: "orders",
            line: 2,
            message: `orders stores a table over orders, which reads the extract into credible.m__orders__${hex("m.malloy")}: an extract's refresh would not rebuild it. Drop the rollup, or drop storage= from orders`,
         },
      ]);
   });

   it("leaves a rollup's storage= that names no destination (a list) for the rollup planner to refuse", async () => {
      const text = `source: other is pg.table('public.other') extend {
  #(rollup) grain=[id] storage=["lake"]
  measure: total is amount.sum()
}
`;
      const s = await scan({ "m.malloy": text });
      expect(s.storageWarnings ?? []).toEqual([]);
      expect(s.texts?.get("m.malloy") ?? text).toBe(text);
   });

   it('leaves a rollup\'s empty storage="" for the rollup planner to refuse', async () => {
      const text = `source: other is pg.table('public.other') extend {
  #(rollup) grain=[id] storage=""
  measure: total is amount.sum()
}
`;
      const s = await scan({ "m.malloy": text });
      expect(s.storageWarnings ?? []).toEqual([]);
      expect(s.texts?.get("m.malloy") ?? text).toBe(text);
   });

   it("never rewrites #(materialize) storage= on a view or a named query, which refuses it itself", async () => {
      const text = `source: orders is pg.table('public.orders') extend {
  #(materialize) storage="lake"
  view: by_id is { group_by: id }
}
#(materialize) storage="lake"
query: q is orders -> { group_by: id }
`;
      const s = await scan({ "m.malloy": text });
      expect(s.declarations).toEqual([]);
      expect(s.findings).toEqual([]);
      expect(s.texts?.get("m.malloy") ?? text).toBe(text);
   });

   it("names the columns an access gate and a given-reading where: read", async () => {
      const s = await scan({
         "m.malloy": `##! experimental.givens
given: TENANT :: string

#(access_filter) tenant = 'a' and region != 'x'
#(materialize) storage="lake"
source: orders is pg.table('public.orders') -> { select: id, tenant, region, code } extend {
  where: code = $TENANT
}
`,
      });
      expect(s.findings).toEqual([]);
      for (const name of ["tenant", "region", "code"]) {
         expect(s.declarations[0].gateReads).toContain(name);
      }
      expect(s.declarations[0].gateReads).not.toContain("id");
   });

   it("leaves a package with no storage= declaration, and a database-tier one, as they are", async () => {
      const s = await scan({
         "m.malloy": `#(materialize) name="t"
source: a is pg.table('public.a') -> { select: id }
`,
      });
      expect(s.declarations).toEqual([]);
      expect(s.originals).toBeUndefined();
   });
});

describe("what a generated extract infers from its describe", () => {
   const finding = (
      code: string,
      column: string,
      fix: { kind: string; column: string; expression?: string }[] = [],
   ) => ({
      code,
      message: `${column} says ${code}`,
      why: `why ${code}`,
      location: { column },
      fix: fix.length ? [{ edits: fix }] : [],
   });

   it('infers compare="exact" on an unacknowledged column, a member path to its column', () => {
      expect(
         inferFromDescribe(
            {
               findings: [
                  finding("extract-collation-unacknowledged", "name"),
                  finding("extract-collation-unacknowledged", "rec.tag"),
               ],
               notices: [{ path: "orders.city" }],
            },
            "orders",
         ),
      ).toEqual({
         exact: ["name", "rec"],
         casts: [],
         orderings: ["city"],
         refusals: [],
      });
   });

   it("casts an unconstrained numeric to the type its describe offers", () => {
      expect(
         inferFromDescribe(
            {
               findings: [
                  finding("extract-numeric-unconstrained", "amount", [
                     {
                        kind: "set_query_column",
                        column: "amount",
                        expression: 'amount::"numeric(38,9)"',
                     },
                  ]),
               ],
               notices: [],
            },
            "orders",
         ).casts,
      ).toEqual([{ column: "amount", type: "numeric(38,9)" }]);
   });

   it("refuses an inferred-exact column an access gate reads, and keeps every other finding", () => {
      const out = inferFromDescribe(
         {
            findings: [
               finding("extract-collation-unacknowledged", "tenant"),
               finding("extract-collation-unsupported", "code"),
               finding("extract-numeric-unconstrained", "avg"),
            ],
            notices: [],
         },
         "orders",
         ["tenant"],
      );
      expect(out.exact).toEqual([]);
      expect(out.refusals).toEqual([
         {
            code: "extract-collation-unacknowledged",
            message:
               "orders's access gate, or one on a source that reads it, reads tenant, which compares differently at the origin, or whose comparison could not be read: extracted, it compares exactly, so a deny-list term over it could fail open. Change tenant's collation at the origin, keep the gate off tenant, or drop storage= from orders",
            why: "why extract-collation-unacknowledged",
         },
         {
            code: "extract-collation-unsupported",
            message: "code says extract-collation-unsupported",
            why: "why extract-collation-unsupported",
         },
         // With no cast offered, an unconstrained numeric is refused.
         {
            code: "extract-numeric-unconstrained",
            message: "avg says extract-numeric-unconstrained",
            why: "why extract-numeric-unconstrained",
         },
      ]);
   });
});

describe("the keys a storage= declaration carries onto its extract", () => {
   const rows =
      "source: orders is pg.table('public.orders') -> { select: id, seq }";
   /** The rewritten note, findings and key warnings of `note` over `orders`, its note on line 1. */
   const rewrite = async (note: string) => {
      const s = await scan({ "m.malloy": `${note}\n${rows}\n` });
      return {
         note: s.texts?.get("m.malloy")?.split("\n")[0],
         findings: s.findings.map((f) => [f.code, f.line, f.message]),
         warnings: (s.storageWarnings ?? []).map((w) => w.message),
         declarations: s.declarations,
      };
   };
   const into = () =>
      `#(extract) into="credible.m__orders__${hex("m.malloy")}"`;

   it("translates a merge_key= naming one column into the one-item list #(extract) takes, with a warning", async () => {
      for (const [note, authored, written] of [
         [
            '#@ persist storage="lake" refresh="incremental" watermark="seq" merge_key="id"',
            '#@ persist storage="lake"',
            '"id"',
         ],
         [
            '#(materialize) storage="lake" refresh="incremental" watermark="seq" merge_key=id',
            '#(materialize) storage="lake"',
            '"id"',
         ],
         [
            '#@ persist { storage="lake" refresh="incremental" watermark="seq" merge_key=" id " }',
            '#@ persist storage="lake"',
            '" id "',
         ],
         [
            '#@ persist storage="lake" refresh="incremental" watermark="seq" merge_key=[" id"]',
            '#@ persist storage="lake"',
            '[" id"]',
         ],
      ]) {
         const r = await rewrite(note);
         expect(r.findings).toEqual([]);
         expect(r.note).toBe(
            `${into()} refresh="incremental" watermark="seq" merge_key=["id"]`,
         );
         expect(r.declarations[0].incrementalBuild).toEqual({
            watermark: "seq",
            mergeKey: "id",
         });
         expect(r.warnings).toEqual([
            `m.malloy:1: [storage-rewritten-key] orders: on ${authored}, merge_key=${written} is carried onto its extract as merge_key=["id"], the list form #(extract) takes: write it so.`,
         ]);
      }
   });

   it("leaves a merge_key= already in the list form as written, with no warning", async () => {
      const r = await rewrite(
         '#@ persist storage="lake" refresh="incremental" watermark="seq" merge_key=["id"]',
      );
      expect(r.findings).toEqual([]);
      expect(r.warnings).toEqual([]);
   });

   it("translates camelCase queryMetadata into query_metadata, with a warning, and carries it onto the extract", async () => {
      for (const [note, authored] of [
         [
            '#@ persist storage="lake" queryMetadata.team="growth" queryMetadata.tier="gold"',
            '#@ persist storage="lake"',
         ],
         [
            '#(materialize) storage="lake" queryMetadata { team="growth" tier="gold" }',
            '#(materialize) storage="lake"',
         ],
      ]) {
         const r = await rewrite(note);
         expect(r.findings).toEqual([]);
         expect(r.note).toBe(
            `${into()} query_metadata.team="growth" query_metadata.tier="gold"`,
         );
         expect(r.declarations[0].queryMetadata).toEqual({
            team: "growth",
            tier: "gold",
         });
         expect(r.warnings).toEqual([
            `m.malloy:1: [storage-rewritten-key] orders: on ${authored}, queryMetadata is read as query_metadata, its spelling now, and its labels ride its extract's origin reads: write query_metadata.`,
         ]);
      }
   });

   it("still fails the load for a form with more than one reading, naming the declaration as written, at its line", async () => {
      const cases: [string, string, string][] = [
         [
            '#@ persist storage="lake" refresh="incremental" watermark="seq" merge_key=["id","seq"]',
            "extract-merge-key-invalid",
            '#@ persist storage="lake" on orders (m.malloy:1): merge_key= names one output column: compound keys are not supported on extracts yet, so write one, as merge_key=["order_id"]',
         ],
         [
            '#(materialize) storage="lake" refresh="incremental" watermark="seq" merge_key="id,seq"',
            "extract-invalid",
            '#(materialize) storage="lake" on orders (m.malloy:1): merge_key= names one output column, as merge_key=["order_id"]',
         ],
         [
            '#@ persist storage="lake" refresh="incremental" watermark="seq" merge_key=["id"] lookback="2 days"',
            "extract-invalid",
            `#@ persist storage="lake" on orders (m.malloy:1): lookback= is a positive duration for a date or timestamp watermark (a whole number and one unit, s, m, h, d or w, such as lookback="2d"), or a number in the column's own units for a numeric one, such as lookback=100`,
         ],
      ];
      for (const [note, code, message] of cases) {
         const r = await rewrite(note);
         expect(r.findings).toEqual([[code, 0, message]]);
      }
      const both = await rewrite(
         '#@ persist storage="lake" query_metadata.team="a" queryMetadata.team="b"',
      );
      expect(both.findings).toEqual([
         [
            "extract-invalid",
            0,
            `#@ persist storage="lake" on orders (m.malloy:1): it declares both query_metadata (line 1) and queryMetadata (line 1), so which labels its extract's reads carry cannot be decided: keep query_metadata`,
         ],
      ]);
   });

   it("carries freshness.max=, and drops every other key an extract does not read with a warning, never silently", async () => {
      for (const authored of [
         '#@ persist storage="lake"',
         '#(materialize) storage="lake"',
      ]) {
         const r = await rewrite(
            `${authored} freshness.window="1h" freshness.max="1d" freshness.fallback="live" freshness.ttl="2h" query_metadata="x" query_metadata.team="a" query_metadata.deep.leaf="b"`,
         );
         expect(r.findings).toEqual([]);
         expect(r.note).toBe(
            `${into()} freshness.window="1h" freshness.max="1d" query_metadata.team="a"`,
         );
         expect(r.declarations[0]).toMatchObject({
            freshnessMax: "1d",
            queryMetadata: { team: "a" },
         });
         const at = `m.malloy:1: [storage-rewritten-key] orders: on ${authored}`;
         expect(r.warnings).toEqual([
            `${at}, freshness.fallback="live" is dropped: an extract is never answered live, so remove it.`,
            `${at}, freshness.ttl="2h" is dropped: an extract takes only freshness.window= and freshness.max=, so remove it.`,
            `${at}, query_metadata="x" is dropped: an extract's query metadata holds only name="value" properties, so write it as one.`,
            `${at}, query_metadata.deep { … } is dropped: an extract's query metadata holds only name="value" properties, so write it as one.`,
         ]);
      }
   });

   it("cites the line of the note that writes each key, when a declaration's keys are split over notes", async () => {
      const s = await scan({
         "m.malloy": `#@ persist storage="lake"
#@ refresh="incremental" watermark="seq" merge_key="id"
${rows}

#(materialize) storage="lake"
#(materialize) refresh="incremental" watermark="seq" merge_key=["id","seq"]
source: other is pg.table('public.orders') -> { select: id, seq }
`,
      });
      expect(s.storageWarnings?.map((w) => w.message)).toEqual([
         'm.malloy:2: [storage-rewritten-key] orders: on #@ persist storage="lake", merge_key="id" is carried onto its extract as merge_key=["id"], the list form #(extract) takes: write it so.',
      ]);
      expect(s.findings.map((f) => [f.code, f.line, f.message])).toEqual([
         [
            "extract-merge-key-invalid",
            5,
            '#(materialize) storage="lake" on other (m.malloy:6): merge_key= names one output column: compound keys are not supported on extracts yet, so write one, as merge_key=["order_id"]',
         ],
      ]);
   });

   it("honours a later note's deletion of a key, as the tag parser does", async () => {
      for (const [notes, rest] of [
         [
            '#@ persist storage="lake" refresh="full" freshness.window="1h"\n#@ -refresh',
            ' freshness.window="1h"',
         ],
         [
            '#@ persist { storage="lake" refresh="full" }\n#@ persist { -refresh }',
            "",
         ],
         [
            '#(materialize) storage="lake" refresh="full"\n#(materialize) -refresh',
            "",
         ],
      ]) {
         const s = await scan({ "m.malloy": `${notes}\n${rows}\n` });
         expect(s.findings).toEqual([]);
         expect(s.storageWarnings ?? []).toEqual([]);
         expect(s.texts?.get("m.malloy")?.split("\n")[0]).toBe(
            `#(extract) into="credible.m__orders__${hex("m.malloy")}"${rest}`,
         );
      }
   });

   it("cites a key's own note, never one where its name only appears in a value", async () => {
      const s = await scan({
         "m.malloy": `#@ persist storage="lake" watermark="refresh"
#@ refresh="sometimes"
${rows}
`,
      });
      expect(s.findings.map((f) => [f.line, f.message])).toEqual([
         [
            1,
            '#@ persist storage="lake" on orders (m.malloy:2): refresh= is incremental or full, as refresh="incremental" watermark="updated_at"',
         ],
      ]);
   });

   it("decides every path its route can write, at any depth: carried, dropped with a warning at its line, or refused", async () => {
      type Outcome = {
         /** What the rewritten note holds, in order. */
         note?: string;
         queryMetadata?: Record<string, string>;
         /** Each dropped or translated path, as its warning shows it. */
         warned?: string[];
         /** The code the load fails with. */
         fails?: string;
      };
      const inc = 'refresh="incremental" watermark="seq"';
      /** Every key the cases below cover; each route's key set must be in it. */
      const covered = new Set<string>();
      const cases: [keys: string, outcome: Outcome][] = [
         ['name="analytics.kept"', { note: "" }],
         ['refresh="full"', { note: 'refresh="full"' }],
         [inc, { note: inc }],
         ['watermark="seq"', { fails: "extract-invalid" }],
         [`${inc} merge_key=["id"]`, { note: `${inc} merge_key=["id"]` }],
         [
            `${inc} merge_key="id"`,
            { note: `${inc} merge_key=["id"]`, warned: ['merge_key="id"'] },
         ],
         [
            `${inc} merge_key=["id"] lookback="2d"`,
            { note: `${inc} merge_key=["id"] lookback="2d"` },
         ],
         ['freshness.window="1h"', { note: 'freshness.window="1h"' }],
         ['freshness.max="1d"', { note: 'freshness.max="1d"' }],
         [
            'freshness.fallback="live"',
            { warned: ['freshness.fallback="live"'] },
         ],
         ['freshness.zz="1h"', { warned: ['freshness.zz="1h"'] }],
         ['freshness="1h"', { warned: ['freshness="1h"'] }],
         ['freshness.max.a="1"', { warned: ['freshness.max.a="1"'] }],
         [
            'freshness.window="1h" freshness.window.extra="1"',
            {
               note: 'freshness.window="1h"',
               warned: ['freshness.window.extra="1"'],
            },
         ],
         [
            'query_metadata.team="a"',
            { note: 'query_metadata.team="a"', queryMetadata: { team: "a" } },
         ],
         [
            'queryMetadata.team="a"',
            {
               note: 'query_metadata.team="a"',
               queryMetadata: { team: "a" },
               warned: ["queryMetadata"],
            },
         ],
         ["query_metadata.n=5", { fails: "query-metadata-invalid" }],
         ['query_metadata.`a-b`="x"', { warned: ['query_metadata.a-b="x"'] }],
         ['query_metadata="x"', { warned: ['query_metadata="x"'] }],
         [
            'query_metadata.deep.leaf="b"',
            { warned: ["query_metadata.deep { … }"] },
         ],
         ['inline=["c"]', { fails: "extract-invalid" }],
         ["lookback", { warned: ["lookback"] }],
         ["refresh", { warned: ["refresh"] }],
         [
            'refresh="full" refresh.extra="1"',
            { note: 'refresh="full"', warned: ['refresh.extra="1"'] },
         ],
         [
            `${inc} merge_key=["id"] merge_key.x="1"`,
            { note: `${inc} merge_key=["id"]`, warned: ['merge_key.x="1"'] },
         ],
         ['name="kept" name.x="1"', { note: "", warned: ['name.x="1"'] }],
         ['storage.x="1"', { warned: ['storage.x="1"'] }],
         ['bogus="1"', { warned: ['bogus="1"'] }],
         ['bogus { a="1" }', { warned: ["bogus { … }"] }],
      ];
      const persistOnly: [string, Outcome][] = [
         ['persist { refresh="full" }', { note: 'refresh="full"' }],
         [
            'persist { refresh.extra="1" refresh="full" }',
            { note: 'refresh="full"', warned: ['persist.refresh.extra="1"'] },
         ],
         [
            'persist { refresh="full" } refresh="full"',
            { fails: "extract-invalid" },
         ],
         [
            'persist { query_metadata.team="a" } query_metadata.extra="b"',
            {
               note: 'query_metadata.team="a" query_metadata.extra="b"',
               queryMetadata: { team: "a", extra: "b" },
            },
         ],
         ['persist { bogus="1" }', { warned: ['persist.bogus="1"'] }],
      ];
      for (const [route, extra] of [
         ["#@ persist", persistOnly],
         ["#(materialize)", []],
      ] as const) {
         for (const [keys, outcome] of [...cases, ...extra]) {
            for (const m of keys.matchAll(
               /(?<![\w.])([a-z_A-Z]+)(?=[.=\s{]|$)/g,
            )) {
               covered.add(m[1]);
            }
            for (const m of keys.matchAll(/freshness\.([a-z]+)/g)) {
               covered.add(`freshness.${m[1]}`);
            }
            const r = await rewrite(`${route} storage="lake" ${keys}`);
            const got: Outcome = {};
            if (r.findings.length > 0) {
               got.fails = r.findings.map((f) => f[0]).join(",");
            } else {
               const rest = (r.note ?? "").replace(
                  /^#\(extract\) into="[^"]*" ?/,
                  "",
               );
               if (outcome.note !== undefined || rest) got.note = rest;
               if (r.declarations[0]?.queryMetadata) {
                  got.queryMetadata = r.declarations[0].queryMetadata;
               }
               if (r.warnings.length > 0) {
                  got.warned = r.warnings.map((w) => {
                     expect(w).toStartWith(
                        `m.malloy:1: [storage-rewritten-key] orders: on ${route} storage="lake", `,
                     );
                     return w
                        .slice(w.indexOf('storage="lake", ') + 16)
                        .split(/ is (?:dropped|carried|read)/)[0];
                  });
               }
            }
            expect([route, keys, got]).toEqual([route, keys, outcome]);
         }
      }
      for (const key of [...PERSIST_KEYS, ...MATERIALIZE_KEYS]) {
         if (key !== "persist")
            expect([key, covered.has(key)]).toEqual([key, true]);
      }
      for (const key of FRESHNESS_KEYS) {
         expect([key, covered.has(`freshness.${key}`)]).toEqual([key, true]);
      }
   });

   it("keeps failing the same keys on a hand-written #(extract), named as #(extract)", async () => {
      for (const [keys, key] of [
         ['merge_key="id,seq" refresh="incremental" watermark="seq"', ""],
         ['queryMetadata.team="x"', "queryMetadata"],
         ['freshness.fallback="live"', "freshness.fallback"],
      ]) {
         const r = await rewrite(`#(extract) into="credible.orders" ${keys}`);
         expect(r.warnings).toEqual([]);
         expect(r.declarations).toEqual([]);
         expect(r.findings).toHaveLength(1);
         expect(r.findings[0][2]).toStartWith("#(extract) on orders: ");
         if (key) expect(r.findings[0][2]).toContain(`${key}= is not read`);
      }
   });

   it("reads query_metadata on a hand-written #(extract) as a rewritten storage= declaration carries it", async () => {
      const authored = await rewrite(
         '#@ persist storage="lake" query_metadata.team="x" query_metadata { tier="gold" }',
      );
      expect(authored.findings).toEqual([]);
      expect(authored.note).toBe(
         `${into()} query_metadata.team="x" query_metadata.tier="gold"`,
      );
      // The note the rewrite writes, written by hand, plans the same extract.
      const hand = await rewrite(authored.note!);
      expect(hand.findings).toEqual([]);
      expect(hand.warnings).toEqual([]);
      for (const r of [authored, hand]) {
         expect(r.declarations[0].queryMetadata).toEqual({
            team: "x",
            tier: "gold",
         });
      }
      const block = await rewrite(
         '#(extract) into="credible.orders" query_metadata { team="x" tier="gold" }',
      );
      expect(block.declarations[0].queryMetadata).toEqual({
         team: "x",
         tier: "gold",
      });
   });

   it("fails a query_metadata #(extract) cannot read as extract-invalid, with the problem #(materialize) reports for it", async () => {
      const materializeReason = (keys: string) => {
         const text = `#(materialize) storage="lake" ${keys}`;
         return planModelMaterialize({
            orders: {
               sourceID: testSourceID("orders", "pkg", "m.malloy"),
               annotations: {
                  notes: [
                     {
                        text: `${text}\n`,
                        at: {
                           url: testFileURL("pkg", "m.malloy"),
                           range: {
                              start: { line: 0, character: 0 },
                              end: { line: 0, character: text.length },
                           },
                        },
                     },
                  ],
               },
               fields: [{ name: "id", type: "number" }],
            } as never,
         }).refused[0]?.reason;
      };
      for (const [keys, problem, code] of [
         [
            'query_metadata="x"',
            '`query_metadata` takes properties, as `query_metadata.<name>="…"`',
            "extract-invalid",
         ],
         [
            'query_metadata.deep.leaf="b"',
            "`query_metadata.deep` must be a plain name with a string value",
            "query-metadata-invalid",
         ],
         [
            'query_metadata.`a-b`="x"',
            "`query_metadata.a-b` must be a plain name with a string value",
            "query-metadata-invalid",
         ],
      ]) {
         const r = await rewrite(`#(extract) into="credible.orders" ${keys}`);
         // A property name that is not plain names the rename, at its note.
         const rename =
            code === "query-metadata-invalid"
               ? "; rename it to a plain name: a letter or underscore, then letters, digits and underscores"
               : "";
         expect([keys, r.findings.map((f) => [f[0], f[2]])]).toEqual([
            keys,
            [[code, `#(extract) on orders: ${problem}${rename}`]],
         ]);
         expect([keys, materializeReason(keys)]).toEqual([
            keys,
            `#(materialize) ${problem}`,
         ]);
      }
   });
});

describe("the storage-rewritten warning", () => {
   const rewritten: StorageRewritten = {
      modelPath: "m.malloy",
      line: 3,
      name: "orders",
      subject: "orders",
      destination: "lake",
      into: "credible.m__orders__abcd",
      note: '#(extract) into="credible.m__orders__abcd" freshness.window="1h"',
      authored: '#(materialize) storage="lake"',
      annotationLine: 2,
      keyLines: {},
      generatedFrom: {
         modelPath: "m.malloy",
         annotation: "materialize",
         sourceName: "orders",
      },
      notApplied: ["#@ -persist on fresh is not applied: fresh reads the copy"],
   };

   it("pins the exact wording: the #(extract) to write, that it is served as that extract, and that it will fail the load in a future release", () => {
      expect(
         storageRewrittenWarning(
            { ...rewritten, notApplied: [] },
            { exact: [], casts: [], orderings: [] },
         ),
      ).toBe(
         'm.malloy:4: [storage-rewritten] orders: `storage="lake"` is retired: write `#(extract) into="credible.m__orders__abcd" freshness.window="1h"`. It is served as that extract now, so it never answers live and answers only once its extract is built; on a host that does not build extracts yet it will not answer. This will fail the load in a future release.',
      );
   });

   it("adds each part that applies", () => {
      expect(
         storageRewrittenWarning(rewritten, {
            exact: ["name", "code"],
            casts: [{ column: "amount", type: "numeric(38,9)" }],
            orderings: ["city"],
            projects: [{ table: "sales.orders", project: "acme-data" }],
         }),
      ).toBe(
         [
            'm.malloy:4: [storage-rewritten] orders: `storage="lake"` is retired: write `#(extract) into="credible.m__orders__abcd" freshness.window="1h"`. It is served as that extract now, so it never answers live and answers only once its extract is built; on a host that does not build extracts yet it will not answer. This will fail the load in a future release.',
            'compare="exact" is inferred on name, code: each compares case-insensitively at the origin, or its comparison could not be read, and the copy compares it exactly.',
            "city orders by code point in the copy, not by the origin's collation.",
            "amount is cast to numeric(38,9): the origin gives it no fixed scale.",
            "sales.orders is read in project acme-data, the connection's default.",
            "#@ -persist on fresh is not applied: fresh reads the copy.",
         ].join(" "),
      );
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
      expect(s.declarations[0].generatedFrom).toBeUndefined();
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
