// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import {
   formatExtractFindings,
   NO_EXTRACTS,
   persistNoteSpans,
   scanExtracts,
   withGeneratedNamesMapped,
} from "./extract_scan";

const dirs: string[] = [];

function pkg(files: Record<string, string>): string {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "extract-scan-"));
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

const SHAPE = `#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is pg.table('public.orders') -> {
  select: id, account_id
    #(column) compare="exact"
    name, amount
}

source: orders is credible.table('orders') extend { measure: revenue is amount.sum() }
`;

describe("the extract pre-pass", () => {
   it("reads the design's shape", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({ "m.malloy": SHAPE }),
      });
      expect(scan.findings).toEqual([]);
      expect(scan.declarations).toHaveLength(1);
      const [d] = scan.declarations;
      expect(d).toMatchObject({
         modelPath: "m.malloy",
         queryName: "orders_extract",
         connection: "credible",
         target: "orders",
         targetKind: "query",
         exactCompare: ["name"],
         freshnessWindow: "1h",
         readsConnections: ["pg"],
         ancestors: [],
         compileQueryName: "orders_extract",
      });
      // Its notes, the #(column) ones included, are not its text.
      expect(d.queryText).toBe(
         "orders_extract is pg . table ( 'public.orders' ) -> { select: id , account_id name , amount }",
      );
   });

   it("finds nothing, cheaply, in a package with no extract", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": "source: s is duckdb.table('t.csv')",
            "n.malloy": "#(materialize)\nsource: t is s",
         }),
      });
      expect(scan).toEqual({ declarations: [], findings: [] });
   });

   it("merges a declaration written over several notes, as Malloy merges the route", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `#(extract) into="credible.orders"
// a comment between
#(extract) freshness.window="1h"
#(extract) freshness.max="1d"
query: orders_extract is pg.table('public.orders') -> { select: * }
`,
         }),
      });
      expect(scan.findings).toEqual([]);
      expect(scan.declarations[0]).toMatchObject({
         target: "orders",
         freshnessWindow: "1h",
         freshnessMax: "1d",
      });
   });

   it("reads a block note, and a query block's note applies to each query in it", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `#|(extract)
  into="credible.orders"
  freshness.window="1h"
|#
query: orders_extract is pg.table('public.orders') -> { select: * }

query:
  #(extract) into="credible.a" freshness.window="2h"
  a_extract is pg.table('public.a') -> { select: * },
  plain is pg.table('public.b') -> { select: * }
`,
         }),
      });
      expect(scan.findings).toEqual([]);
      expect(
         scan.declarations.map((d) => [
            d.queryName,
            d.target,
            d.freshnessWindow,
         ]),
      ).toEqual([
         ["a_extract", "a", "2h"],
         ["orders_extract", "orders", "1h"],
      ]);
   });

   it("reads notes written around `is`", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `query: orders_extract
  #(extract) into="credible.orders" freshness.window="1h"
  is pg.table('public.orders') -> { select: * }
`,
         }),
      });
      expect(scan.declarations.map((d) => d.target)).toEqual(["orders"]);
   });

   it("records each extract's query statement as the end of its own text, a chained extract's included", async () => {
      // The binder shares the definitions before that statement among the
      // extracts over one source; a text that no longer ends with it is
      // translated whole, which loses the sharing without an error. The
      // chained extract calls a view target by name, so the scan rewrites its
      // query statement to read that target's copy.
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `source: base is pg.table('public.orders') extend {
  #(extract) into="credible.by_acct"
  view: by_acct is { group_by: account_id }
}
#(extract) into="credible.flat"
query: flat_extract is pg.table('public.orders') -> { select: id, account_id }
#(extract) into="credible.head"
query: head_extract is base -> by_acct -> { select: account_id }
`,
         }),
      });
      expect(scan.findings).toEqual([]);
      // On a line of its own: after the definitions, or the whole text when
      // the query reads no definition.
      const ends = scan.declarations.map((d) => [
         d.queryName,
         d.compileQuery !== undefined &&
            (d.compileText === d.compileQuery ||
               d.compileText.endsWith(`\n${d.compileQuery}`)),
      ]);
      expect(ends.sort()).toEqual(
         scan.declarations.map((d) => [d.queryName, true]).sort(),
      );
      const head = scan.declarations.find(
         (d) => d.queryName === "head_extract",
      );
      expect(head?.compileQuery).not.toBe(`query: ${head?.queryText}`);
   });

   it("follows imports for ancestors, a selective import's rename included", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "base.malloy": `source: base_orders is pg.table('public.orders') extend {
  dimension: big is amount > 100
  join_one: acct is accounts on account_id = acct.id
}
source: accounts is wh.table('public.accounts')
source: unrelated is other.table('x')
`,
            "sub/m.malloy": `import { b is base_orders } from '../base.malloy'
#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is b -> { select: id, big }
`,
         }),
      });
      expect(scan.findings).toEqual([]);
      const [d] = scan.declarations;
      expect(d.modelPath).toBe("sub/m.malloy");
      expect(d.ancestors.map((a) => [a.name, a.modelPath])).toEqual([
         ["accounts", "base.malloy"],
         ["base_orders", "base.malloy"],
      ]);
      expect(d.readsConnections).toEqual(["pg", "wh"]);
      // The query alone, its ancestors first, the rename as the query spells it.
      const lines = d.compileText.split("\n");
      expect(lines[0]).toStartWith("source: accounts is wh");
      expect(lines[1]).toStartWith("source: base_orders is pg");
      expect(lines[2]).toBe("source: b is base_orders");
      expect(lines[3]).toStartWith("query: orders_extract is b ->");
      expect(d.compileText).not.toContain("unrelated");
   });

   it("compiles the query under its files' compiler flags", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `##! experimental.sql_functions\n${SHAPE}`,
         }),
      });
      expect(scan.declarations[0].compileText).toStartWith(
         "##! experimental.sql_functions\nquery: orders_extract is",
      );
   });

   it("reads an ancestor's text without its notes, comments or layout", async () => {
      const text = (dimension: string) => `#(doc) the base
source: base_orders is pg.table('public.orders') extend {
  ${dimension}
}
#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is base_orders -> { select: * }
`;
      const a = await scanExtracts({
         packagePath: pkg({
            "m.malloy": text("dimension: big is amount > 100"),
         }),
      });
      const b = await scanExtracts({
         packagePath: pkg({
            "m.malloy": text(
               "// why\n  dimension:   big is amount > 100 -- trailing",
            ).replace("#(doc) the base", "#(doc) reworded"),
         }),
      });
      const c = await scanExtracts({
         packagePath: pkg({
            "m.malloy": text("dimension: big is amount > 200"),
         }),
      });
      expect(a.declarations[0].ancestors).toEqual(b.declarations[0].ancestors);
      expect(a.declarations[0].ancestors).not.toEqual(
         c.declarations[0].ancestors,
      );
   });

   it("lets a definition read, alias or refine an extract query: each reads its stored copy", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `${SHAPE}
query: q_refined is orders_extract + { limit: 10 }
query: q_alias is orders_extract
query: q_read is orders_extract -> { aggregate: n is count() }
`,
            "n.malloy": `import "m.malloy"\nquery: again is orders_extract + { limit: 1 }`,
         }),
      });
      expect(scan.findings).toEqual([]);
      expect(scan.declarations.map((d) => d.queryName)).toEqual([
         "orders_extract",
      ]);
   });

   it("refuses a declaration it cannot bind, each with its own code", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `#(extract) into="credible.a" freshness.window="1h"
source: s is pg.table('t')

#(extract) into="credible.b" freshness.window="1h" storage="credible"
query: b_extract is pg.table('t') -> { select: * }

#(extract) into="credible.c" freshness.window="1h" freshness.fallback="live"
query: c_extract is pg.table('t') -> { select: * }

#(extract) into="orders" freshness.window="1h"
query: d_extract is pg.table('t') -> { select: * }

#(extract) into="credible.e"
query: e_extract is pg.table('t') -> { select: * }

#(extract) into="credible.f" freshness.window="soon"
query: f_extract is pg.table('t') -> { select: * }

#(extract) into="credible.g" freshness.window="1d" freshness.max="1h"
query: g_extract is pg.table('t') -> { select: * }
`,
         }),
      });
      // A window is optional: e_extract, with none, binds.
      expect(scan.declarations.map((d) => d.queryName)).toEqual(["e_extract"]);
      expect(scan.findings.map((f) => f.code)).toEqual([
         "extract-not-query",
         "extract-unknown-key",
         "extract-unknown-key",
         "extract-into-invalid",
         "extract-invalid",
         "extract-invalid",
      ]);
      expect(scan.findings.at(-1)?.message).toBe(
         "#(extract) on g_extract: freshness.max= is shorter than its freshness window (1d): an extract would fail before it is ever stale",
      );
      // A finding made once into= has parsed carries its target; the
      // into-invalid one, and the key checks before it parses, carry none.
      expect(scan.findings.map((f) => f.into)).toEqual([
         undefined,
         undefined,
         undefined,
         undefined,
         undefined,
         { connection: "credible", table: "g" },
      ]);
   });

   it("reads an incremental extract's keys, and refuses each that is wrong", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `#(extract) into="credible.a" freshness.window="1h" refresh="incremental" watermark="updated_at" merge_key="id" lookback="2d"
query: a_extract is pg.table('public.t') -> { select: id, updated_at }

#(extract) into="credible.b" freshness.window="1h" refresh="incremental" watermark="updated_at"
query: b_extract is pg.table('public.t') -> { select: id, updated_at }

#(extract) into="credible.c" freshness.window="1h" refresh="full"
query: c_extract is pg.table('public.t') -> { select: id }

#(extract) into="credible.d" freshness.window="1h" refresh="incremental"
query: d_extract is pg.table('public.t') -> { select: id }

#(extract) into="credible.e" freshness.window="1h" watermark="updated_at"
query: e_extract is pg.table('public.t') -> { select: id }

#(extract) into="credible.f" freshness.window="1h" refresh="sometimes" watermark="x"
query: f_extract is pg.table('public.t') -> { select: id }

#(extract) into="credible.g" freshness.window="1h" refresh="incremental" watermark="a.b"
query: g_extract is pg.table('public.t') -> { select: id }

#(extract) into="credible.h" freshness.window="1h" refresh="incremental" watermark="x" lookback="soon"
query: h_extract is pg.table('public.t') -> { select: id }
`,
         }),
      });
      expect(
         scan.declarations.map((d) => [d.queryName, d.incrementalBuild]),
      ).toEqual([
         [
            "a_extract",
            {
               watermark: "updated_at",
               mergeKey: "id",
               lookback: "2d",
            },
         ],
         ["b_extract", { watermark: "updated_at" }],
         ["c_extract", undefined],
      ]);
      expect(scan.findings.map((f) => [f.code, f.message])).toEqual([
         [
            "extract-invalid",
            '#(extract) on d_extract: refresh="incremental" needs watermark=, the output column each delta is bounded on, as watermark="updated_at"',
         ],
         [
            "extract-invalid",
            '#(extract) on e_extract: watermark= is read only with refresh="incremental"',
         ],
         [
            "extract-invalid",
            '#(extract) on f_extract: refresh= is incremental or full, as refresh="incremental" watermark="updated_at"',
         ],
         [
            "extract-invalid",
            '#(extract) on g_extract: watermark= names one output column, as watermark="updated_at"',
         ],
         [
            "extract-invalid",
            '#(extract) on h_extract: lookback= is a positive duration for a date or timestamp watermark (a whole number and one unit, s, m, h, d or w, such as lookback="2d"), or a number in the column\'s own units for a numeric one, such as lookback=100',
         ],
      ]);
   });

   it("reads merge_key= as a one-item list, and refuses a compound key", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `#(extract) into="credible.a" freshness.window="1h" refresh="incremental" watermark="updated_at" merge_key=["id"] lookback=100
query: a_extract is pg.table('public.t') -> { select: id, updated_at }

#(extract) into="credible.b" freshness.window="1h" refresh="incremental" watermark="updated_at" merge_key=["id", "region"]
query: b_extract is pg.table('public.t') -> { select: id, region, updated_at }
`,
         }),
      });
      expect(
         scan.declarations.map((d) => [d.queryName, d.incrementalBuild]),
      ).toEqual([
         [
            "a_extract",
            { watermark: "updated_at", mergeKey: "id", lookback: "100" },
         ],
      ]);
      expect(scan.findings.map((f) => [f.code, f.message])).toEqual([
         [
            "extract-merge-key-invalid",
            '#(extract) on b_extract: merge_key= names one output column: compound keys are not supported on extracts yet, so write one, as merge_key=["order_id"]',
         ],
      ]);
   });

   it("refuses two extracts into one target, wherever they are declared", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": SHAPE,
            "n.malloy": `#(extract) into="credible.ORDERS" freshness.window="1h"
query: again is pg.table('public.orders') -> { select: id }`,
         }),
      });
      expect(scan.declarations).toEqual([]);
      expect(scan.findings.map((f) => [f.code, f.modelPath])).toEqual([
         ["extract-target-duplicate", "m.malloy"],
         ["extract-target-duplicate", "n.malloy"],
      ]);
      // Case-insensitively, each naming its target as it is declared.
      expect(scan.findings.map((f) => f.message)).toEqual([
         "orders_extract extracts into credible.orders, as again (n.malloy) does: give each extract its own into= target",
         "again extracts into credible.ORDERS, as orders_extract (m.malloy) does: give each extract its own into= target",
      ]);
      expect(scan.findings.map((f) => f.into)).toEqual([
         { connection: "credible", table: "orders" },
         { connection: "credible", table: "ORDERS" },
      ]);
   });

   it("takes an into= of identifiers (a letter or underscore, then letters, digits and underscores), and words its refusal as the contract does", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `#(extract) into="credible._2024_orders" freshness.window="1h"
query: a_extract is pg.table('public.t') -> { select: * }

#(extract) into="credible.2024_orders" freshness.window="1h"
query: d_extract is pg.table('public.t') -> { select: * }

#(extract) into="credible.orders-x" freshness.window="1h"
query: b_extract is pg.table('public.t') -> { select: * }

#(extract) into="credible.c" freshness.window="1h" freshness.max="soon"
query: c_extract is pg.table('public.t') -> { select: * }
`,
         }),
      });
      expect(scan.declarations.map((d) => d.target)).toEqual(["_2024_orders"]);
      expect(scan.findings.map((f) => [f.code, f.message])).toEqual([
         [
            "extract-into-invalid",
            `#(extract) on d_extract: into= must name a managed database's connection and a table on it, each a letter or underscore followed by letters, digits and underscores, as into="credible.orders"`,
         ],
         [
            "extract-into-invalid",
            `#(extract) on b_extract: into= must name a managed database's connection and a table on it, each a letter or underscore followed by letters, digits and underscores, as into="credible.orders"`,
         ],
         [
            "extract-invalid",
            `#(extract) on c_extract: freshness.max has a freshness.max= that is not a positive duration: write a whole number greater than zero and one unit (s, m, h, d or w), such as freshness.max="24h"`,
         ],
      ]);
   });

   it("finds nothing in a .sql() source on a connection the package extracts into", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": SHAPE,
            "n.malloy": `source: a is pg.table('public.t')

source: s is credible.sql("SELECT 1 AS n")
`,
         }),
      });
      expect(scan.findings).toEqual([]);
   });

   it("reads an extract's .sql() on the connection it extracts into as a read outside a chain", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `${SHAPE}
#(extract) into="credible.c"
query: c_extract is credible.sql("SELECT 1 AS n") -> { select: n }
`,
         }),
      });
      const chained = scan.declarations.find(
         (d) => d.queryName === "c_extract",
      );
      expect(chained?.unchainedRead).toEqual({
         connection: "credible",
         shown: "credible.sql(…)",
      });
   });

   it("reads a what-if's text in place of the file on disk", async () => {
      const dir = pkg({ "m.malloy": SHAPE });
      const scan = await scanExtracts({
         packagePath: dir,
         overlay: new Map([
            [
               "m.malloy",
               SHAPE.replace('"credible.orders"', '"credible.orders2"'),
            ],
            [
               "new.malloy",
               `#(extract) into="credible.c" freshness.window="1h"\nquery: c_extract is pg.table('c') -> { select: * }`,
            ],
         ]),
      });
      expect(scan.declarations.map((d) => d.target)).toEqual(["orders2", "c"]);
   });

   it("reads a .sql() origin by its text, and records the tables an extract reads for the binding to check", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `source: base is pg.table('orders') extend { dimension: big is amount > 1 }
#(extract) into="credible.a" freshness.window="1h"
query: a_extract is base -> { select: * }
#(extract) into="credible.b" freshness.window="1h"
query: b_extract is pg.sql("SELECT * FROM orders") -> { select: * }
#(extract) into="credible.d" freshness.window="1h"
query: d_extract is credible.table('customers') -> { select: * }
`,
         }),
      });
      expect(scan.findings).toEqual([]);
      // A connection the package extracts into is bound, and not recorded.
      const a = scan.declarations.find((d) => d.queryName === "a_extract");
      expect(a?.tableReads?.map((r) => [r.connection, r.path])).toEqual([
         ["pg", "orders"],
      ]);
      const b = scan.declarations.find((d) => d.queryName === "b_extract");
      expect(b?.queryText).toContain(`"SELECT * FROM orders"`);
      expect(b?.readsConnections).toEqual(["pg"]);
      const d = scan.declarations.find((x) => x.queryName === "d_extract");
      expect(d?.tableReads).toEqual([]);
   });

   it("extracts a view and a query-shaped source, and refuses a table-shaped source", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `source: orders is pg.table('public.orders') extend {
  #(extract) into="credible.by_name"
  view: by_name is {
    group_by:
      #(column) compare="exact"
      name
    aggregate: n is count()
  }
  view: other is { group_by: id }
}

#(extract) into="credible.recent"
source: recent is orders -> { select: id, name; where: id > 10 } extend {
  measure: c is count()
}

#(extract) into="credible.flat"
source: flat is pg.table('public.orders')
`,
         }),
      });
      expect(scan.findings).toEqual([
         {
            code: "extract-not-query",
            modelPath: "m.malloy",
            line: 17,
            message:
               "#(extract) on source flat: an extract annotates a query-shaped target (a named query, a view, or a source written as a query, as source: flat is … -> { select: … }), never a table-shaped source",
         },
      ]);
      const view = scan.declarations.find((d) => d.targetKind === "view")!;
      expect(view).toMatchObject({
         queryName: "orders.by_name",
         sourceName: "orders",
         viewName: "by_name",
         target: "by_name",
         exactCompare: ["name"],
         compileQueryName: "__publisher_extract_query",
         readsConnections: ["pg"],
      });
      expect(view.compileText.split("\n").at(-1)).toBe(
         "query: __publisher_extract_query is orders -> by_name",
      );
      expect(view.ancestors.map((a) => a.name)).toEqual(["orders"]);
      const source = scan.declarations.find((d) => d.targetKind === "source")!;
      expect(source).toMatchObject({
         queryName: "recent",
         sourceName: "recent",
         target: "recent",
      });
      // Its query, never the extension a reader adds over the copy.
      expect(source.queryText).toBe(
         "__publisher_extract_query is orders -> { select: id , name ; where: id > 10 }",
      );
   });

   it("refuses a view that refines or nests a view target, which would run it live", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `source: orders is pg.table('public.orders') extend {
  #(extract) into="credible.by_name"
  view: by_name is { group_by: name }
  view: top is by_name + { limit: 3 }
  view: nested is { group_by: id; nest: by_name }
}
`,
         }),
      });
      expect(scan.findings.map((f) => [f.code, f.line, f.message])).toEqual([
         [
            "extract-refined",
            3,
            "top refines or nests by_name, an extract's target, so it would run by_name live: query it as run: orders -> by_name, or read the extract through its target's .table()",
         ],
         [
            "extract-refined",
            4,
            "nested refines or nests by_name, an extract's target, so it would run by_name live: query it as run: orders -> by_name, or read the extract through its target's .table()",
         ],
      ]);
   });

   it("reads an import by the package's own folder as the plain import", async () => {
      const scanOf = async (prefix: (root: string) => string) => {
         const root = pkg({
            "lib/base.malloy": `source: base is pg.table('public.orders') extend {
  #(extract) into="credible.by_acct"
  view: by_acct is { group_by: account_id }
}
#(extract) into="credible.recent"
query: recent is base -> { select: id }
`,
         });
         fs.writeFileSync(
            path.join(root, "m.malloy"),
            `import "${prefix(root)}lib/base.malloy"
query: r_head is base -> by_acct
query: r_refined is recent + { limit: 3 }
query: r_nest is base -> { nest: by_acct }
`,
         );
         const { findings, rewrites } = await scanExtracts({
            packagePath: root,
         });
         return {
            findings: findings.map((f) => [f.code, f.modelPath, f.message]),
            rewritten: (rewrites?.get("m.malloy") ?? []).map((r) => r.text),
         };
      };
      const plain = await scanOf(() => "");
      // The call of the view target reads the copy, and the nest is refused.
      expect(plain.rewritten).not.toEqual([]);
      expect(plain.findings.map(([code]) => code)).toEqual(["extract-refined"]);
      expect(await scanOf((root) => `../${path.basename(root)}/`)).toEqual(
         plain,
      );
      expect(await scanOf((root) => `${pathToFileURL(root).href}/`)).toEqual(
         plain,
      );
   });

   it("re-roots a model's call of a view target at a definition's head, and refuses every other use of it", async () => {
      const text = `source: base is pg.table('public.orders') extend {
  #(extract) into="credible.by_acct"
  view: by_acct is { group_by: account_id }
}
source: pnarrow is base extend { where: account_id = 1 }
source: pother is pg.table('public.orders') extend {
  view: by_acct is { group_by: name }
  view: nests_own is { nest: by_acct }
}
query: r_head is base -> by_acct
source: s_head is base -> by_acct
query: r_more is base -> by_acct -> { aggregate: c is count() }
query: other_head is pother -> by_acct
query: r_narrow is pnarrow -> by_acct
query: r_paren is (base) -> by_acct
query: r_extended is base extend { dimension: z is 1 } -> by_acct
query: r_nest is base -> { nest: \`by_acct\` }
`;
      const scan = await scanExtracts({
         packagePath: pkg({ "m.malloy": text }),
      });
      expect(
         scan.findings.map((f) => [f.code, f.message.split(" ")[0]]),
      ).toEqual([
         ["extract-refined", "r_narrow"],
         ["extract-refined", "r_paren"],
         ["extract-refined", "r_extended"],
         ["extract-refined", "r_nest"],
      ]);
      // Each head call reads the generated query, defined after the
      // source's statement on its own last line: no line moves.
      const edits = scan.rewrites?.get("m.malloy") ?? [];
      let compiled = text;
      for (const e of [...edits].sort((a, b) => b.start - a.start)) {
         compiled = compiled.slice(0, e.start) + e.text + compiled.slice(e.end);
      }
      expect(compiled.split("\n").length).toBe(text.split("\n").length);
      expect(compiled).toContain(
         "} query: __publisher_extract__credible__by_acct is credible.table('by_acct') -> { select: *; where: 'publisher-extract-reroot credible.by_acct' = 'publisher-extract-reroot credible.by_acct' }",
      );
      for (const head of ["r_head", "s_head", "r_more"]) {
         expect(compiled).toMatch(
            new RegExp(`${head} is __publisher_extract__credible__by_acct\\b`),
         );
      }
      expect(compiled).toContain("other_head is pother -> by_acct");
   });

   it("refuses an author's definition named with the extracts compile's prefix", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `source: __publisher_extract_mine is pg.table('public.t')
#(extract) into="credible.a"
query: a_extract is pg.table('public.t') -> { select: * }
`,
         }),
      });
      expect(scan.findings.map((f) => f.code)).toEqual(["extract-invalid"]);
   });

   it("scopes a file to its own definitions and its imports' own, never what they import", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "a.malloy": `source: deep is pg.table('public.deep')`,
            "b.malloy": `import "a.malloy"\nsource: mid is deep extend {}`,
            "c.malloy": `import "b.malloy"
#(extract) into="credible.a"
query: a_extract is mid -> { select: * }
#(extract) into="credible.b"
query: b_extract is deep -> { select: * }
`,
         }),
      });
      const byName = Object.fromEntries(
         scan.declarations.map((d) => [
            d.queryName,
            d.ancestors.map((a) => a.name),
         ]),
      );
      // mid reaches deep through b's own import; c does not see deep at all.
      expect(byName.a_extract).toEqual(["deep", "mid"]);
      expect(byName.b_extract).toEqual([]);
   });

   it('reads #(column) compare="exact" on the extract query\'s outputs, and reports every unreadable note on them as the #(column) check would', async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `#(column) compare="nocase"
source: elsewhere is pg.table('public.t')
#(extract) into="credible.a"
query: a_extract is pg.table('public.t') -> {
  select:
    #(column) compare="exact"
    name
    #(column) compare="nocase"
    city
    #(column) compare="exact" type="string"
    zip
    #(column) compare="exact
    street
    #(colum) compare="exact"
    state
}
`,
         }),
      });
      // The package's #(column) check reads the rewritten model, which no
      // longer holds the extract query's body, so the scan reports each
      // unreadable note on an output (M-13), with that check's code and
      // wording; the note on `elsewhere` and the misspelled route are the
      // package checks' own. Only a note that reads cleanly counts.
      expect(scan.findings.map((f) => [f.code, f.line])).toEqual([
         ["column-invalid", 7],
         ["column-unknown-key", 9],
         ["column-unparseable", 11],
      ]);
      expect(scan.findings[0].message).toBe(
         '#(extract) on a_extract: `#(column) compare="nocase"`: compare="nocase" is not read; write compare="exact" (origin, nocase, noaccent, pad and icu.<locale> are reserved), or remove the #(column) note',
      );
      expect(scan.declarations.map((d) => d.exactCompare)).toEqual([]);
   });

   it('reads a #(column) compare="exact" written before a field statement as the field it names', async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `#(extract) into="credible.a"
source: a is pg.table('public.t') -> {
  select: id
  #(column) compare="exact"
  select: name
  select:
    #(column) compare="exact"
    zip
  where: region = 'x'
}
`,
         }),
      });
      expect(scan.findings).toEqual([]);
      expect(scan.declarations.map((d) => d.exactCompare)).toEqual([
         ["name", "zip"],
      ]);
   });

   it("tells an #(extract) payload that does not parse from one that parses but is invalid", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `#(extract) into="credible.a
query: a_extract is pg.table('public.t') -> { select: * }

#(extract) into="credible.b" freshness.window="soon"
query: b_extract is pg.table('public.t') -> { select: * }
`,
         }),
      });
      expect(scan.declarations).toEqual([]);
      expect(formatExtractFindings(scan.findings).split("\n")).toEqual([
         'm.malloy:1: [extract-unparseable] #(extract) on a_extract: the payload does not parse (Unterminated string), so none of its keys can be read: fix its syntax, as #(extract) into="credible.orders"',
         expect.stringMatching(
            /^m\.malloy:5: \[extract-invalid\] #\(extract\) on b_extract: freshness\.window /,
         ),
      ]);
   });

   it("resolves an extract's window from the tag, then the package, never the model file, and checks freshness.max against it", async () => {
      const files = (model: string) => ({
         "publisher.json": JSON.stringify({
            name: "p",
            version: "1.0.0",
            materialization: { freshness: { window: "6h" } },
         }),
         "m.malloy": `${model}
#(extract) into="credible.a" freshness.window="1h"
query: a_extract is pg.table('public.t') -> { select: * }
#(extract) into="credible.b"
query: b_extract is pg.table('public.t') -> { select: * }
#(extract) into="credible.c" freshness.max="3h"
query: c_extract is pg.table('public.t') -> { select: * }
#(extract) into="credible.d" freshness.window="6h" freshness.max="3h"
query: d_extract is pg.table('public.t') -> { select: * }
`,
      });
      for (const model of ["", `## freshness.window="2h"`]) {
         // The model file's ## freshness is no longer a layer (freshness
         // v1): the package's 6h applies with or without it.
         const scan = await scanExtracts({ packagePath: pkg(files(model)) });
         expect(
            scan.declarations.map((d) => [d.queryName, d.freshnessWindow]),
            model,
         ).toEqual([
            ["a_extract", "1h"],
            ["b_extract", "6h"],
         ]);
         // A max under its own tag's window fails the load as
         // `extract-invalid`; under the package default, as the freshness
         // check `freshness-max-below-window`.
         expect(
            scan.findings.map((f) => [f.code, f.message]),
            model,
         ).toEqual([
            [
               "freshness-max-below-window",
               '#(extract) on c_extract: freshness.max="3h" is shorter than the package default window (freshness.window="6h") in publisher.json it takes: the extract would fail before it is ever stale. Raise its freshness.max to at least 6h',
            ],
            [
               "extract-invalid",
               "#(extract) on d_extract: freshness.max= is shorter than its freshness window (6h): an extract would fail before it is ever stale",
            ],
         ]);
      }
      // A max with no window of its own records the package window it is
      // held to, which a policy PATCH re-checks (#2785); one with its own
      // window, or no max, records none.
      const kept = await scanExtracts({
         packagePath: pkg({
            ...files(""),
            "m.malloy": `#(extract) into="credible.a" freshness.max="12h"
query: a_extract is pg.table('public.t') -> { select: * }
#(extract) into="credible.b" freshness.window="1h" freshness.max="12h"
query: b_extract is pg.table('public.t') -> { select: * }
#(extract) into="credible.c"
query: c_extract is pg.table('public.t') -> { select: * }
`,
         }),
      });
      expect(kept.findings).toEqual([]);
      expect(
         kept.declarations.map((d) => [d.queryName, d.packageWindowMax]),
      ).toEqual([
         ["a_extract", { subject: "#(extract) on a_extract", max: "12h" }],
         ["b_extract", undefined],
         ["c_extract", undefined],
      ]);
      // With no layer setting one, an extract has no window: never late.
      const none = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `#(extract) into="credible.a"
query: a_extract is pg.table('public.t') -> { select: * }
`,
         }),
      });
      expect(none.findings).toEqual([]);
      expect(none.declarations[0].freshnessWindow).toBeUndefined();
   });

   it("marks an extract whose query reads a given, or passes through a gated source at any depth, as caller-dependent", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `given: ORG :: string
source: accounts is pg.table('public.accounts')
#(access_filter) "org = $ORG"
source: gated is pg.table('public.secret')
source: orders is pg.table('public.orders') extend {
  join_one: g is gated on id = g.id
}
#(extract) into="credible.a"
query: a_extract is pg.table('public.t') -> { select: *; where: org = $ORG }
#(extract) into="credible.b"
query: b_extract is orders -> { select: id }
#(extract) into="credible.c"
query: c_extract is accounts -> { select: id }
`,
         }),
      });
      expect(scan.findings).toEqual([]);
      const why = Object.fromEntries(
         scan.declarations.map((d) => [d.queryName, d.callerDependent]),
      );
      expect(why).toEqual({
         a_extract:
            "a_extract reads the given $ORG, so its rows depend on the caller: put the gate or the given on a_extract's source, in its extension, or on a source built on a_extract, outside the copied query part",
         b_extract:
            "b_extract reads gated, which is protected by an #(access_filter) gate (its own, a joined source's, or inherited from a source it derives from), so its rows depend on the caller: put the gate or the given on b_extract's source, in its extension, or on a source built on b_extract, outside the copied query part",
         c_extract: undefined,
      });
   });

   it("decides caller-dependence from what a query-shaped source target's copied query reads, never its own gates or its extension", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `##! experimental.givens
given:
  ROLE :: string
given:
  ORG :: string
#(access_filter) "org = 'a'"
source: gated is pg.table('public.secret')
#(extract) into="credible.own"
#(authorize) 'admin' = $ROLE
#(access_filter) org = $ORG
source: own is pg.table('public.t') -> { select: id, org } extend {
  where: org = $ORG
  measure: n is count()
  join_one: g is gated on id = g.id
}
#(extract) into="credible.reads"
source: reads is gated -> { select: id } extend { measure: n is count() }
`,
         }),
      });
      expect(scan.findings).toEqual([]);
      const why = Object.fromEntries(
         scan.declarations.map((d) => [d.target, d.callerDependent]),
      );
      expect(why).toEqual({
         own: undefined,
         reads: "reads reads gated, which is protected by an #(access_filter) gate (its own, a joined source's, or inherited from a source it derives from), so its rows depend on the caller: put the gate or the given on reads's source, in its extension, or on a source built on reads, outside the copied query part",
      });
   });

   it("refuses a chained extract over a gated upstream target, whose per-caller gates it would copy for no caller", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `##! experimental.givens
given:
  ROLE :: string
given:
  ORG :: string
#(extract) into="credible.up"
#(authorize) 'admin' = $ROLE
source: up is pg.table('public.t') -> { select: id, org } extend {
  measure: n is count()
}
#(extract) into="credible.down"
query: down is credible.table('up') -> { select: id }
#(extract) into="credible.deeper"
query: deeper is credible.table('main.down') -> { select: id }
#(extract) into="credible.down_conn"
query: down_conn is credible.table('credible.up') -> { select: id }
#(extract) into="credible.down_full"
query: down_full is credible.table('credible.main.up') -> { select: id }
#(extract) into="credible.up_where"
source: up_where is pg.table('public.t') -> { select: id, org } extend {
  where: org = $ORG
}
#(extract) into="credible.down_where"
query: down_where is credible.table('up_where') -> { select: id }
#(extract) into="credible.open"
source: open is pg.table('public.t') -> { select: id, org } extend {
  measure: n is count()
}
#(extract) into="credible.down_open"
query: down_open is credible.table('open') -> { select: id }
#(extract) into="credible.up_view"
source: up_view is pg.table('public.t') -> { select: id, org } extend {
  measure: mine is count() { where: org = $ORG }
  view: for_me is { where: org = $ORG; group_by: id }
}
#(extract) into="credible.down_view"
query: down_view is credible.table('up_view') -> { select: id }
#(extract) into="credible.up_dim"
source: up_dim is pg.table('public.t') -> { select: id, org } extend {
  dimension: mine is org = $ORG
  where: mine
}
#(extract) into="credible.down_dim"
query: down_dim is credible.table('up_dim') -> { select: id }
#(extract) into="credible.up_twice"
source: up_twice is pg.table('public.t') -> { select: id, org } extend {
  measure: n is count()
} extend {
  where: org = $ORG
}
#(extract) into="credible.down_twice"
query: down_twice is credible.table('up_twice') -> { select: id }
#(extract) into="credible.up_inner"
source: up_inner is pg.table('public.t') extend { dimension: k is 1 } -> {
  select: id, org
} extend {
  where: org = $ORG
}
#(extract) into="credible.down_inner"
query: down_inner is credible.table('up_inner') -> { select: id }
source: orgs is pg.table('public.orgs')
#(extract) into="credible.up_join"
source: up_join is pg.table('public.t') -> { select: id, org } extend {
  join_one: o is orgs on org = o.org and o.owner = $ORG
  where: o.org is not null
}
#(extract) into="credible.down_join"
query: down_join is credible.table('up_join') -> { select: id }
import "j.malloy"
source: owned is pg.table('public.orgs') extend { where: owner = $ORG }
#(extract) into="credible.up_join_def"
source: up_join_def is pg.table('public.t') -> { select: id, org } extend {
  join_one: o is owned on org = o.org
  where: o.org is not null
}
#(extract) into="credible.down_join_def"
query: down_join_def is credible.table('up_join_def') -> { select: id }
#(extract) into="credible.up_imported"
source: up_imported is pg.table('public.t') -> { select: id, org } extend {
  join_one: o is owned_far on org = o.org
  where: o.org is not null
}
#(extract) into="credible.down_imported"
query: down_imported is credible.table('up_imported') -> { select: id }
source: mid_src is pg.table('public.mid') extend {
  join_one: w is owned on org = w.org
}
#(extract) into="credible.up_chain"
source: up_chain is pg.table('public.t') -> { select: id, org } extend {
  join_one: m is mid_src on org = m.org
  where: m.w.org is not null
}
#(extract) into="credible.down_chain"
query: down_chain is credible.table('up_chain') -> { select: id }
source: owned_sql_src is pg.table('public.orgs') extend { where: owner = $ORG }
#(extract) into="credible.up_sqlembed"
source: up_sqlembed is pg.table('public.t') -> { select: id, org } extend {
  join_one: o is pg.sql("""select * from %{ owned_sql_src -> { select: org } }""") on org = o.org
  where: o.org is not null
}
#(extract) into="credible.down_sqlembed"
query: down_sqlembed is credible.table('up_sqlembed') -> { select: id }
source: mid_field is pg.table('public.mid') extend { dimension: owned is 1 }
#(extract) into="credible.up_field"
source: up_field is pg.table('public.t') -> { select: id, org } extend {
  join_one: m is mid_field on org = m.org
}
#(extract) into="credible.down_field"
query: down_field is credible.table('up_field') -> { select: id }
`,
            "j.malloy": `##! experimental.givens
given:
  ORG :: string
source: owned_far is pg.table('public.orgs') extend { where: owner = $ORG }
`,
         }),
      });
      expect(scan.findings).toEqual([]);
      const why = Object.fromEntries(
         scan.declarations.map((d) => [d.target, d.callerDependent]),
      );
      const refused = (q: string, up: string, what: string) =>
         `${q} reads ${up}, an extract whose copy is gated per caller (it reads ${what}), so its rows depend on the caller: copying it again would serve every caller the rows the gate keeps from some. Read ${up} through a gated source, outside the copied query part, rather than copying it`;
      const ownGiven = (up: string) =>
         `the given $ORG, which ${up}'s definition reads (any given ${up}'s definition reads outside its copied query part counts, a dimension no where: reads included, but in a view or a measure)`;
      const joinedGiven = (source: string, up: string) =>
         `the given $ORG, which ${source} reads, read in ${up}'s extension (any given a source its extension reads reads counts)`;
      const upGate =
         "up, which is protected by an #(authorize) gate (its own, a joined source's, or inherited from a source it derives from)";
      expect(why).toEqual({
         // The targets' own gates and givens apply per caller over their copies.
         up: undefined,
         up_where: undefined,
         open: undefined,
         up_view: undefined,
         down: refused("down", "up", upGate),
         deeper: `deeper reads down, which copies up, an extract whose copy is gated per caller (it reads ${upGate}), so its rows depend on the caller: copying it again would serve every caller the rows the gate keeps from some. Read up through a gated source, outside the copied query part, rather than copying it`,
         down_conn: refused("down_conn", "up", upGate),
         down_full: refused("down_full", "up", upGate),
         down_where: refused("down_where", "up_where", ownGiven("up_where")),
         down_open: undefined,
         // A given in a view's or a measure's own filter filters no row of
         // the copy: copying it again copies nothing gated.
         down_view: undefined,
         // A given read anywhere else outside the copied query part: a
         // dimension a where: reads, a second extend, an extend inside the
         // query part before the extension, a join's on.
         up_dim: undefined,
         up_twice: undefined,
         up_inner: undefined,
         up_join: undefined,
         down_dim: refused("down_dim", "up_dim", ownGiven("up_dim")),
         down_twice: refused("down_twice", "up_twice", ownGiven("up_twice")),
         down_inner: refused("down_inner", "up_inner", ownGiven("up_inner")),
         down_join: refused("down_join", "up_join", ownGiven("up_join")),
         // A given a source its extension joins reads, imported or two
         // joins deep: the copy's rows are filtered per caller all the same.
         up_join_def: undefined,
         up_imported: undefined,
         up_chain: undefined,
         down_join_def: refused(
            "down_join_def",
            "up_join_def",
            joinedGiven("owned", "up_join_def"),
         ),
         down_imported: refused(
            "down_imported",
            "up_imported",
            joinedGiven("owned_far", "up_imported"),
         ),
         down_chain: refused(
            "down_chain",
            "up_chain",
            joinedGiven("owned", "up_chain"),
         ),
         // A .sql() embed's source is read; a field named like a source is not.
         up_sqlembed: undefined,
         up_field: undefined,
         down_sqlembed: refused(
            "down_sqlembed",
            "up_sqlembed",
            joinedGiven("owned_sql_src", "up_sqlembed"),
         ),
         down_field: undefined,
      });
   });

   it("refuses through a compose: a copied query over one with a gated argument, and a chained extract over an upstream that joins one reading a given", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `##! experimental.givens
##! experimental.composite_sources
given:
  ORG :: string
#(access_filter) "org = 'a'"
source: gated is pg.table('public.secret')
source: plain is pg.table('public.t')
source: either is compose(plain, gated)
#(extract) into="credible.direct"
query: direct is either -> { select: id }
source: owned is pg.table('public.orgs') extend { where: owner = $ORG }
source: owned_either is compose(pg.table('public.orgs'), owned)
#(extract) into="credible.up_compose"
source: up_compose is pg.table('public.t') -> { select: id, org } extend {
  join_one: o is owned_either on org = o.org
}
#(extract) into="credible.down_compose"
query: down_compose is credible.table('up_compose') -> { select: id }
`,
         }),
      });
      expect(scan.findings).toEqual([]);
      const why = Object.fromEntries(
         scan.declarations.map((d) => [d.target, d.callerDependent]),
      );
      expect(why.direct).toContain(
         "direct reads gated, which is protected by an #(access_filter) gate",
      );
      expect(why.up_compose).toBeUndefined();
      expect(why.down_compose).toContain(
         "down_compose reads up_compose, an extract whose copy is gated per caller",
      );
   });

   it("refuses an extract that reads a gated or given-filtered upstream target by name, as through .table()", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `##! experimental.givens
given:
  ROLE :: string
given:
  ORG :: string
#(extract) into="credible.up"
#(authorize) 'admin' = $ROLE
source: up is pg.table('public.t') -> { select: id, org } extend {
  measure: n is count()
}
#(extract) into="credible.up_where"
source: up_where is pg.table('public.t') -> { select: id, org } extend {
  where: org = $ORG
}
#(extract) into="credible.open"
source: open is pg.table('public.t') -> { select: id, org }
#(extract) into="credible.down"
query: down is up -> { select: id }
#(extract) into="credible.down_where"
query: down_where is up_where -> { select: id }
#(extract) into="credible.down_open"
query: down_open is open -> { select: id }
`,
         }),
      });
      expect(scan.findings).toEqual([]);
      const why = Object.fromEntries(
         scan.declarations.map((d) => [d.target, d.callerDependent]),
      );
      expect(why.down).toContain(
         "down reads up, which is protected by an #(authorize) gate",
      );
      expect(why.down_where).toContain("the given $ORG");
      expect(why.down_open).toBeUndefined();
      // Its compile reads the upstream's copy.
      const downOpen = scan.declarations.find((d) => d.target === "down_open")!;
      expect(downOpen.compileText).toContain(
         "source: open is credible.table('open')",
      );
      expect(downOpen.compileText).not.toContain("public.t");
      // As a .table() chain lists it: the connection of the copy it reads,
      // and not the upstream's origin, which it no longer reads.
      expect(downOpen.readsConnections).toEqual(["credible"]);
      expect(downOpen.ancestors.map((x) => x.name)).toEqual(["open"]);
   });

   it("refuses an extract that nests or joins a view target, and chains one that calls it at its head", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `source: s is pg.table('public.t') extend {
  #(extract) into="credible.va"
  view: v is { group_by: name }
}
#(extract) into="credible.dv"
query: dv is s -> v -> { select: name }
#(extract) into="credible.z"
query: z is s -> { nest: v }
#(extract) into="credible.x"
source: x is pg.table('public.t') -> { select: id, name } extend {
  join_one: j is s -> v on name = j.name
}
`,
         }),
      });
      const refined = scan.findings
         .filter((f) => f.code === "extract-refined")
         .map((f) => f.message.split(",")[0]);
      expect(refined).toEqual(["z refines or nests v", "x refines or nests v"]);
      // The head call is chained through its compile text, never refused.
      const dv = scan.declarations.find((d) => d.target === "dv")!;
      expect(dv.compileText).toContain("credible.table('va')");
   });

   it("refuses a stored table that calls a view target at its head as one over the target, and nothing that only queries it", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `##! experimental.persistence
source: s is pg.table('public.t') extend {
  #(extract) into="credible.vt"
  view: v is { group_by: name }
}
#(materialize)
query: mq is s -> v
#@ persist
query: pq is s -> v
#(materialize) name="ms_t"
source: ms is s -> v
query: plain is s -> v
`,
         }),
      });
      expect(scan.findings).toEqual([]);
      const message = (name: string) =>
         `${name} stores a table over s -> v, which reads the extract into credible.vt: an extract's refresh would not rebuild it. Query s -> v itself, which is answered from the extract, or store over the extract query's own source`;
      expect(
         (scan.readerStored ?? []).map((f) => [f.sourceName, f.message]),
      ).toEqual([
         ["mq", message("mq")],
         ["pq", message("pq")],
         ["ms", message("ms")],
      ]);
   });

   it("wording (extract_reader_stored says live): refuses each stored table over an extract's reader alone, by its model names, and nothing else stored", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "a.malloy": `#(extract) into="credible.st_q"
query: st_q is pg.table('public.orders') -> { select: id, account_id, name }
source: st_reader is st_q extend { measure: n is count() }
`,
            "b.malloy": `##! experimental.persistence
import "a.malloy"
#(materialize) storage="credible"
source: over is st_reader extend { primary_key: id }
#(materialize) storage="credible"
source: by_table is credible.table('st_q') extend { primary_key: id }
#(materialize) storage="credible"
source: by_conn is credible.table('credible.st_q') extend { primary_key: id }
#(materialize) storage="credible"
source: by_full is credible.table('credible.main.st_q') extend { primary_key: id }
#(materialize) storage="credible"
source: joins is credible.table('customers') extend {
  primary_key: id
  join_many: o is st_reader on id = o.account_id
}
#(materialize) storage="credible"
source: plain is credible.table('customers') extend { primary_key: id }
source: not_stored is st_reader extend { measure: m is count() }
source: rolled is st_reader extend {
  #(rollup) grain=[name] storage="credible"
  measure: t is count()
}
source: viewed is st_reader extend {
  #@ persist storage="credible"
  view: v is { group_by: name }
}
source: m_viewed is st_reader extend {
  #(materialize) name="m_viewed_v"
  view: v is { group_by: name }
}
source: plain_inner is credible.table('customers') extend {
  #(rollup) grain=[customer_name] storage="credible"
  measure: t is count()
}
#(materialize) storage="credible"
source: named_like is credible.table('customers') extend {
  primary_key: id
  dimension: st_q is customer_name
  dimension: st_reader is upper(customer_name)
}
#(materialize) storage="credible"
source: aliased_like is credible.table('customers') extend {
  primary_key: id
  join_one: st_reader is plain on id = st_reader.id
  join_one: st_q is credible.table('customers') on id = st_q.id
}
#(materialize) storage="credible"
source: parens_join is credible.table('customers') extend {
  primary_key: id
  join_one: o is (st_reader extend { dimension: z is 1 }) on id = o.account_id
}
#(materialize) storage="credible"
source: composed is compose(st_reader, plain)
#@ name="named_t" persist
source: named_persist is st_reader extend { primary_key: id }
#(materialize) storage="credible"
source: joined_many is credible.table('customers') extend {
  primary_key: id
  join_one: p2 is plain on id = p2.id, r2 is st_reader on id = r2.account_id
}
`,
         }),
      });
      const message = (name: string, reader: string) =>
         `${name} stores a table over ${reader}, which reads the extract into credible.st_q: an extract's refresh would not rebuild it. Query ${reader} itself, which is answered from the extract, or store over the extract query's own source`;
      // Each refused alone, never a load-failing finding.
      expect(scan.findings).toEqual([]);
      expect(
         (scan.readerStored ?? []).map((f) => [f.modelPath, f.message]),
      ).toEqual([
         ["b.malloy", message("over", "st_reader")],
         ["b.malloy", message("by_table", "by_table")],
         ["b.malloy", message("by_conn", "by_conn")],
         ["b.malloy", message("by_full", "by_full")],
         ["b.malloy", message("joins", "st_reader")],
         ["b.malloy", message("rolled", "st_reader")],
         ["b.malloy", message("viewed", "st_reader")],
         // #(materialize) on a view inside it, as #@ persist is.
         ["b.malloy", message("m_viewed", "st_reader")],
         // A dimension or a join alias named like a target or a reader is no
         // read of it; a join's source is, second in its list included.
         ["b.malloy", message("parens_join", "st_reader")],
         ["b.malloy", message("composed", "st_reader")],
         // persist anywhere among the line's keys, not only first.
         ["b.malloy", message("named_persist", "st_reader")],
         ["b.malloy", message("joined_many", "st_reader")],
      ]);
   });

   it("spans a source-level #@ note after a .sql() embed, and never a note inside a block", () => {
      const text = `source: e is pg.sql("""select %{ x -> { select: a } } as b""")
#@ persist storage="credible"
source: k is pg.table('t') extend {
  #@ persist storage="credible"
  view: v is { group_by: a }
}
`;
      const spans = persistNoteSpans(text) ?? [];
      expect(spans.map(([from, to]) => text.slice(from, to))).toEqual([
         '#@ persist storage="credible"',
      ]);
      expect(text.slice(0, spans[0][0]).split("\n").length).toBe(2);
   });

   it("decides a gate as Malloy routes it: every spelling Publisher enforces, on the source or the model", async () => {
      for (const route of ["authorize", "access_filter"]) {
         for (const spelling of [
            `#(${route}) "org = 'a'"`,
            `#|(${route})\n  "org = 'a'"\n|#`,
            `#[${route}] "org = 'a'"`,
            `#<${route}> "org = 'a'"`,
            `#{${route}} "org = 'a'"`,
            `##(${route}) "org = 'a'"`,
            `##|(${route})\n  "org = 'a'"\n|##`,
         ]) {
            const scan = await scanExtracts({
               packagePath: pkg({
                  "m.malloy": `${spelling}
source: gated is pg.table('public.secret')
#(extract) into="credible.a"
query: a_extract is gated -> { select: id }
`,
               }),
            });
            expect([spelling, scan.findings]).toEqual([spelling, []]);
            expect([spelling, scan.declarations[0]?.callerDependent]).toEqual([
               spelling,
               `a_extract reads gated, which is protected by an #(${route}) gate (its own, a joined source's, or inherited from a source it derives from), so its rows depend on the caller: put the gate or the given on a_extract's source, in its extension, or on a source built on a_extract, outside the copied query part`,
            ]);
         }
      }
      // A near miss is no gate, as Malloy routes it.
      const near = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `#(authorized) "org = 'a'"
source: open is pg.table('public.t')
#(extract) into="credible.a"
query: a_extract is open -> { select: id }
`,
         }),
      });
      expect(near.declarations[0].callerDependent).toBeUndefined();
   });

   it("throws when the package's files cannot be listed, rather than declare nothing", async () => {
      await expect(
         scanExtracts({
            packagePath: path.join(os.tmpdir(), "no-such-package-x"),
         }),
      ).rejects.toThrow();
   });

   it("refuses an extract declared in a notebook, where it would never be bound", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "n.malloynb": `>>>malloy\n#(extract) into="credible.orders" freshness.window="1h"\nquery: q is pg.table('t') -> { select: * }\n`,
         }),
      });
      expect(scan.findings.map((f) => [f.code, f.modelPath])).toEqual([
         ["extract-in-notebook", "n.malloynb"],
      ]);
   });

   it("refuses a notebook only for an extract note in a code cell, never for its text in prose, a comment or a string", async () => {
      const refused = await scanExtracts({
         packagePath: pkg({
            "a.malloynb": `>>>markdown\nNo extract here.\n>>>malloy\n#[extract] into="credible.a"\nquery: a is pg.table('t') -> { select: * }\n`,
            "b.malloynb": `>>>malloy\nsource: s is pg.table('t')\n>>>malloy\n##|(extract)\n  into="credible.b"\n|##\nquery: b is s -> { select: * }\n`,
         }),
      });
      expect(refused.findings.map((f) => [f.code, f.modelPath])).toEqual([
         ["extract-in-notebook", "a.malloynb"],
         ["extract-in-notebook", "b.malloynb"],
      ]);
      const scan = await scanExtracts({
         packagePath: pkg({
            "n.malloynb": [
               ">>>markdown",
               'The (extract) step, declared as #(extract) into="credible.x".',
               ">>>malloy",
               '// #(extract) into="credible.x"',
               "-- (extract)",
               "source: s is pg.sql(\"select '#(extract) ' as a\")",
               "#(extract-later)",
               "query: q is s -> { select: * }",
               "",
            ].join("\n"),
         }),
      });
      expect(scan).toBe(NO_EXTRACTS);
   });

   it("reads an extract note in every spelling Malloy routes to extract, and nothing else", async () => {
      for (const spelling of [
         `#(extract) into="credible.a"`,
         `#[extract] into="credible.a"`,
         `#<extract> into="credible.a"`,
         `#{extract} into="credible.a"`,
         `#|(extract)\n  into="credible.a"\n|#`,
      ]) {
         const scan = await scanExtracts({
            packagePath: pkg({
               "m.malloy": `${spelling}\nquery: a_extract is pg.table('public.t') -> { select: id }\n`,
            }),
         });
         expect([spelling, scan.declarations.map((d) => d.queryName)]).toEqual([
            spelling,
            ["a_extract"],
         ]);
      }
      const none = await scanExtracts({
         packagePath: pkg({
            "m.malloy": [
               '// #(extract) into="credible.a"',
               "-- (extract)",
               "#(extract-later)",
               "#(extract into=x)",
               "source: s is pg.sql(\"select '#(extract) ' as a\")",
               "query: a is s -> { select: * }",
               "",
            ].join("\n"),
         }),
      });
      expect(none).toBe(NO_EXTRACTS);
   });

   it("reads a declaration in every file a compile can read: an import by any name, in a dot directory, nested, or from a notebook", async () => {
      const declaring = `#(extract) into="credible.x"\nquery: q is pg.table('public.t') -> { select: id }\n`;
      for (const [name, files, file] of [
         [
            "a .txt import",
            {
               "m.malloy": `import "i.txt"\nsource: t is q\n`,
               "i.txt": declaring,
            },
            "i.txt",
         ],
         [
            "a dot directory's file",
            {
               "m.malloy": `import ".hidden/i.malloy"\nsource: t is q\n`,
               ".hidden/i.malloy": declaring,
            },
            ".hidden/i.malloy",
         ],
         [
            "an import of an import",
            {
               "m.malloy": `import "a.inc"\nsource: t is q\n`,
               "a.inc": `import ".x/b.inc"\n`,
               ".x/b.inc": declaring,
            },
            ".x/b.inc",
         ],
         [
            "a notebook cell's import",
            {
               "n.malloynb": `>>>malloy\nimport "i.txt"\nrun: q\n`,
               "i.txt": declaring,
            },
            "i.txt",
         ],
      ] as const) {
         const scan = await scanExtracts({ packagePath: pkg(files) });
         expect([
            name,
            scan.declarations.map((d) => [d.modelPath, d.queryName]),
         ]).toEqual([name, [[file, "q"]]]);
      }
   });

   it("does not read an import that leaves the package, which its compile refuses", async () => {
      const root = pkg({
         "inner/m.malloy": `import "../outside.malloy"\nsource: t is q\n`,
         "outside.malloy": `#(extract) into="credible.x"\nquery: q is pg.table('public.t') -> { select: id }\n`,
      });
      const scan = await scanExtracts({
         packagePath: path.join(root, "inner"),
      });
      expect(scan).toBe(NO_EXTRACTS);
   });

   it("refuses an extract note nothing can bind, wherever Malloy attaches it, saying where it sits", async () => {
      const MOVE =
         "is not read: an extract annotates a named query, a view, or a source written as a query (source: s is … -> { … }), so move it onto one";
      for (const [where, text, line] of [
         [
            "on a run: statement",
            `source: s is pg.table('public.t')\n#(extract) into="credible.a"\nrun: s -> { select: id }\n`,
            1,
         ],
         [
            "on a run: statement",
            `source: s is pg.table('public.t')\nrun: #(extract) into="credible.a"\n  s -> { select: id }\n`,
            1,
         ],
         [
            "on an import",
            `#(extract) into="credible.a"\nimport "x.malloy"\nsource: s is pg.table('public.t')\n`,
            0,
         ],
         [
            "on a join",
            `source: u is pg.table('public.u')\nsource: s is pg.table('public.t') extend {\n  #(extract) into="credible.a"\n  join_one: u on u.id = id\n}\n`,
            2,
         ],
         [
            "on a field",
            `source: s is pg.table('public.t') extend {\n  #(extract) into="credible.a"\n  dimension: d is 1\n}\n`,
            1,
         ],
         [
            "on a query stage",
            `source: s is pg.table('public.t')\nquery: q is s -> {\n  #(extract) into="credible.a"\n  group_by: id\n}\n`,
            2,
         ],
         [
            "on a view inside a query",
            `source: s is pg.table('public.t')\nquery: q is s -> {\n  group_by: id\n  #(extract) into="credible.a"\n  nest: x is { group_by: id }\n}\n`,
            3,
         ],
         [
            "on the model",
            `##(extract) into="credible.a"\nsource: s is pg.table('public.t')\n`,
            0,
         ],
         [
            "on the model",
            `##|(extract)\n  into="credible.a"\n|##\nsource: s is pg.table('public.t')\n`,
            0,
         ],
      ] as const) {
         const scan = await scanExtracts({
            packagePath: pkg({
               "m.malloy": text,
               "x.malloy": "source: x is pg.table('public.t')\n",
            }),
         });
         expect([where, scan.declarations]).toEqual([where, []]);
         expect([where, scan.findings]).toEqual([
            where,
            [
               {
                  code: "extract-invalid",
                  modelPath: "m.malloy",
                  line,
                  message: `#(extract) ${where} ${MOVE}`,
               },
            ],
         ]);
      }
   });

   it("never declares a view in a join's source as a view of the outer source", async () => {
      const JOINED = `  join_one: u is pg.table('public.u') extend {\n    #(extract) into="credible.a"\n    view: v is { group_by: id }\n  } on u.id = id\n`;
      for (const [what, outer] of [
         ["with no view of its own", ""],
         ["with a view of the same name", "  view: v is { group_by: name }\n"],
      ] as const) {
         const scan = await scanExtracts({
            packagePath: pkg({
               "m.malloy": `source: s is pg.table('public.t') extend {\n${outer}${JOINED}}\n`,
            }),
         });
         expect([what, scan.declarations]).toEqual([what, []]);
         expect([what, scan.findings.map((f) => [f.code, f.message])]).toEqual([
            what,
            [
               [
                  "extract-invalid",
                  "#(extract) on a view inside a join is not read: an extract annotates a named query, a view, or a source written as a query (source: s is … -> { … }), so move it onto one",
               ],
            ],
         ]);
      }
      // The outer source's own view, beside the join, still declares.
      const outerView = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `source: s is pg.table('public.t') extend {\n  join_one: u is pg.table('public.u') extend {\n    view: w is { group_by: id }\n  } on u.id = id\n  #(extract) into="credible.a"\n  view: v is { group_by: name }\n}\n`,
         }),
      });
      expect(outerView.findings).toEqual([]);
      expect(outerView.declarations.map((d) => d.queryName)).toEqual(["s.v"]);
   });

   it("leaves a file that does not parse to its compile, with no stray finding", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `#(extract) into="credible.a"\nquery: a is pg.sql("SELECT 1 AS id") -> { select id }\n`,
         }),
      });
      expect(scan.findings).toEqual([]);
   });

   it("reads an extract note in each position that declares one, with no stray finding", async () => {
      for (const [where, text, name] of [
         [
            "a named query",
            `#(extract) into="credible.a"\nquery: a is pg.table('public.t') -> { select: id }\n`,
            "a",
         ],
         [
            "a view",
            `source: s is pg.table('public.t') extend {\n  #(extract) into="credible.a"\n  view: v is { group_by: id }\n}\n`,
            "s.v",
         ],
         [
            "a query-shaped source",
            `#(extract) into="credible.a"\nsource: a is pg.table('public.t') -> { select: id }\n`,
            "a",
         ],
         [
            "a named query, as a block note",
            `#|(extract)\n  into="credible.a"\n|#\nquery: a is pg.table('public.t') -> { select: id }\n`,
            "a",
         ],
      ] as const) {
         const scan = await scanExtracts({
            packagePath: pkg({ "m.malloy": text }),
         });
         expect([where, scan.findings]).toEqual([where, []]);
         expect([where, scan.declarations.map((d) => d.queryName)]).toEqual([
            where,
            [name],
         ]);
      }
   });

   it("declares nothing from a file that does not parse", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `#(extract) into="credible.orders" freshness.window="1h"\nquery: q is {{{`,
         }),
      });
      expect(scan.declarations).toEqual([]);
   });
});

describe("a model-level refinement of a named query or view target", () => {
   const Q = `#(extract) into="credible.q_t"
query: q is pg.table('public.orders') -> {
  group_by: account_id
  aggregate: n is count()
}
`;

   const refinementsOf = async (files: Record<string, string>) => {
      const scan = await scanExtracts({ packagePath: pkg(files) });
      return {
         findings: scan.findings,
         refinements: (scan.modelRefinements ?? []).map((r) => [
            r.name,
            r.declaration.queryName,
            r.refinements,
         ]),
      };
   };

   it("reads each refinement's text from the parse tree, innermost first, through aliases, and stops at a later stage", async () => {
      const read = await refinementsOf({
         "m.malloy": `${Q}
query: r1 is q + { where: n > 1 and account_id = 2 }
query: alias is q + { limit: 9 }
query: r3 is alias + { where: n > 1 } + { order_by: n }
query: r4 is q + { where: account_id > 1 } -> { select: * }
query: later is q -> { select: * } + { where: n > 1 }
query: staged is q -> { select: * }
query: r5 is staged + { where: n > 1 }
`,
      });
      expect(read.findings).toEqual([]);
      expect(read.refinements).toEqual([
         ["r1", "q", ["{ where: n > 1 and account_id = 2 }"]],
         ["alias", "q", ["{ limit: 9 }"]],
         // A chain of blocks on one head is one refinement, as Malloy parses it.
         ["r3", "q", ["{ limit: 9 }", "{ where: n > 1 } + { order_by: n }"]],
         ["r4", "q", ["{ where: account_id > 1 }"]],
      ]);
   });

   it("follows an import, a selective one's rename included", async () => {
      const read = await refinementsOf({
         "m.malloy": Q,
         "a.malloy": `import { q2 is q } from "m.malloy"
query: r is q2 + { where: n > 1 }
`,
      });
      expect(read.refinements).toEqual([["r", "q", ["{ where: n > 1 }"]]]);
   });

   it("reads a head call of a view target refined in place, and nothing after a later stage", async () => {
      const read = await refinementsOf({
         "m.malloy": `source: base is pg.table('public.orders') extend {
  #(extract) into="credible.by_acct"
  view: by_acct is { group_by: account_id; aggregate: n is count() }
}
query: x is base -> by_acct + { where: n > 100 } + { limit: 3 }
query: y is base -> by_acct + { aggregate: c2 is count() }
query: z is base -> by_acct -> { where: n > 1; select: * }
`,
      });
      expect(read.refinements).toEqual([
         ["x", "base.by_acct", ["{ where: n > 100 }", "{ limit: 3 }"]],
         ["y", "base.by_acct", ["{ aggregate: c2 is count() }"]],
      ]);
   });

   it("fails closed on a head that names a target but does not resolve to it", async () => {
      const read = await refinementsOf({
         "m.malloy": Q,
         "a.malloy": `query: r is q + { where: n > 1 }
`,
      });
      expect(
         read.findings.map((f) => [f.code, f.modelPath, f.message]),
      ).toEqual([
         [
            "extract-refined",
            "a.malloy",
            "r refines q, which names an extract's target but could not be resolved to it, so its refinement cannot be checked against the stored copy: import the file that declares q",
         ],
      ]);
   });
});

describe("a diagnostic's generated query names", () => {
   it("names each view target's generated query as its author names the view, and leaves other text alone", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `source: base is pg.table('public.orders') extend {
  #(extract) into="credible.by_acct"
  view: by_acct is { group_by: account_id }
  #(extract) into="credible.by_acct2"
  view: by_acct2 is { group_by: account_id }
}
`,
         }),
      });
      expect(
         withGeneratedNamesMapped(
            scan,
            "Reference to undefined object '__publisher_extract__credible__by_acct'; `__publisher_extract__credible__by_acct2` here",
         ),
      ).toBe(
         "Reference to undefined object 'base.by_acct'; base.by_acct2 here",
      );
      expect(withGeneratedNamesMapped(scan, "no name here")).toBe(
         "no name here",
      );
   });

   it("writes a name holding a quote or a $ pattern as it is", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `source: \`b"$&s\` is pg.table('public.orders') extend {
  #(extract) into="credible.odd"
  view: \`v$1"x\` is { group_by: account_id }
}
`,
         }),
      });
      expect(
         withGeneratedNamesMapped(
            scan,
            "undefined '__publisher_extract__credible__odd'",
         ),
      ).toBe(`undefined 'b"$&s.v$1"x'`);
   });
});

describe("#(extract) beside a stored-table annotation", () => {
   it("fails the load for #(extract) with #(materialize) or #@ persist on one definition (extract-and-stored)", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `##! experimental.persistence
#(extract) into="credible.a"
#(materialize)
source: a is pg.table('public.orders') -> { select: id }

#(extract) into="credible.q"
#@ persist
query: q is pg.table('public.orders') -> { select: id }

source: s is pg.table('public.orders') extend {
  #(extract) into="credible.v"
  #@ persist
  view: v is { group_by: id }
}

#(extract) into="credible.ok"
#@ -persist
query: ok is pg.table('public.orders') -> { select: id }
`,
         }),
      });
      expect(scan.findings.map((f) => [f.code, f.line, f.message])).toEqual([
         [
            "extract-and-stored",
            3,
            "a declares both #(extract) and #(materialize): an extract is a copy that replaces its origin, and #(materialize) stores a table in the source's own database, so keep one",
         ],
         [
            "extract-and-stored",
            7,
            "q declares both #(extract) and #@ persist: an extract is a copy that replaces its origin, and #@ persist stores a table in the source's own database, so keep one",
         ],
         [
            "extract-and-stored",
            12,
            "s.v declares both #(extract) and #@ persist: an extract is a copy that replaces its origin, and #@ persist stores a table in the source's own database, so keep one",
         ],
      ]);
      expect(scan.declarations.map((d) => d.queryName)).toEqual(["ok"]);
   });

   it("fails the load for a #(rollup) inside a definition that declares #(extract) (extract-and-stored)", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `##! experimental.persistence
#(extract) into="credible.r"
source: r is pg.table('public.orders') -> { select: id, amount } extend {
  #(rollup) grain=[id]
  measure: total is amount.sum()
}

#(extract) into="credible.ok"
source: ok is pg.table('public.orders') -> { select: id, amount } extend {
  measure: total is amount.sum()
}
`,
         }),
      });
      expect(scan.findings.map((f) => [f.code, f.line, f.message])).toEqual([
         [
            "extract-and-stored",
            2,
            "r declares both #(extract) and #(rollup): an extract is a copy that replaces its origin, and #(rollup) stores a table in the source's own database, so keep one",
         ],
      ]);
      expect(scan.declarations.map((d) => d.queryName)).toEqual(["ok"]);
   });

   it("reads a block-form #(rollup) inside the definition, as the compiler does", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `##! experimental.persistence
#(extract) into="credible.r"
source: r is pg.table('public.orders') -> { select: id, amount } extend {
  #|(rollup) grain=[id]
  |#
  measure: total is amount.sum()
}
`,
         }),
      });
      expect(scan.findings.map((f) => [f.code, f.line])).toEqual([
         ["extract-and-stored", 2],
      ]);
   });
});
