// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { scanExtracts } from "./extract_scan";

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

const SHAPE = `#(extract) into="credible.orders" bytewise=["name"] freshness.window="1h"
query: orders_extract is pg.table('public.orders') -> { select: id, account_id, name, amount }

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
         bytewise: ["name"],
         freshnessWindow: "1h",
         readsConnections: ["pg"],
         ancestors: [],
      });
      expect(d.queryText).toBe(
         "orders_extract is pg . table ( 'public.orders' ) -> { select: id , account_id , name , amount }",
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
#(extract) bytewise=["name"]
#(extract) freshness.window="1h" freshness.max="1d"
query: orders_extract is pg.table('public.orders') -> { select: * }
`,
         }),
      });
      expect(scan.findings).toEqual([]);
      expect(scan.declarations[0]).toMatchObject({
         target: "orders",
         bytewise: ["name"],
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

   it("refuses a refinement or an alias of an extract query, and a query that reads one", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `${SHAPE}
query: q_refined is orders_extract + { limit: 10 }
query: q_alias is orders_extract
query: q_read is orders_extract -> { aggregate: n is count() }
`,
         }),
      });
      expect(
         scan.findings.map((f) => [f.code, f.message.split(" ")[0]]),
      ).toEqual([
         ["extract-refined", "q_refined"],
         ["extract-refined", "q_alias"],
         ["extract-query-referenced", "q_read"],
      ]);
   });

   it("refuses a refinement across an import", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": SHAPE,
            "n.malloy": `import "m.malloy"\nquery: again is orders_extract + { limit: 1 }`,
         }),
      });
      expect(scan.findings.map((f) => [f.code, f.modelPath])).toEqual([
         ["extract-refined", "n.malloy"],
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
      expect(scan.declarations).toEqual([]);
      expect(scan.findings.map((f) => f.code)).toEqual([
         "extract-not-query",
         "extract-unknown-key",
         "extract-unknown-key",
         "extract-into-invalid",
         "extract-freshness-window-missing",
         "extract-invalid",
         "extract-invalid",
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
         scan.declarations.map((d) => [d.queryName, d.incremental]),
      ).toEqual([
         [
            "a_extract",
            {
               watermark: "updated_at",
               mergeKey: "id",
               lookbackSeconds: 172800,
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
            '#(extract) on h_extract: lookback has a lookback= that is not a positive duration: write a whole number greater than zero and one unit (s, m, h, d or w), such as lookback="24h"',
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

   it("refuses a .sql() source on a connection the package extracts into, at its definition's line", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": SHAPE,
            "n.malloy": `source: a is pg.table('public.t')

source: s is credible.sql("SELECT 1 AS n")
`,
         }),
      });
      expect(scan.findings).toEqual([
         {
            code: "extract-raw-sql",
            modelPath: "n.malloy",
            line: 2,
            message:
               "A .sql() source on 'credible' is refused in a package that declares extracts into 'credible': its SQL would run on the storage destination's session, which reads every package's tables. Read the table with credible.table() instead.",
         },
      ]);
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

   it("refuses a .sql() source in an extract's reads, and records the tables they read for the binding to check", async () => {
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
      expect(scan.findings).toEqual([
         {
            code: "extract-raw-sql",
            modelPath: "m.malloy",
            line: 4,
            message:
               "b_extract reads pg.sql(…), whose tables an extract's table name cannot account for: read each table with pg.table() instead",
         },
      ]);
      // A connection the package extracts into is bound, and not recorded.
      const a = scan.declarations.find((d) => d.queryName === "a_extract");
      expect(a?.tableReads?.map((r) => [r.connection, r.path])).toEqual([
         ["pg", "orders"],
      ]);
      const d = scan.declarations.find((x) => x.queryName === "d_extract");
      expect(d?.tableReads).toEqual([]);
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

   it("declares nothing from a file that does not parse", async () => {
      const scan = await scanExtracts({
         packagePath: pkg({
            "m.malloy": `#(extract) into="credible.orders" freshness.window="1h"\nquery: q is {{{`,
         }),
      });
      expect(scan.declarations).toEqual([]);
   });
});
