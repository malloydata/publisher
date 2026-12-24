// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `duckdb-regex-partial-match`: one warning for each `~` and `!~` in the SQL
 * a package's files write for DuckDB, at its line and column, and none for
 * SQL another database runs or that Malloy writes. Which `~` counts is
 * duckdb/duckdb_regex_match.spec.ts's.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import {
   loadTempPackage,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import { parsePackageName } from "../core/identity";
import { Environment } from "../environment/environment";
import { authorSqlInventory } from "./author_sql_inventory";
import {
   DUCKDB_REGEX_USES_LISTED,
   duckDBRegexUses,
   duckDBRegexWarnings,
} from "./duckdb_regex_operator";

const CODE = "duckdb-regex-partial-match";
const MATCH =
   "hand-written DuckDB SQL uses `~`. In DuckDB 2 it matches any part of the text, where DuckDB 1.5 matched the whole text. For the old meaning use `regexp_full_match(text, pattern)`; to keep a partial match and silence this warning use `regexp_matches(text, pattern)`";
const NO_MATCH =
   "hand-written DuckDB SQL uses `!~`. In DuckDB 2 it matches any part of the text, where DuckDB 1.5 matched the whole text. For the old meaning use `NOT regexp_full_match(text, pattern)`; to keep a partial match and silence this warning use `NOT regexp_matches(text, pattern)`";

/** A DuckDB that compiles as Postgres: SQL another database would run. */
class PostgresDialectDuckDB extends DuckDBConnection {
   override get dialectName(): string {
      return "postgres";
   }
}

let duckdb: DuckDBConnection;
let named: DuckDBConnection;
let pg: PostgresDialectDuckDB;
let runtime: Runtime;
beforeAll(() => {
   duckdb = new DuckDBConnection("duckdb");
   named = new DuckDBConnection("my-lake");
   pg = new PostgresDialectDuckDB("pg");
   runtime = new Runtime({
      urlReader: { readURL: async () => "" },
      connections: new FixedConnectionMap(
         new Map<string, DuckDBConnection>([
            ["duckdb", duckdb],
            ["my-lake", named],
            ["pg", pg],
         ]),
         "duckdb",
      ),
   });
});
afterAll(async () => {
   await duckdb.close();
   await named.close();
   await pg.close();
});

/** Each warning's position (`line:column`, or `-`) and operator for one model. */
async function usesIn(body: string): Promise<string[]> {
   const source = `##! experimental.sql_functions\n${body}`;
   const model = await runtime.loadModel(source).getModel();
   const uses = duckDBRegexUses(authorSqlInventory(model._modelDef), source);
   return duckDBRegexWarnings([["m.malloy", uses]]).map(({ message }) => {
      const at = /^line (\d+), column (\d+): /.exec(message);
      const operator = message.includes("`!~`") ? "!~" : "~";
      return `${at ? `${at[1]}:${at[2]}` : "-"} ${operator}`;
   });
}

describe("SQL DuckDB runs", () => {
   it.each([
      [
         "a one-line string, escapes included",
         `source: s is duckdb.sql('select \\'abc\\' as x where \\'abc\\' ~ \\'b\\'')`,
         ["2:60 ~"],
      ],
      [
         "a block, each use at its own line and column",
         `source: s is duckdb.sql("""
  select 'abc' as x
  where 'abc' ~ 'b'
    and 'a"b' !~ 'c'
""")`,
         ["4:15 ~", "5:15 !~"],
      ],
      [
         "a connection whose name is quoted",
         `source: s is \`my-lake\`.sql("select 1 as x where 'a' ~ 'b'")`,
         ["2:53 ~"],
      ],
      [
         "a query and a run, and a join",
         `query: q is duckdb.sql("select 1 as x where 'a' ~ 'b'") -> { select: * }
source: s is duckdb.sql("select 1 as x") extend {
  join_one: j is duckdb.sql("select 1 as x where 'c' ~ 'd'") on x = j.x
}
run: duckdb.sql("select 1 as x where 'e' ~ 'f'") -> { select: * }`,
         ["2:49 ~", "4:54 ~", "6:42 ~"],
      ],
      [
         "raw SQL expressions, a field's text among them",
         `source: s is duckdb.sql("select 'abc' as x") extend {
  dimension: d is sql_boolean("\${x} ~ 'a'")
  dimension: m is sql_number("if(\${x} !~ 'a', 1, 0)")
  view: v is { group_by: g is sql_boolean("'~' || \${x} ~ 'z'") }
}`,
         ["3:37 ~", "4:39 !~", "5:56 ~"],
      ],
      [
         "the author's part of a block that embeds Malloy, and the SQL inside it",
         `source: a is duckdb.sql("select 'abc' as x")
source: s is duckdb.sql("""
  select * from (%{ a -> { select: x; where: x ~ r'b' } }) where x ~ 'k'
  union all select * from (%{ duckdb.sql("select 'z' as x where 'z' ~ 'z'") -> { select: x } })
""")`,
         ["4:68 ~", "5:69 ~"],
      ],
   ])("%s", async (_name, body, expected) => {
      expect(await usesIn(body)).toEqual(expected);
   });
});

describe("SQL that does not warn", () => {
   it.each([
      [
         "another database's",
         `source: s is pg.sql("select 'abc' as x where regexp_matches('a ~ b', 'b')") extend {
  dimension: d is sql_boolean("\${x} ~ 'a'")
}`,
      ],
      [
         "another database's, beside DuckDB's",
         `source: s is pg.sql("select 'abc' as x") extend {
  dimension: d is sql_boolean("\${x} ~ 'a'")
}
source: t is duckdb.sql("select 'abc' as x") extend {
  dimension: d is sql_boolean("regexp_matches(\${x}, 'a')")
}`,
      ],
      [
         "Malloy's own ~, a comment and an annotation",
         `-- duckdb.sql("select 'a' ~ 'b'")
#(doc) duckdb.sql("select 'a' ~ 'b'")
source: s is duckdb.sql("select 'abc' as x") extend {
  where: x ~ r'b' and x ~ 'a%'
}`,
      ],
      [
         "the advice, taken",
         `source: s is duckdb.sql("""
  select 'abc' as x, ~5 as n, 'a ~ b' as "c ~ d"
  where regexp_full_match('abc', 'b') or NOT regexp_matches('abc', 'z') -- a ~ b
""")`,
      ],
   ])("%s", async (_name, body) => {
      expect(await usesIn(body)).toEqual([]);
   });

   it("tells the Postgres SQL from the DuckDB SQL of one model", async () => {
      expect(
         await usesIn(`source: s is pg.sql("select 'abc' as x") extend {
  dimension: d is sql_boolean("\${x} ~ 'pg'")
}
source: t is duckdb.sql("select 'abc' as x") extend {
  dimension: d is sql_boolean("\${x} ~ 'duck'")
}`),
      ).toEqual(["6:37 ~"]);
   });
});

describe("a hostile text", () => {
   it("is read in time that grows with its length, however many ${ it leaves open", async () => {
      const open = "${".repeat(150_000);
      const source = `##! experimental.sql_functions
source: s is duckdb.sql("select 'abc' as x") extend {
  dimension: d is sql_boolean("\${x} ~ 'b' or 'a' = '${open}'")
}`;
      const model = await runtime.loadModel(source).getModel();
      const inventory = authorSqlInventory(model._modelDef);
      const started = performance.now();
      const uses = duckDBRegexUses(inventory, source);
      // About 20 ms; 12 s when each ${ is scanned to the end of the text.
      expect(performance.now() - started).toBeLessThan(2_000);
      expect(uses.placed).toEqual([{ operator: "~", line: 3, column: 37 }]);
   });
});

describe("a block with many embedded queries", () => {
   it("is matched to its SQL in one pass over it", () => {
      const many = 64_000;
      const block = (embedded: string) =>
         `select 1 as x /* ${`${embedded} , `.repeat(many)}*/ where 'a' ~ 'b'`;
      const compiled = block("(SELECT base.x FROM t)");
      const inventory = {
         sqlSources: [compiled],
         tablePaths: [],
         expressions: [],
         byConnection: [{ connection: "duckdb", what: "", sql: [] }],
      } as unknown as Parameters<typeof duckDBRegexUses>[0];
      const source = `source: s is duckdb.sql("""${block("%{ a }")}""")`;
      const started = performance.now();
      const uses = duckDBRegexUses(inventory, source);
      const found = duckDBRegexWarnings([["m.malloy", uses]]);
      // About 0.1 s; 18 s when each piece is searched from the start.
      expect(performance.now() - started).toBeLessThan(3_000);
      expect(found.map((w) => w.message.slice(0, 8))).toEqual(["line 1, "]);
   });
});

describe("blocks nested in each other", () => {
   it("are read to a limited depth", () => {
      const nested = (depth: number) =>
         `source: s is duckdb.sql("""select 'a' ~ 'b' ${"%{ duckdb.sql(\"\"\"select 'a' ~ 'b' ".repeat(depth)}${'""") }'.repeat(depth)}""")`;
      const inventory = {
         sqlSources: ["select 'a' ~ 'b'"],
         tablePaths: [],
         expressions: [],
         byConnection: [{ connection: "duckdb", what: "", sql: [] }],
      } as unknown as Parameters<typeof duckDBRegexUses>[0];
      expect(duckDBRegexUses(inventory, nested(3)).placed).toHaveLength(4);
      expect(duckDBRegexUses(inventory, nested(100)).placed).toHaveLength(17);
   });
});

describe("a model whose text is not known", () => {
   it("warns once for each operator, with no position", async () => {
      const model = await runtime
         .loadModel(
            `source: s is duckdb.sql("select 1 as x where 'a' ~ 'b' or 'a' ~ 'c' or 'a' !~ 'd'")`,
         )
         .getModel();
      const uses = duckDBRegexUses(
         authorSqlInventory(model._modelDef),
         undefined,
      );
      expect(duckDBRegexWarnings([["m.malloy", uses]])).toEqual([
         { model: "m.malloy", code: CODE, severity: "warn", message: MATCH },
         { model: "m.malloy", code: CODE, severity: "warn", message: NO_MATCH },
      ]);
   });
});

const BASE = `source: base is duckdb.sql("select 'abc' as x where 'a' ~ 'b'")\n`;
const AT_BASE = {
   model: "base.malloy",
   code: CODE,
   severity: "warn",
   message: `line 1, column 57: ${MATCH}`,
};

describe("a package", () => {
   it("warns once, on the file that writes the SQL, and loads", async () => {
      const loaded = await loadTempPackage({
         "a.malloy": `import "base.malloy"\nsource: s is base extend { dimension: d is 1 }\n`,
         "base.malloy": BASE,
      });
      try {
         const warnings = () =>
            loaded.pkg
               .getPackageMetadata()
               .warnings?.filter((w) => w.code === CODE);
         expect(warnings()).toEqual([AT_BASE] as never);
         await loaded.pkg.reloadAllModels({});
         expect(warnings()).toEqual([AT_BASE] as never);
      } finally {
         await loaded.cleanup();
      }
   });

   it("warns with no position for a notebook's cell", async () => {
      const loaded = await loadTempPackage({
         "n.malloynb": `>>>malloy\n${BASE}>>>malloy\nrun: base -> { select: x }\n`,
         // Another file's use, whose text the cell's SQL holds.
         "a.malloy": `##! experimental.sql_functions
source: s is duckdb.sql("select 'abc' as x") extend {
  dimension: d is sql_boolean("\${x} ~ 'b'")
}
`,
      });
      try {
         expect(
            loaded.pkg
               .getPackageMetadata()
               .warnings?.filter(
                  (w) => w.code === CODE && w.model === "n.malloynb",
               ),
         ).toEqual([
            {
               model: "n.malloynb",
               code: CODE,
               severity: "warn",
               message: MATCH,
            },
         ] as never);
      } finally {
         await loaded.cleanup();
      }
   });

   it("lists a limited number, and counts the rest", async () => {
      const over = 3;
      const body = Array.from(
         { length: DUCKDB_REGEX_USES_LISTED + over },
         (_, i) =>
            `source: s${i} is duckdb.sql("select ${i} as x where 'a' ~ 'b'")\n`,
      ).join("");
      const loaded = await loadTempPackage({ "many.malloy": body });
      try {
         const found = (loaded.pkg.getPackageMetadata().warnings ?? []).filter(
            (w) => w.code === CODE,
         );
         expect(found).toHaveLength(DUCKDB_REGEX_USES_LISTED + 1);
         expect(found.at(-1)).toEqual({
            model: "many.malloy",
            code: CODE,
            severity: "warn",
            message:
               "3 more uses of `~` or `!~` in hand-written DuckDB SQL are not listed, in many.malloy",
         });
      } finally {
         await loaded.cleanup();
      }
   });

   it("warns in a package-scope compile, a draft included", async () => {
      const root = await fs.mkdtemp(path.join(os.tmpdir(), "duckdb-regex-"));
      try {
         const envPath = path.join(root, "env");
         writePackageFiles(path.join(envPath, "pkg"), { "base.malloy": BASE });
         const env = await Environment.create("testEnv", envPath, []);
         await env.addPackage("pkg");
         await env.getPackage(parsePackageName("pkg"), false);
         const compile = async (source?: string) =>
            (
               await env.compileSource(
                  "pkg",
                  "base.malloy",
                  source,
                  false,
                  undefined,
                  "package",
               )
            ).problems.flatMap((p) =>
               (p as { code?: string }).code === CODE
                  ? [[p.severity, p.message]]
                  : [],
            );
         expect(await compile()).toEqual([["warn", AT_BASE.message]]);
         expect(
            await compile(`source: base is duckdb.sql("select 'abc' as x")\n`),
         ).toEqual([]);
      } finally {
         await fs.rm(root, { recursive: true, force: true });
      }
   });
});
