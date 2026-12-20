// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   isQuotedIdentifierPath,
   quoteIdentifier,
   sqlString,
   TablePath,
   UnquotableIdentifierError,
} from "./quoting";
import { getDialect } from "@malloydata/malloy";
import { decodeTablePathSegments } from "../materialization/run/incremental_apply";

describe("TablePath.leaf", () => {
   it("returns the segment after the last dot for a qualified name", () => {
      expect(TablePath.leaf("my_schema.my_table")).toBe("my_table");
   });

   it("returns the name unchanged when it is unqualified", () => {
      expect(TablePath.leaf("my_table")).toBe("my_table");
   });
});

describe("quoteIdentifier", () => {
   it("backticks for backtick dialects (BigQuery / MySQL / Databricks)", () => {
      expect(quoteIdentifier("my-table", "standardsql")).toBe("`my-table`");
      expect(quoteIdentifier("t", "mysql")).toBe("`t`");
      expect(quoteIdentifier("t", "databricks")).toBe("`t`");
   });

   it("double-quotes for everything else (Postgres / DuckDB / Snowflake)", () => {
      expect(quoteIdentifier("my-table", "postgres")).toBe('"my-table"');
      expect(quoteIdentifier("t", "duckdb")).toBe('"t"');
      expect(quoteIdentifier("t", "snowflake")).toBe('"t"');
   });

   it("escapes a backtick and a backslash with a backslash on BigQuery", () => {
      expect(quoteIdentifier("a`b", "standardsql")).toBe("`a\\`b`");
      expect(quoteIdentifier("a\\b", "standardsql")).toBe("`a\\\\b`");
      expect(quoteIdentifier("a\\", "standardsql")).toBe("`a\\\\`");
   });

   it("doubles an embedded quote char on every other dialect", () => {
      expect(quoteIdentifier("a`b", "mysql")).toBe("`a``b`");
      expect(quoteIdentifier("a`b", "databricks")).toBe("`a``b`");
      expect(quoteIdentifier('a"b', "postgres")).toBe('"a""b"');
   });
});

// ---------------------------------------------------------------------------
// Hostile name parts, decoded by each dialect's DOCUMENTED rule rather than by
// the encoder's inverse, so a quoting that a warehouse reads differently fails
// here.
// ---------------------------------------------------------------------------

/** What a reader made of a quoted identifier at the start of `sql`. */
type Read = { name: string; end: number } | { error: string };

/**
 * BigQuery's lexer on a quoted identifier: backticks, the escape sequences of a
 * string literal, and no raw newline
 * (https://cloud.google.com/bigquery/docs/reference/standard-sql/lexical).
 * Octal, hex and Unicode escapes are not decoded: nothing here writes them.
 */
function readBigQuery(sql: string): Read {
   const simple: Record<string, string> = {
      a: "\x07",
      b: "\b",
      f: "\f",
      n: "\n",
      r: "\r",
      t: "\t",
      v: "\v",
      "\\": "\\",
      "?": "?",
      '"': '"',
      "'": "'",
      "`": "`",
   };
   if (sql[0] !== "`") return { error: "not quoted" };
   let name = "";
   for (let i = 1; i < sql.length; i++) {
      const c = sql[i];
      if (c === "\n" || c === "\r") return { error: "newline in identifier" };
      if (c === "`") {
         return name === "" ? { error: "empty" } : { name, end: i + 1 };
      }
      if (c === "\\") {
         const e = simple[sql[i + 1]];
         if (e === undefined) return { error: "illegal escape" };
         name += e;
         i++;
         continue;
      }
      name += c;
   }
   return { error: "unterminated" };
}

/**
 * A quoted identifier whose quote char is doubled to escape it and where a
 * backslash is an ordinary character: MySQL and Databricks with a backtick
 * (https://dev.mysql.com/doc/refman/8.4/en/identifiers.html,
 * https://docs.databricks.com/sql/language-manual/sql-ref-identifiers.html),
 * Postgres, DuckDB, Snowflake, Trino and SQL Server with a double quote.
 */
function readDoubled(sql: string, q: string): Read {
   if (sql[0] !== q) return { error: "not quoted" };
   let name = "";
   for (let i = 1; i < sql.length; i++) {
      if (sql[i] === q) {
         if (sql[i + 1] === q) {
            name += q;
            i++;
            continue;
         }
         return { name, end: i + 1 };
      }
      name += sql[i];
   }
   return { error: "unterminated" };
}

const READERS: Record<string, (sql: string) => Read> = {
   standardsql: readBigQuery,
   mysql: (sql) => readDoubled(sql, "`"),
   databricks: (sql) => readDoubled(sql, "`"),
   postgres: (sql) => readDoubled(sql, '"'),
   duckdb: (sql) => readDoubled(sql, '"'),
   snowflake: (sql) => readDoubled(sql, '"'),
   trino: (sql) => readDoubled(sql, '"'),
   presto: (sql) => readDoubled(sql, '"'),
   sqlserver: (sql) => readDoubled(sql, '"'),
};

/** Name parts that would end an identifier early under a wrong escape. */
const HOSTILE = [
   "a`b",
   "a``b",
   "trailing`",
   "`",
   "a\\b",
   "trailing\\",
   "\\`",
   "\\\\`",
   'a"b',
   "a'b",
   '"',
   "`;\\\\\"'",
   "dots.stay.one.part",
];

describe("quoteIdentifier on hostile name parts", () => {
   for (const [dialect, read] of Object.entries(READERS)) {
      for (const part of HOSTILE) {
         it(`${dialect} reads ${JSON.stringify(part)} back whole`, () => {
            if (dialect === "standardsql" && part.includes(".")) {
               // BigQuery reads a dot inside backticks as a path separator,
               // so a dotted part is refused, never quoted as another path.
               expect(() => quoteIdentifier(part, dialect)).toThrow(
                  UnquotableIdentifierError,
               );
               return;
            }
            const quoted = quoteIdentifier(part, dialect);
            // Followed by more SQL, the identifier still ends where the
            // quoting ends: no early close, no swallowed closing quote.
            const read1 = read(quoted + ".x");
            expect(read1).toEqual({ name: part, end: quoted.length });
         });
      }
   }

   it("refuses a BigQuery part with a newline or other control character", () => {
      for (const part of ["a\nb", "a\rb", "a\tb", "\u007f", "\u0001"]) {
         expect(() => quoteIdentifier(part, "standardsql")).toThrow(
            UnquotableIdentifierError,
         );
      }
   });

   it("refuses an empty BigQuery part, which BigQuery cannot quote", () => {
      expect(() => quoteIdentifier("", "standardsql")).toThrow(
         UnquotableIdentifierError,
      );
      expect(() => TablePath.renderManifest("ds..t", "standardsql")).toThrow(
         UnquotableIdentifierError,
      );
   });

   it("keeps a newline literally on dialects whose quoted identifiers hold one", () => {
      for (const [dialect, read] of Object.entries(READERS)) {
         if (dialect === "standardsql") continue;
         const quoted = quoteIdentifier("a\nb", dialect);
         expect(read(quoted)).toEqual({ name: "a\nb", end: quoted.length });
      }
   });

   it("refuses NUL on every dialect", () => {
      for (const dialect of Object.keys(READERS)) {
         expect(() => quoteIdentifier("a\u0000b", dialect)).toThrow(
            UnquotableIdentifierError,
         );
      }
   });

   it("matches Malloy's own BigQuery quoting wherever Malloy quotes the name", () => {
      // Malloy's standardsql dialect escapes with backslashes too, but refuses
      // a backtick outright and encodes a newline that this module refuses.
      const malloy = getDialect("standardsql");
      for (const part of HOSTILE.filter(
         (p) => !p.includes("`") && !p.includes("."),
      )) {
         expect(quoteIdentifier(part, "standardsql")).toBe(
            malloy.sqlQuoteIdentifier(part),
         );
      }
   });
});

describe("TablePath.render on hostile name parts", () => {
   const parts = ["my-proj", "d`s\\", "t\"'x"];

   it("quotes project.dataset.table so it decodes to the intended parts", () => {
      const path = TablePath.render(parts, "standardsql");
      expect(path).toBe("`my-proj`.`d\\`s\\\\`.`t\"'x`");
      expect(decodeTablePathSegments("standardsql", path)).toEqual(parts);
      let rest = path;
      const read: string[] = [];
      for (;;) {
         const r = readBigQuery(rest);
         if ("error" in r) throw new Error(r.error);
         read.push(r.name);
         if (r.end === rest.length) break;
         expect(rest[r.end]).toBe(".");
         rest = rest.slice(r.end + 1);
      }
      expect(read).toEqual(parts);
   });

   it("decodes the doubled form on the doubling dialects", () => {
      expect(
         decodeTablePathSegments(
            "postgres",
            TablePath.render(['s"x', "t\\"], "postgres"),
         ),
      ).toEqual(['s"x', "t\\"]);
   });
});

// Cross-repo conformance (PR ms2data/service#5272 review item 1). The publisher
// keys identifier quoting off the Malloy `dialectName`; the control plane keys
// the SAME fact off the publisher *connection type* in
// `PhysicalTableName.BACKTICK_TYPES` ({bigquery, mysql, databricks}). The two
// must stay byte-compatible — a name the publisher CREATEs with backticks the CP
// must DROP with backticks — but they live in different repos under different key
// vocabularies (`standardsql` the dialect vs `bigquery` the connection type), so
// drift produces malformed DDL with no compile error. This table pins the full
// connection-type → dialect → quote-char correspondence; if it changes, update
// `PhysicalTableName.BACKTICK_TYPES` in the control plane in lockstep.
describe("dialect/connection-type quoting conformance", () => {
   const QUOTING = [
      { connectionType: "bigquery", dialect: "standardsql", quote: "`" },
      { connectionType: "mysql", dialect: "mysql", quote: "`" },
      { connectionType: "databricks", dialect: "databricks", quote: "`" },
      { connectionType: "postgres", dialect: "postgres", quote: '"' },
      { connectionType: "snowflake", dialect: "snowflake", quote: '"' },
      { connectionType: "trino", dialect: "trino", quote: '"' },
      { connectionType: "sqlserver", dialect: "sqlserver", quote: '"' },
      { connectionType: "duckdb", dialect: "duckdb", quote: '"' },
      { connectionType: "motherduck", dialect: "duckdb", quote: '"' },
   ] as const;

   for (const { connectionType, dialect, quote } of QUOTING) {
      it(`${connectionType} (${dialect}) quotes with ${quote}`, () => {
         expect(quoteIdentifier("x", dialect)).toBe(`${quote}x${quote}`);
      });
   }

   // The escapes, per connection type. The control plane admits only
   // `[A-Za-z0-9_-]` names, so it never quotes one of these; bigquery's row is
   // where it would differ (it doubles a backtick) if it ever did.
   const ESCAPES = [
      {
         connectionType: "bigquery",
         dialect: "standardsql",
         tick: "`a\\`b`",
         slash: "`a\\\\b`",
      },
      {
         connectionType: "mysql",
         dialect: "mysql",
         tick: "`a``b`",
         slash: "`a\\b`",
      },
      {
         connectionType: "databricks",
         dialect: "databricks",
         tick: "`a``b`",
         slash: "`a\\b`",
      },
      {
         connectionType: "postgres",
         dialect: "postgres",
         tick: '"a`b"',
         slash: '"a\\b"',
      },
      {
         connectionType: "snowflake",
         dialect: "snowflake",
         tick: '"a`b"',
         slash: '"a\\b"',
      },
      {
         connectionType: "trino",
         dialect: "trino",
         tick: '"a`b"',
         slash: '"a\\b"',
      },
      {
         connectionType: "sqlserver",
         dialect: "sqlserver",
         tick: '"a`b"',
         slash: '"a\\b"',
      },
      {
         connectionType: "duckdb",
         dialect: "duckdb",
         tick: '"a`b"',
         slash: '"a\\b"',
      },
      {
         connectionType: "motherduck",
         dialect: "duckdb",
         tick: '"a`b"',
         slash: '"a\\b"',
      },
   ] as const;

   for (const { connectionType, dialect, tick, slash } of ESCAPES) {
      it(`${connectionType} (${dialect}) escapes a backtick and a backslash`, () => {
         expect(quoteIdentifier("a`b", dialect)).toBe(tick);
         expect(quoteIdentifier("a\\b", dialect)).toBe(slash);
      });
   }
});

describe("TablePath.renderManifest on a plain path", () => {
   it("quotes each segment of a container path independently", () => {
      expect(
         TablePath.renderManifest(
            "my-proj.mydataset.engaged_events_ab12_v0",
            "standardsql",
         ),
      ).toBe("`my-proj`.`mydataset`.`engaged_events_ab12_v0`");
      expect(TablePath.renderManifest("mydataset.t_ab12_v0", "postgres")).toBe(
         '"mydataset"."t_ab12_v0"',
      );
   });

   it("quotes a bare (unqualified) name", () => {
      expect(TablePath.renderManifest("t_ab12_v0", "standardsql")).toBe(
         "`t_ab12_v0`",
      );
      expect(TablePath.renderManifest("t_ab12_v0", "postgres")).toBe(
         '"t_ab12_v0"',
      );
   });
});

describe("isQuotedIdentifierPath", () => {
   it("is false for a logical, unquoted path (the control-plane form)", () => {
      expect(isQuotedIdentifierPath("schema.order_summary__g0")).toBe(false);
      expect(isQuotedIdentifierPath("order_summary")).toBe(false);
   });

   it("is true once any segment carries a dialect quote char", () => {
      expect(isQuotedIdentifierPath('"schema"."order_summary"')).toBe(true);
      expect(isQuotedIdentifierPath("`ds`.`events`")).toBe(true);
   });
});

// TablePath.renderManifest is the single quoting authority the serve-side bind,
// the build-side manifest and the DDL that writes and drops a table route
// through, so this pins the exact per-dialect contract that keeps read (a
// Malloy FROM) byte-identical to write (the CREATE DDL) on every dialect —
// case-folding or not.
describe("TablePath.renderManifest", () => {
   it("double-quotes each segment on a case-folding double-quote dialect (Snowflake)", () => {
      expect(
         TablePath.renderManifest("schema.order_summary__g0", "snowflake"),
      ).toBe('"schema"."order_summary__g0"');
   });

   it("double-quotes on Postgres and DuckDB (unchanged for lowercase names, correct for mixed case)", () => {
      expect(TablePath.renderManifest("public.daily", "postgres")).toBe(
         '"public"."daily"',
      );
      expect(TablePath.renderManifest("main.orders_mz", "duckdb")).toBe(
         '"main"."orders_mz"',
      );
   });

   it("backticks each segment on BigQuery (standardsql) — required for hyphenated ids", () => {
      expect(TablePath.renderManifest("my-proj.ds.events", "standardsql")).toBe(
         "`my-proj`.`ds`.`events`",
      );
   });

   it("passes an already-quoted name through unchanged (any dialect)", () => {
      expect(TablePath.renderManifest('"schema"."already"', "snowflake")).toBe(
         '"schema"."already"',
      );
      expect(TablePath.renderManifest("`ds`.`events`", "standardsql")).toBe(
         "`ds`.`events`",
      );
   });
});

describe("TablePath.parts on hostile parts, per dialect", () => {
   // Hostile parts, minus a dot: BigQuery reads a dot inside backticks as a
   // path separator, so a part holding one does not survive a round trip.
   const PARTS = HOSTILE.filter((p) => !p.includes("."));

   for (const dialect of Object.keys(READERS)) {
      it(`${dialect} reads back every hostile part quoteIdentifier writes`, () => {
         for (const a of PARTS) {
            for (const b of ["t", ...PARTS]) {
               const quoted = [a, b]
                  .map((p) => quoteIdentifier(p, dialect))
                  .join(".");
               expect(TablePath.parts(quoted, dialect)).toEqual([a, b]);
            }
         }
      });
   }

   it("reads bare and partly quoted paths", () => {
      expect(TablePath.parts('"S".t', "snowflake")).toEqual(["S", "t"]);
      expect(TablePath.parts("my-proj.ds.t", "standardsql")).toEqual([
         "my-proj",
         "ds",
         "t",
      ]);
   });

   it("refuses a path that does not parse, or that holds a part quoteIdentifier refuses", () => {
      const refused: [string, string][] = [
         ["`ds`.`t", "standardsql"],
         ['"s"."t', "postgres"],
         ['"s"x.t', "postgres"],
         ['s."t"."', "postgres"],
         ["s..t", "postgres"],
         ['"s".', "postgres"],
         ['"".t', "postgres"],
         ['s"x.t', "postgres"],
         ["`ds`.`a\\nb`", "standardsql"],
         ["`ds`.`a\nb`", "standardsql"],
         ['"s"."a\u0000b"', "postgres"],
         ["`ds`.`t\\`", "standardsql"],
         // A doubled backtick is two quotes on BigQuery: the part ends early.
         ["`ds`.`a``b`", "standardsql"],
      ];
      for (const [path, dialect] of refused) {
         expect(TablePath.parts(path, dialect)).toBeUndefined();
      }
   });
});

describe("TablePath.isUsable: one rule for every dialect", () => {
   const NAMES = [
      "s.t",
      '"S".t',
      "`p.d.t`",
      "`a.`.t",
      '"a""b".t',
      "`a``b`.t",
      "s..t",
      '"s"x.t',
      "a\\b",
      "`a\\`b`.t",
      "s.a\nb",
      '"s"."a\u0000b"',
      "my-proj.ds.T x",
   ];

   it("accepts a name only when every dialect reads and quotes it", () => {
      for (const name of NAMES) {
         const everyDialect = Object.keys(READERS).every(
            (d) => TablePath.parts(name, d) !== undefined,
         );
         if (TablePath.isUsable(name)) expect(everyDialect).toBe(true);
      }
   });

   it("refuses a backslash or control character anywhere, and a path BigQuery reads differently", () => {
      expect(TablePath.isUsable("a\\b")).toBe(false);
      expect(TablePath.isUsable("`a\\`b`.t")).toBe(false);
      expect(TablePath.isUsable("s.a\nb")).toBe(false);
      // A doubled backtick reads as one on every dialect but BigQuery.
      expect(TablePath.isUsable("`a``b`.t")).toBe(false);
      // A backticked dot is one part elsewhere, a separator (here, an empty
      // part) on BigQuery.
      expect(TablePath.isUsable("`a.`.t")).toBe(false);
      expect(TablePath.isUsable('"S".t')).toBe(true);
      expect(TablePath.isUsable("`p.d.t`")).toBe(true);
   });
});

describe("TablePath.renderManifest on a path written as SQL", () => {
   it("re-quotes each part, folding a bare one as the dialect does", () => {
      expect(TablePath.renderManifest('"S".t', "snowflake")).toBe('"S"."T"');
      expect(TablePath.renderManifest('"S".T', "postgres")).toBe('"S"."t"');
      expect(TablePath.renderManifest("`p-1.ds.t`", "standardsql")).toBe(
         "`p-1`.`ds`.`t`",
      );
      expect(TablePath.renderManifest("`ds`.`a\\`b`", "standardsql")).toBe(
         "`ds`.`a\\`b`",
      );
   });

   it("never inlines a path as given: one that does not parse is refused", () => {
      expect(() =>
         TablePath.renderManifest("`ds`.`a``b`", "standardsql"),
      ).toThrow(UnquotableIdentifierError);
      expect(() => TablePath.renderManifest('"s"."t', "postgres")).toThrow(
         UnquotableIdentifierError,
      );
   });

   it("keeps a plain dotted path's case", () => {
      expect(TablePath.renderManifest("Sch.Orders", "snowflake")).toBe(
         '"Sch"."Orders"',
      );
   });
});

describe("a dotted quoted part, and folding", () => {
   it("is usable everywhere but refused alone at a BigQuery build or bind, never quoted as another path", () => {
      for (const name of ['"a.b".t', '"a.".t', '"my.schema"."t"']) {
         expect(TablePath.isUsable(name)).toBe(true);
         expect(() => TablePath.renderManifest(name, "standardsql")).toThrow(
            UnquotableIdentifierError,
         );
         expect(TablePath.parts(name, "standardsql")).toBeUndefined();
      }
      expect(TablePath.renderManifest('"my.schema"."t"', "postgres")).toBe(
         '"my.schema"."t"',
      );
      expect(TablePath.renderManifest('"a.b".t', "mysql")).toBe("`a.b`.`t`");
   });

   it("folds a bare part's ASCII letters only, as Postgres and Snowflake do", () => {
      expect(TablePath.renderManifest('"s".Ä', "postgres")).toBe('"s"."Ä"');
      expect(TablePath.renderManifest('"s".ÄbC', "postgres")).toBe('"s"."Äbc"');
      expect(TablePath.renderManifest('"s".straße', "snowflake")).toBe(
         '"s"."STRAßE"',
      );
   });

   it("refuses a legacy name holding a doubled backtick, which BigQuery reads otherwise", () => {
      // Readable on MySQL and Databricks, but not one name in every dialect:
      // refused where host names are checked, so its source answers live.
      expect(TablePath.parts("`s`.`a``b`", "mysql")).toEqual(["s", "a`b"]);
      expect(TablePath.isUsable("`s`.`a``b`")).toBe(false);
   });
});

describe("TablePath.renderRenameTarget", () => {
   it("qualifies the target on Snowflake, which resolves a bare one against the session", () => {
      expect(
         TablePath.renderRenameTarget("MY_SCHEMA.orders_v3", "snowflake"),
      ).toBe('"MY_SCHEMA"."orders_v3"');
   });

   it("qualifies every segment of a catalog-qualified Snowflake path", () => {
      expect(
         TablePath.renderRenameTarget(
            "WAREHOUSE.MY_SCHEMA.orders_v3",
            "snowflake",
         ),
      ).toBe('"WAREHOUSE"."MY_SCHEMA"."orders_v3"');
   });

   it("qualifies the target on MySQL, which also resolves a bare one against the session", () => {
      expect(TablePath.renderRenameTarget("mydb.orders_v3", "mysql")).toBe(
         "`mydb`.`orders_v3`",
      );
   });

   it("qualifies the target on Trino, whose connectors differ on a bare one", () => {
      expect(TablePath.renderRenameTarget("s1.orders_v3", "trino")).toBe(
         '"s1"."orders_v3"',
      );
   });

   it("keeps the target bare on dialects that reject a qualified one", () => {
      // Postgres, BigQuery and DuckDB all name the table within its existing
      // container and refuse a qualified rename target.
      expect(TablePath.renderRenameTarget("public.orders_v3", "postgres")).toBe(
         '"orders_v3"',
      );
      expect(TablePath.renderRenameTarget("ds.orders_v3", "standardsql")).toBe(
         "`orders_v3`",
      );
      expect(TablePath.renderRenameTarget("main.orders_v3", "duckdb")).toBe(
         '"orders_v3"',
      );
   });

   it("is a no-op on an already-unqualified name", () => {
      expect(TablePath.renderRenameTarget("orders_v3", "snowflake")).toBe(
         '"orders_v3"',
      );
      expect(TablePath.renderRenameTarget("orders_v3", "postgres")).toBe(
         '"orders_v3"',
      );
   });

   it("reads a target written as SQL as the build and serve read it", () => {
      expect(TablePath.renderRenameTarget('"Sales"."orders"', "postgres")).toBe(
         '"orders"',
      );
      expect(
         TablePath.renderRenameTarget('"Sales"."orders"', "snowflake"),
      ).toBe('"Sales"."orders"');
   });
});

describe("TablePath.parts: the one parser of a bound table name", () => {
   const cases: [string, string, string[] | undefined][] = [
      ["an unquoted path", "s.t", ["s", "t"]],
      ["a quoted path", '"s"."t"', ["s", "t"]],
      ["a quoted part holding a dot", '"my.schema"."t"', ["my.schema", "t"]],
      ["a doubled quote inside a part", '"s"."t""q"', ["s", 't"q']],
      ["a mix of quoted and unquoted parts", 's."T x"', ["s", "T x"]],
      ["backtick parts", "`p`.`d`.`t`", ["p", "d", "t"]],
      ["a doubled backtick", "`a``b`", ["a`b"]],
      ["an unclosed quote", '"s.t', undefined],
      ["text after a closing quote", '"s"x.t', undefined],
      ["an empty part", "s..t", undefined],
   ];
   for (const [label, path, parts] of cases) {
      it(label, () => {
         expect(TablePath.parts(path, "postgres")).toEqual(parts);
      });
   }

   it("reads a BigQuery path in one pair of backticks as its parts", () => {
      expect(TablePath.parts("`proj.ds.t`", "standardsql")).toEqual([
         "proj",
         "ds",
         "t",
      ]);
      // Elsewhere a backticked dot is part of the name.
      expect(TablePath.parts("`a.b`", "mysql")).toEqual(["a.b"]);
   });

   it("is the inverse of TablePath.render", () => {
      for (const dialect of ["postgres", "standardsql", "snowflake"]) {
         for (const path of [
            "s.t",
            "proj-1.ds.T x",
            'a.b"c',
            "a.b`c",
            "a.b\\c",
            "a`.\\b.c\\`",
         ]) {
            expect(
               TablePath.parts(
                  TablePath.render(path.split("."), dialect),
                  dialect,
               ),
            ).toEqual(path.split("."));
         }
      }
   });
});

describe("sqlString on DuckDB", () => {
   it("quotes a value as a standard string, doubling a single quote", () => {
      expect(sqlString("it's", "duckdb")).toBe("'it''s'");
      expect(sqlString("a\\b", "duckdb")).toBe("'a\\b'");
      expect(sqlString("", "duckdb")).toBe("''");
   });
});

describe("a strict table path reading", () => {
   // [path, Postgres folded, Snowflake folded, lenient Postgres reading]
   const TABLE: [
      string,
      string[] | undefined,
      string[] | undefined,
      string[] | undefined,
   ][] = [
      [
         "public.orders",
         ["public", "orders"],
         ["PUBLIC", "ORDERS"],
         ["public", "orders"],
      ],
      [
         "Public.Orders",
         ["public", "orders"],
         ["PUBLIC", "ORDERS"],
         ["public", "orders"],
      ],
      [
         " public . orders ",
         ["public", "orders"],
         ["PUBLIC", "ORDERS"],
         [" public ", " orders "],
      ],
      [
         '"My Schema"."T"',
         ["My Schema", "T"],
         ["My Schema", "T"],
         ["My Schema", "T"],
      ],
      ['"a.b".t', ["a.b", "t"], ["a.b", "T"], ["a.b", "t"]],
      ['"a""b".t', ['a"b', "t"], ['a"b', "T"], ['a"b', "t"]],
      ["t$1._x", ["t$1", "_x"], ["T$1", "_X"], ["t$1", "_x"]],
      ["my-db.t", undefined, undefined, ["my-db", "t"]],
      ["1t", undefined, undefined, ["1t"]],
      ['"".t', undefined, undefined, undefined],
      ["`a`.t", undefined, undefined, ["a", "t"]],
      ["a.", undefined, undefined, undefined],
      ["a..b", undefined, undefined, undefined],
      ["a b", undefined, undefined, ["a b"]],
      ["orders; DROP TABLE x", undefined, undefined, ["orders; drop table x"]],
   ];

   it("reads only SQL names, folded as the dialect folds an unquoted one", () => {
      for (const [path, pg, sf, lenient] of TABLE) {
         expect(
            TablePath.foldedParts(path, "postgres", { strict: true }),
            path,
         ).toEqual(pg);
         expect(
            TablePath.foldedParts(path, "snowflake", { strict: true }),
            path,
         ).toEqual(sf);
         expect(TablePath.foldedParts(path, "postgres"), path).toEqual(lenient);
      }
   });

   it("takes only the dialect's own quote character", () => {
      expect(
         TablePath.parse("`p-1`.ds.t", "standardsql", { strict: true }),
      ).toEqual([
         { value: "p-1", quoted: true },
         { value: "ds", quoted: false },
         { value: "t", quoted: false },
      ]);
      expect(
         TablePath.parse('"ds".t', "standardsql", { strict: true }),
      ).toBeUndefined();
      expect(TablePath.parse('"ds".t', "postgres", { strict: true })).toEqual([
         { value: "ds", quoted: true },
         { value: "t", quoted: false },
      ]);
   });
});
