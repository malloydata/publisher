// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import { derivationTerminals } from "../governance/caller_joins";
import {
   extractRunQueryCall,
   extractRunViewCall,
   buildDerivationBaseMap,
   buildIsEdgeMap,
   buildJoinBaseMap,
   buildSourceAliasMap,
   collectIdentifierNames,
   namesOnlyAsPathHeads,
   definitionTextAt,
   extractRunTargetSourceName,
   extractRunTargetSourceNames,
   lastRunStatementText,
   locateProblemsInCallerText,
   malloyPaths,
   stripMalloyCommentsAndLiterals,
   UNREADABLE_BASE,
} from "./query_text";

describe("service/core/query_text", () => {
   describe("lastRunStatementText", () => {
      it("reads the last top-level run: up to the next statement", () => {
         const cell = [
            'import "../models/orders.malloy"',
            "source: mine is orders extend { where: id > 2 }",
            "# bar_chart",
            "run: orders -> { join_one: h is hidden on h.id = id; aggregate: n is count() }",
            "type: Foo is { a :: string }",
         ].join("\n");
         expect(lastRunStatementText(cell)).toBe(
            "# bar_chart\nrun: orders -> { join_one: h is hidden on h.id = id; aggregate: n is count() }",
         );
      });

      it("keeps a block annotation's chart config above the run:", () => {
         const cell = "#| bar_chart {\n  size: lg\n|#\nrun: s -> v";
         expect(lastRunStatementText(cell)).toBe(cell);
      });

      it("reads a run: under a markdown block annotation with an open bracket in it", () => {
         const cell = "#|(markdown)\nRevenue (USD, by region\n|#\nrun: s -> v";
         expect(lastRunStatementText(cell)).toBe(cell);
      });

      it("reads no run: inside a block annotation after the statement", () => {
         expect(
            lastRunStatementText(
               "run: a -> v\n#|(markdown)\nthen run: b -> v\n|#",
            ),
         ).toBe("run: a -> v");
      });

      it("reads a multi-line triple-quoted filter string as one string", () => {
         const cell = [
            "run: s -> {",
            "  where: label ~ f'''",
            "    \\} source: x",
            "  '''",
            "  aggregate: n",
            "}",
         ].join("\n");
         expect(lastRunStatementText(cell)).toBe(cell);
      });

      it("reads a name that starts with a keyword and goes on past ASCII as a name", () => {
         expect(lastRunStatementText("run: importé -> by_region")).toBe(
            "run: importé -> by_region",
         );
      });

      it("keeps a comment among the tags, and stops at the notebook's own ## tags", () => {
         expect(
            lastRunStatementText(
               '## title="T"\n# bar_chart\n-- why\n# size=lg\nrun: s -> v',
            ),
         ).toBe("# bar_chart\n-- why\n# size=lg\nrun: s -> v");
         expect(lastRunStatementText("# a\n##| x\n|##\n# b\nrun: s -> v")).toBe(
            "# b\nrun: s -> v",
         );
      });

      it("leaves a tag on an earlier statement with that statement", () => {
         expect(
            lastRunStatementText("# bar_chart\nsource: x is s\nrun: x -> v"),
         ).toBe("run: x -> v");
      });

      it("keeps the closing backtick of a quoted name at the end", () => {
         expect(lastRunStatementText("run: s -> `by region`")).toBe(
            "run: s -> `by region`",
         );
      });

      it("reads every cell shape the SDK's own reader used to read", () => {
         const cases: [string, string | undefined][] = [
            [
               "##! experimental.givens\nimport \"a.malloy\"\ngiven: R :: string is 'x'\nsource: s is t extend {}\nrun: s -> {\n  aggregate: n is count()\n}",
               "run: s -> {\n  aggregate: n is count()\n}",
            ],
            [
               '## title="T"\n# bar_chart\n# label="By month"\nrun: s -> v',
               '# bar_chart\n# label="By month"\nrun: s -> v',
            ],
            ["run: a -> v\nrun: b -> v", "run: b -> v"],
            ["# bar_chart\n\nrun: s -> v", "# bar_chart\n\nrun: s -> v"],
            [
               "# bar_chart\n// by month\nrun: s -> v",
               "# bar_chart\n// by month\nrun: s -> v",
            ],
            [
               "source: s is t extend {}\n\n# bar_chart\n\nrun: s -> v",
               "# bar_chart\n\nrun: s -> v",
            ],
            ['## title="T"\n\nrun: s -> v', "run: s -> v"],
            [
               "run: orders -> by_region\nsource: later is orders extend {}",
               "run: orders -> by_region",
            ],
            [
               "run: s -> {\n  group_by: a\n}\n# doc\nquery: q is s -> v",
               "run: s -> {\n  group_by: a\n}",
            ],
            ["run: s -> v; source: t is s extend {}", "run: s -> v"],
            [
               "run: orders -> by_region\ntype: Foo is { a :: string }",
               "run: orders -> by_region",
            ],
            [
               "source: s is orders extend {}; run: s -> { aggregate: n is count() }",
               "run: s -> { aggregate: n is count() }",
            ],
            ["run: a -> v\n/*\nrun: b -> v\n*/", "run: a -> v"],
            ["run: a -> v\n// run: b -> v\n-- run: c -> v", "run: a -> v"],
            [
               "run: a -> { where: note = 'run: b'; select: * }",
               "run: a -> { where: note = 'run: b'; select: * }",
            ],
            ["/* run: a -> v */ source: s is t extend {}", undefined],
            ['import "a.malloy"', undefined],
            [
               "source: s is t extend { view: run_me is { group_by: x } }",
               undefined,
            ],
            ["", undefined],
            [
               'run: a -> { where: note = """run: b -> v"""; select: * }',
               'run: a -> { where: note = """run: b -> v"""; select: * }',
            ],
            [
               "run: `my source` -> { aggregate: n is count() }",
               "run: `my source` -> { aggregate: n is count() }",
            ],
            [
               "# bar_chart\n# size=large\nrun: s -> v\n",
               "# bar_chart\n# size=large\nrun: s -> v",
            ],
         ];
         for (const [cell, query] of cases) {
            expect(lastRunStatementText(cell)).toBe(query);
         }
      });

      it("takes the last of two runs, and stops at a top-level ;", () => {
         expect(
            lastRunStatementText(
               "run: a -> x\nrun: b -> { limit: 1 }; query: q is a -> x",
            ),
         ).toBe("run: b -> { limit: 1 }");
      });

      it("ignores a run: in a comment or a string, and a cell with none", () => {
         expect(
            lastRunStatementText("// run: hidden -> x\nsource: s is orders"),
         ).toBe(undefined);
         expect(
            lastRunStatementText("run: orders -> { where: note = 'run: x' }"),
         ).toBe("run: orders -> { where: note = 'run: x' }");
      });
   });

   describe("extractRunTargetSourceName", () => {
      it("returns undefined for empty/absent text", () => {
         expect(extractRunTargetSourceName(undefined)).toBeUndefined();
         expect(extractRunTargetSourceName("")).toBeUndefined();
      });

      it("reads the source from a `run:` query", () => {
         expect(extractRunTargetSourceName("run: flights -> { ... }")).toBe(
            "flights",
         );
      });

      it("reads the source from a bare `source -> view` query", () => {
         expect(extractRunTargetSourceName("flights -> by_carrier")).toBe(
            "flights",
         );
      });

      it("unwraps a backtick-quoted (e.g. hyphenated) source name", () => {
         expect(
            extractRunTargetSourceName("run: `customer-orders` -> { ... }"),
         ).toBe("customer-orders");
         expect(extractRunTargetSourceName("`gated-source` -> view")).toBe(
            "gated-source",
         );
      });

      it("prefers the `run:` target over a leading arrow line", () => {
         expect(
            extractRunTargetSourceName("run: flights -> { aggregate: c }"),
         ).toBe("flights");
      });

      it("reads `run:` in any keyword case, keeping the name's own case", () => {
         // Malloy keywords are case-insensitive; a lowercase-only reader let
         // `RUN:` skip every pre-compile check keyed on the run target.
         expect(extractRunTargetSourceName("RUN: Flights -> { x }")).toBe(
            "Flights",
         );
         expect(extractRunTargetSourceName("Run: flights -> { x }")).toBe(
            "flights",
         );
         expect(extractRunTargetSourceName("rUn :`my-src` -> { x }")).toBe(
            "my-src",
         );
      });

      it("reads a non-ASCII run target", () => {
         expect(extractRunTargetSourceName("run: café -> { x }")).toBe("café");
      });

      it("returns undefined when there is no run target", () => {
         expect(
            extractRunTargetSourceName("source: x is y + { dimension: a }"),
         ).toBeUndefined();
      });
   });

   describe("buildSourceAliasMap", () => {
      it("maps a single derivation declaration", () => {
         expect(buildSourceAliasMap("source: a is b")).toEqual(
            new Map([["a", "b"]]),
         );
      });

      it("maps multiple declarations", () => {
         const map = buildSourceAliasMap(
            "source: a is b\nsource: c is d\nrun: a -> view",
         );
         expect(map.get("a")).toBe("b");
         expect(map.get("c")).toBe("d");
      });

      it("unwraps backticks on either side of `is`", () => {
         const map = buildSourceAliasMap(
            "source: `my-alias` is `customer-orders`",
         );
         expect(map.get("my-alias")).toBe("customer-orders");
      });

      it("keeps the last declaration when an alias is redefined", () => {
         expect(buildSourceAliasMap("source: a is b\nsource: a is c")).toEqual(
            new Map([["a", "c"]]),
         );
      });

      it("returns an empty map when no declarations are present", () => {
         expect(buildSourceAliasMap("run: flights -> by_carrier")).toEqual(
            new Map(),
         );
      });

      it("strips its own input, so raw caller text cannot forge or erase an edge", () => {
         // The map decides which protected source's filters an ad-hoc query
         // inherits, and nothing re-checks that downstream, so both misreads
         // are silent. Asserted against raw text on purpose: the guarantee is
         // the function's, not the caller's.

         // A declaration inside a literal is not a declaration. Read raw, this
         // one is last-wins and REPLACES the real base.
         expect(
            buildSourceAliasMap(
               "source: a is protected extend {\n" +
                  "  dimension: note is 'source: a is unprotected'\n" +
                  "}",
            ).get("a"),
         ).toBe("protected");

         // A comment does not break a declaration the compiler reads around.
         expect(
            buildSourceAliasMap("source: a is -- c\n protected").get("a"),
         ).toBe("protected");
         expect(
            buildSourceAliasMap("source: a is /* c */ protected").get("a"),
         ).toBe("protected");
      });

      it("is unchanged by a caller that already stripped", () => {
         // Stripping blanks to spaces, so it is idempotent -- which is what
         // makes the internal strip free for the caller that already does it.
         const raw =
            "source: a is protected extend { dimension: n is 'source: a is x' }";
         expect(
            buildSourceAliasMap(stripMalloyCommentsAndLiterals(raw)),
         ).toEqual(buildSourceAliasMap(raw));
      });

      it("reads the declaration shapes the compiler links", () => {
         // Each of these is legal grammar whose edge a narrower pattern
         // declined to link, and a missing edge is silent in the unsafe
         // direction: `resolveFilterSource` returns undefined, no filter is
         // injected, and the caller gets unfiltered rows with no error.
         expect(
            buildSourceAliasMap("source: mine is (protected extend {})").get(
               "mine",
            ),
         ).toBe("protected");
         expect(
            buildSourceAliasMap("source: mine(p::string) is protected").get(
               "mine",
            ),
         ).toBe("protected");
         // `\w` is ASCII-only, so a non-ASCII identifier matched nothing.
         expect(
            buildSourceAliasMap("source: café is protected").get("café"),
         ).toBe("protected");
      });
   });

   describe("buildSourceAliasMap keyword case", () => {
      it("reads `SOURCE:` / `IS` in any case", () => {
         expect(buildSourceAliasMap("SOURCE: a IS b")).toEqual(
            new Map([["a", "b"]]),
         );
         expect(buildSourceAliasMap("Source: A Is B extend {}")).toEqual(
            new Map([["A", "B"]]),
         );
      });
   });

   describe("stripMalloyCommentsAndLiterals", () => {
      const strip = stripMalloyCommentsAndLiterals;

      it("blanks a `--` line comment but keeps the newline", () => {
         expect(strip("run: a -- hide\nrun: b")).toBe("run: a        \nrun: b");
      });

      it("is idempotent across every span it recognises", () => {
         // `buildSourceAliasMap` strips its own input, and the argument that
         // this costs an already-stripping caller nothing rests on running it
         // twice being the same as running it once. Asserted directly rather
         // than through a map comparison, where both sides strip and the
         // property holds whether or not it is true.
         for (const source of [
            "source: a is protected extend { dimension: n is 'source: a is x' }",
            "where: s = 'it''s escaped' and t = \"double\"",
            "source: `quoted name` is protected -- trailing\n run: x",
            "a /* unterminated",
            "a -- unterminated",
            "where: s = 'unterminated",
            "run: x // one\n/* two */ run: y -- three",
            "where: n ~ f'''x''' and m = 1",
            "f'''x",
            'source: a is duckdb.sql("""\nselect "x" %{ b -> { select: * } } y\n""") extend {}',
            "#| open\n  |#\n |#\nrun: a",
            "where: s = r'a\\'b' and t = s\"x\ny\" and u = f`z`",
            // Blanked trivia between a prefix and a quote must not become the
            // prefix's own spacing on a second pass.
            "where: s /* c */ 'x' and f -- c\n\"y\"",
            // A backslash before a line end stops a raw literal; blanking it would not.
            'where: s"x # a\\\n',
         ]) {
            expect(strip(strip(source))).toBe(strip(source));
         }
      });

      it("blanks `//` and block comments, and reads an unterminated one as code, as the lexer does", () => {
         expect(strip("a // x\nb")).toBe("a     \nb");
         expect(strip("a /* x */ b")).toBe("a         b");
         // No closing `*/`: Malloy's lexer reads `/`, `*`, then `x` as code.
         expect(strip("a /* x")).toBe("a /* x");
         // A later block comment still closes and is still blanked.
         expect(strip("a /* x /* y */ z")).toBe("a              z");
         // A string after the unterminated opener is still a string.
         expect(strip("a /* 'x'")).toBe("a /* ' '");
      });

      it("reads many unterminated block comment openers in one pass", () => {
         // Each opener after the first that finds no closer does not search
         // again. Counted, not timed: the characters every search for a
         // closer reads stay linear in the text, where searching again from
         // each opener reads a quadratic number.
         const scanned = (openers: number): number => {
            const text = "/* x ".repeat(openers);
            const indexOf = String.prototype.indexOf;
            let read = 0;
            const spy = spyOn(String.prototype, "indexOf").mockImplementation(
               function (this: string, search: string, from?: number) {
                  if (search === "*/" && this === text) {
                     read += text.length - (from ?? 0);
                  }
                  return indexOf.call(this, search, from);
               },
            );
            try {
               expect(strip(text)).toBe(text);
            } finally {
               spy.mockRestore();
            }
            return read;
         };
         for (const openers of [1_000, 10_000]) {
            expect(scanned(openers)).toBeLessThanOrEqual(5 * openers);
         }
      });

      it("blanks a string-literal body but keeps both delimiters", () => {
         expect(strip("where: s = 'run: hidden'")).toBe(
            "where: s = '           '",
         );
         expect(strip('where: s = "run: hidden"')).toBe(
            'where: s = "           "',
         );
      });

      it("does not treat `--` inside a literal as a comment, nor a quote inside a comment as a literal", () => {
         // If the `--` were read as a comment the trailing `x` would vanish.
         expect(strip("s = '-- not a comment' and x")).toBe(
            "s = '                ' and x",
         );
         // An apostrophe inside a comment must not open a literal that then
         // swallows the following line.
         expect(strip("-- don't\nrun: a")).toBe("        \nrun: a");
      });

      it("preserves backtick-quoted identifiers, which carry real names", () => {
         expect(strip("source: `my-src` is X")).toBe("source: `my-src` is X");
      });

      it("skips a backtick span WHOLE — a comment or quote character inside a legal identifier is not syntax", () => {
         // Malloy lexes a backticked identifier as one token. Scanning inside
         // one let each of these blank the declarations that follow, which was
         // a bypass; the whole tail must survive untouched.
         for (const name of ["a'", 'a"', "z--q", "z//q", "z/*q"]) {
            const t = `source: \`${name}\` is X\nrun: mine -> { select: id }`;
            expect(strip(t)).toBe(t);
         }
      });

      it("does not let a backticked FIELD name erase later declarations", () => {
         const t =
            "source: probe is Open extend { dimension: `q'` is 1 }\nsource: mine is X extend { except: authorized }";
         expect(strip(t)).toBe(t);
      });

      it("stops at an unterminated backtick rather than blanking the rest", () => {
         expect(strip("source: `oops is X")).toBe("source: `oops is X");
      });

      it("does not shift any offset — output length always matches input", () => {
         for (const t of [
            "run: a -- c\nrun: b",
            "s = 'x' /* y */ z",
            "-- only a comment",
            "source: `q` is X",
         ]) {
            expect(strip(t).length).toBe(t.length);
         }
      });
   });

   describe("buildDerivationBaseMap", () => {
      it("collects `source:` and `query:` declarations alike", () => {
         expect(
            buildDerivationBaseMap("source: a is b\nquery: q is a -> { x }"),
         ).toEqual(
            new Map([
               ["a", new Set(["b"])],
               ["q", new Set(["a"])],
            ]),
         );
      });

      it("keeps EVERY base declared for a name, not the last", () => {
         // Load-bearing: a second declaration of a name must be able to add a
         // base to check, never to replace the real one.
         expect(
            buildDerivationBaseMap("source: a is gated\nsource: a is open"),
         ).toEqual(new Map([["a", new Set(["gated", "open"])]]));
      });

      it("reads backtick-quoted names on both sides", () => {
         expect(
            buildDerivationBaseMap("source: `my-src` is `their-src`"),
         ).toEqual(new Map([["my-src", new Set(["their-src"])]]));
      });

      it("links a declaration a comment split, whoever stripped it", () => {
         // This is the shape that evaded a scan: a comment between `is` and the
         // base, which the compiler reads around. The edge is linked whether the
         // caller stripped or not, because the function strips its own input --
         // and both spellings agree, which is the idempotence the change rests
         // on.
         const text = "source: mine is -- c\n X extend { except: g }";
         expect(buildDerivationBaseMap(text).get("mine")).toEqual(
            new Set(["X"]),
         );
         expect(
            buildDerivationBaseMap(stripMalloyCommentsAndLiterals(text)).get(
               "mine",
            ),
         ).toEqual(new Set(["X"]));
      });

      it("reads a non-ASCII identifier", () => {
         expect(buildDerivationBaseMap("source: café is X")).toEqual(
            new Map([["café", new Set(["X"])]]),
         );
      });

      it("reads a parenthesised base and a parameter list on the name", () => {
         expect(
            buildDerivationBaseMap("source: mine is (X extend { except: g })"),
         ).toEqual(new Map([["mine", new Set(["X"])]]));
         expect(
            buildDerivationBaseMap("source: mine(p::string) is Open"),
         ).toEqual(new Map([["mine", new Set(["Open"])]]));
      });

      it("reads `SOURCE:` / `QUERY:` / `IS` in any case", () => {
         expect(
            buildDerivationBaseMap(
               "SOURCE: a IS b EXTEND {}\nQuery: q iS a -> { x }",
            ),
         ).toEqual(
            new Map([
               ["a", new Set(["b"])],
               ["q", new Set(["a"])],
            ]),
         );
      });

      it("does not read a forged declaration out of a string literal", () => {
         const text = "run: mine -> { where: s = 'source: mine is open' }";
         expect(
            buildDerivationBaseMap(stripMalloyCommentsAndLiterals(text)).size,
         ).toBe(0);
      });

      it("reads case-insensitive keywords and keeps the identifier's own case", () => {
         expect(extractRunTargetSourceName("RUN: Flights -> { }")).toBe(
            "Flights",
         );
         expect(extractRunTargetSourceName("Run\n: flights")).toBe("flights");
         expect(extractRunTargetSourceName("run : flights")).toBe("flights");
         expect(buildSourceAliasMap("SOURCE: a IS b").get("a")).toBe("b");
         expect(extractRunTargetSourceName("xrun: flights")).toBeUndefined();
         expect(
            buildSourceAliasMap("source: a is_b c").get("a"),
         ).toBeUndefined();
      });

      it("decodes backtick escapes the way parseString does", () => {
         expect(extractRunTargetSourceName("run: `\\locked`")).toBe("locked");
         expect(extractRunTargetSourceName("run: `locked`")).toBe("locked");
         expect(
            buildDerivationBaseMap("source: mine is `\\locked`").get("mine"),
         ).toEqual(new Set(["locked"]));
         expect(
            buildDerivationBaseMap("source: mine is `\\u006cocked`").get(
               "mine",
            ),
         ).toEqual(new Set(["locked"]));
         expect(buildJoinBaseMap("join_one: `\\g` is `lo\\cked`")).toEqual(
            new Map([["g", new Set(["locked"])]]),
         );
         // An escaped backtick does not close the name.
         expect(
            buildDerivationBaseMap("source: `a\\`b` is c").get("a`b"),
         ).toEqual(new Set(["c"]));
      });

      it("returns the last run:, which is the one Malloy executes", () => {
         expect(
            extractRunTargetSourceName("run: first -> { }\nrun: second -> { }"),
         ).toBe("second");
         expect(
            extractRunTargetSourceNames("run: first -> { }\nRUN: `second`"),
         ).toEqual(["first", "second"]);
      });

      it("reads a Unicode identifier", () => {
         expect(extractRunTargetSourceName("run: café -> { }")).toBe("café");
         // U+093E is Alphabetic but not a letter, so an \p{L} reader split
         // this name in two.
         expect(extractRunTargetSourceName("run: नाम -> { }")).toBe("नाम");
      });

      it("does not let a literal re-point a name away from its real base", () => {
         // The two hardenings that separate this map from buildSourceAliasMap,
         // stated against the exact text that defeated that one: a real
         // derivation from `hidden`, plus a literal spelling a derivation from
         // `curated`. Last-wins over raw text resolved `mine` to `curated`,
         // which is what a boundary keyed on this map would have admitted.
         // Here `mine` must still resolve to `hidden` and nothing else.
         const text =
            "source: mine is hidden extend {\n" +
            "  dimension: note is 'source: mine is curated'\n" +
            "}\nrun: mine -> { group_by: note }";
         expect(
            buildDerivationBaseMap(stripMalloyCommentsAndLiterals(text)).get(
               "mine",
            ),
         ).toEqual(new Set(["hidden"]));
      });

      it("reads a comma-separated list, a tag between the name and is, and nested parameter parens", () => {
         expect(
            buildDerivationBaseMap("source: a is b, c is d").get("c"),
         ).toEqual(new Set(["d"]));
         expect(
            buildDerivationBaseMap("source: a # tag\nis b").get("a"),
         ).toEqual(new Set(["b"]));
         expect(
            buildDerivationBaseMap("source: mine(p is (1 + 2)) is Open").get(
               "mine",
            ),
         ).toEqual(new Set(["Open"]));
      });

      it("does not treat a field definition inside extend { } as an edge", () => {
         expect(
            buildDerivationBaseMap(
               "source: a is b extend { dimension: c is d }",
            ),
         ).toEqual(new Map([["a", new Set(["b"])]]));
         // Nor a `query:` spelled inside a brace block.
         expect(
            buildDerivationBaseMap(
               "source: a is b extend { query: v is b -> { select: * } }",
            ),
         ).toEqual(new Map([["a", new Set(["b"])]]));
      });

      it("does not let a definition named `exports` end the definition list (keyword guard)", () => {
         // matchWord's leading guard alone let "export" match the first six
         // letters of "exports", ending the scan before this edge (and the
         // whole rest of the list) was ever read.
         expect(
            buildDerivationBaseMap("source: exports is b\nsource: c is d"),
         ).toEqual(
            new Map([
               ["exports", new Set(["b"])],
               ["c", new Set(["d"])],
            ]),
         );
      });

      it("gives the same edges whether an f-triple in the first declaration is stripped once or twice", () => {
         // An un-idempotent stripper leaves a stray quote after the f-triple
         // that, on a second pass, opens a new literal and blanks the rest of
         // the line — including the extend block's closing brace, which hides
         // every declaration after it from the walk.
         const text =
            "source: a is protected extend { dimension: n is f'''x''' }, b is c";
         const once = buildDerivationBaseMap(
            stripMalloyCommentsAndLiterals(text),
         );
         const twice = buildDerivationBaseMap(
            stripMalloyCommentsAndLiterals(
               stripMalloyCommentsAndLiterals(text),
            ),
         );
         expect(once.get("b")).toEqual(new Set(["c"]));
         expect(twice).toEqual(once);
      });

      it("reads the edge after a multi-line triple-quoted SQL block", () => {
         const text =
            'source: s is duckdb.sql("""\n  select 1 as x -- "\n""") extend {} a is locked extend {}';
         expect(buildDerivationBaseMap(text).get("a")).toEqual(
            new Set(["locked"]),
         );
         // Code inside `%{ … }` is Malloy, and the SQL resumes after it.
         const embedded =
            'source: s is duckdb.sql("""select * from %{ x -> { select: * } } "y"\n""")\nsource: a is locked';
         expect(buildDerivationBaseMap(embedded).get("a")).toEqual(
            new Set(["locked"]),
         );
      });

      it("reads a base behind a blanked literal as unreadable, not as the next name", () => {
         expect(
            buildDerivationBaseMap("source: a is f'''x''' b is c").get("a"),
         ).toEqual(new Set([UNREADABLE_BASE]));
      });
   });

   describe("buildJoinBaseMap", () => {
      const bases = (text: string, alias: string) =>
         buildJoinBaseMap(text).get(alias);

      it("reads an aliased join and a shorthand join", () => {
         const map = buildJoinBaseMap(
            "run: s extend { join_one: g is gated on id = g.id; join_many: helper on id = helper.id } -> { group_by: g.x }",
         );
         expect(map.get("g")).toEqual(new Set(["gated"]));
         expect(map.get("helper")).toEqual(new Set(["helper"]));
      });

      it("reads JOIN_ONE: and Join_Cross: in any case", () => {
         expect(
            bases("RUN: s EXTEND { JOIN_ONE: g IS gated ON id = g.id }", "g"),
         ).toEqual(new Set(["gated"]));
         expect(bases("run: s extend { Join_Cross: c is gated }", "c")).toEqual(
            new Set(["gated"]),
         );
      });

      it("reads the base of an inline extend, and not the fields inside it", () => {
         const map = buildJoinBaseMap(
            "run: s extend { join_one: e is gated extend { dimension: z is name } on id = e.id }",
         );
         expect(map.get("e")).toEqual(new Set(["gated"]));
         expect(map.has("z")).toBe(false);
      });

      it("never maps an aliased item to itself as if it were shorthand", () => {
         expect(
            bases(
               "run: s extend { join_one: e is gated extend {} on id = e.id }",
               "e",
            ),
         ).toEqual(new Set(["gated"]));
         // A base the scan cannot read is an unreadable edge, never `e -> e`.
         expect(bases("run: s extend { join_one: e is 'x' }", "e")).toEqual(
            new Set([UNREADABLE_BASE]),
         );
      });

      it("reads a parenthesized base and a backtick-quoted alias", () => {
         expect(
            bases(
               "run: s extend { join_one: `my-e` is ((gated extend {})) on id = `my-e`.id }",
               "my-e",
            ),
         ).toEqual(new Set(["gated"]));
      });

      it("reads later items separated by a comma or by nothing", () => {
         const map = buildJoinBaseMap(
            "run: s extend { join_one: a is x with k, b is y on id = b.id c is z extend {} on id = c.id }",
         );
         expect(map.get("a")).toEqual(new Set(["x"]));
         expect(map.get("b")).toEqual(new Set(["y"]));
         expect(map.get("c")).toEqual(new Set(["z"]));
      });

      it("reads annotations before an item and on either side of is", () => {
         expect(
            bases(
               "run: s extend { join_one:\n # tag\n e # x\n is # y\n gated extend {} on id = e.id }",
               "e",
            ),
         ).toEqual(new Set(["gated"]));
      });

      it("ignores comments and literals, and reads through a comment before the base", () => {
         const map = buildJoinBaseMap(
            "-- join_one: fake is forged\nrun: s -> { where: n = 'join_one: lit is forged'; join_one: g is -- c\n gated on id = g.id }",
         );
         expect(map.has("fake")).toBe(false);
         expect(map.has("lit")).toBe(false);
         expect(map.get("g")).toEqual(new Set(["gated"]));
      });

      it("keeps every base of a repeated alias", () => {
         expect(
            bases(
               "source: a is s extend { join_one: e is x on id = e.id }\nrun: s extend { join_one: e is y on id = e.id }",
               "e",
            ),
         ).toEqual(new Set(["x", "y"]));
      });

      it("stops a statement at the next keyword", () => {
         const map = buildJoinBaseMap(
            "run: s extend { join_one: g is gated on id = g.id\n dimension: d is name }",
         );
         expect(map.has("d")).toBe(false);
      });
   });

   describe("buildIsEdgeMap", () => {
      it("reads every NAME is BASE edge, including a join item no statement scan reads", () => {
         const map = buildIsEdgeMap(
            "run: s extend { join_one: a is x on f(a.id, 1) = 1 e is gated extend {} on id = e.id }",
         );
         expect(map.get("e")).toEqual(new Set(["gated"]));
         expect(map.get("a")).toEqual(new Set(["x"]));
      });

      it("is not blanked by a phantom literal an annotation opens", () => {
         const map = buildIsEdgeMap(
            "run: s extend {\n # don't\n join_one: e is rowgated extend {} on id = e.id\n dimension: q is 'x' }",
         );
         expect(map.get("e")).toEqual(new Set(["rowgated"]));
      });

      it("reads through comments and annotations around is", () => {
         expect(
            buildIsEdgeMap(
               "join_one: e -- a\n # b\n is /* c */ (gated extend {})",
            ).get("e"),
         ).toEqual(new Set(["gated"]));
      });

      it("does not backtrack exponentially on crafted trivia", () => {
         // 32 lines of trivia against 128: backtracking over them would take
         // 2^96 times as long on the larger text, not 4.
         const text = (scale: number) =>
            "join_one: e " + "# a -- b // c -- d\n".repeat(64 * scale) + "isnt";
         expectLinear(text, (t) => {
            buildIsEdgeMap(t);
            buildJoinBaseMap(t);
         });
      });
   });

   describe("what the text readers cannot be fed", () => {
      it("blanks a # annotation to end of line, outside strings and backticks", () => {
         expect(
            stripMalloyCommentsAndLiterals("# source: a is b\nsource: c is d"),
         ).toBe("                \nsource: c is d");
         expect(stripMalloyCommentsAndLiterals("dimension: `a#b` is 1")).toBe(
            "dimension: `a#b` is 1",
         );
         expect(stripMalloyCommentsAndLiterals("where: n = '#x'\ny")).toBe(
            "where: n = '  '\ny",
         );
      });

      it("reads a base the annotations around is used to hide", () => {
         expect(
            buildDerivationBaseMap(
               "# source: mine is plain\nsource: mine is\n# note\ngated extend {}",
            ).get("mine"),
         ).toEqual(new Set(["gated"]));
      });

      it("ignores a declaration, a join, or an edge spelled inside a backtick name", () => {
         expect(
            buildDerivationBaseMap(
               "source: mine is ((gated)) extend { dimension: `source: mine is plain` is 1 }",
            ).get("mine"),
         ).toEqual(new Set(["gated"]));
         expect(
            buildJoinBaseMap(
               "run: s extend { dimension: `join_one: g is plain` is 1 }",
            ).has("g"),
         ).toBe(false);
         expect(
            buildIsEdgeMap("dimension: `mine is plain` is 1").has("mine"),
         ).toBe(false);
      });

      it("reads every item of a source: statement", () => {
         expect(
            buildDerivationBaseMap(
               "source: a is plain extend {} mine is gated extend {}",
            ).get("mine"),
         ).toEqual(new Set(["gated"]));
      });

      it("leaves a name whose real base it cannot read unproven beside a forged one", () => {
         const map = buildDerivationBaseMap(
            "source: mine is 'x'\nsource: mine is plain",
         );
         expect(
            derivationTerminals("mine", map, (name) => name === "plain").proven,
         ).toBe(false);
      });

      it("is linear on a 1MB adversarial body", () => {
         const body = (scale: number) =>
            `run: plain extend { join_one: e is plain extend {} on id = e.id } -> { where: name = '${"a -- ".repeat(50_000 * scale)}'; group_by: e.id }\n# ${"a # ".repeat(62_500 * scale)}\n`;
         expect(body(2).length).toBeGreaterThan(1_000_000);
         expectLinear(body, (text) => {
            stripMalloyCommentsAndLiterals(text);
            buildDerivationBaseMap(text);
            buildJoinBaseMap(text);
            buildIsEdgeMap(text);
         });
      });

      it("is linear on one 1MB statement", () => {
         const joins = (scale: number) =>
            `run: plain extend { join_one: ${Array.from(
               { length: 35_000 * scale },
               (_, i) => `a${i} is plain`,
            ).join(", ")} } -> { group_by: a1.id }`;
         const chain = (scale: number) =>
            Array.from({ length: 62_500 * scale }, (_, i) => `x${i}`).join(
               " is ",
            );
         expect(joins(2).length).toBeGreaterThan(1_000_000);
         expect(chain(2).length).toBeGreaterThan(1_000_000);
         expectLinear(joins, (text) => buildJoinBaseMap(text));
         expectLinear(chain, (text) => buildIsEdgeMap(text));
      });

      it("is linear on 1MB of block annotations, SQL blocks and unterminated literals", () => {
         for (const [unit, count] of [
            ["#| a\n", 250_000],
            ["  #| a\n |#\n", 100_000],
            ['x """ y %{ z } ', 70_000],
            ["f''' ", 250_000],
            ["s = 'a\n", 150_000],
            ["`a\n", 400_000],
            ['%"""\\\\', 180_000],
            ['/*\\%"""{\r', 120_000],
            ['/*/*\'\\\\"""', 110_000],
            ['x\\%"""{', 150_000],
            ["@2020-01-02 10:00[", 60_000],
         ] as const) {
            const text = (scale: number) => unit.repeat((count / 2) * scale);
            expect(text(2).length).toBeGreaterThan(1_000_000);
            expectLinear(text, readAll);
         }
         const blankLines = (scale: number) =>
            "\n".repeat(500_000 * scale) + "x -> y";
         expect(blankLines(2).length).toBeGreaterThan(1_000_000);
         expectLinear(blankLines, readAll);
      });
   });

   describe("stripper matches the lexer", () => {
      const strip = stripMalloyCommentsAndLiterals;

      it("blanks a # line annotation", () => {
         expect(strip("run: a # hide\nrun: b")).toBe("run: a       \nrun: b");
      });

      it("closes a #| block only at a column-matched |#", () => {
         const text = "  #| hidden\n  |#\nrun: visible";
         expect(strip(text)).toContain("run: visible");
         expect(strip(text)).not.toContain("hidden");
         // `|##` is not the closer for `#|`, and a closer in the wrong column is not either.
         const wrong = "#| hidden\n |##\nrun: after";
         expect(strip(wrong)).not.toContain("run: after");
      });

      it("ends a plain string at a newline, so the next line is syntax", () => {
         const text = "run: open -> { where: s = 'unterminated\nrun: locked }";
         const stripped = strip(text);
         expect(stripped).toContain("run: locked");
         expect(stripped.split("\n")[1]).toContain("locked");
      });

      it("blanks an f''' literal, and a plain ''' does not swallow the next line", () => {
         const fenced =
            "run: open -> { where: s = f'''\nrun: locked\n''' }\nrun: after";
         expect(strip(fenced)).not.toContain("locked");
         expect(strip(fenced)).toContain("run: after");
         // A plain ''' is '' + an ordinary string, and that string ends at
         // the newline, so the next line is syntax.
         const plain = "where: s = '''\nrun: locked\n'''\nrun: after";
         expect(strip(plain)).toContain("run: locked");
         expect(strip(plain)).toContain("run: after");
      });

      it("ends a backtick name at a newline", () => {
         // An unterminated backtick is one stray character to the lexer, and
         // the next line is syntax.
         expect(strip("dimension: `a\nrun: locked")).toBe(
            "dimension: `a\nrun: locked",
         );
         expect(extractRunTargetSourceName("dimension: `a\nrun: locked")).toBe(
            "locked",
         );
      });

      it("blanks a triple-quoted SQL block to its own close, not to the end of text", () => {
         const text =
            'x is conn.sql("""\nselect 1 -- "\n""") extend {}\nrun: after';
         expect(strip(text)).toContain("run: after");
         expect(strip(text)).toContain(") extend {}");
         expect(strip(text)).not.toContain("select");
      });
   });

   describe("collectIdentifierNames", () => {
      it("reads names from code only, not from a comment or a string literal", () => {
         const names = collectIdentifierNames(
            `run: open -> { where: s = 'n1' and t = "n2" } // n3\n-- n4\n/* n5 */`,
         );
         expect(names.has("open")).toBe(true);
         for (const n of ["n1", "n2", "n3", "n4", "n5"])
            expect(names.has(n)).toBe(false);
      });

      it("still collects a name inside %{ } in a SQL block", () => {
         const names = collectIdentifierNames(
            'source: s is duckdb.sql("""select * from %{ locked -> { select: x } } where note = \'hidden\'""")',
         );
         expect(names.has("locked")).toBe(true);
         expect(names.has("x")).toBe(true);
         expect(names.has("note")).toBe(false);
      });

      it("decodes an escaped backtick name", () => {
         expect(collectIdentifierNames("run: `\\locked`").has("locked")).toBe(
            true,
         );
      });

      it("reads a name after an unterminated block comment opener", () => {
         for (const text of [
            "run: x -> { select: * } /* locked",
            "run: x -> { select: * } /*locked",
            "run: x -> { select: * }\n/* locked -> { select: * }",
            "run: x -> { select: * } /* `locked`",
            "run: x -> { select: * } /* 'a' locked",
         ]) {
            expect(collectIdentifierNames(text).has("locked")).toBe(true);
         }
         // Closed, it is a comment.
         expect(
            collectIdentifierNames("run: x -> { select: * } /* locked */").has(
               "locked",
            ),
         ).toBe(false);
      });
   });

   describe("namesOnlyAsPathHeads", () => {
      const heads = (text: string) => [...namesOnlyAsPathHeads(text)].sort();

      it("returns a name used only to start a path", () => {
         expect(heads("run: obs -> { group_by: sp.name, sp.`kind` }")).toEqual([
            "sp",
         ]);
         expect(heads("run: obs -> { select: sp.* }")).toEqual(["sp"]);
      });

      it("leaves out a name used anywhere else in code", () => {
         // Bare in code.
         expect(
            heads("run: obs -> { group_by: sp.name; where: sp is not null }"),
         ).toEqual([]);
         // A comment or a string is not code.
         expect(
            heads("run: obs -> { group_by: sp.name; where: x = 'sp' } // sp"),
         ).toEqual(["sp"]);
         // After a dot: the path starts at another join.
         expect(heads("run: obs -> { group_by: a.sp.name }")).toEqual(["a"]);
         // Bare as the run target.
         expect(heads("run: sp -> { group_by: sp.name }")).toEqual([]);
      });
   });

   describe("locateProblemsInCallerText", () => {
      const at = (url: string, startLine: number, endLine = startLine) => ({
         url,
         range: {
            start: { line: startLine, character: 4 },
            end: { line: endLine, character: 8 },
         },
      });
      const problem = (location?: ReturnType<typeof at>) => ({
         message: "'nope' is not defined",
         severity: "error" as const,
         code: "field-not-found",
         ...(location ? { at: location } : {}),
      });

      it("moves a problem in the compiled document back by the prefix's lines", () => {
         const [located] = locateProblemsInCallerText(
            [problem(at("internal://query/0f1e", 2))],
            "source: x is customers extend {}\nrun: x -> { group_by: nope }",
            1,
         );
         expect(located.at?.range).toEqual({
            start: { line: 1, character: 4 },
            end: { line: 1, character: 8 },
         });
      });

      it("counts the columns of a line with an emoji as a string does", () => {
         const text = "run: x -> { where: c = '\u{1F4C8}' group_by: nope }";
         const from = text.indexOf("nope") - 1;
         const [located] = locateProblemsInCallerText(
            [
               {
                  ...problem(),
                  at: {
                     url: "internal://query/0f1e",
                     range: {
                        start: { line: 1, character: from },
                        end: { line: 1, character: from + 4 },
                     },
                  },
               },
            ],
            text,
            1,
         );
         const range = located.at?.range;
         expect(range?.start.line).toBe(0);
         expect(text.slice(range?.start.character, range?.end.character)).toBe(
            "nope",
         );
      });

      it("drops the location of a problem outside the caller's lines", () => {
         const located = locateProblemsInCallerText(
            [
               problem(at("internal://query/0f1e", 0)),
               problem(at("internal://query/0f1e", 2)),
            ],
            "run: customers -> { group_by: id }",
            1,
         );
         expect(located.map((prob) => prob.at)).toEqual([undefined, undefined]);
         expect(located.map((prob) => prob.message)).toEqual([
            "'nope' is not defined",
            "'nope' is not defined",
         ]);
      });

      it("drops the location of a problem in another document", () => {
         const [located] = locateProblemsInCallerText(
            [problem(at("file:///pkg/index.malloy", 1))],
            "run: customers -> { group_by: id }\n",
            1,
         );
         expect(located.at).toBeUndefined();
      });

      it("keeps a problem that never had a location", () => {
         expect(
            locateProblemsInCallerText([problem()], "run: customers -> {}", 1),
         ).toEqual([problem()]);
      });
   });
});

/** Every text reader the 1MB cases feed. */
function readAll(text: string): void {
   stripMalloyCommentsAndLiterals(text);
   buildDerivationBaseMap(text);
   collectIdentifierNames(text);
   extractRunTargetSourceName(text);
}

/**
 * Asserts that `read` scales linearly in the size of the text `build` makes,
 * without any fixed millisecond budget, which fails on a loaded machine.
 *
 * It compares the input at a quarter of the full scale against the full scale:
 * a linear reader takes about 4 times as long on the larger text, a quadratic
 * one about 16 times, and an exponential one never finishes. The bound sits at
 * 8, the geometric middle, so either side has a factor of 2 to absorb noise.
 * The two sizes are timed alternately, and each keeps its fastest run, so a
 * burst of load on the machine slows both rather than one; the smaller time
 * is floored so that two very fast runs are not read as a ratio of noise; and
 * a ratio that still misses is measured again, up to three times, because a
 * quadratic reader misses on every attempt.
 */
function expectLinear(
   build: (scale: number) => string,
   read: (text: string) => void,
): void {
   const small = build(0.5);
   const full = build(2);
   let ratio = Infinity;
   for (let attempt = 0; attempt < 3 && ratio >= 8; attempt++) {
      const [smallMs, fullMs] = fastestAlternating(
         () => read(small),
         () => read(full),
      );
      ratio = Math.min(ratio, fullMs / Math.max(smallMs, 2));
   }
   expect(ratio).toBeLessThan(8);
}

/** The fastest of a few runs of each, alternated and each after a full GC. */
function fastestAlternating(
   a: () => void,
   b: () => void,
   runs = 4,
): [number, number] {
   let bestA = Infinity;
   let bestB = Infinity;
   for (let i = 0; i < runs; i++) {
      bestA = Math.min(bestA, timedMs(a));
      bestB = Math.min(bestB, timedMs(b));
   }
   return [bestA, bestB];
}

function timedMs(run: () => void): number {
   Bun.gc(true);
   const start = performance.now();
   run();
   return performance.now() - start;
}

describe("extractRunViewCall", () => {
   it("reads an exact call of a view", () => {
      expect(extractRunViewCall("run: ops -> by_carrier")).toMatchObject({
         source: "ops",
         view: "by_carrier",
         refined: false,
         laterStages: 0,
      });
   });

   it("reads a query that starts from a view, with later stages", () => {
      expect(
         extractRunViewCall(
            "run: ops -> by_carrier -> { select: * } -> top_one",
         ),
      ).toMatchObject({
         source: "ops",
         view: "by_carrier",
         refined: false,
         laterStages: 2,
      });
   });

   it("reads a refinement of the view", () => {
      expect(
         extractRunViewCall(
            "run: ops -> by_carrier + { limit: 3 } -> { select: * }",
         ),
      ).toMatchObject({
         source: "ops",
         view: "by_carrier",
         refined: true,
         laterStages: 1,
      });
   });

   it("reads the bare form, backticked names, and the last run statement", () => {
      expect(extractRunViewCall("`my ops` -> `by carrier`")).toMatchObject({
         source: "my ops",
         view: "by carrier",
      });
      expect(
         extractRunViewCall("run: a -> v1\nrun: b -> v2 -> { select: * }"),
      ).toMatchObject({ source: "b", view: "v2", laterStages: 1 });
   });

   it("ignores comments and strings", () => {
      expect(
         extractRunViewCall(
            "// run: x -> y\nrun: ops -> by_carrier -> { where: name = 'a -> b' }",
         ),
      ).toMatchObject({ source: "ops", view: "by_carrier", laterStages: 1 });
   });

   it("reads nothing from a query whose first stage is not a view name", () => {
      for (const text of [
         "run: ops -> { group_by: carrier }",
         "run: ops extend { dimension: x is 1 } -> by_carrier",
         "run: ops(p is 1) -> by_carrier",
         "run: ops -> by_carrier extend { dimension: x is 1 }",
         "run: ops -> by_carrier + 3",
         "run: ops",
         "",
      ]) {
         expect(extractRunViewCall(text)).toBeUndefined();
      }
   });
});

describe("extractRunQueryCall", () => {
   it("reads an exact call of a named query, as queryName sends it too", () => {
      expect(extractRunQueryCall("run: top_carriers")).toMatchObject({
         query: "top_carriers",
         refined: false,
         laterStages: 0,
      });
      // REST and MCP `queryName` send a backticked name on a line of its own.
      expect(extractRunQueryCall("\nrun: `top carriers`")).toMatchObject({
         query: "top carriers",
         refined: false,
         laterStages: 0,
      });
   });

   it("reads a query that goes on past the named query", () => {
      expect(
         extractRunQueryCall(
            "run: q -> { select: * } -> { aggregate: n is count() }",
         ),
      ).toMatchObject({ query: "q", refined: false, laterStages: 2 });
   });

   it("reads a refinement, which the leg declines", () => {
      expect(extractRunQueryCall("run: q + { limit: 3 }")).toMatchObject({
         query: "q",
         refined: true,
         laterStages: 0,
      });
      expect(
         extractRunQueryCall("run: q + { where: a = 1 } -> { select: * }"),
      ).toMatchObject({ query: "q", refined: true, laterStages: 1 });
   });

   it("reads the last run statement, past other statements, comments and strings", () => {
      expect(
         extractRunQueryCall(
            "// run: x\nquery: q2 is q -> { select: * }\nrun: q2 -> { where: s = 'run: q' }",
         ),
      ).toMatchObject({ query: "q2", refined: false, laterStages: 1 });
      expect(extractRunQueryCall("run: a\nrun: b")).toMatchObject({
         query: "b",
      });
   });

   it("reads nothing from a shape it does not follow", () => {
      for (const text of [
         "run: (q)",
         "run: q + other",
         "run: q extend { dimension: x is 1 }",
         "run: q -> { select: * } + { limit: 1 }",
         "source: s is q",
         "",
      ]) {
         expect(extractRunQueryCall(text)).toBeUndefined();
      }
   });

   it("lists the names the text spells outside the call's head", () => {
      const names = (text: string) => [
         ...(extractRunQueryCall(text)?.otherNames ?? []),
      ];
      expect(names("run: q")).toEqual(["run"]);
      expect(names("\nrun: `q`")).toEqual(["run"]);
      expect(
         names(
            "source: `my src` is fl -> { select: a }\nrun: q -> { select: b }",
         ),
      ).toEqual(["source", "my src", "is", "fl", "select", "a", "run", "b"]);
      // Strings and comments name nothing.
      expect(names("run: q -> { where: s = 'fl' } // fl")).toEqual([
         "run",
         "where",
         "s",
      ]);
      expect([
         ...(extractRunViewCall(
            "run: vs -> v -> { extend: { join_many: f is vs on t = f.t } }",
         )?.otherNames ?? []),
      ]).toContain("vs");
      expect([
         ...(extractRunViewCall("run: vs -> v")?.otherNames ?? []),
      ]).toEqual(["run"]);
   });
});

describe("definitionTextAt", () => {
   const file = `source: s is t extend {
  view: by_c is {
    group_by: c  // a comment with a } in it
    where: c != '{'
  }
  view: \`odd name\` is { group_by: c }
}`;
   const range = (sl: number, sc: number, el: number, ec: number) => ({
      start: { line: sl, character: sc },
      end: { line: el, character: ec },
   });

   it("reads a definition as written, comments and literals included", () => {
      expect(definitionTextAt(file, range(1, 8, 4, 3), "by_c")).toBe(`by_c is {
    group_by: c  // a comment with a } in it
    where: c != '{'
  }`);
   });

   it("reads one after an emoji, whose end Malloy counts one short", () => {
      expect(
         definitionTextAt(
            `// \u{1F4C8}\nview: v is { group_by: c }`,
            range(1, 6, 1, 25),
            "v",
         ),
      ).toBe("v is { group_by: c }");
   });

   it("reads a backticked name", () => {
      expect(definitionTextAt(file, range(5, 8, 5, 37), "odd name")).toBe(
         "`odd name` is { group_by: c }",
      );
   });

   it("refuses a span that is not that definition", () => {
      // Another name, a span that cuts the body short, one past the file.
      expect(
         definitionTextAt(file, range(1, 8, 4, 3), "other"),
      ).toBeUndefined();
      expect(definitionTextAt(file, range(1, 8, 3, 5), "by_c")).toBeUndefined();
      expect(definitionTextAt(file, range(1, 8, 9, 0), "by_c")).toBeUndefined();
      // A rename's location: `v2 is v` reads, but has no body to pair.
      expect(
         definitionTextAt("rename: v2 is v", range(0, 8, 0, 15), "v2"),
      ).toBe("v2 is v");
      expect(definitionTextAt("x is", range(0, 0, 0, 4), "x")).toBeUndefined();
   });
});

describe("malloyPaths", () => {
   it("reads each field reference whole, a dotted one as its path", () => {
      expect(
         malloyPaths(
            "carriers.region in $REGIONS and org = 'a.b' and `my join`.x > 1 // c.d",
         ),
      ).toEqual([
         ["carriers", "region"],
         ["in"],
         ["and"],
         ["org"],
         ["and"],
         ["my join", "x"],
      ]);
   });

   it("leaves a given out, and keeps a method call on its field", () => {
      expect(malloyPaths("$REGIONS.x or amount.sum() > 0")).toEqual([
         ["or"],
         ["amount", "sum"],
      ]);
   });
});

// Each row checked against Malloy's own lexer.
describe("a name written straight after a literal", () => {
   it.each([
      "2.5",
      ".5",
      "1.5e3",
      "1.5E-3",
      "1e+5",
      "@2020",
      "@2020-01",
      "@2020-Q1",
      "@2020-01-02",
      "@2020-01-05-WK",
      "@2020-01-05-wk",
      "@2020-01-02 10",
      "@2020-01-02T10:00",
      "@2020-01-02 10:00:01.5",
      "@2020-01-02 10:00:01,5",
      "@2020-01-02 10:00[America/New_York]",
      "@2020-01-02 10:00[--]",
      "@2020-01-02 10:00[/*]",
      "@2020-01-02T10:00:01.5[#| 'a]",
   ])("is read on its own after %s", (literal) => {
      expect(buildIsEdgeMap(`on x < ${literal}j is g`).get("j")).toEqual(
         new Set(["g"]),
      );
      expect(
         buildJoinBaseMap(`join_one: h on x < ${literal}j is g`).get("j"),
      ).toEqual(new Set(["g"]));
   });

   it("is one token after a bare digit run, as the lexer reads it", () => {
      expect([...buildIsEdgeMap("on x < 5j is g").keys()]).toEqual(["5j"]);
      expect([...buildIsEdgeMap("on x < 1e5j is g").keys()]).toEqual(["1e5j"]);
   });

   it("starts after a lowercase t, which is not a time separator", () => {
      expect([...buildIsEdgeMap("@2020-01-02t10 is g").keys()]).toEqual([
         "t10",
      ]);
   });
});

// Each row checked against Malloy's own lexer.
describe("a name after text the lexer skips", () => {
   const edges = (text: string) =>
      Object.fromEntries(
         [...buildIsEdgeMap(text)].map(([name, bases]) => [name, [...bases]]),
      );

   it.each([
      ["a comment ending in a backslash", "j -- \\\nis g"],
      ["a comment ending in a backslash and CRLF", "j // \\\r\nis g"],
      ["a block comment", "j /* \\\n*/ is g"],
      ["an annotation", "j # \\\nis g"],
      ["a control character in a comment", "j -- \u0001\nis g"],
      ["an escaped backslash ending a SQL block", '"""\\\\""" j is g """'],
      ["an escaped backslash, then %", '"""\\\\%""" j is g'],
      ["an escaped quote in a SQL block", '"""\\""""" j is g'],
      ["an escaped %{ in a SQL block", '"""\\%{""" j is g'],
      ["a lone \\r in a block annotation", "#|\na\r,|#\nj is g"],
   ])("is read past %s", (_, text) => {
      expect(edges(text)).toEqual({ j: ["g"] });
   });

   it("stays inside a block annotation whose closing line a lone \\r breaks", () => {
      expect(edges("#|\na\r|#\nj is g")).toEqual({});
      expect(edges("#|\n|# \ra\nj is g")).toEqual({});
   });
});
