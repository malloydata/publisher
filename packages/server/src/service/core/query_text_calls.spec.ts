// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `extractRunViewCall` and `extractRunQueryCall` ask Malloy's parser
 * (`malloyToQuery`) first and fall through to the lexer reader for any text
 * it does not read as exactly the plain call `queryToMalloy` prints. This
 * pins, over a corpus, that the two together answer exactly what the lexer
 * reader alone answered: the golden was written by the reader before the
 * parser was asked. Regenerate only for an intended change, with
 * UPDATE_GOLDENS=1.
 */

import { malloyToQuery } from "@malloydata/malloy";
import type * as Malloy from "@malloydata/malloy-interfaces";
import { queryToMalloy } from "@malloydata/malloy-interfaces";
import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { LEXER_CORPUS } from "./lexer_corpus";
import {
   extractRunQueryCall,
   extractRunViewCall,
   plainCall,
} from "./query_text";

const GOLDEN = path.join(__dirname, "query_text_calls.golden.json");

const HAND_WRITTEN = [
   "run: orders -> by_month",
   "RUN: orders -> by_month",
   "Run: q1",
   "run: q1",
   "run: orders -> by_month;",
   "run: q1;",
   "run:orders->by_month",
   "run:  orders -> by_month",
   "run: orders  -> by_month",
   "run:\n  orders\n  ->\n  by_month\n",
   "run: orders -> by_month\n",
   " run: orders -> by_month",
   "# bar_chart\nrun: orders -> by_month",
   "# bar_chart\nrun: q1",
   "##! experimental\nrun: orders -> by_month",
   "-- c\nrun: orders -> v // x\n",
   "run: orders -> v -- c",
   "/* c */ run: q1",
   "run: `orders` -> `by month`",
   "run: `orders` -> by_month",
   "run: `a\\`b` -> `v`",
   "run: ünï -> çødé",
   "run: `ünï` -> `çødé`",
   "run: orders.x -> v",
   "run: orders -> j.v",
   "run: j.q1",
   "run: orders(p is 1) -> v",
   "run: q1(p is 1)",
   "run: q1()",
   "run: orders -> by_month + { where: x = 1 }",
   "run: orders -> by_month + { where: x ~ f'US' }",
   "run: orders -> by_month + { where: x > 1 }",
   "run: orders -> by_month -> { select: * }",
   "run: orders -> by_month -> other",
   "run: q1 + { where: x = 1 }",
   "run: q1 + { limit: 3 }",
   "run: q1 -> { select: * }",
   "run: q1 -> v",
   "orders -> v",
   "q1",
   "run: run -> v",
   "run: run",
   "run: s -> run",
   "run: select -> index",
   "run: `select` -> `index`",
   "run: source -> v",
   "run: `source` -> v",
   "run: `count` -> `all`",
   "run: a -> v\nrun: b -> w",
   "run: q1\nrun: q2",
   "source: x is locked\nrun: x -> v",
   "import 'x.malloy'\nrun: x -> v",
   "query: q is a -> v\nrun: q",
   "run: orders -> by_month\n;",
   "run: (q1)",
   "run: (orders -> by_month)",
   "run: orders -> { group_by: x }",
   "run: orders -> by_month + by_x",
   "run: q1 + q2",
   "run: duckdb.table('x') -> { select: * }",
   "run: orders extend { dimension: y is 1 } -> by_month",
   "run: orders -> `by_month`",
   "run: 1abc -> v",
   "run: `1abc` -> v",
   "run: orders -> v\n-- trailing",
   "run: orders -> v; run: b -> w",
   "",
   "run:",
   "run: ",
   "select: 1",
   "run: orders -> v\n# a\n",
   "run:\torders\t->\tv",
   "run: orders -> v ",
   "run: orders - > v",
   "run: orders -> v + {}",
   "run: q1 + {}",
   "run: orders -> v {}",
   "run: `orders` -> v + {}",
   "run: o -> v\nsource: s is o",
   "source: s is o\nrun: s -> v",
];

/** Names that each test a quoting or decoding rule. */
const NAMES = [
   "orders",
   "select",
   "index",
   "run",
   "source",
   "count",
   "all",
   "Date",
   "my col",
   "gated-source",
   "a`b",
   "a\\",
   "a\\nb",
   "çødé",
   "注文",
   "1st",
   "a\nb",
   "a\tb",
   "a\rb",
   "a\u0001b",
   "a b",
   "a b",
   "a -- b",
   "a // b",
   "a /* b",
   "a # b",
   "a'b",
   'a"b',
   "a{b",
   "a;b",
   "run:",
   "a -> b",
   "",
   " ",
];

const print = (definition: Malloy.Query["definition"]): string =>
   queryToMalloy({ definition });

/** Every text `queryToMalloy` prints for a plain call over {@link NAMES}. */
function printedCalls(): string[] {
   const texts: string[] = [];
   for (const name of NAMES) {
      texts.push(print({ kind: "query_reference", name }));
      for (const [source, view] of [
         [name, "v"],
         ["s", name],
         [name, name],
      ]) {
         texts.push(
            print({
               kind: "arrow",
               source: { kind: "source_reference", name: source },
               view: { kind: "view_reference", name: view },
            }),
         );
      }
   }
   return texts;
}

function corpus(): string[] {
   const lexer = Object.values(LEXER_CORPUS).flatMap((text) => [
      text,
      `${text}\nrun: s -> v`,
      `${text}\nrun: q`,
   ]);
   return [...new Set([...HAND_WRITTEN, ...printedCalls(), ...lexer])];
}

const shape = <T extends { otherNames: ReadonlySet<string> }>(
   call: T | undefined,
) => call && { ...call, otherNames: [...call.otherNames].sort() };

describe("extractRunViewCall and extractRunQueryCall", () => {
   it("answer every text in the corpus exactly as the lexer reader did", () => {
      const actual = corpus().map((text) => ({
         text,
         view: shape(extractRunViewCall(text)) ?? null,
         query: shape(extractRunQueryCall(text)) ?? null,
      }));
      const json = `${JSON.stringify(actual, null, 2)}\n`;
      if (process.env.UPDATE_GOLDENS === "1") fs.writeFileSync(GOLDEN, json);
      expect(JSON.parse(json)).toEqual(
         JSON.parse(fs.readFileSync(GOLDEN, "utf8")),
      );
   });

   it("takes Malloy's reading for the printed plain calls", () => {
      // The texts the parser answers: each is a plain call that reads back
      // as the text itself. Most of the printed ones are.
      const parsed = corpus().filter((text) => {
         const { query, logs } = malloyToQuery(text);
         return (
            query !== undefined &&
            !logs?.some((log) => log.severity === "error") &&
            queryToMalloy(query) === text
         );
      });
      expect(parsed).toContain("run: orders -> by_month");
      expect(parsed).toContain("run: q1");
      expect(parsed).toContain("run: `my col` -> v");
      expect(parsed.length).toBeGreaterThan(NAMES.length * 2);
   });

   it("dispatches a printed plain call to Malloy's reading and the rest to the lexer", () => {
      // Taken by the parser: each reader answers what plainCall read.
      for (const [text, call] of [
         ["run: orders -> by_month", { source: "orders", name: "by_month" }],
         ["run: q1", { name: "q1" }],
         ["run: `my col` -> v", { source: "my col", name: "v" }],
      ] as const) {
         expect(plainCall(text)).toEqual(call);
      }
      expect(extractRunViewCall("run: orders -> by_month")).toMatchObject({
         source: "orders",
         view: "by_month",
      });
      // Left to the lexer: not what Malloy prints, or never parsed here.
      for (const text of [
         "run: q1;",
         "RUN: q1",
         "run: (q1)",
         "run: orders -> by_month + { where: x > 1 }",
         "run: orders -> { group_by: region }",
         "run: q1 // a comment",
      ]) {
         expect(plainCall(text)).toBeUndefined();
      }
   });
});
