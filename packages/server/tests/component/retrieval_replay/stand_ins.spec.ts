// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The replay's stand-in judge: it reads a prompt through its grammar and
 * fails loudly when the grammar does not match, and its decision for a field
 * depends only on the target and the field, never on what else the call
 * lists or in which order.
 */

import { describe, expect, it } from "bun:test";
import { QUESTION_HEADER } from "../../../src/retrieval/llm/prompts/judge";
import { PERIOD_TARGET_TEXT } from "../../../src/retrieval/search/rerank";
import {
   MARKERS,
   parseJudgePrompt,
   parseOrderPrompt,
   StandInError,
   standInJudgeReply,
   standInOrderReply,
} from "./stand_ins";

const FORMAT = [
   "Reply with one JSON object and nothing else:",
   '{"picks": [...]}',
];

/** A pick call's prompt: `targets` as [type, text, candidate lines]. */
function prompt(targets: Array<[string, string, string[]]>): string {
   return [
      "Source: sales - Every sale.",
      'Its doc: "Every sale, one row each."',
      "",
      "<targets>",
      ...targets.flatMap(([type, text, lines], i) => [
         `Target ${i + 1} (${type}): ${JSON.stringify(text)}`,
         ...lines,
      ]),
      "</targets>",
      "",
      ...FORMAT,
   ].join("\n");
}

interface Reply {
   picks: Array<{
      target: number;
      candidates: number[];
      values?: string[];
   }>;
   caveats?: string[];
}

const reply = (p: string) => JSON.parse(standInJudgeReply(p)) as Reply;

/** Fields of three sources, as `[number] name (...; source s): doc` lines. */
function field(n: number, name: string, source: string, doc: string): string {
   return `    [${n}] ${name} (measure, number; source ${source}): ${doc}`;
}

describe("the stand-in judge's grammar", () => {
   const ok = prompt([
      ["measure", "total amount", [field(1, "total_amount", "sales", "Sum.")]],
   ]);

   it("reads the source a pick call shows and the question it quotes", () => {
      const withQuestion = ok.replace(
         "</targets>\n",
         `</targets>\n\n${QUESTION_HEADER}\n"Which sales were largest?"\n`,
      );
      expect(parseJudgePrompt(withQuestion)).toMatchObject({
         source: "sales",
         question: "Which sales were largest?",
      });
   });

   it("reads a well-formed prompt", () => {
      expect(parseJudgePrompt(ok).targets[0].candidates[0]).toMatchObject({
         number: 1,
         name: "total_amount",
         kind: "measure",
         dataType: "number",
         source: "sales",
         doc: "Sum.",
      });
   });

   const broken: Array<[string, string, RegExp]> = [
      [
         "no targets block",
         ok.replace("<targets>", "<goals>"),
         /no <targets> \.\.\. <\/targets> block/,
      ],
      [
         "a target line in another format",
         ok.replace("Target 1 (measure)", "Goal 1 [measure]"),
         /line before its first target/,
      ],
      [
         "a candidate line in another format",
         ok.replace(
            "[1] total_amount (measure, number; source sales): Sum.",
            "[1] total_amount - measure from sales: Sum.",
         ),
         /cannot read a judge candidate line/,
      ],
      [
         "an unknown line among the candidates",
         ok.replace("</targets>", "  Candidates follow.\n</targets>"),
         /a line the stand-in cannot read/,
      ],
      [
         "no reply format",
         ok.replace("Reply with one JSON object", "Answer"),
         /no "Reply with one JSON object/,
      ],
      ["no target at all", prompt([]), /lists no target/],
      [
         "a header line it does not know",
         ok.replace("Source: sales - Every sale.", "Sources with candidates:"),
         /cannot read a pick call's source line/,
      ],
      [
         "a question that is not one JSON string",
         ok.replace(
            "</targets>\n",
            `</targets>\n\n${QUESTION_HEADER}\nWhich sales?\n`,
         ),
         /the question of a judge prompt is not one JSON string/,
      ],
      [
         "stored values in another format",
         prompt([
            [
               "dimensional_value",
               "Denver",
               [
                  "    [1] city (dimension, string; source sales): City. | stored values matching the target: 1a Denver [exact]",
               ],
            ],
         ]),
         /cannot read the stored values/,
      ],
   ];
   for (const [name, text, message] of broken) {
      it(`throws a StandInError on ${name}`, () => {
         expect(() => standInJudgeReply(text)).toThrow(StandInError);
         expect(() => standInJudgeReply(text)).toThrow(message);
      });
   }
});

describe("the stand-in judge's decision", () => {
   const lines = {
      sales: [
         field(1, "total_amount", "sales", "Total amount of the sales."),
         field(2, "sale_count", "sales", "Number of sales."),
      ],
      refunds: [
         field(3, "refund_amount", "refunds", "Amount refunded."),
         field(4, "refund_count", "refunds", "Number of refunds."),
      ],
      budgets: [field(5, "total_budget", "budgets", "Planned amount.")],
   };
   /** The picks as `source.name`, best first. */
   const picked = (p: string) => {
      const parsed = parseJudgePrompt(p);
      const byNumber = new Map(
         parsed.targets[0].candidates.map((c) => [
            c.number,
            `${c.source}.${c.name}`,
         ]),
      );
      const r = reply(p).picks[0];
      return { picks: r.candidates.map((n) => byNumber.get(n)) };
   };

   it("decides each field the same in one call, in a call per source, and in any order", () => {
      const all = picked(
         prompt([
            [
               "measure",
               "total amount",
               [...lines.sales, ...lines.refunds, ...lines.budgets],
            ],
         ]),
      );
      const reversed = picked(
         prompt([
            [
               "measure",
               "total amount",
               [...lines.budgets, ...lines.refunds, ...lines.sales].reverse(),
            ],
         ]),
      );
      const perSource = Object.values(lines).flatMap(
         (l) => picked(prompt([["measure", "total amount", l]])).picks,
      );
      expect(all.picks).toEqual([
         "sales.total_amount",
         "budgets.total_budget",
         "refunds.refund_amount",
      ]);
      expect(reversed).toEqual(all);
      expect(new Set(perSource)).toEqual(new Set(all.picks));
   });

   it(`lists the second pick first with ${MARKERS.best2}, and sends no reason, best or caveat`, () => {
      const p = prompt([["measure", "sale amount", lines.sales]]);
      const plain = picked(p);
      const marked = picked(
         prompt([["measure", `sale amount ${MARKERS.best2}`, lines.sales]]),
      );
      expect(plain).toEqual({
         picks: ["sales.total_amount", "sales.sale_count"],
      });
      expect(marked).toEqual({
         picks: ["sales.sale_count", "sales.total_amount"],
      });
      expect(Object.keys(reply(p))).toEqual(["picks"]);
      expect(Object.keys(reply(p).picks[0]).sort()).toEqual([
         "candidates",
         "target",
      ]);
   });

   it("scores a field reached through a join by its own name, not the join path", () => {
      const joined = [
         "    [1] products.brand (dimension, string; source order_items; through the join products): Brand name.",
         "    [2] products.category (dimension, string; source order_items; through the join products): Category.",
      ];
      const r = reply(prompt([["dimension", "product category", joined]]));
      expect(r.picks[0].candidates).toEqual([2]);
   });

   it("reads a dimension target's example values, and picks a field shown holding one", () => {
      const p = [
         "Source: drinks",
         "",
         "<targets>",
         'Target 1 (dimension): "the kind of drink", example values ["beer"]',
         '  [1] style (dimension, string; source drinks): Brewing style. | stored values matching the target: "Beer" (exact, 1.00)',
         "  [2] sku (dimension, string; source drinks): Stock code.",
         "</targets>",
         "",
         ...FORMAT,
      ].join("\n");
      expect(parseJudgePrompt(p).targets[0]).toMatchObject({
         text: "the kind of drink",
         examples: ["beer"],
      });
      expect(reply(p).picks[0].candidates).toEqual([1]);
   });

   it(`still sends a caveat, unasked, with ${MARKERS.caveat}`, () => {
      const r = reply(
         prompt([["measure", `total amount ${MARKERS.caveat}`, lines.sales]]),
      );
      expect(r.caveats).toEqual([
         "stand-in caveat: total_amount on sales was a close call for target 1.",
      ]);
   });

   it(`names a field in an unasked caveat with ${MARKERS.name}<field>, and never reads the marker as words`, () => {
      const plain = reply(prompt([["measure", "total amount", lines.sales]]));
      const r = reply(
         prompt([
            ["measure", `total amount ${MARKERS.name}sale_count`, lines.sales],
         ]),
      );
      expect(r.picks).toEqual(plain.picks);
      expect(r.caveats).toEqual([
         "stand-in caveat: sale_count may answer target 1 too.",
      ]);
   });

   it(`names an unoffered candidate first with ${MARKERS.badPick}, and answers the re-ask validly`, () => {
      const p = prompt([
         ["measure", `total amount ${MARKERS.badPick}`, lines.sales],
      ]);
      expect(reply(p).picks[0].candidates).toContain(102);
      const again = `${p}\n\nYour previous reply was:\n{}\n\nIt was rejected: no.\nReply again with only the corrected JSON.`;
      expect(reply(again).picks[0].candidates).not.toContain(102);
   });

   it(`answers with no JSON at all with ${MARKERS.fail}`, () => {
      const text = standInJudgeReply(
         prompt([["measure", `total amount ${MARKERS.fail}`, lines.sales]]),
      );
      expect(() => JSON.parse(text)).toThrow();
   });

   it("picks the first date or timestamp dimension for the implicit period target", () => {
      const r = reply(
         prompt([
            [
               "dimension",
               PERIOD_TARGET_TEXT,
               [
                  "    [1] region (dimension, string; source sales): Sales region.",
                  "    [2] sold_at (dimension, timestamp; source sales): When the sale was made.",
                  "    [3] shipped_on (dimension, date; source sales): Ship date.",
               ],
            ],
         ]),
      );
      expect(r.picks[0].candidates).toEqual([2]);
   });

   it("names the values that hold the target as a word, else every value matched by spelling", () => {
      const line = (n: number, values: string) =>
         `    [${n}] city (dimension, string; source s${n}): City. | stored values matching the target: ${values}`;
      const r = reply(
         prompt([
            [
               "dimensional_value",
               "Springfield",
               [
                  line(
                     1,
                     '1a "West Springfield" (words, 0.94), 1b "Springfeld Heights" (words, 0.69)',
                  ),
                  line(
                     2,
                     '2a "Springfeld" (typo, 0.70), 2b "Spring" (meaning, 0.40)',
                  ),
                  line(3, '3a "Shelbyville" (meaning, 0.30)'),
               ],
            ],
         ]),
      );
      expect(r.picks[0].candidates).toEqual([1, 2]);
      expect(r.picks[0].values).toEqual(["1a", "2a"]);
   });
});

describe("the stand-in ordering call", () => {
   const order = (sources: string[], question?: string) =>
      [
         ...(question ? [`Question: ${JSON.stringify(question)}`] : []),
         "What the caller is looking for:",
         '  measure: "total amount"',
         '  dimension: "region"',
         "",
         "<sources>",
         ...sources,
         "</sources>",
         "",
         "Reply with one JSON object and nothing else:",
         '{"sources": [<every source number, best first>]}',
      ].join("\n");
   const block = (n: number, name: string, amount: string, region: string) => [
      `[${n}] ${name} - "One row each."`,
      "  Fields search found here:",
      `    for "total amount": ${amount}`,
      `    for "region": ${region}`,
   ];

   it("orders by the summed name score of the fields listed under each target, ties by name", () => {
      const text = order([
         ...block(1, "zeta", "count", "(nothing found)"),
         ...block(2, "beta", "total_amount, amount", "region"),
         ...block(3, "alpha", "amount", "(nothing found)"),
         ...block(4, "aardvark", "amount", "(nothing found)"),
      ]);
      expect(
         parseOrderPrompt(text).sources[1].fields.get("total amount"),
      ).toEqual(["total_amount", "amount"]);
      expect(JSON.parse(standInOrderReply(text))).toEqual({
         sources: [2, 4, 3, 1],
      });
   });

   it("answers an invalid order when the question asks for one", () => {
      const text = order(
         [
            ...block(1, "a", "amount", "region"),
            ...block(2, "b", "amount", "region"),
         ],
         "Totals [replay: order invalid]",
      );
      expect(JSON.parse(standInOrderReply(text))).toEqual({ sources: [92] });
   });

   it("throws a StandInError on a line it does not know", () => {
      const text = order([
         ...block(1, "a", "amount", "region"),
         "  Joins: none",
      ]);
      expect(() => standInOrderReply(text)).toThrow(StandInError);
      expect(() =>
         standInOrderReply(text.replace("What the caller", "What we")),
      ).toThrow(StandInError);
   });
});
