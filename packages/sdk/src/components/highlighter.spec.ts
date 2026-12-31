// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { highlightTokens, type HighlightedToken } from "./highlighter";

const lineText = (line: HighlightedToken[]) =>
   line.map((t) => t.content).join("");
const colors = (line: HighlightedToken[]) => [
   ...new Set(line.filter((t) => t.content.trim()).map((t) => t.color)),
];
/** The color of the token on `line` whose text is `text`. */
const colorOf = (line: HighlightedToken[], text: string) => {
   const token = line.find((t) => t.content.trim() === text);
   if (!token) throw new Error(`no token "${text}" in "${lineText(line)}"`);
   return token.color;
};

/** The color the highlighter gives a keyword, read off `source`. */
async function keywordColor() {
   const [line] = await highlightTokens("source: a is b", "malloy");
   return colorOf(line!, "source");
}

describe("the Malloy highlighter", () => {
   it("colors a one-line description as one description", async () => {
      const [line] = await highlightTokens(
         "#(doc) Counted by year, in order.",
         "malloy",
      );
      expect(colors(line!)).toHaveLength(1);
      expect(colors(line!)).not.toContain(await keywordColor());
   });

   it("colors a block description as one description, keywords and all", async () => {
      const code = [
         "dimension:",
         "  #(doc) One line, named by the year it starts.",
         "  #|(doc)",
         "  The season, named by the year it starts: 2023 is the winter of",
         "  November 2023 to April 2024. Its own code names it by",
         "  the year it ends.",
         "  |#",
         "  season is year(observation_date) - 1",
      ].join("\n");
      const lines = await highlightTokens(code, "malloy");
      expect(lines.map(lineText)).toEqual(code.split("\n"));

      // The one-line description's color is the description color.
      const description = colors(lines[1]!);
      expect(description).toHaveLength(1);
      // Every line of the block, opener to closer, is that one color: `by`,
      // `year` and `is` inside it are words, not keywords.
      for (const i of [2, 3, 4, 5, 6])
         expect({ line: i, colors: colors(lines[i]!) }).toEqual({
            line: i,
            colors: description,
         });
      // Highlighting resumes after the closer: `is` is a keyword again.
      expect(colorOf(lines[7]!, "is")).toBe(await keywordColor());
   });

   it("ends a model-level block description at its own closer", async () => {
      const code = [
         "##|(doc)",
         "About this model, by year.",
         "|##",
         "source: a is b",
      ].join("\n");
      const lines = await highlightTokens(code, "malloy");
      expect(colors(lines[1]!)).toEqual(colors(lines[0]!));
      expect(colors(lines[2]!)).toEqual(colors(lines[0]!));
      expect(colorOf(lines[3]!, "source")).toBe(await keywordColor());
   });

   it("does not end a `#|` block at `|##`", async () => {
      const code = ["#|(doc)", "|##", "by year", "|#", "source: a is b"].join(
         "\n",
      );
      const lines = await highlightTokens(code, "malloy");
      const description = colors(lines[0]!);
      for (const i of [1, 2, 3])
         expect({ line: i, colors: colors(lines[i]!) }).toEqual({
            line: i,
            colors: description,
         });
      expect(colorOf(lines[4]!, "source")).toBe(await keywordColor());
   });

   it("does not end a block at an inline or deeper-indented `|#`", async () => {
      const code = [
         "  #|(doc)",
         "  text |# by year",
         "    |# is",
         "  |#",
         "  dimension: x is 1",
      ].join("\n");
      const lines = await highlightTokens(code, "malloy");
      const description = colors(lines[0]!);
      for (const i of [1, 2, 3])
         expect({ line: i, colors: colors(lines[i]!) }).toEqual({
            line: i,
            colors: description,
         });
      expect(colorOf(lines[4]!, "is")).toBe(await keywordColor());
   });

   it("colors a render tag's name apart from its value", async () => {
      const [line] = await highlightTokens('# number="0"', "malloy");
      const name = colorOf(line!, "number");
      const value = colorOf(line!, '"0"');
      expect(name).not.toBe(value);
      // A tag is not a description: its name is not in the description color.
      const [doc] = await highlightTokens("#(doc) Words.", "malloy");
      expect(colors(doc!)).not.toContain(name);
   });

   it("colors `given:` as a keyword", async () => {
      const [line] = await highlightTokens(
         "given: first_season :: number is 2020",
         "malloy",
      );
      expect(colorOf(line!, "given")).toBe(await keywordColor());
   });

   it("colors keywords and strings in ordinary code", async () => {
      const [line] = await highlightTokens(
         "source: a is duckdb.table('data/a.parquet')",
         "malloy",
      );
      const keyword = await keywordColor();
      expect(colorOf(line!, "is")).toBe(keyword);
      expect(colorOf(line!, "'data/a.parquet'")).not.toBe(keyword);
   });
});
