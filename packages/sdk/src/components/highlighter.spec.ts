// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { highlightTokens } from "./highlighter";

const lineText = (line: Array<{ content: string }>) =>
   line.map((t) => t.content).join("");
const colors = (line: Array<{ content: string; color?: string }>) => [
   ...new Set(line.filter((t) => t.content.trim()).map((t) => t.color)),
];

describe("the Malloy highlighter", () => {
   it("colors a block annotation as one annotation, keywords and all", async () => {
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

      // The one-line annotation's colour is the annotation colour.
      const annotation = colors(lines[1]!);
      expect(annotation).toHaveLength(1);
      // Every line of the block, opener to closer, is that one colour: `by`,
      // `year` and `is` inside it are words, not keywords.
      for (const i of [2, 3, 4, 5, 6])
         expect({ line: i, colors: colors(lines[i]!) }).toEqual({
            line: i,
            colors: annotation,
         });
      // Highlighting resumes after the closer: the declaration has a keyword.
      expect(colors(lines[7]!).length).toBeGreaterThan(1);
   });

   it("ends a model-level block annotation at its own closer", async () => {
      const code = [
         "##|(doc)",
         "About this model, by year.",
         "|##",
         "source: a is b",
      ].join("\n");
      const lines = await highlightTokens(code, "malloy");
      expect(colors(lines[1]!)).toEqual(colors(lines[0]!));
      expect(colors(lines[3]!).length).toBeGreaterThan(1);
   });
});
