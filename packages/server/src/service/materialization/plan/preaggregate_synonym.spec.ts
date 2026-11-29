// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `#@ preaggregate` read as the `#(rollup)` line it means: the two spellings
 * `#(rollup)` does not take are normalized, negation clears the lines above
 * it, and a line that cannot be carried is handed to the reader as written.
 */

import { describe, expect, it } from "bun:test";
import type { AnnotationNote } from "../../annotations";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { preaggregateLines } from "./preaggregate_synonym";

const URL = testFileURL("synonym", "m.malloy");

/** One note per line, each at its own position. */
function notes(...lines: string[]): AnnotationNote[] {
   return lines.map((text, line) => ({
      text: `${text}\n`,
      at: {
         url: URL,
         range: {
            start: { line, character: 0 },
            end: { line, character: text.length },
         },
      },
   })) as AnnotationNote[];
}

const rollups = (...lines: string[]) =>
   preaggregateLines(notes(...lines)).map((l) => l.rollup);

describe("preaggregateLines", () => {
   it("reads a comma-separated grain as a list, and a list as written", () => {
      expect(
         rollups(
            '#@ preaggregate grain="category, order_day"',
            '#@ preaggregate grain=["region"]',
         ),
      ).toEqual([
         '#(rollup) grain=["category", "order_day"]',
         '#(rollup) grain=["region"]',
      ]);
   });

   it("carries storage=, name=, namespace= and freshness, nested keys winning", () => {
      expect(
         rollups(
            '#@ preaggregate grain="a" storage="lake" freshness.window="1h"',
            '#@ preaggregate { grain="b" name="analytics.t" } grain="c"',
            '#@ preaggregate grain="d" namespace="ns"',
         ),
      ).toEqual([
         '#(rollup) grain=["a"] storage="lake" freshness.window="1h"',
         '#(rollup) grain=["b"] name="analytics.t"',
         '#(rollup) grain=["d"] namespace="ns"',
      ]);
   });

   it("clears every line above a #@ -preaggregate, and reads the ones after it", () => {
      expect(
         rollups(
            '#@ preaggregate grain="a"',
            "#@ -preaggregate",
            '#@ preaggregate grain="b"',
         ),
      ).toEqual(['#(rollup) grain=["b"]']);
   });

   it("reads the line at the author's position, so a diagnostic points at it", () => {
      const [line] = preaggregateLines(
         notes("# label=x", '#@ preaggregate grain="a"'),
      );
      expect(line.note.text).toBe('#(rollup) grain=["a"]\n');
      expect(
         (line.note as { at: { range: { start: { line: number } } } }).at.range
            .start.line,
      ).toBe(1);
   });

   it("keeps a missing or empty grain and an unknown key for the reader to refuse", () => {
      expect(
         rollups(
            '#@ preaggregate storage="lake"',
            '#@ preaggregate grain=""',
            '#@ preaggregate grain="a" colour="red"',
         ),
      ).toEqual([
         '#(rollup) storage="lake"',
         "#(rollup) grain=[]",
         '#(rollup) grain=["a"] colour',
      ]);
   });

   it("hands a line that reads the environment or does not parse to the reader as written", () => {
      const lines = preaggregateLines(
         notes("#@ preaggregate grain=@env.GRAIN", '#@ preaggregate grain="a'),
      );
      expect(lines.map((l) => l.rollup)).toEqual([undefined, undefined]);
      expect(lines.map((l) => l.note.text)).toEqual([
         "#@ preaggregate grain=@env.GRAIN\n",
         '#@ preaggregate grain="a\n',
      ]);
   });

   it("carries a value on freshness itself, for the reader to judge", () => {
      expect(
         rollups(
            '#@ preaggregate grain="a" freshness=1h',
            '#@ preaggregate grain="b" freshness="1h" freshness.window="2h"',
         ),
      ).toEqual([
         '#(rollup) grain=["a"] freshness="1h"',
         '#(rollup) grain=["b"] freshness="1h" freshness.window="2h"',
      ]);
   });

   it("reads a #@ line that names preaggregate after another key, carrying that key for the reader to refuse", () => {
      expect(
         rollups(
            '#@ persist preaggregate grain="a"',
            '#@ grain="b" preaggregate',
         ),
      ).toEqual(['#(rollup) persist grain=["a"]', '#(rollup) grain=["b"]']);
   });

   it("reads no other line", () => {
      expect(
         rollups(
            "#@ persist",
            '#@ persist name="preaggregate"',
            '#(rollup) grain=["a"]',
            "# x",
         ),
      ).toEqual([]);
   });
});
