// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   isRetiredPreaggregate,
   retiredPreaggregateFinding,
} from "./retired_preaggregate";

/** The finding's message and rewrite, joined as the load failure joins them. */
function line(text: string): string | undefined {
   const finding = retiredPreaggregateFinding(text);
   if (!finding) return undefined;
   expect(finding.code).toBe("rollup-invalid");
   expect(finding.outcome).toBe("malformed");
   return `${finding.message}; ${finding.rewrite}`;
}

describe("the retired rollup spellings", () => {
   it("rewrites #(preaggregate) to #(rollup), its keys as written", () => {
      expect(line('#(preaggregate) grain=["a", "b"] name="s.t"\n')).toBe(
         '`#(preaggregate) grain=["a", "b"] name="s.t"` is no longer read: `#(preaggregate)` is retired; `#(rollup)` takes the same keys; write `#(rollup) grain=["a", "b"] name="s.t"`',
      );
      expect(line("#(preaggregate)")).toContain("write `#(rollup)`");
      expect(line('##(preaggregate) grain=["a"]')).toContain(
         'write `##(rollup) grain=["a"]`',
      );
      // Glued, which declared nothing even before it was retired.
      expect(line('#(preaggregate)grain=["a"]')).toContain(
         'write `#(rollup) grain=["a"]`',
      );
   });

   it("translates #@ preaggregate's keys one to one", () => {
      expect(
         line(
            '#@ preaggregate grain="a, b" name="s.t" storage="lake" freshness.window="1h" freshness.fallback="live"',
         ),
      ).toBe(
         '`#@ preaggregate grain="a, b" name="s.t" storage="lake" freshness.window="1h" freshness.fallback="live"` is no longer read: `#@ preaggregate` is retired; storage= is left out: a rollup is built in its base\'s own warehouse; write `#(rollup) grain=["a", "b"] name="s.t" freshness.window="1h" freshness.fallback="live"`',
      );
      expect(line('#@ preaggregate grain=["a"] namespace="s"')).toContain(
         'write `#(rollup) grain=["a"] namespace="s"`',
      );
      expect(line("#@ preaggregate")).toContain("write `#(rollup)`");
   });

   it("reads the retired word in any case", () => {
      for (const [text, rewrite] of [
         [
            '#@ Preaggregate grain="status"',
            'write `#(rollup) grain=["status"]`',
         ],
         [
            '#@ PREAGGREGATE grain="status"',
            'write `#(rollup) grain=["status"]`',
         ],
         [
            '#@Preaggregate grain="status"',
            'write `#(rollup) grain=["status"]`',
         ],
         ['#@ persist Preaggregate grain="a"', 'write `#(rollup) grain=["a"]`'],
         ['#(Preaggregate) grain=["a"]', 'write `#(rollup) grain=["a"]`'],
         ['#(PREAGGREGATE) grain=["a"]', 'write `#(rollup) grain=["a"]`'],
         [
            "#@ -Preaggregate",
            "remove it, and the `#@ preaggregate` lines above it that it cleared",
         ],
      ]) {
         expect(isRetiredPreaggregate(text)).toBe(true);
         expect(line(text)).toContain(rewrite);
         // The message quotes the note as its author wrote it.
         expect(line(text)).toStartWith("`" + text + "`");
      }
      // A value spelled like the word is a value, not the directive.
      expect(isRetiredPreaggregate('#@ persist name="Preaggregate"')).toBe(
         false,
      );
   });

   it("names a key that reads the environment, to write by hand", () => {
      expect(line('#@ preaggregate grain="a" name=@env.TABLE')).toBe(
         '`#@ preaggregate grain="a" name=@env.TABLE` is no longer read: `#@ preaggregate` is retired; name= reads the environment, which a rewrite cannot carry; write `#(rollup)` with the same keys, its grain a list (`grain=["a", "b"]`), and name= written by hand',
      );
   });

   it("reads keys nested in the directive, the nested form winning", () => {
      expect(
         line('#@ grain="x" preaggregate { grain="a" name="s.t" }'),
      ).toContain('write `#(rollup) grain=["a"] name="s.t"`');
   });

   it("names each key #(rollup) has no equivalent for, and leaves it out", () => {
      expect(line('#@ preaggregate grain="a" refresh="full"')).toContain(
         '`#(rollup)` has no equivalent for refresh, so the rewrite leaves it out; write `#(rollup) grain=["a"]`',
      );
      expect(line('#@ persist preaggregate grain="a" watermark="t"')).toContain(
         '`#(rollup)` has no equivalent for persist, watermark, so the rewrite leaves them out; write `#(rollup) grain=["a"]`',
      );
   });

   it("removes #@ -preaggregate", () => {
      for (const text of ["#@ -preaggregate", "#@ - preaggregate"]) {
         expect(line(text)).toContain(
            "remove it, and the `#@ preaggregate` lines above it that it cleared",
         );
      }
   });

   it("falls back to the same keys for a line whose keys cannot be read", () => {
      expect(line('#@ preaggregate grain="a')).toContain(
         'write `#(rollup)` with the same keys, its grain a list (`grain=["a", "b"]`)',
      );
   });

   it("leaves every other note alone", () => {
      for (const text of [
         '#(rollup) grain=["a"]',
         '#@ persist name="t"',
         "#@ -persist",
         '#(doc) "preaggregate the totals"',
         "# preaggregated",
         '#@ persist name="preaggregate"',
      ]) {
         expect(isRetiredPreaggregate(text)).toBe(false);
         expect(retiredPreaggregateFinding(text)).toBeUndefined();
      }
   });
});
