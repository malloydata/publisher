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
   expect(finding.code).toBe("preaggregate-retired");
   expect(finding.route).toBe("preaggregate");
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
         'write `#(rollup) grain=["a"] name="s.by_a"`',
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

   it("reads the directive structurally: any key, any depth, any case", () => {
      for (const [text, rewrite] of [
         [
            '#@ Preaggregate{grain="status"}',
            'write `#(rollup) grain=["status"]`',
         ],
         [
            '#@ preaggregate { grain="status" }',
            'write `#(rollup) grain=["status"]`',
         ],
         [
            '#@ Preaggregate=true grain="status"',
            'write `#(rollup) grain=["status"]`',
         ],
         [
            '#@ Preaggregate.grain="status"',
            'write `#(rollup) grain=["status"]`',
         ],
         [
            '#@ PREAGGREGATE.grain=["a", "b"] name="s.t"',
            'write `#(rollup) grain=["a", "b"] name="s.t"`',
         ],
         [
            "#@ -preaggregate",
            "remove it, and the `#@ preaggregate` lines above it that it cleared",
         ],
         [
            "#@ -PreAggregate",
            "remove it, and the `#@ preaggregate` lines above it that it cleared",
         ],
         // Keys in braces, which the parser refuses at the top level: read
         // as the keys inside them.
         ['#@ {preaggregate grain="a"}', 'write `#(rollup) grain=["a"]`'],
         ['#@ {Preaggregate grain="a"}', 'write `#(rollup) grain=["a"]`'],
      ]) {
         expect([text, isRetiredPreaggregate(text)]).toEqual([text, true]);
         expect(line(text)).toContain(rewrite);
      }
   });

   it("reads a bracketed route trimmed, in any case, with its keys", () => {
      for (const text of [
         '#(Preaggregate ) grain=["status"]',
         '#( preaggregate) grain=["status"]',
         '#(PREAGGREGATE)grain=["status"]',
      ]) {
         expect(line(text)).toContain('write `#(rollup) grain=["status"]`');
      }
   });

   it("reads every bracket and block form the registry routes", () => {
      for (const text of [
         '#|(preaggregate) grain=["status"]\n|#',
         '#[preaggregate] grain=["status"]',
         '#<preaggregate> grain=["status"]',
         '#{preaggregate} grain=["status"]',
         '##(preaggregate) grain=["status"]',
         '#[Preaggregate ] grain=["status"]',
      ]) {
         expect([text, isRetiredPreaggregate(text)]).toEqual([text, true]);
         expect(line(text)).toContain('(rollup) grain=["status"]`');
      }
      for (const text of [
         '#|@ preaggregate grain="status"\n|#',
         '#|@\npreaggregate grain="status"\n|#',
      ]) {
         expect([text, isRetiredPreaggregate(text)]).toEqual([text, true]);
         expect(line(text)).toContain('write `#(rollup) grain=["status"]`');
      }
   });

   it("fails a note that writes two grains, naming both, rather than guess", () => {
      for (const text of [
         '#@ preaggregate{grain="a"} grain="b" namespace="ns"',
         '#@ grain="b" preaggregate { grain="a" }',
      ]) {
         const got = line(text);
         expect(got).toContain("it writes two grains, ");
         expect(got).toContain('["a"]');
         expect(got).toContain('["b"]');
         expect(got).toContain(
            "write one `#(rollup)` line for each grain you meant",
         );
      }
      // The same grain written twice is one grain.
      expect(line('#@ preaggregate{grain="a"} grain="a"')).toContain(
         'write `#(rollup) grain=["a"]`',
      );
   });

   it("never alters a quoted value", () => {
      expect(
         line('#@ preaggregate grain="a" name="a Preaggregate b"'),
      ).toContain('write `#(rollup) grain=["a"] name="a Preaggregate b"`');
      expect(
         line('#(preaggregate) grain=["a"] name="x.PREAGGREGATE"'),
      ).toContain('write `#(rollup) grain=["a"] name="x.PREAGGREGATE"`');
      for (const text of [
         '#@ persist name="Preaggregate"',
         "#@ persist name='a preaggregate b'",
         '#(doc) "write #@ preaggregate no more"',
      ]) {
         expect([text, isRetiredPreaggregate(text)]).toEqual([text, false]);
      }
   });

   it("writes a namespace= as a name= in that schema, in any case", () => {
      for (const text of [
         '#@ preaggregate grain="a, b" namespace="s"',
         '#@ preaggregate grain="a, b" Namespace="s"',
         '#(preaggregate) grain=["a", "b"] NAMESPACE="s"',
      ]) {
         expect(line(text)).toContain(
            'write `#(rollup) grain=["a", "b"] name="s.by_a_b"`',
         );
         expect(line(text)).toContain("the table is renamed");
      }
      expect(
         line('#@ preaggregate grain="a" namespace="s" name="s.t"'),
      ).toContain('write `#(rollup) grain=["a"] name="s.t"`');
      expect(line('#@ preaggregate grain="a" namespace=@env.NS')).toContain(
         "namespace= written by hand",
      );
   });

   it("names a key that reads the environment, to write by hand", () => {
      expect(line('#@ preaggregate grain="a" name=@env.TABLE')).toBe(
         '`#@ preaggregate grain="a" name=@env.TABLE` is no longer read: `#@ preaggregate` is retired; name= cannot be carried over as written; write `#(rollup)` with the same keys, its grain a list (`grain=["a", "b"]`), and name= written by hand',
      );
   });

   it("reads keys nested in the directive, the nested form winning", () => {
      expect(
         line('#@ name="x.y" preaggregate { grain="a" name="s.t" }'),
      ).toContain('write `#(rollup) name="s.t" grain=["a"]`');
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
