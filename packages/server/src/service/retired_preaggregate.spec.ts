// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   isRetiredPreaggregate,
   retiredPreaggregateFinding,
} from "./retired_preaggregate";

/** The register's generic rewrite, which every retired note is given. */
const GENERIC =
   'write `#(rollup)` with the same keys, its grain a list (`grain=["a", "b"]`), or remove a `#@ -preaggregate` line';

/** The finding's message and rewrite, joined as the load failure joins them. */
function line(text: string): string | undefined {
   const finding = retiredPreaggregateFinding(text);
   if (!finding) return undefined;
   expect(finding.code).toBe("preaggregate-retired");
   expect(finding.route).toBe("preaggregate");
   expect(finding.outcome).toBe("malformed");
   expect(finding.rewrite).toBe(GENERIC);
   return `${finding.message}; ${finding.rewrite}`;
}

describe("the retired rollup spellings", () => {
   it("refuses each with the register's generic rewrite, quoting the note as written", () => {
      expect(line('#(preaggregate) grain=["a", "b"] name="s.t"\n')).toBe(
         '`#(preaggregate) grain=["a", "b"] name="s.t"` is no longer read: `#(preaggregate)` is retired; ' +
            GENERIC,
      );
      expect(line('#@ preaggregate grain="a, b" storage="lake"')).toBe(
         '`#@ preaggregate grain="a, b" storage="lake"` is no longer read: `#@ preaggregate` is retired; ' +
            GENERIC,
      );
   });

   it("reads the retired word in any case", () => {
      for (const text of [
         '#@ Preaggregate grain="status"',
         '#@ PREAGGREGATE grain="status"',
         '#@Preaggregate grain="status"',
         '#@ persist Preaggregate grain="a"',
         '#(Preaggregate) grain=["a"]',
         '#(PREAGGREGATE) grain=["a"]',
         "#@ -Preaggregate",
      ]) {
         expect(isRetiredPreaggregate(text)).toBe(true);
         // The message quotes the note as its author wrote it.
         expect(line(text)).toStartWith("`" + text + "`");
      }
      // A value spelled like the word is a value, not the directive.
      expect(isRetiredPreaggregate('#@ persist name="Preaggregate"')).toBe(
         false,
      );
   });

   it("reads the directive structurally: any key, any depth, any case", () => {
      for (const text of [
         '#@ Preaggregate{grain="status"}',
         '#@ preaggregate { grain="status" }',
         '#@ Preaggregate=true grain="status"',
         '#@ Preaggregate.grain="status"',
         '#@ PREAGGREGATE.grain=["a", "b"] name="s.t"',
         "#@ -preaggregate",
         "#@ -PreAggregate",
         // A clearing line spaced after its `-`, which the parser refuses.
         "#@ - preaggregate",
         // Keys in braces, which the parser refuses at the top level: read
         // as the keys inside them.
         '#@ {preaggregate grain="a"}',
         '#@ {Preaggregate grain="a"}',
         // Unparseable: fails closed on the word outside quoted strings.
         '#@ preaggregate grain="a',
      ]) {
         expect([text, isRetiredPreaggregate(text)]).toEqual([text, true]);
         expect(line(text)).toContain("is no longer read: `#@ preaggregate`");
      }
   });

   it("reads every bracket and block form the registry routes, trimmed and in any case", () => {
      for (const text of [
         '#(Preaggregate ) grain=["status"]',
         '#( preaggregate) grain=["status"]',
         '#(PREAGGREGATE)grain=["status"]',
         '#|(preaggregate) grain=["status"]\n|#',
         '#[preaggregate] grain=["status"]',
         '#<preaggregate> grain=["status"]',
         '#{preaggregate} grain=["status"]',
         '##(preaggregate) grain=["status"]',
         '#[Preaggregate ] grain=["status"]',
      ]) {
         expect([text, isRetiredPreaggregate(text)]).toEqual([text, true]);
         expect(line(text)).toContain("is no longer read: `#(preaggregate)`");
      }
      for (const text of [
         '#|@ preaggregate grain="status"\n|#',
         '#|@\npreaggregate grain="status"\n|#',
      ]) {
         expect([text, isRetiredPreaggregate(text)]).toEqual([text, true]);
         expect(line(text)).toContain("is no longer read: `#@ preaggregate`");
      }
   });

   it("leaves every other note alone", () => {
      for (const text of [
         '#(rollup) grain=["a"]',
         '#@ persist name="t"',
         "#@ -persist",
         '#(doc) "preaggregate the totals"',
         "# preaggregated",
         '#@ persist name="preaggregate"',
         '#@ persist name="t',
      ]) {
         expect(isRetiredPreaggregate(text)).toBe(false);
         expect(retiredPreaggregateFinding(text)).toBeUndefined();
      }
   });
});
