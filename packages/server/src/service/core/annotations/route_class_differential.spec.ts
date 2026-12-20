// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `onMotlyRoute` and `isReservedRoute` read Malloy's `routeOf` in place of
 * Publisher's own prefix tests. Each table holds the value the previous
 * Publisher test gave (`before`) beside the value now, so every row where the
 * two differ is listed here on purpose.
 */

import { describe, expect, it } from "bun:test";
import { isReservedRoute } from "./annotations";
import { onMotlyRoute } from "./motly";

describe("onMotlyRoute against the previous prefix test", () => {
   const rows: Array<[text: string, before: boolean, now: boolean]> = [
      ["#", true, true],
      ["##", true, true],
      ["# x=1", true, true],
      ["## x=1", true, true],
      ["#| x", true, true],
      ["#|\nbody", true, true],
      ["##|\nbody", true, true],
      ["#\tx", true, true],
      ["#\r\n", true, true],
      ["  # x", true, true],
      ["#(doc) d", false, false],
      ["#(x.y) d", false, false],
      ["#(_) x", false, false],
      ["#(-) x", false, false],
      ['#" doc', false, false],
      ['##" doc', false, false],
      ["#! flag", false, false],
      ["##! flag", false, false],
      ["#(materialize)", false, false],
      ["#( x", false, false],
      ["#() x", false, false],
      ["# label=1", false, false],
      ["### x", false, false],
      ['#"x', false, false],
      ["#doc x", false, false],
      ["#<lbl> x", false, false],
      // Text that is no annotation: the old test read whatever followed a
      // missing sigil; Malloy routes nothing that does not open with `#`.
      ["", true, false],
      [" x", true, false],
      ["\t#(doc) x", true, false],
   ];
   for (const [text, , now] of rows) {
      it(`${JSON.stringify(text)} is ${now ? "" : "not "}MOTLY`, () => {
         expect(onMotlyRoute(text)).toBe(now);
      });
   }
   it("differs from the previous test only on text that is no annotation", () => {
      const differing = rows
         .filter(([, before, now]) => before !== now)
         .map(([text]) => text);
      expect(differing).toEqual(["", " x", "\t#(doc) x"]);
   });
});

describe("isReservedRoute against the previous no-letter-or-number test", () => {
   const rows: Array<[route: string, before: boolean, now: boolean]> = [
      ["", true, true],
      ["!", true, true],
      ["@", true, true],
      ['"', true, true],
      [":", true, true],
      ["%", true, true],
      ["-", true, true],
      ["::", true, true],
      ["#", true, true],
      ["|", true, true],
      ["doc", false, false],
      ["label", false, false],
      ["bar-chart", false, false],
      ["agent-hidden", false, false],
      ["https://example.com/ns", false, false],
      ["x.y", false, false],
      ["123", false, false],
      ["══SECURITY══", false, false],
      // Malloy reads these only as bracketed app routes (`#(_)`, `#(<)`):
      // an underscore or a bracket is never part of a sigil.
      ["_", true, false],
      ["__", true, false],
      ["-_", true, false],
      ["<", true, false],
      ["[]", true, false],
      ["()", true, false],
   ];
   for (const [route, , now] of rows) {
      it(`${JSON.stringify(route)} is ${now ? "" : "not "}reserved`, () => {
         expect(isReservedRoute(route)).toBe(now);
      });
   }
   it("differs only on routes no sigil can spell", () => {
      const differing = rows
         .filter(([, before, now]) => before !== now)
         .map(([route]) => route);
      expect(differing).toEqual(["_", "__", "-_", "<", "[]", "()"]);
   });
});
