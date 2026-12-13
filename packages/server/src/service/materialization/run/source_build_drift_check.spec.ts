// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a chained build's drift check holds to its recorded shape before the
 * build reads an upstream's table:
 *
 * - {@link driftCheckedSourceIds}: a `#(materialize)` extension's parent,
 *   which the walk of the author's text never reaches (it names the parent,
 *   not the generated build source the build compiles). Without it, an
 *   extension was built over a parent table retyped since the parent's
 *   build, and served the wrong value.
 * - {@link driftCheckedUpstreamName}: what its warning names the upstream: a
 *   rollup's base by the source whose build wrote its table, never the
 *   `<base>__rollup_base` alias its build compiles; and the rollup itself
 *   by {@link rollupLabel}, never its generated `<base>__rollup__…` source.
 */

import { describe, expect, it } from "bun:test";
import { rollupLabel } from "../domain/rollup_measures";
import {
   driftCheckedSourceIds,
   driftCheckedUpstreamName,
} from "./source_build";

describe("the sources a chained build's drift check holds", () => {
   const extension = {
      materializePlans: {
         ext: { buildsOver: { sourceID: "a", sourceName: "a" } },
      },
   } as never;

   it("adds an extension's parent to what the walk reached", () => {
      expect([...driftCheckedSourceIds(new Set(), "ext", extension)]).toEqual([
         "a",
      ]);
      expect([
         ...driftCheckedSourceIds(new Set(["raw_p"]), "ext", extension),
      ]).toEqual(["raw_p", "a"]);
   });

   it("is the walk alone for a source that extends no materialized parent", () => {
      const reached = new Set(["a"]);
      expect(driftCheckedSourceIds(reached, "b", extension)).toBe(reached);
      expect(driftCheckedSourceIds(reached, "b", {} as never)).toBe(reached);
   });
});

describe("the names a drift check's warning gives", () => {
   const at = (
      over: Partial<Parameters<typeof driftCheckedUpstreamName>[0]>,
   ): string =>
      driftCheckedUpstreamName({
         sourceID: "a@m.malloy",
         address: "addr-a",
         entry: { sourceName: "a" },
         lifted: "a__rollup_base",
         parent: undefined,
         planFacts: {},
         rollup: true,
         ...over,
      });

   it("names a rollup's base by the source whose build wrote its table, not its build's alias", () => {
      expect(at({})).toBe("a");
      // An extension of `a` the rollup is declared on shares `a`'s table.
      expect(at({ lifted: "rolled__rollup_base" })).toBe("a");
   });

   it("falls back to the plan's name for a reference that records none", () => {
      expect(
         at({
            entry: {},
            planFacts: { namesByAddress: { "addr-a": ["a", "rolled"] } },
         }),
      ).toBe("a");
   });

   it("names any other build's upstream as its model names it", () => {
      expect(at({ rollup: false, lifted: "a_alias" })).toBe("a_alias");
      expect(
         at({
            rollup: false,
            lifted: undefined,
            entry: {},
            parent: { sourceID: "a@m.malloy", sourceName: "a" },
         }),
      ).toBe("a");
   });

   it("names a rollup by its base and grain", () => {
      expect(
         rollupLabel({ baseSourceName: "rolled", grainDimensions: ["k", "d"] }),
      ).toBe('#(rollup) rollup of source "rolled" at (k, d)');
   });
});
