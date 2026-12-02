// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   findsComposite,
   persistentStructs,
   relationReadsGiven,
} from "./persist_build_ids";

/** `depth` nested records, the innermost marked as given. */
function nested(depth: number, leaf: Record<string, unknown>): unknown {
   let node: unknown = leaf;
   for (let i = 0; i < depth; i++) node = { fields: [node] };
   return node;
}

describe("persistentStructs", () => {
   it("finds every struct marked persistent at any depth, each once", () => {
      const shared = { persistent: true, name: "base" };
      const root = {
         fields: [
            { join: "one", ...shared },
            { join: "two", fields: [shared] },
         ],
         pipeline: [{ structRef: shared }],
      };
      const { structs, tooDeep } = persistentStructs(root);
      expect(tooDeep).toBe(false);
      expect(structs).toHaveLength(2);
      expect(structs).toContain(shared);
   });

   it("says when it stopped at its depth limit, rather than reporting nothing", () => {
      const { structs, tooDeep } = persistentStructs(
         nested(150, { persistent: true }),
      );
      expect(tooDeep).toBe(true);
      expect(structs).toEqual([]);
   });

   it("survives a cycle", () => {
      const a: Record<string, unknown> = { persistent: true };
      a.self = a;
      expect(persistentStructs(a).structs).toEqual([a]);
   });
});

describe("findsComposite", () => {
   it("finds a composite source at any depth, inside a join included", () => {
      expect(findsComposite({ type: "table" })).toBe(false);
      expect(
         findsComposite({
            type: "table",
            fields: [{ join: "one", type: "composite", sources: [] }],
         }),
      ).toBe(true);
   });

   it("is undefined, not false, when it stopped at its depth limit", () => {
      expect(findsComposite(nested(150, { type: "table" }))).toBeUndefined();
      // A composite above the limit is still found.
      expect(findsComposite({ type: "composite", deep: nested(150, {}) })).toBe(
         true,
      );
   });
});

describe("relationReadsGiven", () => {
   it("reads a given in the relation's SQL segments or its query", () => {
      expect(relationReadsGiven({ selectSegments: [{ sql: "x" }] })).toBe(
         false,
      );
      expect(relationReadsGiven({ query: { givenUsage: [{ id: "G" }] } })).toBe(
         true,
      );
      expect(
         relationReadsGiven({ selectSegments: [{ e: { node: "given" } }] }),
      ).toBe(true);
   });
});
