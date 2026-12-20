// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The exact-view-call predicate, with its two targets. One predicate finds
 * the call; each target keeps its own outcome: an extract's view target
 * re-roots an exact or refined call and refuses any other use (400
 * EXTRACT_REFINEMENT_REFUSED), and the view leg's target finds only a call on
 * the declaring source, by sourceID.
 */

import { describe, expect, it } from "bun:test";
import { ExtractRefinementRefusedError } from "../../errors";
import { testFileURL } from "../../test_helpers/test_file_url";
import {
   rerootViewCall,
   type ViewTarget,
} from "../extracts/extract_reroot_query";
import {
   calledView,
   isAt,
   viewCallHead,
   viewCallPattern,
   nameTokenPattern,
} from "./view_call";

const URL_ = testFileURL("p", "m.malloy");
const OTHER_URL = testFileURL("p", "o.malloy");
const at = (line: number, character: number) => ({
   url: URL_,
   range: { start: { line, character } },
});

const target: ViewTarget = {
   sourceName: "s",
   viewName: "v",
   declared: "lake.t",
   generatedQuery: "__publisher_extract_q",
   sourceAt: { url: URL_, line: 0, character: 8 },
   viewAt: { url: URL_, line: 1, character: 8 },
   modelPath: "m.malloy",
};

/** `s` declares target view `v`; `s2` extends `s`; `other` has its own `v`. */
const contents = {
   s: {
      location: at(0, 8),
      fields: [{ name: "v", type: "turtle", location: at(1, 8) }],
   },
   s2: {
      location: at(3, 8),
      fields: [{ name: "v", type: "turtle", location: at(1, 8) }],
   },
   other: {
      location: {
         url: OTHER_URL,
         range: { start: at(0, 8).range.start },
      },
      fields: [
         {
            name: "v",
            type: "turtle",
            location: {
               url: OTHER_URL,
               range: { start: at(1, 8).range.start },
            },
         },
      ],
   },
   __publisher_extract_q: { location: at(2, 0) },
};

const run = (query: string) => rerootViewCall({ query }, contents, [target]);

describe("the exact-view-call predicate", () => {
   it("finds a call at the head through a target, and nothing else", () => {
      const found = calledView(
         "run: s -> v -> { select: * }",
         (source, view) =>
            source === "s" && view === "v"
               ? { target: 1, itself: true }
               : undefined,
      );
      expect(found?.target).toBe(1);
      expect(found?.call.laterStages).toBe(1);
      expect(
         calledView("run: s -> { nest: v }", () => ({
            target: 1,
            itself: true,
         })),
      ).toBeUndefined();
   });

   it("matches an IR location exactly", () => {
      expect(isAt(at(1, 8), target.viewAt)).toBe(true);
      expect(isAt(at(1, 9), target.viewAt)).toBe(false);
   });

   it("places the last call, either name backquoted", () => {
      expect(viewCallHead("run: `s` -> v", "s", "v")).toEqual({
         index: 5,
         length: 8,
      });
      expect(viewCallHead("run: s -> w", "s", "v")).toBeUndefined();
      // Two calls: the last statement's, which Malloy runs, not the first.
      const twice = "run: s -> v\nrun: s -> v";
      expect(viewCallHead(twice, "s", "v")).toEqual({
         index: twice.lastIndexOf("s -> v"),
         length: "s -> v".length,
      });
      expect(viewCallPattern("s", "v").test("( s -> `v` )")).toBe(true);
      expect(nameTokenPattern("s").test("ss -> v")).toBe(false);
   });
});

describe("an extract's view target keeps its own outcomes", () => {
   it("re-roots an exact call, a refined one, and one that goes on", () => {
      expect(run("run: s -> v")?.request.query).toBe(
         "run: `__publisher_extract_q`",
      );
      const refined = run("run: s -> v + { limit: 1 }");
      expect(refined?.refined).toBe(true);
      expect(refined?.request.query).toBe(
         "run: `__publisher_extract_q` + { limit: 1 }",
      );
      expect(run("run: s -> v -> { select: * }")?.request.query).toBe(
         "run: `__publisher_extract_q` -> { select: * }",
      );
   });

   it("re-roots the REST form", () => {
      expect(
         rerootViewCall({ sourceName: "s", queryName: "v" }, contents, [target])
            ?.request.query,
      ).toBe("run: `__publisher_extract_q`");
   });

   it("refuses a call through an extension, and a nest, with 400", () => {
      expect(() => run("run: s2 -> v")).toThrow(ExtractRefinementRefusedError);
      expect(() => run("run: s -> { nest: v }")).toThrow(
         ExtractRefinementRefusedError,
      );
   });

   it("leaves an unrelated source's view of the same name alone", () => {
      expect(run("run: other -> v")).toBeUndefined();
   });
});
