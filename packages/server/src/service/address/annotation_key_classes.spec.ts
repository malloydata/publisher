// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   MATERIALIZE_KEYS,
   PERSIST_KEYS,
   ROLLUP_ROUTE_KEYS,
} from "../core/annotations/annotation_reader";
import {
   MATERIALIZE_CONTENT_KEYS,
   MATERIALIZE_KEY_CLASSES,
   type MaterializeContent,
   materializeContent,
   PERSIST_KEY_CLASSES,
   ROLLUP_KEY_CLASSES,
} from "./annotation_key_classes";

describe("every key of a stored table's annotation has a class", () => {
   // A route that gains a key fails here until the key is classed, and a
   // content key until the text address folds it.
   it.each([
      ["#(materialize)", MATERIALIZE_KEYS, MATERIALIZE_KEY_CLASSES],
      ["#@ persist", PERSIST_KEYS, PERSIST_KEY_CLASSES],
      ["#(rollup)", ROLLUP_ROUTE_KEYS, ROLLUP_KEY_CLASSES],
   ] as const)("%s", (_, keys, classes) => {
      expect(Object.keys(classes).sort()).toEqual([...keys].sort());
   });

   it("folds each #(materialize) content key", () => {
      const content = Object.entries(MATERIALIZE_KEY_CLASSES)
         .filter(([, c]) => c === "content")
         .map(([key]) => key);
      expect(content.sort()).toEqual([...MATERIALIZE_CONTENT_KEYS].sort());
      // Each is a field of the fold: an added key fails to compile here.
      const fold: Required<
         Pick<MaterializeContent, (typeof MATERIALIZE_CONTENT_KEYS)[number]>
      > = { inline: ["a"] };
      expect(Object.keys(fold).sort()).toEqual(content);
      // `#@ persist` takes no content key; a rollup's grain is its text's.
      expect(
         Object.values(PERSIST_KEY_CLASSES).filter((c) => c === "content"),
      ).toEqual([]);
      expect(
         Object.entries(ROLLUP_KEY_CLASSES)
            .filter(([, c]) => c === "content")
            .map(([key]) => key),
      ).toEqual(["grain"]);
   });
});

describe("materializeContent", () => {
   it("folds inline= parsed: each entry once, sorted", () => {
      expect(materializeContent({ inline: ["b", "a", "b"] })).toEqual({
         inline: ["a", "b"],
      });
      expect(materializeContent({ inline: [] })).toBeUndefined();
      expect(materializeContent({})).toBeUndefined();
   });

   it("keeps a pair table's block order only where it has more than one block", () => {
      expect(
         materializeContent({ inline: ["t", "i"], lanes: ["t", "i"] }),
      ).toEqual({ inline: ["i", "t"], lanes: ["t", "i"] });
      expect(materializeContent({ inline: ["i"], lanes: ["i"] })).toEqual({
         inline: ["i"],
      });
   });
});
