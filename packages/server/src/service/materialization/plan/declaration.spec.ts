// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Annotations } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import {
   notesDeclarePersist,
   persistAnnotationFields,
   emptyStorageOf,
   placementOf,
   readNotes,
   storageOf,
} from "./declaration";

function notes(line: string) {
   return [
      {
         text: `${line}\n`,
         at: {
            url: "m.malloy",
            range: {
               start: { line: 0, character: 0 },
               end: { line: 0, character: line.length },
            },
         },
      },
   ];
}

const placed = (line: string) =>
   placementOf(readNotes(notes(line), "@").tag, "persist");

const fields = (line: string) =>
   persistAnnotationFields(
      new Annotations({ notes: notes(line) } as ConstructorParameters<
         typeof Annotations
      >[0]),
   );

describe("persistAnnotationFields: the build plan's annotationFields", () => {
   it("carries a list-valued key as a list of strings, every other value a string", () => {
      expect(
         fields(
            '#@ persist name="t" refresh="incremental" watermark="d" merge_key=["id", "region"] lookback="2d"',
         ),
      ).toEqual({
         name: "t",
         refresh: "incremental",
         watermark: "d",
         merge_key: ["id", "region"],
         lookback: "2d",
      });
   });

   it("keeps name= and refresh= strings: a list written there is left out", () => {
      const out = fields('#@ persist name=["t"] refresh=["incremental"]');
      expect(out.name).toBeUndefined();
      expect(out.refresh).toBeUndefined();
   });
});

describe("storageOf: the destination a storage= names", () => {
   const tagOf = (line: string) => readNotes(notes(line), "@").tag;

   it("names it trimmed, the nested form winning", () => {
      expect(storageOf(tagOf('#@ persist storage=" lake "'))).toBe("lake");
      expect(
         storageOf(
            tagOf('#@ persist { storage=" in " } storage="out"'),
            "persist",
         ),
      ).toBe("in");
   });

   it("names nothing for an empty or blank one, which is the empty storage=", () => {
      expect(storageOf(tagOf('#@ persist storage="   "'))).toBeUndefined();
      expect(emptyStorageOf(tagOf('#@ persist storage="   "'))).toBe(true);
      expect(emptyStorageOf(tagOf('#@ persist storage=" lake "'))).toBe(false);
   });
});

describe("placementOf: the one placement rule", () => {
   it("places a table in the database tier, named beside or inside the key, the nested form winning", () => {
      expect(placed('#@ persist name="t"')).toEqual({
         placement: { tier: "database", name: "t" },
      });
      expect(placed('#@ persist { name="in" } name="out"')).toEqual({
         placement: { tier: "database", name: "in" },
      });
      expect(placed("#@ persist")).toEqual({
         placement: { tier: "database" },
      });
   });

   for (const [label, line] of [
      ["empty", '#@ persist storage=""'],
      ["whitespace", '#@ persist storage="  "'],
      ["a list", '#@ persist storage=["lake"]'],
      ["a block", '#@ persist storage { at="lake" }'],
      ["nested and empty", '#@ persist { storage="" }'],
      ["a nested list", '#@ persist { storage=["lake"] }'],
      ["a nested block", '#@ persist { storage { at="lake" } }'],
      // The nested form wins even when it names nothing: never the flat one.
      [
         "a nested list over a flat name",
         '#@ persist { storage=["x"] } storage="lake"',
      ],
      [
         "a nested block over a flat name",
         '#@ persist { storage { at="x" } } storage="lake"',
      ],
      [
         "nested whitespace over a flat name",
         '#@ persist { storage=" " } storage="lake"',
      ],
   ] as const) {
      it(`refuses a storage= that is ${label}, with no destination in its fields`, () => {
         expect(placed(line)).toEqual({ refused: "empty_storage" });
         expect(fields(line).storage).toBeUndefined();
      });
   }

   it("refuses a storage= the load did not rewrite, never placing it, and keeps it out of the fields", () => {
      for (const line of [
         '#@ persist storage="lake"',
         '#@ persist storage="  lake  "',
         "#@ persist storage=5",
         '#@ persist { storage="lake" name="t" }',
      ]) {
         expect(placed(line)).toEqual({ refused: "empty_storage" });
         expect(fields(line).storage).toBeUndefined();
      }
   });
});

const at = {
   url: "file:///m.malloy",
   range: { start: { line: 0, character: 0 }, end: { line: 0, character: 1 } },
};

describe("notesDeclarePersist: a source's own `#@ persist`", () => {
   const notes = (...texts: string[]) => texts.map((text) => ({ text, at }));

   it("reads `#@ persist`, flat or with a block", () => {
      expect(notesDeclarePersist(notes("#@ persist"))).toBe(true);
      expect(notesDeclarePersist(notes('#@ persist name="t"'))).toBe(true);
      expect(notesDeclarePersist(notes("#@ persist { storage=lake }"))).toBe(
         true,
      );
   });

   it("does not read a `#@` line that writes another key as a declaration", () => {
      expect(notesDeclarePersist(notes("#@ preaggregate"))).toBe(false);
      expect(notesDeclarePersist(notes("#@ preaggregate", "# label=x"))).toBe(
         false,
      );
   });

   it("reads no other route", () => {
      expect(notesDeclarePersist([])).toBe(false);
      expect(notesDeclarePersist(notes("# persist"))).toBe(false);
      expect(notesDeclarePersist(notes("#(materialize)"))).toBe(false);
   });
});
