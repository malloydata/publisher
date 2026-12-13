// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A caller's call of a view target, re-rooted on its stored copy or refused
 * (`rerootViewCall`), against a compiled model's `contents` written by hand:
 * which uses re-root, which are refused, and the words each refusal says.
 */

import { describe, expect, it } from "bun:test";
import { ExtractRefinementRefusedError } from "../../errors";
import { testFileURL } from "../../test_helpers/test_file_url";
import { rerootViewCall, type ViewTarget } from "./extract_reroot_query";

const URL = testFileURL("pkg", "a.malloy");
const OTHER_URL = testFileURL("pkg", "b.malloy");
const GENERATED = "__publisher_extract__credible__va";

const target: ViewTarget = {
   sourceName: "s",
   viewName: "v",
   declared: "credible.va",
   generatedQuery: GENERATED,
   sourceAt: { url: URL, line: 0, character: 8 },
   viewAt: { url: URL, line: 2, character: 8 },
   modelPath: "a.malloy",
};

const at = (line: number, character: number, url = URL) => ({
   url,
   range: { start: { line, character } },
});

/** The view target's own field, as every source that has it carries it. */
const v = { name: "v", type: "turtle", location: at(2, 8) };

/** `s` declares target `v`; `ext` extends `s`; `s2`, in the same file, has its own `v`. */
const contents: Parameters<typeof rerootViewCall>[1] = {
   s: { location: at(0, 8), fields: [{ name: "name" }, v] },
   ext: { location: at(5, 8), fields: [{ name: "name" }, v] },
   s2: {
      location: at(7, 8),
      fields: [{ name: "v", type: "turtle", location: at(8, 8) }],
   },
   other: {
      location: at(0, 8, OTHER_URL),
      fields: [
         {
            name: "v",
            type: "turtle",
            location: at(1, 8, OTHER_URL),
         },
      ],
   },
   [GENERATED]: {},
};

/** `contents` without the generated query: a model that imports `s` but not its file whole. */
const unimported = Object.fromEntries(
   Object.entries(contents).filter(([name]) => name !== GENERATED),
);

const DECLARED_BY = {
   target: "credible.va",
   sourceName: "s",
   viewName: "v",
   modelPath: "a.malloy",
};

function refusalOf(fn: () => unknown): ExtractRefinementRefusedError {
   try {
      fn();
   } catch (error) {
      expect(error).toBeInstanceOf(ExtractRefinementRefusedError);
      return error as ExtractRefinementRefusedError;
   }
   throw new Error("expected a refusal");
}

describe("a caller naming a generated query", () => {
   const message =
      "A query may not name __publisher_extract…: those names are the extracts compile's own";

   it("is refused in a query, naming no target, even where the model has none", () => {
      for (const targets of [[target], []]) {
         const e = refusalOf(() =>
            rerootViewCall({ query: `run: ${GENERATED}` }, contents, targets),
         );
         expect(e.message).toBe(message);
         expect(e.declaredBy).toBeUndefined();
         expect(e.kind).toBe("extract_refinement_refused");
      }
   });

   it("is refused as a REST source or query name, in any case", () => {
      for (const request of [
         { sourceName: GENERATED.toUpperCase(), queryName: "v" },
         { sourceName: "s", queryName: GENERATED },
         { query: "run: s -> { select: * } -> `__Publisher_Extract_x`" },
      ]) {
         expect(
            refusalOf(() => rerootViewCall(request, contents, [target]))
               .message,
         ).toBe(message);
      }
   });
});

describe("the REST form of a view target's call", () => {
   it("runs the generated query over its copy, clearing the names", () => {
      expect(
         rerootViewCall({ sourceName: "s", queryName: "v" }, contents, [
            target,
         ]),
      ).toEqual({
         request: {
            sourceName: undefined,
            queryName: undefined,
            query: `run: \`${GENERATED}\``,
         },
         target,
         refined: false,
      });
   });

   it("leaves a call of no target, and a model with no targets, alone", () => {
      expect(
         rerootViewCall({ sourceName: "other", queryName: "v" }, contents, [
            target,
         ]),
      ).toBeUndefined();
      expect(
         rerootViewCall({ sourceName: "s", queryName: "name" }, contents, [
            target,
         ]),
      ).toBeUndefined();
      expect(
         rerootViewCall({ sourceName: "s", queryName: "v" }, contents, []),
      ).toBeUndefined();
      expect(
         rerootViewCall({ sourceName: "s" }, contents, [target]),
      ).toBeUndefined();
   });

   it("refuses a call through an extension", () => {
      const e = refusalOf(() =>
         rerootViewCall({ sourceName: "ext", queryName: "v" }, contents, [
            target,
         ]),
      );
      expect(e.declaredBy).toEqual(DECLARED_BY);
      expect(e.message).toContain(
         "ext -> v calls it through ext, which is not s: its stored copy holds s's rows, not ext's. Call it as run: s -> v, or read the extract through its target's .table()",
      );
      expect(e.message).toStartWith("EXTRACT_REFINEMENT_REFUSED");
   });

   it("refuses a model that does not import the stored copy", () => {
      const e = refusalOf(() =>
         rerootViewCall({ sourceName: "s", queryName: "v" }, unimported, [
            target,
         ]),
      );
      expect(e.declaredBy).toEqual(DECLARED_BY);
      expect(e.message).toContain(
         "this model does not import its stored copy: import the file that declares s whole, or run the query in it",
      );
   });

   it("refuses a view of the target's name in the target's file that matched no target", () => {
      const e = refusalOf(() =>
         rerootViewCall({ sourceName: "s2", queryName: "v" }, contents, [
            target,
         ]),
      );
      expect(e.declaredBy).toEqual(DECLARED_BY);
      expect(e.message).toContain(
         "s2 -> v could not be told apart from s.v, declared in the same file: give the view another name, or call the target as run: s -> v",
      );
   });
});

describe("a query's call of a view target", () => {
   it("re-roots the call at its head, keeping the rest of the query", () => {
      expect(
         rerootViewCall({ query: "run: s -> v" }, contents, [target]),
      ).toEqual({
         request: { query: `run: \`${GENERATED}\`` },
         target,
         refined: false,
      });
      expect(
         rerootViewCall(
            { query: "run: s -> v -> { select: name }" },
            contents,
            [target],
         ),
      ).toEqual({
         request: { query: `run: \`${GENERATED}\` -> { select: name }` },
         target,
         refined: false,
      });
      expect(
         rerootViewCall({ query: "run: `s` -> `v` + { limit: 5 }" }, contents, [
            target,
         ]),
      ).toEqual({
         request: { query: `run: \`${GENERATED}\` + { limit: 5 }` },
         target,
         refined: true,
      });
   });

   it("leaves a query that uses no target alone", () => {
      expect(
         rerootViewCall({ query: "run: other -> v" }, contents, [target]),
      ).toBeUndefined();
      expect(
         rerootViewCall({ query: "run: s -> { select: name }" }, contents, [
            target,
         ]),
      ).toBeUndefined();
   });

   it("refuses a call through an extension", () => {
      const e = refusalOf(() =>
         rerootViewCall({ query: "run: ext -> v" }, contents, [target]),
      );
      expect(e.declaredBy).toEqual(DECLARED_BY);
      expect(e.message).toContain(
         "ext -> v calls it through ext, which is not s: its stored copy holds s's rows, not ext's.",
      );
   });

   it("refuses a model that does not import the stored copy", () => {
      expect(
         refusalOf(() =>
            rerootViewCall({ query: "run: s -> v" }, unimported, [target]),
         ).message,
      ).toContain("this model does not import its stored copy");
   });

   it("refuses a view of the target's name in the target's file that matched no target", () => {
      expect(
         refusalOf(() =>
            rerootViewCall({ query: "run: s2 -> v" }, contents, [target]),
         ).message,
      ).toContain("s2 -> v could not be told apart from s.v");
   });

   it("refuses a call its text does not show as one", () => {
      const e = refusalOf(() =>
         rerootViewCall({ query: "run: s /* c */ -> v" }, contents, [target]),
      );
      expect(e.declaredBy).toEqual(DECLARED_BY);
      expect(e.message).toContain(
         "this query's call of it could not be read as one: write it as run: s -> v, with any refinement or later stage after it",
      );
   });

   it("refuses any other use of it: a nest, or a call that is not the head", () => {
      for (const query of [
         "run: s -> { nest: v }",
         "run: s -> { group_by: name; nest: v }",
         "query: q is s -> v\nrun: s -> { select: name }",
      ]) {
         const e = refusalOf(() =>
            rerootViewCall({ query }, contents, [target]),
         );
         expect([query, e.declaredBy]).toEqual([query, DECLARED_BY]);
         expect(e.message).toContain(
            "this query uses it other than as a call at its head (a nest, a call through another source or an extended or parenthesised head, or a definition calling it), which would run it live. Call it as run: s -> v, with any refinement or later stage after it",
         );
      }
   });
});
