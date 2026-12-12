// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The declared-parent reader against Malloy's real parser. A Malloy upgrade
 * that renames a rule or token it walks, or changes how a refinement parses,
 * fails here, by name, rather than silently giving no parent (which would
 * answer every query through an `include` live again).
 */

import { describe, expect, it } from "bun:test";
import {
   DECLARED_PARENT_RULES,
   DECLARED_PARENT_TOKENS,
   declaredParentOf as parsedParentOf,
   declaredParentsWire,
   recordDeclaredParents,
} from "../../malloy_adapter/declared_parents";
import {
   malloyRuleNames,
   parseFile,
   setMalloyParserModuleForTest,
} from "../../malloy_adapter/parse_tree";
import { declaredParentID, declaredParentOf } from "./declared_parent";
import { testFileURL, testSourceID } from "../../../test_helpers/test_file_url";

const URL_ = testFileURL("pkg", "m.malloy");

const TEXT = `##! experimental { access_modifiers parameters }
import "a.malloy"
import { t is trips } from "b.malloy"
source: a1 is base
source: a2 is base extend { dimension: x is 1 }
source: a3 is base include { public: a, b; private: * }
source: a4 is base include { public: * } extend { where: a = 1 }
source: a5 is base(p is 1) extend { }
source: a6 is base -> { group_by: a }
source: a7 is (base -> { group_by: a }) include { public: a } extend { measure: c is count() }
source: a8 is duckdb.table('x') include { internal: * } extend { where: V = 1 }
source: a9 is \`we ird\` include { public: a }
source: a10 is compose(base, a2)
source: a11 is base -> v + { limit: 1 }
source: a12 is (base) extend { }
source: a13 is base extend { } extend { }
source: a14 is t include { public: * }, a15 is a14
source: \`a 16\` is base
`;

describe("the declared-parent reader's grammar", () => {
   it("finds every rule it walks in the parser's rule-name table", () => {
      const table = malloyRuleNames();
      expect(table).toBeDefined();
      const missing = DECLARED_PARENT_RULES.filter((r) => !table?.includes(r));
      expect(missing).toEqual([]);
   });

   it("finds every token it reads in the lexer's vocabulary", () => {
      const file = parseFile(URL_, "m.malloy", TEXT);
      expect(file?.syntaxError).toBe(false);
      const symbols = new Set(file?.tokens.map((t) => file.symbol(t)));
      const missing = DECLARED_PARENT_TOKENS.filter((t) => !symbols.has(t));
      expect(missing).toEqual([]);
   });

   it("reads each form's parent and hop", () => {
      const read = (name: string) => {
         const p = declaredParentOf(TEXT, URL_, name);
         return p && [p.name, p.hop, p.arguments];
      };
      expect(read("a1")).toEqual(["base", "rename", false]);
      expect(read("a2")).toEqual(["base", "extend", false]);
      expect(read("a3")).toEqual(["base", "include", false]);
      expect(read("a4")).toEqual(["base", "include", false]);
      expect(read("a5")).toEqual(["base", "extend", true]);
      expect(read("a9")).toEqual(["we ird", "include", false]);
      expect(read("a12")).toEqual(["base", "extend", false]);
      expect(read("a13")).toEqual(["base", "extend", false]);
      expect(read("a14")).toEqual(["t", "include", false]);
      expect(read("a15")).toEqual(["a14", "rename", false]);
      expect(read("a 16")).toEqual(["base", "rename", false]);
   });

   it("reads no parent for a query, a table, a composite or a refined view", () => {
      for (const name of ["a6", "a7", "a8", "a10", "a11", "nope"]) {
         expect(declaredParentOf(TEXT, URL_, name)).toBeUndefined();
      }
   });

   it("reads nothing from text that does not parse", () => {
      expect(
         declaredParentOf("source: a is base include {", URL_, "a"),
      ).toBeUndefined();
   });
});

describe("declaredParentID", () => {
   const text = (url: string) => (url === URL_ ? TEXT : undefined);
   const trips = testSourceID("trips", "pkg", "b.malloy");
   const model = { modelID: URL_, contents: { t: { sourceID: trips } } };

   it("resolves the name in the declaring file's own compile", () => {
      expect(declaredParentID(`a14@${URL_}`, text, [model])).toEqual({
         name: "t",
         hop: "include",
         arguments: false,
         sourceID: trips,
      });
   });

   it("resolves nothing in another file's compile, which may hold a namesake", () => {
      const other = { ...model, modelID: testFileURL("pkg", "index.malloy") };
      expect(declaredParentID(`a14@${URL_}`, text, [other])).toBeUndefined();
   });

   it("reads the parent the load worker recorded on the declaring model, not the file's text", () => {
      const recorded = { ...model };
      recordDeclaredParents(recorded, declaredParentsWire(TEXT, URL_)!);
      // No text: the main thread has nothing to parse, and needs nothing.
      const noText = () => undefined;
      expect(declaredParentID(`a14@${URL_}`, noText, [recorded])).toEqual({
         name: "t",
         hop: "include",
         arguments: false,
         sourceID: trips,
      });
      // What the worker recorded is the answer: a file it read no parent
      // in is not parsed again on the main thread.
      const none = { ...model };
      recordDeclaredParents(none, []);
      expect(declaredParentID(`a14@${URL_}`, text, [none])).toBeUndefined();
      // Without a record, no text reads no parent, as before.
      expect(declaredParentID(`a14@${URL_}`, noText, [model])).toBeUndefined();
   });

   it("ships each declaration's parent, a duplicate as none, and nothing for text that does not parse", () => {
      const wire = new Map(
         declaredParentsWire(
            "source: a is b extend { }\nsource: c is d\nsource: c is e",
            URL_,
         ),
      );
      expect(wire.get("a")).toEqual({
         name: "b",
         hop: "extend",
         arguments: false,
      });
      expect(wire.get("c")).toBeNull();
      expect(
         declaredParentsWire("source: a is base include {", URL_),
      ).toBeUndefined();
   });

   it("reads a file again after the parser is swapped, in either order", () => {
      const unavailable = () => {
         throw new Error("Cannot find module './lang/run-malloy-parser'");
      };
      // Each order on its own text, so neither leans on the other's cache.
      const workingFirst = `source: w1 is base extend { }\n`;
      const unavailableFirst = `source: u1 is base extend { }\n`;
      const parent = { name: "base", hop: "extend" as const, arguments: false };
      try {
         expect(parsedParentOf(workingFirst, URL_, "w1")).toEqual(parent);
         setMalloyParserModuleForTest(unavailable);
         expect(parsedParentOf(workingFirst, URL_, "w1")).toBeUndefined();

         expect(parsedParentOf(unavailableFirst, URL_, "u1")).toBeUndefined();
         setMalloyParserModuleForTest();
         expect(parsedParentOf(unavailableFirst, URL_, "u1")).toEqual(parent);
      } finally {
         setMalloyParserModuleForTest();
      }
   });
});
