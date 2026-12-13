// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as malloy from "@malloydata/malloy";
import { parseModelText } from "../ModelViewer/modelTextParse";
import {
   declarationLines,
   importLinks,
   resolveImportPath,
   segmentLine,
} from "./modelCodeLayout";

const TEXT = `// import "commented.malloy" is not an import
import "base.malloy"
import { checklists } from 'models/../shared/checklists.malloy'

#(doc) One row per checklist.
source: sites is duckdb.table('sites.parquet') extend {
  dimension: region is upper(raw_region)
}

source: \`odd name\` is sites
`;
const parsed = () => parseModelText(malloy, TEXT);

describe("resolveImportPath", () => {
   it("reads a path relative to the importing file", () => {
      expect(resolveImportPath("a/b/model.malloy", "c.malloy")).toBe(
         "a/b/c.malloy",
      );
      expect(resolveImportPath("a/b/model.malloy", "../c.malloy")).toBe(
         "a/c.malloy",
      );
      expect(resolveImportPath("a/model.malloy", "./x/c.malloy")).toBe(
         "a/x/c.malloy",
      );
      expect(resolveImportPath("a/model.malloy", "/root.malloy")).toBe(
         "root.malloy",
      );
   });

   it("decodes a percent escape, as Malloy does when it opens the file", () => {
      expect(resolveImportPath("a/model.malloy", "base%20model.malloy")).toBe(
         "a/base model.malloy",
      );
      expect(resolveImportPath("a/model.malloy", "%2e%2e/x.malloy")).toBe(
         "x.malloy",
      );
   });

   it("has no path for an escape Malloy cannot open", () => {
      // An encoded "/" and a malformed escape both fail to open as a file.
      expect(resolveImportPath("model.malloy", "a%2Fb.malloy")).toBeUndefined();
      expect(
         resolveImportPath("model.malloy", "bad%zz.malloy"),
      ).toBeUndefined();
   });

   it("has no path for one that leaves the package or names a scheme", () => {
      expect(resolveImportPath("model.malloy", "../up.malloy")).toBeUndefined();
      expect(
         resolveImportPath("model.malloy", "https://x.test/a.malloy"),
      ).toBeUndefined();
   });
});

describe("importLinks", () => {
   it("links each import statement's path, never one in a comment", () => {
      const links = importLinks(parsed(), "index.malloy");
      expect(links).toEqual([
         { line: 1, start: 8, end: 19, target: "base.malloy" },
         {
            line: 2,
            start: 28,
            end: 62,
            target: "shared/checklists.malloy",
         },
      ]);
      const lines = TEXT.split("\n");
      expect(lines[1].slice(8, 19)).toBe("base.malloy");
      expect(lines[2].slice(28, 62)).toBe("models/../shared/checklists.malloy");
   });

   it("links two imports on one line", () => {
      const text = 'import "a.malloy"; import "b.malloy"\n';
      expect(importLinks(parseModelText(malloy, text), "index.malloy")).toEqual(
         [
            { line: 0, start: 8, end: 16, target: "a.malloy" },
            { line: 0, start: 27, end: 35, target: "b.malloy" },
         ],
      );
   });

   it("is empty before the text is parsed", () => {
      expect(importLinks(undefined, "index.malloy")).toEqual([]);
   });
});

describe("declarationLines", () => {
   it("spans a source's declaration, the annotations above it included", () => {
      expect(declarationLines(parsed(), "sites")).toEqual({
         first: 4,
         last: 7,
      });
   });

   it("finds a backticked name by its bare name", () => {
      expect(declarationLines(parsed(), "odd name")).toEqual({
         first: 9,
         last: 9,
      });
   });

   it("has none for a source this file does not declare", () => {
      expect(declarationLines(parsed(), "checklists")).toBeUndefined();
      expect(declarationLines(parsed(), undefined)).toBeUndefined();
   });
});

describe("segmentLine", () => {
   const tokens = [
      { content: "import ", color: "#a" },
      { content: '"base.malloy"', color: "#b" },
      { content: " // x", color: "#c" },
   ];

   it("carries the link's characters as their own runs, the text unchanged", () => {
      const out = segmentLine(tokens, [{ start: 8, end: 19, href: "/to" }]);
      expect(out.map((s) => s.content).join("")).toBe(
         tokens.map((t) => t.content).join(""),
      );
      expect(out.filter((s) => s.href).map((s) => s.content)).toEqual([
         "base.malloy",
      ]);
      expect(out.map((s) => [s.content, s.color, s.href])).toEqual([
         ["import ", "#a", undefined],
         ['"', "#b", undefined],
         ["base.malloy", "#b", "/to"],
         ['"', "#b", undefined],
         [" // x", "#c", undefined],
      ]);
   });

   it("splits a link that spans tokens", () => {
      const out = segmentLine(tokens, [{ start: 3, end: 9, href: "/to" }]);
      expect(out.filter((s) => s.href).map((s) => s.content)).toEqual([
         "ort ",
         '"b',
      ]);
   });

   it("is the tokens as they are without a link", () => {
      expect(segmentLine(tokens)).toEqual(tokens);
   });

   it("keeps every link on a line, not only the last", () => {
      const line = 'import "a.malloy"; import "b.malloy"';
      const out = segmentLine(
         [{ content: line }],
         [
            { start: 8, end: 16, href: "/a" },
            { start: 27, end: 35, href: "/b" },
         ],
      );
      expect(out.map((s) => s.content).join("")).toBe(line);
      expect(out.filter((s) => s.href).map((s) => [s.content, s.href])).toEqual(
         [
            ["a.malloy", "/a"],
            ["b.malloy", "/b"],
         ],
      );
   });
});
