// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { markers, markersInText, readMarker } from "./malloy-gaps.mjs";

type Marker = { file: string; line: number; issue: string; text: string };

describe("malloy-gaps", () => {
  const found: Marker[] = markers();

  it("finds the markers in the packages' sources, each with a location and an issue", () => {
    expect(found.length).toBeGreaterThan(0);
    for (const m of found) {
      expect(m.file).toMatch(/^packages\//);
      expect(m.line).toBeGreaterThan(0);
      expect(m.issue.length).toBeGreaterThan(0);
      expect(m.text.length).toBeGreaterThan(0);
    }
  });

  it("skips templates in prose and never reads node_modules", () => {
    expect(found.some((m) => m.text.startsWith("<"))).toBe(false);
    expect(found.some((m) => m.file.includes("node_modules"))).toBe(false);
  });

  it("reads markers from a CRLF file, as a Windows checkout has them", () => {
    const text = [
      "const a = 1;",
      "// MALLOY-GAP(unfiled): Model.bindGivens",
      "// MALLOY-GAP: the older form",
      "",
    ].join("\r\n");
    expect(markersInText(text)).toEqual([
      { line: 2, issue: "unfiled", text: "Model.bindGivens" },
      { line: 3, issue: "unfiled", text: "the older form" },
    ]);
  });

  const cases: [string, unknown][] = [
    [
      "// MALLOY-GAP(unfiled): Model.bindGivens",
      { issue: "unfiled", text: "Model.bindGivens" },
    ],
    [
      "   // MALLOY-GAP(malloydata/malloy#1): parseSourceID export",
      { issue: "malloydata/malloy#1", text: "parseSourceID export" },
    ],
    [
      "// MALLOY-GAP: the older form, with no issue",
      { issue: "unfiled", text: "the older form, with no issue" },
    ],
    [
      " * MALLOY-GAP(unfiled): a JSDoc line */",
      { issue: "unfiled", text: "a JSDoc line" },
    ],
    ['"mark it `// MALLOY-GAP(unfiled): <Malloy API>`"', undefined],
    ["// no marker here", undefined],
  ];
  for (const [line, expected] of cases) {
    it(`reads ${JSON.stringify(line)}`, () => {
      expect(readMarker(line)).toEqual(expected);
    });
  }
});
