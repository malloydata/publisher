// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  check,
  loadCases,
  parseCase,
  score,
  validateCase,
} from "./review-cases.mjs";

const SHA = "a".repeat(40);

function caseText(over: Record<string, string> = {}, anchor = "`src/x.ts:40`") {
  const f = {
    id: "c1",
    repo: "malloydata/publisher",
    introducing_pr: "1",
    base_sha: SHA,
    head_sha: SHA,
    miss_class: "no-test",
    found_by: "revert",
    date: "2026-12-20",
    ...over,
  };
  const head = Object.entries(f)
    .map(([k, v]) => `${k}: ${v}`)
    .join("\n");
  return `---\n${head}\n---\n\n## Defect\n\nA class.\n\n## Expected finding\n\n${anchor}: why.\n\n## Control added\n\npending\n`;
}

describe("the repository's cases", () => {
  it("are all valid", () => {
    const cases = loadCases();
    expect(cases.length).toBeGreaterThan(0);
    expect(cases.filter((c) => c.errors.length)).toEqual([]);
  });
});

describe("validateCase", () => {
  it("accepts a well-formed case", () => {
    expect(validateCase(parseCase(caseText()), "c1.md")).toEqual([]);
  });

  it("names each problem", () => {
    const c = parseCase(
      caseText(
        { miss_class: "sloppy", found_by: "luck", head_sha: "abc" },
        "no anchor",
      ),
    );
    const errs = validateCase(c, "other.md");
    expect(errs).toContain("id c1 does not match file other.md");
    expect(errs).toContain("head_sha is not a full SHA");
    expect(errs.some((e) => e.startsWith("miss_class sloppy"))).toBe(true);
    expect(errs.some((e) => e.startsWith("found_by luck"))).toBe(true);
    expect(errs).toContain("Expected finding has no `path:line` anchor");
  });
});

describe("score", () => {
  const anchor = { path: "src/x.ts", line: 40 };

  it("is found when the report cites the path near the anchor", () => {
    expect(score("blocking: `src/x.ts:47` reads the wrong plan", anchor)).toBe(
      "found",
    );
  });

  it("is missed when the line is far off, or the path is absent", () => {
    expect(score("src/x.ts:200 nit", anchor)).toBe("missed");
    expect(score("looks good", anchor)).toBe("missed");
    expect(score(null, anchor)).toBe("missed");
  });

  it("takes a judge's verdict line over the anchor", () => {
    expect(score("review-case: found\nother words", anchor)).toBe("found");
    expect(score("src/x.ts:40\nreview-case: missed", anchor)).toBe("missed");
  });
});

describe("check", () => {
  it("scores each case from its report file", () => {
    const casesDir = mkdtempSync(join(tmpdir(), "cases-"));
    const out = mkdtempSync(join(tmpdir(), "out-"));
    writeFileSync(join(casesDir, "c1.md"), caseText());
    writeFileSync(join(casesDir, "c2.md"), caseText({ id: "c2" }));
    writeFileSync(join(out, "c1.md"), "src/x.ts:41 wrong");
    const r = check(out, loadCases(casesDir));
    expect(r).toEqual({
      results: [
        { id: "c1", result: "found" },
        { id: "c2", result: "missed" },
      ],
      found: 1,
      total: 2,
    });
  });
});
