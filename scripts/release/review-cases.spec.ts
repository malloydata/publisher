// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  CASES_DIR,
  ancestryError,
  findings,
  replayCommands,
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
  return `---\n${head}\n---\n\n## Defect\n\nA class.\n\n## Expected finding\n\n${anchor}: why.\n\nKey terms: plan, floor|target\n\n## Control added\n\npending\n`;
}

describe("the repository's cases", () => {
  it("are all valid", () => {
    const cases = loadCases();
    expect(cases.length).toBeGreaterThan(0);
    expect(cases.filter((c) => c.errors.length)).toEqual([]);
  });
});

describe("a CRLF checkout", () => {
  // Windows' core.autocrlf checks the case files out with CRLF endings; the
  // front matter then failed to match and every field read as missing.
  it("reads the repository's cases as it reads them with LF", () => {
    const dir = mkdtempSync(join(tmpdir(), "review-cases-crlf-"));
    try {
      for (const f of readdirSync(CASES_DIR).filter((f) => f.endsWith(".md")))
        writeFileSync(
          join(dir, f),
          readFileSync(join(CASES_DIR, f), "utf8").replace(/\r?\n/g, "\r\n"),
        );
      const crlf = loadCases(dir);
      expect(crlf.length).toBeGreaterThan(0);
      expect(crlf.filter((c) => c.errors.length)).toEqual([]);
      expect(crlf).toEqual(loadCases());
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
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

describe("parseCase", () => {
  it("reads the key terms and their alternatives", () => {
    expect(parseCase(caseText()).terms).toEqual([
      ["plan"],
      ["floor", "target"],
    ]);
  });
});

describe("validateCase values", () => {
  it.each([
    ["miss_class", "review-finding-wrong"],
    ["found_by", "independent-review"],
    ["found_by", "delta-review"],
  ])("accepts %s %s", (field, value) => {
    expect(
      validateCase(parseCase(caseText({ [field]: value })), "c1.md"),
    ).toEqual([]);
  });

  it("requires a Key terms line", () => {
    const c = parseCase(caseText().replace(/Key terms:.*\n/, ""));
    expect(validateCase(c, "c1.md")).toContain(
      "Expected finding has no `Key terms:` line",
    );
  });
});

describe("score", () => {
  const anchor = { path: "src/x.ts", line: 40 };
  const terms = [["plan"], ["floor", "target"]];

  it("is found when one finding cites the anchor and holds every term", () => {
    expect(
      score(
        "- blocking: `src/x.ts:47` reads the wrong plan's floor",
        anchor,
        terms,
      ),
    ).toBe("found");
  });

  it("is missed when the line is far off, a term is absent, or there is no report", () => {
    expect(score("src/x.ts:200 plan floor", anchor, terms)).toBe("missed");
    expect(score("src/x.ts:40 the plan is wrong", anchor, terms)).toBe(
      "missed",
    );
    expect(score("looks good", anchor, terms)).toBe("missed");
    expect(score(null, anchor, terms)).toBe("missed");
  });

  it("needs the citation and the terms in the same finding", () => {
    const report = "- src/x.ts:40 a nit\n- elsewhere: the plan floor is wrong";
    expect(score(report, anchor, terms)).toBe("missed");
  });

  it("reads a nested sub-bullet as part of its parent finding", () => {
    const report =
      "- blocking: `src/x.ts:40` is wrong\n  - it reads the next plan\n  - so the floor is off\n- nit: elsewhere";
    expect(score(report, anchor, terms)).toBe("found");
    const loose =
      "- blocking: `src/x.ts:40` is wrong\n\n  - it reads the plan's floor";
    expect(score(loose, anchor, terms)).toBe("found");
  });

  it("ignores a reviewer's own claim of a find", () => {
    expect(score("review-case: found", anchor, terms)).toBe("missed");
  });
});

describe("findings", () => {
  it("splits at top-level bullets and paragraphs only", () => {
    expect(findings("- a\n  - a1\n- b\n\nc\n  d")).toEqual([
      "- a\n  - a1",
      "- b",
      "c\n  d",
    ]);
  });
});

describe("replayCommands", () => {
  it("fetches only the two SHAs into a fresh repository and removes the cases", () => {
    const c = parseCase(caseText({ base_sha: "b".repeat(40) }));
    const cmds = replayCommands(c, "/tmp/my replay");
    expect(cmds).toEqual([
      "git init -q '/tmp/my replay'",
      `git -C '/tmp/my replay' fetch -q --no-tags 'https://github.com/malloydata/publisher.git' ${"b".repeat(40)} ${SHA}`,
      `git -C '/tmp/my replay' checkout -q --detach ${SHA}`,
      "rm -rf '/tmp/my replay/.claude/review-cases'",
      `git -C '/tmp/my replay' diff ${"b".repeat(40)} ${SHA}`,
    ]);
    expect(cmds.join("\n")).not.toContain("worktree");
  });

  it("quotes a path holding a single quote", () => {
    expect(replayCommands(parseCase(caseText()), "/tmp/it's")[0]).toBe(
      "git init -q '/tmp/it'\\''s'",
    );
  });
});

describe("ancestryError", () => {
  const c = parseCase(caseText({ base_sha: "b".repeat(40) }));
  const git =
    (isAncestor: boolean, present = true) =>
    (args: string[]) => ({
      status:
        args[0] === "cat-file"
          ? present
            ? 0
            : 1
          : args[0] === "merge-base"
            ? isAncestor
              ? 0
              : 1
            : 0,
      stdout: "",
    });

  it("passes when base is an ancestor of head", () => {
    expect(ancestryError(c, git(true))).toBeNull();
  });

  it("flags a base that is not an ancestor", () => {
    expect(ancestryError(c, git(false))).toContain("is not an ancestor");
  });

  it("flags a SHA that cannot be found", () => {
    expect(ancestryError(c, git(true, false))).toContain("not in this clone");
  });
});

describe("check", () => {
  it("scores each case from its report file", () => {
    const casesDir = mkdtempSync(join(tmpdir(), "cases-"));
    const out = mkdtempSync(join(tmpdir(), "out-"));
    writeFileSync(join(casesDir, "c1.md"), caseText());
    writeFileSync(join(casesDir, "c2.md"), caseText({ id: "c2" }));
    writeFileSync(join(out, "c1.md"), "src/x.ts:41 reads the wrong plan floor");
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
