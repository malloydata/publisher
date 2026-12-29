// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { describe, expect, it } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import {
  fromPullRequestFiles,
  gitDiff,
  globToRegExp,
  loadRules,
  match,
  parseUnifiedDiff,
} from "./cross-platform-match.mjs";

const REPO_ROOT = join(import.meta.dir, "..", "..");

/** One changed file with the given added lines. */
const change = (path: string, ...lines: string[]) => [{ path, lines }];

describe("globToRegExp", () => {
  it.each([
    [
      "packages/create-malloy-package/**",
      "packages/create-malloy-package/src/scaffold.ts",
      true,
    ],
    ["**/fixtures/**", "scripts/release/fixtures/ledger/0281/SUMMARY.md", true],
    ["**/fixtures/**", "fixtures/a.json", true],
    ["**/*.{sh,ps1,cmd,bat}", "scripts/dev/worktree-bootstrap.sh", true],
    ["**/*.{sh,ps1,cmd,bat}", "run.ps1", true],
    ["**/*.{sh,ps1,cmd,bat}", "scripts/a.shx", false],
    ["*.md", "README.md", true],
    ["*.md", "docs/a.md", false],
    [
      "packages/server/src/test_helpers/server_program*",
      "packages/server/src/test_helpers/server_program.ts",
      true,
    ],
    [
      "packages/server/src/test_helpers/server_program*",
      "packages/server/src/test_helpers/x/server_program.ts",
      false,
    ],
  ])("%s on %s is %p", (glob, path, expected) => {
    expect(globToRegExp(glob).test(path)).toBe(expected);
  });
});

describe("the diff readers", () => {
  it("decodes a quoted path and keeps its lines on it", () => {
    const files = parseUnifiedDiff(
      [
        "diff --git a/x.md b/x.md",
        "+text",
        'diff --git "a/scripts/\\303\\251.sh" "b/scripts/\\303\\251.sh"',
        '--- "a/scripts/\\303\\251.sh"',
        '+++ "b/scripts/\\303\\251.sh"',
        "+echo hi",
      ].join("\n"),
    );
    expect(files).toEqual([
      { path: "x.md", lines: ["text"] },
      { path: "scripts/é.sh", lines: ["echo hi"] },
    ]);
    expect(match(files).match).toBe(true);
  });

  it("matches a header whose paths it cannot read, and keeps its lines off the file before", () => {
    const files = parseUnifiedDiff(
      ["diff --git a/x.md b/x.md", "+text", 'diff --git a/odd "b/\\q"', "+line"].join("\n"),
    );
    expect(files[0]).toEqual({ path: "x.md", lines: ["text"] });
    expect(files[1].unreadable).toBe(true);
    expect(match(files).reasons.map((r) => r.rule)).toContain("(path not readable)");
  });

  it("marks a binary code file of a git diff as unreadable lines, which matches", () => {
    const files = parseUnifiedDiff(
      ["diff --git a/src/a.ts b/src/a.ts", "Binary files a/src/a.ts and b/src/a.ts differ"].join("\n"),
    );
    expect(files[0].noPatch).toBe(true);
    expect(match(files).match).toBe(true);
  });

  it("reads a git diff's files, renames and changed lines", () => {
    const files = parseUnifiedDiff(
      [
        "diff --git a/a.ts b/b.ts",
        "similarity index 90%",
        "rename from a.ts",
        "rename to b.ts",
        "--- a/a.ts",
        "+++ b/b.ts",
        "@@ -1,2 +1,2 @@",
        " same",
        "-const x = path.join(a, b);",
        "+const x = path.relative(a, b);",
        "diff --git a/c.md b/c.md",
        "--- a/c.md",
        "+++ b/c.md",
        "@@ -1 +1 @@",
        "+text",
      ].join("\n"),
    );
    expect(files).toEqual([
      {
        path: "b.ts",
        previousPath: "a.ts",
        lines: ["const x = path.join(a, b);", "const x = path.relative(a, b);"],
      },
      { path: "c.md", lines: ["text"] },
    ]);
  });

  it("reads GitHub's pull-request files, paged or not, and a file with no patch", () => {
    const page = [
      { filename: "x.ts", patch: "@@ -1 +1 @@\n-old\n+new\n ctx" },
      { filename: "big.bin", changes: 0 },
      { filename: "huge.ts", changes: 40000 },
      { filename: "n.ts", previous_filename: "o.ts", patch: "" },
      { filename: "r.ts", previous_filename: "q.ts", changes: 0 },
    ];
    const expected = [
      { path: "x.ts", lines: ["old", "new"] },
      { path: "big.bin", lines: [] },
      { path: "huge.ts", lines: [], noPatch: true },
      { path: "n.ts", previousPath: "o.ts", lines: [] },
      { path: "r.ts", previousPath: "q.ts", lines: [] },
    ];
    expect(fromPullRequestFiles(page)).toEqual(expected);
    expect(fromPullRequestFiles([page])).toEqual(expected);
  });

  it("matches a code file whose diff GitHub left out, and not a binary one", () => {
    const files = fromPullRequestFiles([
      { filename: "packages/server/src/huge.ts" },
      { filename: "assets/logo.png" },
    ]);
    const r = match(files);
    expect(r.match).toBe(true);
    expect(r.reasons).toEqual([
      expect.objectContaining({ rule: "(diff not shown)", file: "packages/server/src/huge.ts" }),
    ]);
    expect(match(fromPullRequestFiles([{ filename: "assets/logo.png" }])).match).toBe(false);
  });
});

describe("the rule file", () => {
  const rules = loadRules();

  it("gives every rule a reason, and every pattern compiles", () => {
    for (const r of rules.paths) expect(r.why).toBeTruthy();
    for (const r of rules.content) {
      expect(r.why).toBeTruthy();
      expect(() => new RegExp(r.pattern)).not.toThrow();
    }
  });

  it("has no two rules with the same glob or pattern", () => {
    const keys = [
      ...rules.paths.map((r: { glob: string }) => r.glob),
      ...rules.content.map((r: { pattern: string }) => r.pattern),
    ];
    expect(new Set(keys).size).toBe(keys.length);
  });
});

/**
 * The platform bugs that held the macOS and Windows release gates red, each
 * as the line of the change that introduced it that the rule matches, in the
 * file the bug was in. Measured over 22 bugs (fixed in #2295 to #2941; #2941 is below)
 * and the 100 PRs merged into main before 2026-12-21, the rule labels every
 * PR that introduced one, and 49 of the 100.
 */
const BUGS: Array<[fix: string, path: string, line: string | null]> = [
  [
    "#2918 path.relative compared as text",
    "packages/server/src/service/package/load/error_wire_reach.spec.ts",
    ".map((f) => path.relative(SERVER, path.resolve(f)))",
  ],
  [
    "#2829 a compared fixture checked out CRLF",
    "scripts/release/fixtures/ledger/0281/SUMMARY.md",
    null,
  ],
  [
    "#2826 a real-repository spec past its timeout",
    "scripts/release/train.spec.ts",
    'const r = spawnSync("git", args, { cwd, encoding: "utf8" });',
  ],
  [
    "#2781 a link's target pinned",
    "packages/server/src/service/versions/package_content_hash.spec.ts",
    'fs.symlinkSync("/nowhere/out", path.join(dir, "out"));',
  ],
  [
    "#2781 run-sigterm",
    "packages/server/tests/integration/crash_matrix.integration.spec.ts",
    "await server.kill();",
  ],
  [
    "#2725 a wall-clock limit",
    "packages/server/src/redaction_linear.spec.ts",
    "const started = performance.now();",
  ],
  [
    "#2725 git's wording",
    "packages/server/src/service/package_sources/git_source.spec.ts",
    'import { execFileSync } from "child_process";',
  ],
  [
    "#2725 a folder synced",
    "packages/server/src/service/store_rows_missing_crash_windows.spec.ts",
    ": rename(from, to)) as typeof fs.promises.rename),",
  ],
  [
    "#2683 a held directory removed",
    "packages/server/tests/integration/first_boot/server_apis.integration.spec.ts",
    'const child = Bun.spawn(["bun", SERVER_ENTRY], {',
  ],
  [
    "#2680 tar given a drive",
    "scripts/sdk-pack-smoke.spec.ts",
    'import { spawnSync } from "node:child_process";',
  ],
  [
    "#2640 a catalog attached twice",
    "packages/server/src/service/inputs/ducklake_drift.spec.ts",
    "`ATTACH 'ducklake:${catalogFile}' AS \"${alias}\" (DATA_PATH '${data}/')`,",
  ],
  [
    "#2567 the server spawned for K-1",
    "packages/server/src/test_helpers/server_program.ts",
    null,
  ],
  [
    "#2507 contractLocation's Windows paths",
    "packages/server/src/service/inputs/contract_location.ts",
    "return path.isAbsolute(fileURLToPath(value));",
  ],
  [
    "#2507 a held publisher.db",
    "packages/server/src/storage/unusable_store.spec.ts",
    'const holder = Bun.spawn(["bun", "-e", script, file], {',
  ],
  [
    "#2451 malloy-gaps' paths",
    "scripts/malloy-gaps.mjs",
    'file: path.relative(ROOT, file).split(path.sep).join("/"),',
  ],
  [
    "#2411 a shared DuckDB",
    "packages/server/src/service/bounded_sql.spec.ts",
    "await connection.runSQL(`ATTACH ':memory:' AS db${i}`);",
  ],
  [
    "#2411 the Python child's code page",
    "scripts/annotation-routes.spec.ts",
    'import { spawnSync } from "node:child_process";',
  ],
  [
    "#2295 an import by a Windows path",
    "packages/server/src/service/extracts/extract_unbound_read.spec.ts",
    'import { pathToFileURL } from "url";',
  ],
  [
    "#2324 a credential file replaced",
    "packages/server/src/retrieval/llm/credential_file.spec.ts",
    "fs.renameSync(temp, file);",
  ],
  [
    "#2451 a store folder's permissions",
    "packages/server/src/service/logs/log_store.spec.ts",
    "fs.chmodSync(dir, 0o300);",
  ],
];

describe("a platform bug's change", () => {
  it.each(BUGS)("%s is labelled", (_fix, path, line) => {
    expect(match(change(path, ...(line === null ? [] : [line]))).match).toBe(
      true,
    );
  });
});

describe("a regex or split on a bare \\n in a file that reads the checkout (#2941)", () => {
  const read =
    'import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";';
  const path = "scripts/release/review-cases.mjs";
  // The 0.28.5 Windows gate failure: review-cases.mjs's front-matter regex.
  const regex = "  const m = /^---\\n([\\s\\S]*?)\\n---\\n/.exec(text);";

  it("matches the review-cases line beside a file read", () => {
    const result = match(change(path, regex, read));
    expect(result.match).toBe(true);
    expect(result.reasons.map((r) => r.line)).toContain(regex.trim());
  });

  it.each([
    'const lines = text.split("\\n");',
    "const lines = text.split('\\n');",
    'const end = text.indexOf("\\n---");',
  ])("matches %s beside a file read", (line) => {
    expect(match(change("scripts/x.mjs", line, "readFileSync(p)")).match).toBe(
      true,
    );
  });

  it("does not match without a file read in the same file's change", () => {
    expect(match(change(path, regex)).match).toBe(false);
  });

  it("does not match a pattern that already allows \\r", () => {
    for (const line of [
      "const m = /^---\\r?\\n([\\s\\S]*?)\\r?\\n---\\r?\\n/.exec(text);",
      "const lines = text.split(/\\r?\\n/);",
    ])
      expect(match(change(path, line, read)).match).toBe(false);
  });
});

describe("a change that is not platform-sensitive", () => {
  it.each([
    [
      "docs only",
      "docs/configuration.md",
      "Run `path.relative` on Windows; spawn( a process",
    ],
    ["a changeset", ".changeset/2026-12-21-x.md", "spawn("],
    ["a top-level doc", "RELEASING.md", "process.platform"],
    [
      "a model",
      "examples/storefront/storefront.malloy",
      "source: s is duckdb.table('x')",
    ],
    [
      "plain server code",
      "packages/server/src/service/x.ts",
      "const p = path.join(root, name);",
    ],
    [
      "a word that is not a call",
      "packages/server/src/service/x.ts",
      "// respawn the cache, then rename the field",
    ],
    [
      "a pattern in a non-code file",
      "packages/server/src/x.json",
      '{"a": "spawn("}',
    ],
  ])("%s is not labelled", (_what, path, line) => {
    expect(match(change(path, line))).toEqual({ match: false, reasons: [] });
  });

  it("names the rule, file and line that matched", () => {
    const result = match(
      change("scripts/a.mjs", "spawnSync('git', ['status'])"),
    );
    expect(result.match).toBe(true);
    expect(result.reasons).toHaveLength(1);
    expect(result.reasons[0]).toMatchObject({
      file: "scripts/a.mjs",
      line: "spawnSync('git', ['status'])",
    });
  });

  it("matches a rename by the path it leaves", () => {
    const files = [
      {
        path: "packages/x/moved.ts",
        previousPath: "packages/create-malloy-package/a.ts",
        lines: [],
      },
    ];
    expect(match(files).match).toBe(true);
  });
});

describe("cross-platform-nightly.yml (the select job)", () => {
  const wf = Bun.YAML.parse(
    readFileSync(
      join(REPO_ROOT, ".github/workflows/cross-platform-nightly.yml"),
      "utf8",
    ),
  );
  const steps = wf.jobs.select.steps as Array<{ run?: string; name?: string }>;
  const script = steps.map((s) => s.run ?? "").join("\n");

  it("labels only ready pull requests into main that do not carry the label", () => {
    const cond = wf.jobs.select.if.replace(/\s+/g, " ");
    expect(cond).toContain("github.base_ref == 'main'");
    expect(cond).toContain("!github.event.pull_request.draft");
    expect(cond).toContain(
      "!contains(github.event.pull_request.labels.*.name, 'cross-platform')",
    );
    expect(wf.on.pull_request.types).toEqual([
      "opened",
      "synchronize",
      "reopened",
      "ready_for_review",
    ]);
  });

  it("runs the matcher and labels; the suite waits for the reviewed head", () => {
    expect(script).toContain(
      "node scripts/ci/cross-platform-match.mjs --pr-files",
    );
    expect(wf.jobs.select.outputs).toBeUndefined();
    expect(wf.jobs.cross_platform_test.needs).toBe("push_select");
    expect(wf.jobs.cross_platform_test.with).toEqual({
      linux: false,
      macos_windows: true,
      macos: "${{ github.event_name != 'push' }}",
    });
  });

  it("never removes a label, and reads no person's removal: the label decides nothing", () => {
    expect(script).not.toMatch(/DELETE|remove-label|--remove-label/);
    expect(script).not.toContain('"unlabeled"');
  });
});

describe("a release-branch push", () => {
  /** A fake git that answers one diff for base..head. */
  const git =
    (diff: string, base = "aaaaaaaaaa", head = "bbbbbbbbbb") =>
    (args: string[]) => {
      if (args[2] !== base || args[3] !== head) throw new Error("bad revision");
      return diff;
    };
  const diffOf = (path: string, line: string) =>
    [
      `diff --git a/${path} b/${path}`,
      `--- a/${path}`,
      `+++ b/${path}`,
      "@@ -1 +1 @@",
      `+${line}`,
    ].join("\n");

  it("matches the merges since the last push run by the same rule as a PR", () => {
    // Two coalesced merges: one plain, one that spawns a process.
    const diff = [
      diffOf("packages/server/src/a.ts", "const p = path.join(root, name);"),
      diffOf("scripts/release/x.mjs", 'spawnSync("git", ["log"]);'),
    ].join("\n");
    const text = gitDiff("aaaaaaaaaa", "bbbbbbbbbb", git(diff));
    expect(text).toBe(diff);
    const result = match(parseUnifiedDiff(text!));
    expect(result.match).toBe(true);
    expect(result.reasons.map((r) => r.file)).toEqual([
      "scripts/release/x.mjs",
    ]);
  });

  it("does not match a push whose merges are not platform-sensitive", () => {
    const diff = diffOf(
      "packages/server/src/a.ts",
      "const p = path.join(root, name);",
    );
    expect(
      match(parseUnifiedDiff(gitDiff("aaaaaaaaaa", "bbbbbbbbbb", git(diff))!))
        .match,
    ).toBe(false);
  });

  it("reads no diff from a missing, all-zero or unreadable base, which the CLI counts as a match", () => {
    expect(gitDiff("", "bbbbbbbbbb", git(""))).toBeNull();
    expect(
      gitDiff(
        "0000000000000000000000000000000000000000",
        "bbbbbbbbbb",
        git(""),
      ),
    ).toBeNull();
    expect(gitDiff("cccccccccc", "bbbbbbbbbb", git(""))).toBeNull();
  });
});
