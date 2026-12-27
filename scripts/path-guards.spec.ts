// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The guards keyed on file paths name real files, and the import-direction
// rules still cover as many files as they record.
//
// A guard that matches on a path goes stale without a sound when the path
// moves: the lint rule, the review tier or the security list keeps passing,
// because it now matches nothing. The server's reorganisation (#2839) did this
// to import-direction rules R1 and R4: files that left `service/` dropped out
// of the domain they guard, and nothing failed until #2879 repaired it. This
// spec fails each of those cases on the pull request that causes it:
//
// - a path a guard lists that names no tracked file or directory;
// - an import-direction rule whose `from` side now covers fewer production
//   files than FROM_FLOORS records. Moving files out of a rule's reach is the
//   #2839 failure; deleting files is fine, and lowers the floor in the same
//   pull request, so the reviewer sees it.
//
// Lists another spec already checks the same way, each in test:drift or
// test:scripts, are named in CHECKED_ELSEWHERE rather than checked twice.
// The directory-cycle pin is LARGEST_DIRECTORY_CYCLE in
// packages/server/src/import_cycles.spec.ts, an exact count that stays there.

import { describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import path from "node:path";
import { IMPORT_DIRECTION_RULES } from "../packages/server/eslint.config.mjs";
import { MODULE_PUBLIC } from "../packages/server/module_public.mjs";
import { SCRIPTS_DIR } from "./ci/os-sensitive.mjs";
import { HUB_MODULES, SECURITY_TEST_PATHS } from "./ci/flake-security.mjs";
import { ALLOWED as WINDOWS_ALLOWED } from "./ci/windows-hazards.mjs";
import {
  ownersOf,
  parseCodeowners,
  patternToRegex,
} from "./release/merge-when-green.mjs";
import { BESIDE_ANNOTATIONS } from "./release/review-tier.mjs";
import { MESSAGE_DIRS, MESSAGE_FILES, PATHS } from "./release/patch-gate.mjs";
import {
  MIGRATIONS,
  SURFACES as TIER_SURFACES,
  WORKFLOWS,
} from "./release/review-tier.mjs";
import { MODULE_PUBLIC as REORG_MODULE_PUBLIC } from "./reorg/module_public.mjs";

const ROOT = path.resolve(import.meta.dir, "..");
const SRC = "packages/server/src/";

const tracked = execFileSync("git", ["ls-files"], {
  cwd: ROOT,
  encoding: "utf8",
})
  .split("\n")
  .filter(Boolean);
const trackedSet = new Set(tracked);

/** A repo-relative file, or a directory (trailing `/` or not) holding a tracked file. */
export function names(rel: string): boolean {
  const p = rel.replace(/^\//, "");
  if (trackedSet.has(p)) return true;
  const dir = p.endsWith("/") ? p : `${p}/`;
  return tracked.some((f) => f.startsWith(dir));
}

// Modules generated at build time, never tracked: src/api.ts comes from
// api-doc.yaml (packages/server/.gitignore).
const GENERATED_MODULES = new Set(["api"]);

const MODULE_EXTENSIONS = [".ts", ".mts", ".mjs", ".js", "/index.ts"];

/** A src-relative module id as the import rules key it: a file, with or without extension, or a directory. */
export function namesModule(id: string): boolean {
  const p = `${SRC}${id}`;
  return (
    GENERATED_MODULES.has(id) ||
    trackedSet.has(p) ||
    MODULE_EXTENSIONS.some((ext) => trackedSet.has(`${p}${ext}`)) ||
    names(p)
  );
}

/** The path prefixes a `^...` regex literal anchors, with a top-level `(a|b)` group expanded. */
export function regexPrefixes(source: string): string[] {
  const body = source.replace(/^\^/, "").replace(/\\\//g, "/");
  const group = /^([\w./-]*)\(([\w./|-]+)\)(.*)$/.exec(body);
  const expanded = group
    ? group[2].split("|").map((alt) => `${group[1]}${alt}${group[3]}`)
    : [body];
  return expanded
    .map((p) => /^[\w./-]*/.exec(p)![0].replace(/\/$/, ""))
    .filter((p) => p !== "");
}

/** The src paths the import-direction section of eslint.config.mjs names: string literals and anchored regex literals. */
export function importRulePaths(config: string): string[] {
  const start = config.indexOf("const SERVER_SRC");
  const end = config.indexOf("const toPosix");
  const section = config.slice(start, end);
  const out = new Set<string>();
  for (const m of section.matchAll(/"([\w.-]+(?:\/[\w.-]+)+|[\w-]+\.ts)"/g))
    out.add(m[1]);
  for (const m of section.matchAll(/\bm === "([\w.-]+)"/g)) out.add(m[1]);
  for (const m of section.matchAll(/\/(\^(?:\\.|[^/\\\n])+)\//g))
    for (const p of regexPrefixes(m[1])) out.add(p);
  return [...out].sort();
}

/** Production files the import-direction rule lints (the block in eslint.config.mjs that enables it). */
const linted = tracked
  .filter((f) => f.startsWith(SRC) && f.endsWith(".ts"))
  .map((f) => f.slice(SRC.length))
  .filter(
    (f) =>
      !f.endsWith(".spec.ts") &&
      !f.startsWith("test_helpers/") &&
      !f.startsWith("service/package/load/test_fixtures/"),
  );

type Rule = { id: string; from: (f: string) => boolean };

/**
 * The fewest production files each rule's `from` side covers: floors, so a
 * rule may grow. Lower one only when files it covered were deleted, in the
 * same pull request, saying which; a file that moved out of a rule's reach is
 * the bug this catches, fixed by widening the rule's `from`. R18, R21 (`from`
 * is every file) and R19 (every file outside service/locks/) have none; R10's
 * `from` is every file outside service/materialization/, 652 of 937 today, so
 * it has one.
 */
const FROM_FLOORS: Record<string, number> = {
  R1: 727,
  R2: 31,
  R3: 45,
  R4: 665,
  R5: 65,
  R6: 15,
  R7: 45,
  R8: 138,
  R9: 45,
  R10: 652,
  R11: 8,
  R12: 285,
  R13: 33,
  R14: 73,
  R15: 34,
  R16: 73,
  R17: 285,
  R20: 1,
  H5: 184,
  H6: 166,
  H7: 94,
};
const EVERY_FILE = new Set(["R18", "R19", "R21"]);

/** Path-keyed lists another spec already checks, and where. */
export const CHECKED_ELSEWHERE: Record<string, string> = {
  "scripts/release/security-paths.mjs SECURITY_PATHS":
    "scripts/release/security-paths.spec.ts",
  ".github/workflows/*.yml paths and paths-ignore":
    "scripts/workflow-trigger-paths.spec.ts",
  ".coderabbit/instructions paths": "scripts/coderabbit-config.spec.ts",
  "packages/server/tests/quarantine.json":
    "scripts/ci/quarantine-drift.spec.ts",
  "packages/server/module_public.mjs MODULE_PUBLIC_ALLOWLIST":
    "packages/server/src/module_public.spec.ts",
  "packages/server/eslint.config.mjs IMPORT_DIRECTION_ALLOWLIST":
    "packages/server/src/import_direction.spec.ts",
};

const missing = (list: string[], test: (p: string) => boolean) =>
  list.filter((p) => !test(p));

describe("path-keyed guards", () => {
  it("each list another spec checks still has that spec", () => {
    expect(missing(Object.values(CHECKED_ELSEWHERE), names)).toEqual([]);
  });

  it("the import-direction rules name only modules and directories that exist", () => {
    const config = readFileSync(
      path.join(ROOT, "packages/server/eslint.config.mjs"),
      "utf8",
    );
    // A bare package a rule names (R19's `async-mutex`) is a dependency.
    const pkg = JSON.parse(
      readFileSync(path.join(ROOT, "packages/server/package.json"), "utf8"),
    ) as Record<string, Record<string, string> | undefined>;
    const dependency = (id: string) =>
      Object.hasOwn(pkg.dependencies ?? {}, id) ||
      Object.hasOwn(pkg.devDependencies ?? {}, id);
    const paths = importRulePaths(config);
    expect(paths.length).toBeGreaterThan(30);
    expect(missing(paths, (id) => namesModule(id) || dependency(id))).toEqual(
      [],
    );
  });

  it("each import-direction rule covers at least the files it records", () => {
    const counts: Record<string, number> = {};
    for (const rule of IMPORT_DIRECTION_RULES as Rule[]) {
      if (EVERY_FILE.has(rule.id)) continue;
      counts[rule.id] = linted.filter((f) => rule.from(f)).length;
    }
    const short = Object.entries(counts)
      // A rule with no floor fails too: record one when adding a rule.
      .filter(([id, n]) => !(id in FROM_FLOORS) || n < FROM_FLOORS[id])
      .map(([id, n]) =>
        id in FROM_FLOORS
          ? `${id} covers ${n} files, below FROM_FLOORS.${id} = ${FROM_FLOORS[id]} (scripts/path-guards.spec.ts). ` +
            `If files ${id} covered were deleted, lower FROM_FLOORS.${id} to ${n} in this pull request and name them. ` +
            `If they moved out of its reach, ${id} lost coverage: widen its \`from\` in packages/server/eslint.config.mjs.`
          : `${id} has no floor: add FROM_FLOORS.${id} = ${n} to scripts/path-guards.spec.ts.`,
      );
    expect(short).toEqual([]);
    expect(Object.keys(FROM_FLOORS).filter((id) => !(id in counts))).toEqual(
      [],
    );
  });

  it("module_public.mjs names modules and public files that exist", () => {
    for (const [label, table] of [
      ["packages/server/module_public.mjs", MODULE_PUBLIC],
      ["scripts/reorg/module_public.mjs", REORG_MODULE_PUBLIC],
    ] as const) {
      const stale: string[] = [];
      for (const [mod, entries] of Object.entries(
        table as Record<string, string[] | "open">,
      )) {
        if (!names(`${SRC}${mod}/`)) stale.push(`${label}: ${mod}/`);
        if (entries === "open") continue;
        for (const entry of entries)
          if (!namesModule(`${mod}/${entry}`))
            stale.push(`${label}: ${mod} -> ${entry}`);
      }
      expect(stale).toEqual([]);
    }
  });

  it("shard-timings.json lists only spec files that exist", () => {
    const timings = JSON.parse(
      readFileSync(
        path.join(ROOT, "packages/server/tests/shard-timings.json"),
        "utf8",
      ),
    ) as { files: Record<string, number> };
    expect(
      missing(Object.keys(timings.files), (f) =>
        trackedSet.has(`packages/server/${f}`),
      ),
    ).toEqual([]);
  });

  it("the review tier's and the patch gate's paths exist", () => {
    expect(
      missing(
        [
          ...TIER_SURFACES,
          MIGRATIONS,
          WORKFLOWS,
          ...Object.values(PATHS),
          ...MESSAGE_FILES,
          ...MESSAGE_DIRS,
        ],
        names,
      ),
    ).toEqual([]);
  });

  it("the flake quarantine's security paths and hub modules exist", () => {
    expect(missing(SECURITY_TEST_PATHS, names)).toEqual([]);
    expect(
      missing(HUB_MODULES, (p) =>
        namesModule(p.startsWith(SRC) ? p.slice(SRC.length) : p),
      ),
    ).toEqual([]);
  });

  it("the cross-platform matcher's directory and the Windows-hazard allowances exist", () => {
    expect(names(SCRIPTS_DIR)).toBe(true);
    expect(
      missing(
        (WINDOWS_ALLOWED as { file: string }[]).map((a) => a.file),
        names,
      ),
    ).toEqual([]);
  });

  it("every CODEOWNERS pattern matches a tracked file", () => {
    const rules = parseCodeowners(
      readFileSync(path.join(ROOT, ".github/CODEOWNERS"), "utf8"),
    ) as { pattern: string; regex: RegExp }[];
    expect(rules.length).toBeGreaterThan(0);
    expect(
      rules
        .filter((r) => !tracked.some((f) => r.regex.test(f)))
        .map((r) => r.pattern),
    ).toEqual([]);
  });

  it("every review-tier.mjs BESIDE_ANNOTATIONS pattern matches a tracked file with no code owner", () => {
    const rules = parseCodeowners(
      readFileSync(path.join(ROOT, ".github/CODEOWNERS"), "utf8"),
    );
    expect(BESIDE_ANNOTATIONS.length).toBeGreaterThan(0);
    for (const p of BESIDE_ANNOTATIONS) {
      const files = tracked.filter((f) => patternToRegex(p).test(f));
      expect([p, files.length > 0]).toEqual([p, true]);
      expect(files.filter((f) => ownersOf(rules, f))).toEqual([]);
    }
  });
});

describe("regexPrefixes", () => {
  it("reads an anchored directory and expands one alternation", () => {
    expect(regexPrefixes("^service\\/materialization\\/domain(\\/|$)")).toEqual(
      ["service/materialization/domain"],
    );
    expect(regexPrefixes("^(mcp|controller|routes)(\\/|$)")).toEqual([
      "mcp",
      "controller",
      "routes",
    ]);
    expect(regexPrefixes("^service\\/(governance|model\\/ir)\\/")).toEqual([
      "service/governance",
      "service/model/ir",
    ]);
  });
});
