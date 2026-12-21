#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// How deep the review of a change into a release branch must be, read from
// its diff (docs/release-process.md, "Review depth"):
//
//   low     docs and tests only: the scripted checks (test:drift, lint, the
//           targeted specs for the changed files), no agent review;
//   medium  code: a medium-effort independent review;
//   high    a security path (security-paths.mjs), a code-owned annotation or
//           API surface (.github/CODEOWNERS), a contract surface the patch
//           gate reads (the REST and v1 specs, the errors and tools goldens,
//           the settings registry, deprecations), a migration, or
//           .github/workflows: a high-effort review plus the agent security
//           review.
//
// Upgrades, each moving the tier up one, at most to high: a deleted test (a
// spec file removed, or fewer test cases in one), a new `.skip`, `.todo`,
// `xit` or `xdescribe`, a new lint or TypeScript suppression, an edited
// workflow. Code in more than one area is at least medium.
//
// It also derives the local checks the change needs: `test:drift`, the
// typecheck and lint, always; the specs among the changed files; each changed
// module's own spec (`x.ts` -> `x.spec.ts`); and the specs that import a
// changed module, one hop out, found by a static scan of their imports.
//
//   node scripts/release/review-tier.mjs <base>..<head> [--json] [--run]
//
// The diff is the head's own changes since it left the base (`git diff
// <base>...<head>`, from their merge base), whether the range is written with
// two dots or three, so commits the base gained since are never read as the
// PR's. A head that does not contain the base tip gets a warning on stderr:
// its checks run on a tree other than the one that lands, and
// merge-when-green.mjs refuses it into a release branch when what it lacks
// overlaps it (behindRefusal there). After a clean rebase the reviewer's
// marker at the earlier head carries (carriedReview there).
//
// --run runs those checks in the current directory (a scratch worktree at the
// head) and prints the result block, the marker the reviewer posts:
//
//   <!-- review: pass @<sha> tier: <tier> checks: drift=pass,typecheck=pass,lint=pass,spec:<path>=pass -->
//
// merge-when-green.mjs computes the tier and the check list again at the
// pinned sha, and refuses a marker that claims a lower tier, lists other
// checks, or records a check that did not pass. A low-tier PR merges on that
// block alone, with no agent review.

import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import path from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";
import {
  ownersOf,
  parseCodeowners,
  patternToRegex,
} from "./merge-when-green.mjs";
import { formatMarker } from "./markers.mjs";
import { ALL_SECURITY_PATHS as SECURITY_PATHS } from "./security-paths.mjs";

export const TIERS = ["low", "medium", "high"];

/** The contract surfaces the patch gate reads (patch-gate.mjs PATHS); "/" ends a directory. */
const SURFACES = [
  "api-doc.yaml",
  "api-doc.v1.yaml",
  "packages/server/src/testdata/errors_mapping.golden.json",
  "packages/server/src/mcp/testdata/tools_list.golden.json",
  "packages/server/src/settings/registry/",
  "packages/server/src/deprecations/registry.ts",
];
const MIGRATIONS = "packages/server/src/storage/migrations/";
const WORKFLOWS = ".github/workflows/";

/** Documentation, never a security path: REVIEW.md and the review briefs are the gate's own rules. */
export const isDoc = (f) =>
  !isSecurity(f) &&
  (/\.(md|mdx|txt)$/i.test(f) ||
    f.startsWith("docs/") ||
    f.startsWith("changelog/"));
export const isTest = (f) =>
  /\.(spec|test)\.[cm]?[jt]sx?$/.test(f) ||
  /(^|\/)(tests?|__tests__|testdata|test_helpers|fixtures)\//.test(f);
const isSpec = (f) => /\.(spec|test)\.[cm]?[jt]sx?$/.test(f);

/** A code file's area: a top-level server area, another package, or a top-level directory. */
export function areaOf(f) {
  const server = f.match(/^packages\/server\/src\/(service\/[^/]+|[^/]+)\//);
  if (server) return `server/${server[1]}`;
  if (f.startsWith("packages/server/")) return "server";
  const pkg = f.match(/^packages\/([^/]+)\//);
  if (pkg) return pkg[1];
  return f.includes("/") ? f.split("/")[0] : "(root)";
}

let codeowners = null;
function owned(f) {
  codeowners ??= parseCodeowners(
    readFileSync(new URL("../../.github/CODEOWNERS", import.meta.url), "utf8"),
  );
  return ownersOf(codeowners, f) !== null;
}
let security = null;
const isSecurity = (f) =>
  (security ??= SECURITY_PATHS.map(patternToRegex)).some((re) => re.test(f));

const lines = (patch, sign) =>
  String(patch ?? "")
    .split(/\r?\n/)
    .filter((l) => l.startsWith(sign) && !l.startsWith(sign.repeat(3)))
    .map((l) => l.slice(1));
const TEST_CASE = /^\s*(?:it|test)(?:\.each\b[^(]*\([^)]*\))?\s*\(/;
const SKIP =
  /\b(?:it|test|describe)\.(?:skip|todo)\b|\bx(?:it|describe|test)\s*\(/;
const SUPPRESS =
  /eslint-disable|@ts-ignore|@ts-expect-error|@ts-nocheck|biome-ignore/;

/**
 * The tier of a change, `{ tier, reasons }`, from its files: each
 * `{ file, status, patch, previous? }` (status added, modified, removed or
 * renamed; patch the unified diff).
 */
export function computeTier(
  files,
  { isOwned = owned, isSecurityPath = isSecurity } = {},
) {
  const reasons = [];
  let tier = 0;
  const raise = (to, why) => {
    reasons.push(why);
    tier = Math.max(tier, to);
  };
  const code = files.filter((f) => !isDoc(f.file) && !isTest(f.file));
  const areas = [...new Set(code.map((f) => areaOf(f.file)))];
  if (areas.length === 1) raise(1, `code in ${areas[0]}`);
  if (areas.length > 1)
    raise(1, `code in ${areas.length} areas: ${areas.join(", ")}`);
  for (const f of files.filter((x) => x.noPatch))
    raise(2, `${f.file}: GitHub shows no diff for it, so it is read as high`);
  for (const p of files.flatMap((f) => [f.file, f.previous].filter(Boolean))) {
    if (isSecurityPath(p)) raise(2, `${p}: a security path`);
    else if (p.startsWith(WORKFLOWS)) raise(2, `${p}: a workflow`);
    else if (p.startsWith(MIGRATIONS)) raise(2, `${p}: a migration`);
    else if (
      SURFACES.some((s) => p === s || (s.endsWith("/") && p.startsWith(s)))
    )
      raise(2, `${p}: a contract surface`);
    else if (isOwned(p))
      raise(2, `${p}: a code-owned annotation or API surface`);
  }
  const upgrades = [];
  for (const f of files) {
    const plus = lines(f.patch, "+");
    const minus = lines(f.patch, "-");
    if (isSpec(f.file) || isSpec(f.previous ?? "")) {
      if (f.status === "removed")
        upgrades.push(`${f.file}: a test file deleted`);
      else if (
        minus.filter((l) => TEST_CASE.test(l)).length >
        plus.filter((l) => TEST_CASE.test(l)).length
      )
        upgrades.push(`${f.file}: fewer test cases`);
    }
    if (plus.some((l) => SKIP.test(l)))
      upgrades.push(`${f.file}: a new skip, todo or x-test`);
    if (plus.some((l) => SUPPRESS.test(l)))
      upgrades.push(`${f.file}: a new lint or TypeScript suppression`);
    if (f.file.startsWith(WORKFLOWS) || f.previous?.startsWith(WORKFLOWS))
      upgrades.push(`${f.file}: an edited workflow`);
  }
  if (upgrades.length) {
    tier = Math.min(2, tier + 1);
    reasons.push(...upgrades.map((u) => `upgrade: ${u}`));
  }
  if (!reasons.length) reasons.push("docs and tests only");
  return { tier: TIERS[tier], reasons };
}

/** Whether tier `a` is below tier `b`. */
export const below = (a, b) => TIERS.indexOf(a) < TIERS.indexOf(b);

/** The checks every change runs. */
export const ALWAYS = ["drift", "typecheck", "lint"];
const MODULE = /\.(?:[cm]?[jt]sx?)$/;
const stripExt = (f) => f.replace(MODULE, "").replace(/\/index$/, "");

/** The relative module paths a file imports, statically. */
export function importsOf(text) {
  const out = [];
  for (const m of String(text).matchAll(
    /(?:\bfrom\s*|\bimport\s*\(\s*|\bimport\s+|\brequire\s*\(\s*)["'](\.{1,2}\/[^"']+)["']/g,
  ))
    out.push(m[1]);
  return out;
}

/** Whether `spec` (at its repository path, with `text`) imports `module` (a path without extension). */
export function imports(spec, text, module) {
  const dir = path.posix.dirname(spec);
  return importsOf(text).some(
    (rel) =>
      stripExt(path.posix.normalize(path.posix.join(dir, rel))) === module,
  );
}

/**
 * The local checks a change needs, in a stable order: ALWAYS, then
 * `spec:<path>` for each spec it touches, each changed module's own spec, and
 * each spec importing a changed module (one hop). `repo` reads the tree at
 * the head: `exists(path)`, `read(path)`, `grep(word)` (the spec files whose
 * text holds `word`).
 */
export function deriveChecks(files, repo) {
  const specs = new Set();
  for (const f of files) {
    if (f.status === "removed") continue;
    if (isSpec(f.file)) {
      specs.add(f.file);
      continue;
    }
    if (!MODULE.test(f.file) || isDoc(f.file)) continue;
    const module = stripExt(f.file);
    const bare = f.file.replace(MODULE, "");
    for (const ext of [".spec.ts", ".spec.tsx", ".test.ts", ".spec.mjs"])
      if (repo.exists(bare + ext)) specs.add(bare + ext);
    const word = path.posix.basename(bare);
    for (const spec of repo.grep(
      word === "index" ? path.posix.basename(path.posix.dirname(bare)) : word,
    )) {
      if (isSpec(spec) && imports(spec, repo.read(spec), module))
        specs.add(spec);
    }
  }
  return [...ALWAYS, ...[...specs].sort().map((x) => `spec:${x}`)];
}

/** The tree at `rev`, through git: the shape deriveChecks reads, and `list()`, every file in it. */
export function gitRepo(rev, git = defaultGit) {
  return {
    exists: (f) => {
      try {
        git(["cat-file", "-e", `${rev}:${f}`]);
        return true;
      } catch {
        return false;
      }
    },
    read: (f) => git(["show", `${rev}:${f}`]),
    list: () =>
      git(["ls-tree", "-r", "--name-only", rev])
        .split(/\r?\n/)
        .filter(Boolean),
    grep: (word) => {
      try {
        return git([
          "grep",
          "-l",
          "-F",
          word,
          rev,
          "--",
          "*.spec.*",
          "*.test.*",
        ])
          .split(/\r?\n/)
          .filter(Boolean)
          .map((l) => l.slice(rev.length + 1));
      } catch {
        return []; // no match: git grep exits 1
      }
    },
  };
}

/** How a check runs: `[cwd, command, args, env]`. */
export function commandOf(check) {
  if (check === "drift") return [".", "bun", ["run", "test:drift"], {}];
  if (check === "typecheck") return [".", "bun", ["run", "typecheck"], {}];
  if (check === "lint") return [".", "bun", ["run", "lint"], {}];
  const spec = check.replace(/^spec:/, "");
  const pkg = spec.match(/^(packages\/[^/]+)\/(.+)$/);
  return pkg
    ? [pkg[1], "bun", ["test", `./${pkg[2]}`], { NODE_ENV: "test" }]
    : [".", "bun", ["test", `./${spec}`], {}];
}

/** The result block: the marker the reviewer posts. */
export function resultBlock({ sha, tier, results }) {
  const pass = results.every((r) => r.result === "pass");
  return formatMarker({
    kind: "review",
    verdict: pass ? "pass" : "fail",
    sha,
    tier,
    checks: results.map((r) => `${r.check}=${r.result}`),
  });
}

/**
 * Runs each check; `{ check, result }` each, `pass` or `fail`. With `head`,
 * refuses first unless the working tree's HEAD is that full sha and the tree
 * is clean (`git status --porcelain` empty), so a block never names a commit
 * other than the one tested.
 */
export function runChecks(checks, run = defaultRun, { head, git = defaultGit } = {}) {
  // The block names `head`, so the tree it tests must be that commit.
  if (head) {
    const at = git(["rev-parse", "HEAD"]).trim();
    if (at !== head) throw new Error(`the working tree is at ${at}, not ${head}: check out ${head} and run again`);
    const dirty = git(["status", "--porcelain"]).trim();
    if (dirty) throw new Error(`the working tree has changes ${head} does not hold (${dirty.split("\n")[0].trim()}): run on a clean checkout`);
  }
  return checks.map((check) => ({
    check,
    result: run(...commandOf(check)) === 0 ? "pass" : "fail",
  }));
}

function defaultRun(cwd, cmd, args, env) {
  const r = spawnSync(cmd, args, {
    cwd,
    stdio: "inherit",
    env: { ...process.env, ...env },
  });
  return r.status ?? 1;
}

/** `{ base, head }` of a `base..head` or `base...head` range; head defaults to HEAD. */
export function parseRange(range) {
  const m = String(range).match(/^(.*?)\.\.\.?(.*)$/);
  if (!m || !m[1]) throw new Error(`not a range: ${range}`);
  return { base: m[1], head: m[2] || "HEAD" };
}

/** Whether `head` contains `base`'s tip (git merge-base --is-ancestor). `run` returns spawnSync's result. */
export function containsBase({ base, head }, run = (args) => spawnSync("git", args, { encoding: "utf8" })) {
  const r = run(["merge-base", "--is-ancestor", base, head]);
  if (r.status === 0) return true;
  if (r.status === 1) return false;
  throw new Error((r.stderr ?? "").trim() || `git merge-base exited ${r.status}`);
}

/**
 * The files the head changed since its merge base with the base (`base...head`),
 * read with git, in computeTier's shape. A two-dot range is read as three.
 */
export function filesFromGit(range, git = defaultGit) {
  const { base, head } = parseRange(range);
  range = `${base}...${head}`;
  const status = { A: "added", C: "added", D: "removed", R: "renamed" };
  const out = [];
  for (const row of git(["diff", "--name-status", "-M", range])
    .split(/\r?\n/)
    .filter(Boolean)) {
    const [s, a, b] = row.split("\t");
    const patch = git([
      "diff",
      "-M",
      "-U0",
      range,
      "--",
      ...(b ? [a, b] : [a]),
    ]);
    out.push({
      file: b ?? a,
      status: status[s[0]] ?? "modified",
      patch,
      ...(b ? { previous: a } : {}),
    });
  }
  return out;
}

function defaultGit(args) {
  const r = spawnSync("git", args, { encoding: "utf8", maxBuffer: 256 << 20 });
  if (r.status !== 0)
    throw new Error((r.stderr ?? "").trim() || `git exited ${r.status}`);
  return r.stdout;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const args = process.argv.slice(2);
  const range = args.find((a) => a.includes(".."));
  if (!range) {
    console.error("usage: review-tier.mjs <base>..<head> [--json] [--run [--always]]");
    process.exit(2);
  }
  const parsed = parseRange(range);
  if (!containsBase(parsed)) {
    console.error(
      `warning: ${parsed.head} does not contain the tip of ${parsed.base}: the tier and checks read its own changes since their merge base, ` +
        `and run on a tree other than the one that lands. merge-when-green.mjs refuses it into a release branch when the commits it lacks ` +
        "touch its files or package, a spec its checks run, a lockfile, scripts/, examples/, a root file or a security path, " +
        "or when it is high tier; rebase it onto " +
        `${parsed.base} and run again if so.`,
    );
  }
  const files = filesFromGit(range);
  const head = defaultGit(["rev-parse", parsed.head]).trim();
  const r = {
    ...computeTier(files),
    checks: deriveChecks(files, gitRepo(head)),
  };
  if (args.includes("--run")) {
    // --always: only drift, typecheck and lint, in a block with no tier. It is
    // the rerun merge-when-green.mjs needs to carry a review across a rebase
    // whose base moved by more than documentation (carriedReview).
    const always = args.includes("--always");
    const results = runChecks(always ? ALWAYS : r.checks, undefined, { head });
    console.log(resultBlock({ sha: head, tier: always ? undefined : r.tier, results }));
    process.exit(results.every((x) => x.result === "pass") ? 0 : 1);
  }
  console.log(
    args.includes("--json")
      ? JSON.stringify(r, null, 2)
      : [
          `tier: ${r.tier}`,
          ...r.reasons.map((x) => `  ${x}`),
          `checks: ${r.checks.join(", ")}`,
        ].join("\n"),
  );
}
