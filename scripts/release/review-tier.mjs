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
// overlaps it (behindRefusal there).
//
// Under --run, a spec that fails is recorded `flaky`, not `fail`, only when
// the change is not high tier, the spec is unrelated to it (relatedSpec: not
// in the diff or a changed file's package, importing no changed module and no
// security-path module, not a security test), the failure left the worktree
// unchanged, and a retry in a fresh process with the same timeout passes. The
// run then prints the `flake.mjs sighting` command (scripts/ci) that files it;
// it files nothing itself. merge-when-green.mjs accepts `flaky` only on a check relatedSpec
// calls unrelated at the pinned sha, never on the marker's word.
//
// --run runs those checks in the current directory (a scratch worktree at the
// head; typecheck needs the SDK built, `scripts/dev/worktree-bootstrap.sh
// --build`, and --run refuses up front without it) and prints the result
// block, the marker the reviewer posts. Each spec runs with the timeout CI
// gives its suite, read from its package's scripts:
//
//   <!-- review: pass @<full head sha> tier: <tier> checks: drift=pass,typecheck=pass,lint=pass,spec:<path>=pass -->
//
// merge-when-green.mjs computes the tier and the check list again at the
// pinned sha, and refuses a marker that claims a lower tier, lists other
// checks, or records a check that did not pass. A low-tier PR merges on that
// block alone, with no agent review.

import { spawnSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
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
import { HUB_MODULES, securityReason } from "../ci/flake-security.mjs";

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
 * Playwright's specs: they run in a browser under `playwright test`, never
 * `bun test`, so none is a local check (a Playwright-only change runs
 * ALWAYS). packages/app/tests/playwright/** runs in app-playwright.yml behind
 * the required `playwright` gate. A `*.playwright.spec.*` (e2e/tests/) runs
 * only by hand, `bun run test:e2e` in e2e/ (`bunx playwright test`); no CI
 * workflow runs it.
 */
const PLAYWRIGHT = "packages/app/tests/playwright/";
const isPlaywright = (f) =>
  f.startsWith(PLAYWRIGHT) || /\.playwright\.spec\.[cm]?[jt]sx?$/.test(f);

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
      if (!isPlaywright(f.file)) specs.add(f.file);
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
      if (
        isSpec(spec) &&
        !isPlaywright(spec) &&
        imports(spec, repo.read(spec), module)
      )
        specs.add(spec);
    }
  }
  return [...ALWAYS, ...[...specs].sort().map((x) => `spec:${x}`)];
}

/** The tree at `rev`, through git: the shape deriveChecks reads. */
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

/**
 * The `--timeout` CI gives a spec: from the `bun test` script in its package
 * (`dir`, "." for the root) whose path holds it most specifically, else 200000
 * for a component, conformance or integration spec and 100000 for the rest,
 * as packages/server's scripts set. Bun's own default, 5 s, fails slow specs
 * CI passes.
 */
export function timeoutOf(dir, rel, scripts = scriptsOf) {
  let best = null;
  for (const script of Object.values(scripts(dir) ?? {})) {
    for (const run of String(script).split(/&&|\|\||;/)) {
      if (!/\bbun\s+test\b/.test(run)) continue;
      const timeout = run.match(/--timeout[\s=]+(\d+)/)?.[1];
      for (const p of run.matchAll(/(?:^|\s)\.\/(\S+)/g)) {
        const at = p[1].replace(/\/$/, "");
        if (
          (rel === at || rel.startsWith(`${at}/`)) &&
          (!best || at.length > best.at.length)
        )
          best = { at, timeout };
      }
    }
  }
  if (best?.timeout) return best.timeout;
  return /^tests\/(component|conformance|integration)\//.test(rel)
    ? "200000"
    : "100000";
}

/** A package's scripts, read from the tree the checks run in. */
function scriptsOf(dir) {
  try {
    return JSON.parse(readFileSync(path.join(dir, "package.json"), "utf8"))
      .scripts;
  } catch {
    return null;
  }
}

/** How a check runs: `[cwd, command, args, env]`. */
export function commandOf(check, scripts = scriptsOf) {
  if (check === "drift") return [".", "bun", ["run", "test:drift"], {}];
  if (check === "typecheck") return [".", "bun", ["run", "typecheck"], {}];
  if (check === "lint") return [".", "bun", ["run", "lint"], {}];
  const spec = check.replace(/^spec:/, "");
  const pkg = spec.match(/^(packages\/[^/]+)\/(.+)$/);
  const [dir, rel, env] = pkg
    ? [pkg[1], pkg[2], { NODE_ENV: "test" }]
    : [".", spec, {}];
  return [
    dir,
    "bun",
    ["test", "--timeout", timeoutOf(dir, rel, scripts), `./${rel}`],
    env,
  ];
}

/**
 * Why --run cannot typecheck this tree, or null: the SDK's build
 * (packages/sdk/dist), which the app and the server's specs import as
 * `@malloy-publisher/sdk`, is missing, and typecheck would fail with TS2307.
 */
export function missingBuild(exists = existsSync) {
  if (exists(path.join("packages", "sdk", "dist", "index.d.ts"))) return null;
  return (
    "review-tier --run: @malloy-publisher/sdk is not built here (packages/sdk/dist/index.d.ts is missing), " +
    "so typecheck would fail with TS2307. Run scripts/dev/worktree-bootstrap.sh --build in this worktree, then run again."
  );
}

/** The result block: the marker the reviewer posts. */
export function resultBlock({ sha, tier, results }) {
  const pass = results.every((r) => PASSED.has(r.result));
  return formatMarker({
    kind: "review",
    verdict: pass ? "pass" : "fail",
    sha,
    tier,
    checks: results.map((r) => `${r.check}=${r.result}`),
  });
}

/** The result a forgiven spec records: failed, unrelated to the diff, then passed on a retry. */
export const FLAKY = "flaky";

/** The results a passing result block may record. */
export const PASSED = new Set(["pass", FLAKY]);

/** The package a path belongs to: `packages/<name>`, a top-level directory, or "(root)". */
const packageOf = (f) =>
  f.match(/^packages\/[^/]+/)?.[0] ?? (f.includes("/") ? f.split("/")[0] : "(root)");

const RESOLVE = ["", ".ts", ".tsx", ".js", ".mjs", ".cjs", "/index.ts", "/index.tsx", "/index.js", "/index.mjs"];

/** The repository paths `file`'s relative imports resolve to in `repo`; an unresolved one as written. */
function resolvedImports(file, repo) {
  const out = [];
  for (const rel of importsOf(repo.read(file))) {
    const target = path.posix.normalize(path.posix.join(path.posix.dirname(file), rel));
    const hit = [target, target.replace(/\.js$/, "")]
      .flatMap((c) => RESOLVE.map((ext) => c + ext))
      .find((c) => repo.exists(c));
    out.push(hit ?? target);
  }
  return out;
}

/** The modules every server spec imports, which a backstop import ignores (flake-security.mjs). */
const isHub = (f) => HUB_MODULES.some((hub) => stripExt(f) === stripExt(hub));

/** How far the transitive import walk reads before it gives up and calls the spec related. */
export const IMPORT_WALK_LIMIT = 2000;

/**
 * Whether a failing `spec` may be related to a change: `files` its diff in
 * computeTier's shape, `repo` the tree at the head (gitRepo's shape). Any
 * doubt is related, and a related failure is never forgiven. Related when:
 *   - no diff or no tree is known;
 *   - the spec is a security test (flake-security.mjs securityReason);
 *   - it imports a security-path module other than a hub, directly (the
 *     quarantine's backstop, flake-security.mjs backstopReason): only a
 *     security reviewer may excuse such a failure;
 *   - it is in the diff, under its name or a previous one;
 *   - a changed file is at the repository root (a lockfile, package.json, a config);
 *   - a changed file is in the spec's package (`packages/<name>`, or a top-level directory);
 *   - it imports a changed module, directly or transitively, or its imports
 *     cannot all be read, or the walk passes IMPORT_WALK_LIMIT files.
 * Every spec deriveChecks derives is in the diff, beside a changed module, or
 * imports one, so every derived spec is related: this forgives nothing the
 * derivation produces today, by design of the approved rule.
 */
export function relatedSpec(spec, files, repo) {
  if (!files || !repo) return true;
  if (securityReason(spec)) return true;
  const changed = files.flatMap((f) => [f.file, f.previous].filter(Boolean));
  const pkg = packageOf(spec);
  if (changed.some((p) => p === spec || !p.includes("/") || packageOf(p) === pkg)) return true;
  const modules = new Set(changed.filter((p) => MODULE.test(p)).map(stripExt));
  try {
    const direct = resolvedImports(spec, repo);
    if (direct.some((f) => !isHub(f) && isSecurity(f))) return true;
    const seen = new Set([spec]);
    const queue = [spec];
    while (queue.length) {
      const file = queue.shift();
      for (const f of file === spec ? direct : resolvedImports(file, repo)) {
        if (modules.has(stripExt(f))) return true;
        if (seen.has(f)) continue;
        if (!repo.exists(f)) return true; // an import it cannot read: doubt
        seen.add(f);
        if (seen.size > IMPORT_WALK_LIMIT) return true;
        if (MODULE.test(f)) queue.push(f);
      }
    }
  } catch {
    return true;
  }
  return false;
}

/** A snapshot of the worktree's files, ignored ones included: what a spec run may leave behind. */
function defaultTreeState() {
  const r = spawnSync("git", ["status", "--porcelain", "--ignored", "--untracked-files=all"], {
    encoding: "utf8",
    maxBuffer: 256 << 20,
  });
  return r.status === 0 ? r.stdout : null;
}

/**
 * Runs each check, each in a fresh process; `{ check, result }` each, `pass`,
 * `fail` or FLAKY. A spec that fails is retried once, in a fresh process with
 * the same command and timeout, only when all of these hold, and records
 * FLAKY when the retry passes:
 *   - the change is not high tier (`tier`);
 *   - relatedSpec calls it unrelated to `files` in `repo` (no diff forgives nothing);
 *   - the failed attempt left the worktree as it found it (`treeState`, git
 *     status with ignored files): a spec that leaves files behind could pass
 *     the retry on its own leftovers.
 */
export function runChecks(
  checks,
  run = defaultRun,
  { files = null, repo = null, tier = null, treeState = defaultTreeState } = {},
) {
  return checks.map((check) => {
    const command = commandOf(check);
    const spec = check.startsWith("spec:") ? check.slice(5) : null;
    const mayForgive = Boolean(spec) && tier !== "high" && !relatedSpec(spec, files, repo);
    const before = mayForgive ? treeState() : null;
    if (run(...command) === 0) return { check, result: "pass" };
    if (!mayForgive || before === null || treeState() !== before) return { check, result: "fail" };
    return { check, result: run(...command) === 0 ? FLAKY : "fail" };
  });
}

/** flake.mjs beside these scripts: the checkout the gate runs from, not the worktree under review. */
const FLAKE_SCRIPT = fileURLToPath(new URL("../ci/flake.mjs", import.meta.url));

/**
 * The shell command that files a forgiven spec's `ci:flake` sighting
 * (`flake.mjs sighting`), with the three values only the reviewer has left as
 * variables.
 */
export const sightingCommand = (check, script = FLAKE_SCRIPT) =>
  `bun ${JSON.stringify(script)} sighting "$RUN_URL" --spec ${check.replace(/^spec:/, "")} --test "$TEST_NAME" --error-file "$ERROR_FILE"`;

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
    console.error("usage: review-tier.mjs <base>..<head> [--json] [--run]");
    process.exit(2);
  }
  if (args.includes("--run")) {
    const why = missingBuild();
    if (why) {
      console.error(why);
      process.exit(2);
    }
  }
  const parsed = parseRange(range);
  if (!containsBase(parsed)) {
    console.error(
      `warning: ${parsed.head} does not contain the tip of ${parsed.base}: the tier and checks read its own changes since their merge base, ` +
        `and run on a tree other than the one that lands. merge-when-green.mjs refuses it into a release branch when the commits it lacks ` +
        "touch its files or package, a lockfile or a security path, or it is high tier; rebase it onto " +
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
    const results = runChecks(r.checks, defaultRun, { files, repo: gitRepo(head), tier: r.tier });
    console.log(resultBlock({ sha: head, tier: r.tier, results }));
    const flaky = results.filter((x) => x.result === FLAKY);
    if (flaky.length) {
      console.error(
        `${flaky.map((x) => x.check).join(", ")}: failed, unrelated to this change, and passed a retry, so recorded ${FLAKY}. ` +
          "File each sighting before posting the block, with RUN_URL the Actions run that saw it, TEST_NAME the failing test " +
          "and ERROR_FILE a file holding its error excerpt:\n" +
          flaky.map((x) => `  ${sightingCommand(x.check)}`).join("\n"),
      );
    }
    process.exit(results.every((x) => PASSED.has(x.result)) ? 0 : 1);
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
