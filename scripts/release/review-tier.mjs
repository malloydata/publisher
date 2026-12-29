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
//           API surface (.github/CODEOWNERS), a guide, a skill, a cache or an
//           index beside that surface (BESIDE_ANNOTATIONS), a contract surface the patch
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
// changed module, one hop out, found by a static scan of their imports; for a
// module that many specs import, only those in its own folder, and for a change
// to the store, all of the store's specs (close-specs.mjs,
// which also says when nothing is narrowed).
// Golden specs are followed further (golden-specs.mjs). For a changed file that
// is no module, the specs that read it from disk (read-specs.mjs). The output
// names what it leaves to the full run on the branch.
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
//
// A spec file that ran no test (every one skipped, or none in the file) is
// `spec:<path>=skipped`, never `pass`. It does not hold the merge: a spec that
// needs a warehouse's credentials skips on every reviewer's machine, so holding
// would leave such a PR no way in. Both scripts name the file instead, and the
// merge refuses the word for a file in which nothing can skip (cannotSkip).

import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";
import {
  ownersOf,
  parseCodeowners,
  patternToRegex,
} from "./merge-when-green.mjs";
import { closeImporters, deletesSecurityPath, leavesUndecided, minimumSpecs, RULES_FILE as CLOSE_RULES, storeSpecs } from "./close-specs.mjs";
import { goldenSpecs } from "./golden-specs.mjs";
import { formatMarkers } from "./markers.mjs";
import { readSpecs } from "./read-specs.mjs";
import { ALL_SECURITY_PATHS as SECURITY_PATHS } from "./security-paths.mjs";

export const TIERS = ["low", "medium", "high"];

/** The contract surfaces the patch gate reads (patch-gate.mjs PATHS); "/" ends a directory. */
export const SURFACES = [
  "api-doc.yaml",
  "api-doc.v1.yaml",
  "packages/server/src/testdata/errors_mapping.golden.json",
  "packages/server/src/mcp/testdata/tools_list.golden.json",
  "packages/server/src/settings/registry/",
  "packages/server/src/deprecations/registry.ts",
];
export const MIGRATIONS = "packages/server/src/storage/migrations/";
export const WORKFLOWS = ".github/workflows/";

/**
 * Files that need no code owner's approval but keep the high tier: the guides and skills that
 * explain annotations, a cache of render-tag findings and the docs search index. They left
 * .github/CODEOWNERS on 2026-12-23, when it was narrowed to API and annotation changes, and keep
 * the depth of review they had. (The four engines that left with them are security paths.)
 * CODEOWNERS-style patterns; path-guards.spec.ts fails one that names no file.
 */
export const BESIDE_ANNOTATIONS = [
  "/packages/server/src/service/model/render_tag_findings_cache*.ts",
  "/packages/server/src/mcp/tools/docs_search/",
  "/docs/materialization.md",
  "/docs/preaggregation.md",
  "/docs/extracts.md",
  "/docs/freshness.md",
  "/docs/reports.md",
  "/docs/givens.md",
  "/docs/classification.md",
  "/docs/discovery-and-access.md",
  "/skills/malloy-reports/",
  "/skills/malloy-materialization/",
  "/skills/malloy-classify/",
  "/skills/malloy-model/",
  "/skills/malloy-modeling/",
  "/skills/malloy-document/",
];

/** Documentation, never a security path: REVIEW.md and the review briefs are the gate's own rules. */
export const isDoc = (f) =>
  !isSecurity(f) &&
  (/\.(md|mdx|txt)$/i.test(f) ||
    f.startsWith("docs/") ||
    f.startsWith("changelog/"));
export const isTest = (f) =>
  /\.(spec|test)\.[cm]?[jt]sx?$/.test(f) ||
  /(^|\/)(tests?|__tests__|testdata|test_helpers|fixtures)\//.test(f);
export const isSpec = (f) => /\.(spec|test)\.[cm]?[jt]sx?$/.test(f);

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
let beside = null;
const isBesideAnnotations = (f) =>
  (beside ??= BESIDE_ANNOTATIONS.map(patternToRegex)).some((re) => re.test(f));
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
    else if (isBesideAnnotations(p))
      raise(2, `${p}: a guide, a skill, a cache or an index beside the annotation and API surfaces`);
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
export const MODULE = /\.(?:[cm]?[jt]sx?)$/;
export const stripExt = (f) => f.replace(MODULE, "").replace(/\/index$/, "");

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
export const isPlaywright = (f) =>
  f.startsWith(PLAYWRIGHT) || /\.playwright\.spec\.[cm]?[jt]sx?$/.test(f);

/**
 * The local checks a change needs, in a stable order: ALWAYS, then
 * `spec:<path>` for each spec it touches, each changed module's own spec, and
 * each spec importing a changed module (one hop; closeImporters for a hub),
 * goldenSpecs, readSpecs, and areaSpecs.
 * `repo` reads the tree at the head: `exists(path)`, `read(path)`,
 * `grep(word, paths)` (the files whose text holds `word`, by default among the
 * specs), `files()` (every path).
 */
export const deriveChecks = (files, repo) => derive(files, repo).checks;

/**
 * deriveChecks's `checks`, with what the diff could need besides: `undecided`,
 * the specs that may read a changed file; `left`, the specs that import a changed
 * module or may read a changed page and do not run before the merge; and `minimum`,
 * the changed files that no spec imports, which got minimumSpecs. A tree without
 * close-specs.mjs leaves nothing.
 */
export function derive(files, repo) {
  const close = repo.exists(CLOSE_RULES);
  const narrow = close && !deletesSecurityPath(files);
  const pages = narrow ? files.filter(leavesUndecided) : [];
  const reads = readSpecs(files.filter((f) => !pages.includes(f)), repo);
  const pageReads = readSpecs(pages, repo);
  const specs = new Set([
    ...goldenSpecs(files, repo),
    ...reads.named,
    ...reads.undecided,
    ...pageReads.named,
    ...(close ? storeSpecs(files, repo.files()) : []),
  ]);
  const far = new Set(pageReads.undecided);
  const minimum = [];
  for (const f of files) {
    if (isSpec(f.file)) {
      if (f.status !== "removed" && !isPlaywright(f.file)) specs.add(f.file);
      continue;
    }
    const found = new Set();
    const isModule = MODULE.test(f.file) && !isDoc(f.file);
    if (isModule && f.status !== "removed") {
      const module = stripExt(f.file);
      const bare = f.file.replace(MODULE, "");
      for (const ext of [".spec.ts", ".spec.tsx", ".test.ts", ".spec.mjs"])
        if (repo.exists(bare + ext)) found.add(bare + ext);
      const word = path.posix.basename(bare);
      const importers = repo
        .grep(word === "index" ? path.posix.basename(path.posix.dirname(bare)) : word)
        .filter((spec) => isSpec(spec) && !isPlaywright(spec) && imports(spec, repo.read(spec), module));
      for (const spec of importers) far.add(spec);
      for (const spec of narrow ? closeImporters(f, importers) : importers) found.add(spec);
    }
    if (close) {
      const more = minimumSpecs(f, !isModule || found.size > 0, repo.files());
      if (isModule && !found.size) minimum.push(f.file);
      for (const spec of more) found.add(spec);
    }
    for (const spec of found) specs.add(spec);
  }
  const undecided = [...new Set([...reads.undecided, ...pageReads.undecided])].sort();
  const named = new Set([...reads.named, ...pageReads.named]);
  return {
    checks: [...ALWAYS, ...[...specs].sort().map((x) => `spec:${x}`)],
    undecided: undecided.filter((f) => !named.has(f)),
    left: [...far].filter((f) => !specs.has(f)).sort(),
    minimum,
  };
}

/** `git grep` with the output the user's own settings (grep.lineNumber, color.grep) would change. */
const GREP = ["grep", "--no-line-number", "--no-column", "--no-color", "--full-name"];

/** Whether git grep found nothing: exit code 1, as execFileSync's `status` or a `git` here words it. Any other is a failure. */
const noMatch = (e) => e.status === 1 || /^git(?: grep:)? exited 1$/.test(e.message);

/** The tree at `rev`, through git: the shape deriveChecks reads. */
export function gitRepo(rev, git = defaultGit) {
  const loaded = new Map();
  return {
    exists: (f) => {
      try {
        git(["cat-file", "-e", `${rev}:${f}`]);
        return true;
      } catch {
        return false;
      }
    },
    read: (f) => loaded.get(f) ?? git(["show", `${rev}:${f}`]),
    /** Reads many text files at once, for later `read`s: one process, not one each. */
    load: (paths) => {
      const files = paths.filter((f) => !loaded.has(f));
      if (!files.length) return;
      const at = `${rev}:`;
      const asked = new Set(files);
      for (const row of git(["--literal-pathspecs", ...GREP, "--null", "-a", "-e", "", rev, "--", ...files]).split("\n")) {
        const [name, line] = row.split("\0");
        const f = name.slice(at.length);
        if (line === undefined || !name.startsWith(at) || !asked.has(f)) continue;
        loaded.set(f, `${loaded.get(f) ?? ""}${line}\n`);
      }
    },
    files: () =>
      git(["ls-tree", "-r", "-z", "--name-only", rev])
        .split("\0")
        .filter(Boolean),
    grep: (word, paths = ["*.spec.*", "*.test.*"]) => {
      try {
        return git([
          ...GREP,
          "-l",
          "-F",
          "-e",
          word,
          rev,
          "--",
          ...paths,
        ])
          .split(/\r?\n/)
          .filter(Boolean)
          .map((l) => l.slice(rev.length + 1));
      } catch (e) {
        if (noMatch(e)) return [];
        throw e;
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
 * Why --run cannot check this tree, or null: the SDK's build
 * (packages/sdk/dist), which the app and the server's specs import as
 * `@malloy-publisher/sdk`, is missing, and typecheck would fail with TS2307; or
 * the server's (packages/server/dist), which the scaffold e2e spec starts.
 */
export function missingBuild(exists = existsSync) {
  if (exists(path.join("packages", "sdk", "dist", "index.d.ts"))) {
    if (exists(path.join("packages", "server", "dist", "server.mjs"))) return null;
    return (
      "review-tier --run: the server is not built here (packages/server/dist/server.mjs is missing), so a spec that starts it " +
      "would fail. Run scripts/dev/worktree-bootstrap.sh --build in this worktree, then run again."
    );
  }
  return (
    "review-tier --run: @malloy-publisher/sdk is not built here (packages/sdk/dist/index.d.ts is missing), " +
    "so typecheck would fail with TS2307. Run scripts/dev/worktree-bootstrap.sh --build in this worktree, then run again."
  );
}

/** Whether a check is a spec file that ran no test: shown, not a failure. */
export const ranNoTest = (check, result) =>
  result === "skipped" && check.startsWith("spec:");

const MAY_SKIP =
  /\b(?:describe|it|test)(?:\.[a-z]+)*\.(?:skip|skipIf|todo|todoIf|if)\b|\bx(?:describe|it|test)\s*\(/;
/** A test database's or warehouse's variable: without it, a spec may register no test and hold no skip. */
const TEST_VARIABLE = /\bprocess\.env\.[A-Z0-9]+_TEST_/;
const HOLDS_TEST = /\b(?:it|test)\s*[.(]/;

/**
 * The specs among a marker's `results` that say they ran no test and cannot
 * have: at the commit `repo` reads, the file holds a test, and nothing outside
 * its comments skips one or reads a TEST_VARIABLE. Only its own text is read, since no helper in the
 * tree skips for a spec; one that starts to is refused until the spec says so.
 * A file that can skip is taken at the marker's word, as a pass is.
 */
export function cannotSkip(results, repo) {
  return Object.keys(results ?? {})
    .filter((c) => ranNoTest(c, results[c]))
    .map((c) => c.slice("spec:".length))
    .filter((f) => {
      if (!repo.exists(f)) return true;
      // A comment starts a line or follows a space, unlike "data/*.csv" and "https://x" in a string.
      const text = repo
        .read(f)
        .replace(/(^|\s)\/\*[\s\S]*?\*\//g, "$1")
        .replace(/(^|\s)\/\/.*$/gm, "$1");
      return HOLDS_TEST.test(text) && !MAY_SKIP.test(text) && !TEST_VARIABLE.test(text);
    });
}

/** The line a run prints above its marker, for the comment: the specs that ran no test, or null. */
export function noTestLine(results) {
  const specs = results.filter((r) => ranNoTest(r.check, r.result));
  return specs.length
    ? `Ran no test: ${specs.map((r) => `\`${r.check.slice("spec:".length)}\``).join(", ")}`
    : null;
}

/** Whether a check's result lets the change merge. */
export const acceptable = (check, result) =>
  result === "pass" || ranNoTest(check, result);

/** Between the parts of a marker too long for one comment. */
export const NEXT_PART = "\n\nthe next part, in a comment of its own, after the one above:\n\n";

/** The result block: the marker for the review's summary, in parts when one comment cannot hold it. */
export function resultBlock({ sha, tier, results }) {
  const pass = results.every((r) => acceptable(r.check, r.result));
  return formatMarkers({
    kind: "review",
    verdict: pass ? "pass" : "fail",
    sha,
    tier,
    checks: results.map((r) => `${r.check}=${r.result}`),
  }).join(NEXT_PART);
}

/**
 * Runs each check; `{ check, result }` each, `pass`, `fail`, or `skipped` for a
 * spec file that ran no test. `run` returns the exit status.
 */
export function runChecks(checks, run = defaultRun) {
  return checks.map((check) => ({
    check,
    result: check.startsWith("spec:")
      ? specResult(check, run)
      : run(...commandOf(check)) === 0
        ? "pass"
        : "fail",
  }));
}

/**
 * One spec's result. `bun test` exits 0 when every test was skipped and when
 * the file has none, so the count comes from its JUnit report. bun 1.4 writes
 * no report when it ran no test; one that cannot be read is a failure.
 */
function specResult(check, run) {
  const [cwd, cmd, args, env] = commandOf(check);
  const dir = mkdtempSync(path.join(tmpdir(), "review-tier-"));
  const report = path.join(dir, "junit.xml");
  try {
    const status = run(
      cwd,
      cmd,
      [...args, "--reporter=junit", `--reporter-outfile=${report}`],
      env,
    );
    if (status !== 0) return "fail";
    if (!existsSync(report)) return "skipped";
    const total = readFileSync(report, "utf8").match(/<testsuites\b[^>]*>/)?.[0];
    const tests = total?.match(/\btests="(\d+)"/)?.[1];
    const skipped = total?.match(/\bskipped="(\d+)"/)?.[1];
    if (!tests || !skipped) return "fail";
    return Number(tests) > Number(skipped) ? "pass" : "skipped";
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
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

/**
 * CodeRabbit skips a pull request with more changed files than this ("Review
 * skipped: 1795 files exceed the limit of 100", #2839). The limit is
 * CodeRabbit's, not set in .coderabbit.yaml.
 */
export const CODERABBIT_FILE_LIMIT = 100;

/** A warning when `count` changed files are over CodeRabbit's limit, else null. Never a block. */
export function sizeWarning(count, limit = CODERABBIT_FILE_LIMIT) {
  if (count <= limit) return null;
  return (
    `warning: ${count} changed files, over CodeRabbit's limit of ${limit}: it will skip the review. ` +
    "Split the change by domain (docs/design/server-structure.md, \"Changing the structure\")."
  );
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
        "touch a file it touches (except a docs/**/*.md page neither side renames, when GitHub reports the PR MERGEABLE), " +
        "a lockfile or a security path, or cannot all be read; rebase it onto " +
        `${parsed.base} and run again if so.`,
    );
  }
  const files = filesFromGit(range);
  const tooBig = sizeWarning(files.length);
  if (tooBig) console.error(tooBig);
  const head = defaultGit(["rev-parse", parsed.head]).trim();
  const r = {
    ...computeTier(files),
    ...derive(files, gitRepo(head)),
  };
  // On stderr, apart from --run's result block.
  const included = r.undecided.filter((f) => r.checks.includes(`spec:${f}`));
  if (included.length) {
    console.error(`undecided, so included: these may read a changed file, by a path built when they run: ${included.join(", ")}`);
  }
  if (r.minimum.length) {
    console.error(`no spec imports these, so the ones in their folder run, or the ones that start the server; read them with care: ${r.minimum.join(", ")}`);
  }
  if (r.left.length) {
    console.error(`left to the full run on the branch: ${r.left.length} specs that import a changed module many specs import, or may read a changed page: ${r.left.join(", ")}`);
  }
  if (r.checks.length === ALWAYS.length) {
    console.error("no spec is close to this change: only drift, typecheck and lint run before the merge");
  }
  if (args.includes("--run")) {
    const results = runChecks(r.checks);
    if (noTestLine(results)) console.log(`${noTestLine(results)}\n`);
    console.log(resultBlock({ sha: head, tier: r.tier, results }));
    process.exit(results.every((x) => acceptable(x.check, x.result)) ? 0 : 1);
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
