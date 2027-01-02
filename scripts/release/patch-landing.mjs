#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Whether a patch keeps to a patch's two limits: it passes the patch gate
// against the release before it, and it has at most five user-visible fixes
// (docs/release-process.md, "Limits").
//
//   node scripts/release/patch-landing.mjs <version> [<head>]
//
// <head> defaults to origin/release/<version>. Run it before the maintainer is
// asked to approve the patch; merge-when-green.mjs runs the same check and
// refuses the landing. It fetches the head and the line's tags, and reads the
// patch's ledger from its `release-state/<version without dots>` branch: the
// ledger's `namedExceptions` are the additions the gate allows, and its `fix-`
// steps are the fixes. What goes past a limit is let through only when a waiver
// in the ledger (ledger.mjs, PATCH_LIMITS) names it and quotes the maintainer's
// yes. A missing or unreadable ledger is a problem, never a pass, and so is one
// that `ledger.mjs validate` refuses, that lists no fix, or that has a pattern
// for a named exception. Each `fix` pull request on the branch and not on `main`
// must be the `outputs.pr` of a `fix-` step; a fix with another title, such as
// `perf`, `chore` or `hotfix`, is not caught. Whether a fix is user-visible, and
// the fixes that reached `main` another way, are what the ledger declares.
//
// Exit status: 0 it keeps to both, 1 it does not (each problem is printed), 2 a
// usage error.

import { execFileSync } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  FIX_LIMIT,
  fixSlots,
  isPatch,
  PATCH_LIMITS,
  validate,
} from "./ledger.mjs";
import { compare, parseAllow, snapshotsAt } from "./patch-gate.mjs";
import {
  ghRun,
  isGitTransient,
  isTransient,
  TransientError,
} from "./required-checks.mjs";
import { parseTitle, prNumberOf } from "./titles.mjs";

const ROOT = path.join(
  path.dirname(fileURLToPath(import.meta.url)),
  "..",
  "..",
);

/** The ids of what fails in a patch-gate report, as an allow file writes them. */
const failingIds = (report) =>
  report.surfaces.flatMap((s) =>
    [...s.added.filter((i) => !i.allowedBy), ...s.removed, ...s.changed].map(
      (i) => `${s.name}:${i.id}`,
    ),
  );

/** Whether a commit's title says it is a fix; the Release check only warns about a title it cannot read. */
function isFix(subject) {
  const title = parseTitle(subject);
  return title ? title.type === "fix" : /^\s*fix/i.test(subject);
}

/** The `fix` commits among `subjects` whose pull request no `fix-` step of the ledger names. */
function unnamedFixes(ledger, subjects) {
  const named = new Set(
    ledger.steps
      .filter((s) => s.id.startsWith("fix-"))
      .map((s) => `#${s.outputs.pr}`),
  );
  return subjects
    .filter(isFix)
    .map((s) => (prNumberOf(s) ? `#${prNumberOf(s)}` : `"${s}"`))
    .filter((pr) => !named.has(pr));
}

/**
 * Why a patch with this ledger and this patch-gate report may not land; none
 * when it may. `subjects` are the commits its branch has and `main` has not.
 */
export function patchProblems({
  version,
  prev,
  ledger,
  report,
  subjects = [],
}) {
  if (ledger?.release !== version)
    return [
      `the ledger is for ${ledger?.release ?? "no release"}, not ${version}`,
    ];
  const malformed = validate(ledger).problems;
  if (malformed.length)
    return [`the ledger does not hold: ${malformed.join("; ")}`];
  const patterns = (ledger.namedExceptions ?? [])
    .flatMap((x) => x.adds)
    .filter((id) => id.includes("*"));
  if (patterns.length)
    return [
      `a named exception names its items, and "${patterns.join('", "')}" is a pattern`,
    ];
  const beyond = (rule, items) => {
    const named = new Set(
      (ledger.waivers ?? [])
        .filter((w) => w.rule === rule)
        .flatMap((w) => w.items),
    );
    return items.filter((i) => !named.has(i));
  };
  const ask = (rule) =>
    `take it out, or record the maintainer's yes as a "${rule}" waiver in the ledger, with its items and the quote`;
  const problems = [];
  if (!ledger.steps.some((s) => s.id.startsWith("fix-")))
    problems.push(
      "the ledger has no `fix-` step, so the patch's fixes cannot be counted",
    );
  const unnamed = unnamedFixes(ledger, subjects);
  if (unnamed.length)
    problems.push(
      `fixes on the branch that no \`fix-\` step names in outputs.pr: ${unnamed.join(", ")}`,
    );
  const failing = beyond(PATCH_LIMITS.gate, failingIds(report));
  if (failing.length) {
    problems.push(
      `the patch gate fails against ${prev}: ${failing.slice(0, 5).join("; ")}${failing.length > 5 ? `; and ${failing.length - 5} more` : ""} ` +
        `(${ask(PATCH_LIMITS.gate)})`,
    );
  }
  const fixes = fixSlots(ledger).map((s) => s.id);
  if (beyond(PATCH_LIMITS.fixes, fixes).length > FIX_LIMIT) {
    problems.push(
      `${fixes.length} user-visible fixes, over the limit of ${FIX_LIMIT}: ${fixes.join(", ")} (${ask(PATCH_LIMITS.fixes)})`,
    );
  }
  return problems;
}

/** The newest release tag of the patch's line below it. */
export function previousTag(version, tags) {
  const [, , z] = version.split(".").map(Number);
  const line = `v${version.split(".").slice(0, 2).join(".")}.`;
  const below = tags
    .filter((t) => t.startsWith(line) && /^\d+$/.test(t.slice(line.length)))
    .map((t) => Number(t.slice(line.length)))
    .filter((n) => n < z);
  if (!below.length)
    throw new Error(`no release tag of ${line}x before ${version}`);
  return `${line}${Math.max(...below)}`;
}

/** patchProblems of `version` at `head`, read from GitHub and git. What cannot be read is a problem; an outage throws. */
export function checkPatch({ version, head, gh = ghRun, cwd = ROOT }) {
  const git = (args) =>
    execFileSync("git", args, {
      cwd,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    });
  const branch = `release-state/${version.replaceAll(".", "")}`;
  const r = gh([
    "api",
    "-H",
    "Accept: application/vnd.github.raw",
    `repos/{owner}/{repo}/contents/ledger.json?ref=${branch}`,
  ]);
  if (isTransient(r))
    throw new TransientError(
      `the ledger on ${branch}: ${r.stderr.trim().split("\n").pop()}`,
    );
  if (r.status !== 0)
    return [
      `no ledger to read on ${branch}, which holds the patch's fixes and exceptions`,
    ];
  try {
    const ledger = JSON.parse(r.stdout);
    const line = `refs/tags/v${version.split(".").slice(0, 2).join(".")}.*`;
    const main = "refs/remotes/origin/main";
    git(["fetch", "-q", "origin", `+refs/heads/main:${main}`]);
    git(["fetch", "-q", "origin", head, `${line}:${line}`]);
    const prev = previousTag(version, git(["tag", "-l"]).split("\n"));
    const { before, after } = snapshotsAt({ prev, head, cwd });
    const report = compare(
      before,
      after,
      parseAllow(
        JSON.stringify({ namedExceptions: ledger.namedExceptions ?? [] }),
        "ledger.json",
      ),
    );
    const subjects = git([
      "log",
      "--first-parent",
      "--format=%s",
      head,
      `^${main}`,
    ])
      .split("\n")
      .filter(Boolean);
    return patchProblems({ version, prev, ledger, report, subjects });
  } catch (e) {
    if (isGitTransient(e))
      throw new TransientError(
        `git fetch: ${e.stderr.trim().split("\n").pop()}`,
      );
    return [`the patch's limits could not be checked (${e.message.trim()})`];
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [version, ref, ...more] = process.argv.slice(2);
  if (!isPatch(version) || more.length) {
    console.error(
      "usage: node scripts/release/patch-landing.mjs <x.y.z> [<head>]",
    );
    process.exit(2);
  }
  const git = (args) =>
    execFileSync("git", args, { cwd: ROOT, encoding: "utf8" }).trim();
  let problems;
  try {
    if (!ref)
      git([
        "fetch",
        "-q",
        "origin",
        `+refs/heads/release/${version}:refs/remotes/origin/release/${version}`,
      ]);
    problems = checkPatch({
      version,
      head: git([
        "rev-parse",
        "--verify",
        `${ref ?? `origin/release/${version}`}^{commit}`,
      ]),
    });
  } catch (e) {
    problems = [e.message];
  }
  for (const p of problems) console.log(`not ready: ${p}`);
  if (!problems.length)
    console.log(
      `${version} keeps to a patch's limits: the patch gate and the ${FIX_LIMIT} fixes`,
    );
  process.exitCode = problems.length ? 1 : 0;
}
