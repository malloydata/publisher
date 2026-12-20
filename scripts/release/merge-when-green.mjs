#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Merge pull requests once their required checks pass at the head they had when
// this ran, holding any that touch a CODEOWNERS path until the code owner has
// approved that same head.
//
//   node scripts/release/merge-when-green.mjs [--dry-run] [--interval <seconds>] <pr>...
//
// For each PR it:
//   1. pins the head sha now;
//   2. waits until `gh pr checks --required` passes (the newest run of each
//      check name counts, so a cancelled run a newer run superseded is ignored);
//   3. if a changed file matches a `.github/CODEOWNERS` pattern (gitignore-style
//      globs, the last match wins), requires the owner's approval AT THE PINNED
//      HEAD: an APPROVED review whose commit is the head, or a PR comment by the
//      owner that starts with "Maintainer review" and contains
//      "approved at head <first 10 characters of the head sha>". The comment
//      form exists because agents open PRs from the owner's account and GitHub
//      takes no review from a PR's author;
//   4. runs `gh pr merge <n> --squash --admin --match-head-commit <sha>`.
//
// A head that moved since pinning is refused, never merged. `--dry-run` prints
// each decision once and merges nothing. There is no other merge logic: no
// labels, no release steps.

import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const CODEOWNERS = new URL("../../.github/CODEOWNERS", import.meta.url);

// ---- CODEOWNERS ------------------------------------------------------------

/** Rules in file order: `{ pattern, owners }`. Comments and blanks are dropped. */
export function parseCodeowners(text) {
  const rules = [];
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.replace(/(^|\s)#.*$/, "").trim();
    if (!line) continue;
    const [pattern, ...owners] = line.split(/\s+/);
    rules.push({ pattern, owners, regex: patternToRegex(pattern) });
  }
  return rules;
}

/**
 * A gitignore-style pattern as a regex over a repo-relative path. A pattern
 * with no inner slash matches at any depth; a leading slash anchors it at the
 * root; a trailing slash means a directory. Whatever the pattern names, a path
 * under it matches too.
 */
export function patternToRegex(pattern) {
  let p = pattern;
  const dirOnly = p.endsWith("/");
  if (dirOnly) p = p.slice(0, -1);
  const anchored = p.startsWith("/") || p.includes("/");
  if (p.startsWith("/")) p = p.slice(1);
  let body = "";
  for (let i = 0; i < p.length; i++) {
    const c = p[i];
    if (c === "*") {
      if (p[i + 1] === "*") {
        i++;
        if (p[i + 1] === "/") {
          i++;
          body += "(?:.*/)?";
        } else {
          body += ".*";
        }
      } else {
        body += "[^/]*";
      }
    } else if (c === "?") {
      body += "[^/]";
    } else {
      body += c.replace(/[.+^${}()|[\]\\]/g, "\\$&");
    }
  }
  const prefix = anchored ? "^" : "^(?:.*/)?";
  return new RegExp(`${prefix}${body}(?:/.*)?$`);
}

/** The last rule that matches `file`, or null. A rule with no owners unowns it. */
export function ownersOf(rules, file) {
  let hit = null;
  for (const rule of rules) if (rule.regex.test(file)) hit = rule;
  return hit && hit.owners.length ? hit.owners : null;
}

/** The files that are owned, each with its owners. */
export function ownedFiles(rules, files) {
  const out = [];
  for (const file of files) {
    const owners = ownersOf(rules, file);
    if (owners) out.push({ file, owners });
  }
  return out;
}

// ---- Approval --------------------------------------------------------------

const login = (s) => String(s ?? "").replace(/^@/, "").toLowerCase();

/**
 * Whether `owners` approved `head`: an APPROVED review on that commit, or a
 * "Maintainer review" comment naming the head's first ten characters.
 * Team owners (`@org/team`) cannot be checked here and never count.
 */
export function approvedAtHead({ owners, head, reviews, comments }) {
  const people = new Set(
    owners.filter((o) => !o.includes("/")).map(login),
  );
  const short = head.slice(0, 10);
  const review = (reviews ?? []).some(
    (r) =>
      people.has(login(r.author?.login)) &&
      r.state === "APPROVED" &&
      r.commit?.oid === head,
  );
  if (review) return "review";
  const comment = (comments ?? []).some(
    (c) =>
      people.has(login(c.author?.login)) &&
      String(c.body ?? "").startsWith("Maintainer review") &&
      String(c.body).includes(`approved at head ${short}`),
  );
  return comment ? "comment" : null;
}

// ---- Checks ----------------------------------------------------------------

/**
 * The state of the required checks: "pass", "fail" or "pending". The newest run
 * of each check name decides, so a run a newer run replaced does not count. No
 * required checks yet reads as pending.
 */
export function checksVerdict(checks) {
  const newest = new Map();
  for (const c of checks) {
    const seen = newest.get(c.name);
    if (!seen || String(c.startedAt ?? "") >= String(seen.startedAt ?? "")) {
      newest.set(c.name, c);
    }
  }
  if (newest.size === 0) return { state: "pending", names: [] };
  const by = (bucket) =>
    [...newest.values()].filter((c) => c.bucket === bucket).map((c) => c.name);
  const failed = [...by("fail"), ...by("cancel")];
  if (failed.length) return { state: "fail", names: failed };
  const pending = by("pending");
  if (pending.length) return { state: "pending", names: pending };
  return { state: "pass", names: [] };
}

// ---- gh --------------------------------------------------------------------

/** Run `gh`; returns `{ status, stdout }`. `gh pr checks` exits non-zero on fail or pending but still prints. */
export function ghRun(args) {
  const r = spawnSync("gh", args, { encoding: "utf8", maxBuffer: 64 << 20 });
  return { status: r.status ?? 1, stdout: r.stdout ?? "", stderr: r.stderr ?? "" };
}

function ghJson(gh, args) {
  const r = gh(args);
  try {
    return JSON.parse(r.stdout || "null");
  } catch {
    throw new Error(`gh ${args.join(" ")}: ${r.stderr || r.stdout}`.trim());
  }
}

const view = (gh, pr, fields) =>
  ghJson(gh, ["pr", "view", String(pr), "--json", fields]);

// ---- Decision --------------------------------------------------------------

/**
 * One PR's decision at its pinned head: `{ action, why }` where action is
 * "merge", "wait" or "skip".
 */
export function decide({ gh, rules, pr, pinned }) {
  const now = view(gh, pr, "state,headRefOid");
  if (now.state !== "OPEN") return { action: "skip", why: `is ${now.state}` };
  if (now.headRefOid !== pinned) {
    return {
      action: "skip",
      why: `head moved from ${pinned.slice(0, 10)} to ${now.headRefOid.slice(0, 10)}; refused`,
    };
  }
  const checks = ghJson(gh, [
    "pr", "checks", String(pr), "--required",
    "--json", "name,bucket,state,startedAt",
  ]);
  const v = checksVerdict(checks ?? []);
  if (v.state === "fail") {
    return { action: "skip", why: `required check failed: ${v.names.join("; ")}` };
  }
  if (v.state === "pending") {
    return {
      action: "wait",
      why: v.names.length ? `required checks pending: ${v.names.join("; ")}` : "no required checks reported yet",
    };
  }
  const files = (gh(["pr", "diff", String(pr), "--name-only"]).stdout || "")
    .split("\n")
    .filter(Boolean);
  const owned = ownedFiles(rules, files);
  if (owned.length) {
    const owners = [...new Set(owned.flatMap((o) => o.owners))];
    const { reviews, comments } = view(gh, pr, "reviews,comments");
    if (!approvedAtHead({ owners, head: pinned, reviews, comments })) {
      const shown = owned.slice(0, 3).map((o) => o.file).join(", ");
      return {
        action: "skip",
        why:
          `touches code-owned paths (${shown}${owned.length > 3 ? ", ..." : ""}): needs ${owners.join(" or ")}'s ` +
          `approval at ${pinned.slice(0, 10)} (a review on that commit, or a "Maintainer review" comment ` +
          `containing "approved at head ${pinned.slice(0, 10)}"); not merged`,
      };
    }
  }
  return { action: "merge", why: "required checks pass" + (owned.length ? "; owner approved this head" : "") };
}

export function parseArgs(argv) {
  const out = { dryRun: false, interval: 120, prs: [] };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--dry-run") out.dryRun = true;
    else if (a === "--interval") out.interval = Number(argv[++i]);
    else if (/^\d+$/.test(a)) out.prs.push(Number(a));
    else throw new Error(`unknown argument: ${a}`);
  }
  if (!out.prs.length) throw new Error("usage: merge-when-green.mjs [--dry-run] [--interval <s>] <pr>...");
  return out;
}

/** Pin, wait, decide and merge. Returns `{ merged, held }` PR lists; `log` receives each line. */
export async function mergeWhenGreen({
  prs, dryRun = false, gh = ghRun, rules, log = console.log,
  sleep = (ms) => new Promise((r) => setTimeout(r, ms)), interval = 120,
}) {
  const pinned = new Map();
  for (const pr of prs) pinned.set(pr, view(gh, pr, "headRefOid").headRefOid);
  log(`pinned: ${prs.map((p) => `${p}=${pinned.get(p).slice(0, 10)}`).join(" ")}`);
  const result = { merged: [], held: [] };
  let pending = [...prs];
  while (pending.length) {
    const next = [];
    for (const pr of pending) {
      const d = decide({ gh, rules, pr, pinned: pinned.get(pr) });
      if (d.action === "wait" && !dryRun) {
        next.push(pr);
        continue;
      }
      if (d.action === "wait") {
        log(`${pr} would wait: ${d.why}`);
        result.held.push(pr);
      } else if (d.action === "skip") {
        log(`${pr} skipped: ${d.why}`);
        result.held.push(pr);
      } else if (dryRun) {
        log(`${pr} would merge at ${pinned.get(pr).slice(0, 10)}: ${d.why}`);
      } else {
        const m = gh(["pr", "merge", String(pr), "--squash", "--admin", "--match-head-commit", pinned.get(pr)]);
        if (m.status === 0) {
          log(`${pr} MERGED at ${pinned.get(pr).slice(0, 10)}`);
          result.merged.push(pr);
        } else {
          log(`${pr} merge refused: ${(m.stderr || m.stdout).trim().split("\n").pop()}`);
          result.held.push(pr);
        }
      }
    }
    pending = next;
    if (pending.length) await sleep(interval * 1000);
  }
  return result;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const args = parseArgs(process.argv.slice(2));
    const rules = parseCodeowners(readFileSync(CODEOWNERS, "utf8"));
    const r = await mergeWhenGreen({ ...args, rules });
    process.exit(r.held.length ? 1 : 0);
  } catch (e) {
    console.error(e.message);
    process.exit(2);
  }
}
