// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Records CI flakes and quarantines a flaky test on its second sighting.
// .github/workflows/CONTEXT.md (Flake quarantine) has the rule; the
// patch-triage skill fixes every open `ci:flake` issue first, so quarantine is
// the backstop, not the plan.
//
//   bun scripts/ci/flake.mjs sighting <run-url> --spec <path> --test <name> --error-file <file>
//     Opens (or finds) the open `ci:flake: <spec> — <test>` issue and adds the
//     sighting as a comment. On the second sighting within 7 days it labels
//     the issue `bug` and opens a PR adding the quarantine entry (owner
//     `patch-agent`, expiring 7 days out), unless the spec is on a security
//     path: then it comments that the test stays blocking and is fixed first.
//   bun scripts/ci/flake.mjs release <issue> [--pr <number>]
//     Removes the issue's entry from the checked-in quarantine list, in the
//     fix PR's own commit, so the test blocks again as the fix merges.
//
// GitHub calls go through scripts/release/github.mjs with GH_TOKEN (or
// GITHUB_TOKEN); run locally, the token falls back to `gh auth token`.

import { spawnSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import { parseArgs } from "node:util";
import { repo, request, upsertComment } from "../release/github.mjs";
import {
  MAX_QUARANTINE_DAYS,
  QUARANTINE_FILE,
  securityPathOf,
  utcDate,
} from "./quarantine.mjs";

export const LABEL = "ci:flake";
export const WINDOW_DAYS = 7;
export const OWNER = "patch-agent";
/** The quarantine list, from the repository root. */
export const QUARANTINE_REPO_PATH = "packages/server/tests/quarantine.json";
const SIGHTING = /^<!-- ci:flake sighting run=(\S+) at=(\S+) -->/;
const MAX_ERROR_CHARS = 4000;

/**
 * The spec's path from the repository root, and from packages/server when it
 * is a server spec (the only ones the quarantine covers), else null. Accepts
 * either form.
 */
export function normalizeSpec(spec) {
  const path = spec.trim().replace(/^\.\//, "");
  if (!path || path.includes("..") || /\s/.test(path)) {
    throw new Error(`--spec "${spec}": a spec file path, with no spaces`);
  }
  if (path.startsWith("packages/server/")) {
    return {
      repoPath: path,
      serverPath: path.slice("packages/server/".length),
    };
  }
  if (/^(src|tests)\//.test(path)) {
    return { repoPath: `packages/server/${path}`, serverPath: path };
  }
  return { repoPath: path, serverPath: null };
}

export function issueTitle(repoPath, test) {
  return `${LABEL}: ${repoPath} — ${test}`;
}

/** Text in a fence no line of it can close. */
function fenced(text) {
  const longest = Math.max(
    2,
    ...[...text.matchAll(/`+/g)].map((m) => m[0].length),
  );
  const fence = "`".repeat(longest + 1);
  return `${fence}text\n${text}\n${fence}`;
}

export function sightingComment({ runUrl, at, error }) {
  const excerpt =
    error.length > MAX_ERROR_CHARS
      ? `${error.slice(0, MAX_ERROR_CHARS)}\n… (${error.length - MAX_ERROR_CHARS} more characters)`
      : error;
  return [
    `<!-- ci:flake sighting run=${runUrl} at=${at} -->`,
    `**Sighting** at ${at}: ${runUrl}`,
    "",
    fenced(excerpt.trimEnd() || "(no error text)"),
  ].join("\n");
}

/** The sightings recorded in an issue's comments, one per run. */
export function parseSightings(comments) {
  const byRun = new Map();
  for (const c of comments) {
    const m = SIGHTING.exec(c.body ?? "");
    if (m && !byRun.has(m[1])) byRun.set(m[1], { runUrl: m[1], at: m[2] });
  }
  return [...byRun.values()];
}

/** The sightings within the last WINDOW_DAYS days. */
export function recentSightings(sightings, now = new Date()) {
  const since = now.getTime() - WINDOW_DAYS * 24 * 60 * 60 * 1000;
  return sightings.filter((s) => Date.parse(s.at) >= since);
}

function validateSighting({ runUrl, test }) {
  if (!/^https:\/\/github\.com\/\S+$/.test(runUrl ?? "")) {
    throw new Error(`run URL "${runUrl}": a https://github.com/… link`);
  }
  if (!test || !test.trim() || /[\r\n]/.test(test) || test.length > 200) {
    throw new Error("--test: the failing test's name, one line");
  }
}

/** The PR's commit identity, for its DCO sign-off: git's user, if set. */
export function gitIdentity() {
  const read = (key) =>
    spawnSync("git", ["config", key], { encoding: "utf8" }).stdout?.trim();
  const name = read("user.name");
  const email = read("user.email");
  return name && email ? { name, email } : null;
}

/**
 * Record one sighting, and quarantine on the second within WINDOW_DAYS.
 * Returns what it did: { issue, created, sightings, action, pr? }, where
 * action is `recorded`, `security-blocking`, `not-quarantinable`,
 * `already-quarantined`, `quarantine-pr-open` or `quarantine-pr-opened`.
 */
export async function sighting({
  runUrl,
  spec,
  test,
  error = "",
  now = new Date(),
  identity = null,
}) {
  validateSighting({ runUrl, test });
  const R = repo();
  const { repoPath, serverPath } = normalizeSpec(spec);
  const title = issueTitle(repoPath, test);
  const at = now.toISOString();

  const open = await request(
    "GET",
    `/repos/${R}/issues?labels=${encodeURIComponent(LABEL)}&state=open&per_page=100`,
  );
  let issue = open.find((i) => i.title === title && !i.pull_request);
  const created = !issue;
  if (!issue) {
    issue = await request("POST", `/repos/${R}/issues`, {
      title,
      labels: [LABEL],
      body: [
        `A CI failure believed flaky: \`${test}\` in \`${repoPath}\`.`,
        "",
        `Each sighting is a comment below. A second sighting within ${WINDOW_DAYS} days labels this \`bug\` and quarantines the spec for at most ${MAX_QUARANTINE_DAYS} days, owned by \`${OWNER}\`, unless it is on a security path. The daily triage agent picks up every open \`${LABEL}\` issue first and hands it to the patch agent ([patch-triage](https://github.com/${R}/blob/main/.claude/skills/patch-triage/SKILL.md)); the fix PR runs \`bun scripts/ci/flake.mjs release <this issue>\` to take it out of quarantine.`,
        "",
        "Recorded by `scripts/ci/flake.mjs`.",
      ].join("\n"),
    });
  }
  const n = issue.number;

  const comments = await request(
    "GET",
    `/repos/${R}/issues/${n}/comments?per_page=100`,
  );
  const prior = parseSightings(comments);
  if (!prior.some((s) => s.runUrl === runUrl)) {
    await request("POST", `/repos/${R}/issues/${n}/comments`, {
      body: sightingComment({ runUrl, at, error }),
    });
    prior.push({ runUrl, at });
  }
  const recent = recentSightings(prior, now);
  const result = { issue: n, created, sightings: recent.length };
  if (recent.length < 2) return { ...result, action: "recorded" };

  const labels = (issue.labels ?? []).map((l) =>
    typeof l === "string" ? l : l.name,
  );
  if (!labels.includes("bug")) {
    await request("POST", `/repos/${R}/issues/${n}/labels`, {
      labels: ["bug"],
    });
  }

  const security = securityPathOf(repoPath);
  if (security) {
    await upsertComment(
      n,
      "<!-- ci:flake security-path -->",
      `Seen ${recent.length} times in ${WINDOW_DAYS} days, but \`${repoPath}\` is on the security path \`${security}\`, so it is **not quarantined**: the test stays blocking and must be fixed first.`,
    );
    return { ...result, action: "security-blocking" };
  }
  if (!serverPath) {
    await upsertComment(
      n,
      "<!-- ci:flake not-quarantinable -->",
      `Seen ${recent.length} times in ${WINDOW_DAYS} days. The quarantine covers the server suites only, so \`${repoPath}\` stays blocking and is fixed first.`,
    );
    return { ...result, action: "not-quarantinable" };
  }
  return {
    ...result,
    ...(await openQuarantinePr({
      issue: n,
      repoPath,
      serverPath,
      test,
      now,
      identity,
    })),
  };
}

async function openQuarantinePr({
  issue,
  repoPath,
  serverPath,
  test,
  now,
  identity,
}) {
  const R = repo();
  const owner = R.split("/")[0];
  const branch = `ci/flake-quarantine-${issue}`;

  const pulls = await request(
    "GET",
    `/repos/${R}/pulls?state=open&head=${encodeURIComponent(`${owner}:${branch}`)}`,
  );
  if (pulls.length > 0) {
    return { action: "quarantine-pr-open", pr: pulls[0].number };
  }

  const file = await request(
    "GET",
    `/repos/${R}/contents/${QUARANTINE_REPO_PATH}?ref=main`,
  );
  const doc = JSON.parse(Buffer.from(file.content, "base64").toString("utf8"));
  if (doc.files.some((f) => f.issue === issue || f.path === serverPath)) {
    return { action: "already-quarantined" };
  }
  // A spec that is not on main cannot be listed: this throws on a 404.
  await request("GET", `/repos/${R}/contents/${repoPath}?ref=main`);

  const quarantinedAt = utcDate(now);
  const expiresAt = utcDate(now, MAX_QUARANTINE_DAYS);
  doc.files.push({
    path: serverPath,
    test,
    issue,
    owner: OWNER,
    quarantinedAt,
    expiresAt,
  });

  const main = await request("GET", `/repos/${R}/git/ref/heads/main`);
  try {
    await request("POST", `/repos/${R}/git/refs`, {
      ref: `refs/heads/${branch}`,
      sha: main.object.sha,
    });
  } catch {
    // A branch left from an earlier, closed PR: start it again from main.
    await request("PATCH", `/repos/${R}/git/refs/heads/${branch}`, {
      sha: main.object.sha,
      force: true,
    });
  }
  const subject = `ci: quarantine ${serverPath} until ${expiresAt} (#${issue})`;
  const signoff = identity
    ? `\n\nSigned-off-by: ${identity.name} <${identity.email}>`
    : "";
  await request("PUT", `/repos/${R}/contents/${QUARANTINE_REPO_PATH}`, {
    message: `${subject}${signoff}`,
    content: Buffer.from(`${JSON.stringify(doc, null, 3)}\n`).toString(
      "base64",
    ),
    sha: file.sha,
    branch,
    ...(identity ? { author: identity, committer: identity } : {}),
  });
  const pr = await request("POST", `/repos/${R}/pulls`, {
    title: `ci: quarantine the flaky ${serverPath} until ${expiresAt}`,
    head: branch,
    base: "main",
    body: [
      `Refs #${issue}: \`${test}\` flaked twice within ${WINDOW_DAYS} days.`,
      "",
      `Adds \`${serverPath}\` to \`${QUARANTINE_REPO_PATH}\`, owned by \`${OWNER}\` and expiring on ${expiresAt}. Until then it runs in \`Linux: quarantined tests (not required)\` and no longer fails required CI. On ${expiresAt} it blocks again and the drift tier fails naming #${issue}, unless the fix has merged and removed the entry (\`bun scripts/ci/flake.mjs release ${issue}\`).`,
      "",
      "Opened by `scripts/ci/flake.mjs sighting`.",
    ].join("\n"),
  });
  await upsertComment(
    issue,
    "<!-- ci:flake quarantine -->",
    `Second sighting in ${WINDOW_DAYS} days: #${pr.number} quarantines \`${serverPath}\` until ${expiresAt}, owned by \`${OWNER}\`. The daily triage agent fixes it first; quarantine is the backstop.`,
  );
  return { action: "quarantine-pr-opened", pr: pr.number };
}

/**
 * Remove an issue's entry from the local quarantine list, for the fix PR to
 * commit. Returns the removed entries; throws when there are none.
 */
export function releaseEntry(issue, path = QUARANTINE_FILE) {
  const doc = JSON.parse(readFileSync(path, "utf8"));
  const removed = doc.files.filter((f) => f.issue === issue);
  if (removed.length === 0) {
    throw new Error(`no quarantine entry names #${issue} in ${path}`);
  }
  doc.files = doc.files.filter((f) => f.issue !== issue);
  writeFileSync(path, `${JSON.stringify(doc, null, 3)}\n`);
  return removed;
}

async function release(issue, pr) {
  const removed = releaseEntry(issue);
  for (const f of removed) {
    console.log(`removed ${f.path} (#${issue}) from the quarantine list`);
  }
  if (pr) {
    await upsertComment(
      issue,
      "<!-- ci:flake release -->",
      `#${pr} fixes the flake and takes \`${removed.map((f) => f.path).join("`, `")}\` out of quarantine; it blocks again once that merges.`,
    );
  }
}

function ensureToken() {
  if (process.env.GH_TOKEN || process.env.GITHUB_TOKEN) return;
  const out = spawnSync("gh", ["auth", "token"], { encoding: "utf8" });
  if (out.status === 0 && out.stdout.trim()) {
    process.env.GH_TOKEN = out.stdout.trim();
    return;
  }
  throw new Error("set GH_TOKEN, or log in with `gh auth login`");
}

const USAGE =
  "usage: flake.mjs sighting <run-url> --spec <path> --test <name> --error-file <file>\n" +
  "       flake.mjs release <issue> [--pr <number>]";

if (import.meta.main) {
  try {
    const { values, positionals } = parseArgs({
      allowPositionals: true,
      options: {
        spec: { type: "string" },
        test: { type: "string" },
        "error-file": { type: "string" },
        pr: { type: "string" },
      },
    });
    const [command, arg] = positionals;
    if (command === "sighting" && arg && values.spec && values.test) {
      ensureToken();
      const result = await sighting({
        runUrl: arg,
        spec: values.spec,
        test: values.test,
        error: values["error-file"]
          ? readFileSync(values["error-file"], "utf8")
          : "",
        identity: gitIdentity(),
      });
      console.log(JSON.stringify(result));
    } else if (command === "release" && /^\d+$/.test(arg ?? "")) {
      if (values.pr) ensureToken();
      await release(Number(arg), values.pr ? Number(values.pr) : null);
    } else {
      throw new Error(USAGE);
    }
  } catch (err) {
    console.error(`flake: ${err.message}`);
    process.exit(1);
  }
}
