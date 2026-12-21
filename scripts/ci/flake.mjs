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
//     the issue `bug` and opens a PR quarantining the spec file (owner
//     `patch-agent`, expiring 7 days out), or adding the issue to the file's
//     entry when it is already listed, unless the spec is a security test
//     (flake-security.mjs): then it comments that the test stays blocking and
//     is fixed first. Only sightings posted by SIGHTERS count. The issue
//     carries `agent-ok` from creation when the first sighting's run, read
//     from GitHub, is a push or a dispatch on `main` or a release branch of
//     this repository, or a scheduled run on `main`, and its named job (or one of its
//     attempts) failed (runAdmitsAgent); a later sighting never adds it.
//   bun scripts/ci/flake.mjs release <issue> [--pr <number>]
//     Takes the issue off its file's entry in the checked-in quarantine list,
//     in the fix PR's own commit. The entry goes, and the file blocks again,
//     only when every other issue on it has closed.
//
// GitHub calls go through scripts/release/github.mjs with GH_TOKEN (or
// GITHUB_TOKEN); run locally, the token falls back to `gh auth token`. Every
// list call pages through all results.

import { spawnSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { repo, request } from "../release/github.mjs";
import { SECURITY_REVIEW_LINE } from "../release/markers.mjs";
import { backstopReason, securityReason } from "./flake-security.mjs";
import { AGENT_OK, admitsAgent } from "./red-run-issue.mjs";
import {
  existsExactly,
  MAX_QUARANTINE_DAYS,
  normalisedProblem,
  pathProblem,
  QUARANTINE_FILE,
  utcDate,
} from "./quarantine.mjs";

export const REPO_ROOT = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "..",
);
export const LABEL = "ci:flake";
export const WINDOW_DAYS = 7;
export const OWNER = "patch-agent";
/** The quarantine list, from the repository root. */
export const QUARANTINE_REPO_PATH = "packages/server/tests/quarantine.json";
// TODO(#2933): read the agent accounts from identities.mjs once #2933 lands
// it. Until then: the repository's maintainer and the workflow bot.
/** The accounts whose sighting comments count. */
export const SIGHTERS = ["kylenesbit", "github-actions[bot]"];
/** The line a security reviewer comments to approve a backstop quarantine (markers.mjs). */
export { SECURITY_REVIEW_LINE };
// TODO(#2933): read the security reviewer accounts from identities.mjs.
/** The accounts whose `Security-review: approved` counts. */
export const SECURITY_REVIEWERS = ["kylenesbit"];
const RUN_URL =
  /^https:\/\/github\.com\/malloydata\/publisher\/actions\/runs\/\d+(\/job\/\d+)?$/;
const SIGHTING = /^<!-- ci:flake sighting run=(\S+) at=(\S+) -->/;
const MAX_ERROR_CHARS = 4000;

/** Every item of a GitHub list endpoint, page by page. */
export async function paginate(path) {
  const all = [];
  const sep = path.includes("?") ? "&" : "?";
  for (let page = 1; ; page++) {
    const items = await request(
      "GET",
      `${path}${sep}per_page=100&page=${page}`,
    );
    all.push(...items);
    if (items.length < 100) return all;
  }
}

/** Create or replace the comment carrying `marker`, looking through every page. */
async function upsertComment(number, marker, body) {
  const R = repo();
  const text = `${marker}\n${body}`;
  const comments = await paginate(`/repos/${R}/issues/${number}/comments`);
  const existing = comments.find((c) => c.body?.startsWith(marker));
  if (existing) {
    await request("PATCH", `/repos/${R}/issues/comments/${existing.id}`, {
      body: text,
    });
  } else {
    await request("POST", `/repos/${R}/issues/${number}/comments`, {
      body: text,
    });
  }
}

/** `@` with a word joiner (U+2060) after it, so no text here mentions anyone. */
export function noMentions(text) {
  return text.replace(/@/g, "@\u2060");
}

/** Text as a markdown code span no backtick in it can close, mentions neutralised. */
export function codeSpan(text) {
  const safe = noMentions(text);
  const longest = Math.max(
    0,
    ...[...safe.matchAll(/`+/g)].map((m) => m[0].length),
  );
  const fence = "`".repeat(longest + 1);
  const pad = longest > 0 || /^ | $/.test(safe) ? " " : "";
  return `${fence}${pad}${safe}${pad}${fence}`;
}

/**
 * The spec's path from the repository root, and from packages/server when it
 * is a server spec (the only ones the quarantine covers), else null. Accepts
 * either form, normalised and naming a file in `root` with exactly that case.
 */
export function normalizeSpec(spec, root = REPO_ROOT) {
  const repoPath = /^(src|tests)\//.test(spec)
    ? `packages/server/${spec}`
    : spec;
  const serverPath = repoPath.startsWith("packages/server/")
    ? repoPath.slice("packages/server/".length)
    : null;
  const problem = serverPath
    ? pathProblem(serverPath)
    : normalisedProblem(repoPath);
  if (problem) throw new Error(`--spec "${spec}": ${problem}`);
  if (!existsExactly(root, repoPath)) {
    throw new Error(
      `--spec "${spec}": no such file (names match case-sensitively)`,
    );
  }
  return { repoPath, serverPath };
}

export function issueTitle(repoPath, test) {
  return `${LABEL}: ${repoPath} — ${noMentions(test)}`;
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
    fenced(noMentions(excerpt.trimEnd()) || "(no error text)"),
  ].join("\n");
}

/** The sightings recorded in an issue's comments by SIGHTERS, one per run. */
export function parseSightings(comments, sighters = SIGHTERS) {
  const byRun = new Map();
  for (const c of comments) {
    if (!sighters.includes(c.user?.login)) continue;
    const m = SIGHTING.exec(c.body ?? "");
    if (m && RUN_URL.test(m[1]) && !byRun.has(m[1]))
      byRun.set(m[1], { runUrl: m[1], at: m[2] });
  }
  return [...byRun.values()];
}

/** The sightings within the last WINDOW_DAYS days. */
export function recentSightings(sightings, now = new Date()) {
  const since = now.getTime() - WINDOW_DAYS * 24 * 60 * 60 * 1000;
  return sightings.filter((s) => Date.parse(s.at) >= since);
}

/**
 * Whether the run a sighting links to admits its new issue for an agent fix.
 * Everything is read from GitHub, never taken from the caller: the run must be
 * the one `runUrl` names (its id and its page), of this repository, and pass
 * admitsAgent on its event, branch and workflow. The failure must be real too:
 * a named job (`/job/<id>`) must belong to that run and have failed; with no
 * job named, some attempt of the run must have failed (a flake passes on its
 * rerun, so the newest attempt is often green). Anything that cannot be read
 * or matched admits nothing: the issue opens without the label, for a person.
 */
export async function runAdmitsAgent(runUrl) {
  const R = repo();
  const ids = RUN_URL.test(runUrl)
    ? /\/actions\/runs\/(\d+)(?:\/job\/(\d+))?$/.exec(runUrl)
    : null;
  if (!ids) return false;
  const runId = Number(ids[1]);
  const jobId = ids[2] ? Number(ids[2]) : null;
  try {
    const run = await request("GET", `/repos/${R}/actions/runs/${runId}`);
    if (
      run?.id !== runId ||
      run.html_url !== `https://github.com/${R}/actions/runs/${runId}` ||
      run.repository?.full_name !== R
    ) {
      return false;
    }
    let failed;
    if (jobId !== null) {
      const job = await request("GET", `/repos/${R}/actions/jobs/${jobId}`);
      if (job?.id !== jobId || job.run_id !== runId) return false;
      failed = job.conclusion === "failure";
    } else {
      failed = run.conclusion === "failure";
      for (let n = 1; !failed && n < (run.run_attempt ?? 1); n++) {
        const attempt = await request(
          "GET",
          `/repos/${R}/actions/runs/${runId}/attempts/${n}`,
        );
        failed = attempt?.id === runId && attempt.conclusion === "failure";
      }
    }
    // admitsAgent reads the run's own conclusion; the failure is checked above.
    return failed && admitsAgent({ ...run, conclusion: "failure" }, R);
  } catch (err) {
    console.error(
      `flake: could not read run ${runId} (${err.message}); opening the issue without ${AGENT_OK}`,
    );
    return false;
  }
}

function validateSighting({ runUrl, test }) {
  if (!RUN_URL.test(runUrl ?? "")) {
    throw new Error(
      `run URL "${runUrl}": https://github.com/malloydata/publisher/actions/runs/<id>[/job/<id>]`,
    );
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
  root = REPO_ROOT,
}) {
  validateSighting({ runUrl, test });
  const R = repo();
  const { repoPath, serverPath } = normalizeSpec(spec, root);
  const title = issueTitle(repoPath, test);
  const at = now.toISOString();

  const open = await paginate(
    `/repos/${R}/issues?labels=${encodeURIComponent(LABEL)}&state=open`,
  );
  let issue = open.find((i) => i.title === title && !i.pull_request);
  const created = !issue;
  if (!issue) {
    const labels = (await runAdmitsAgent(runUrl)) ? [LABEL, AGENT_OK] : [LABEL];
    issue = await request("POST", `/repos/${R}/issues`, {
      title,
      labels,
      body: [
        `A CI failure believed flaky: ${codeSpan(test)} in ${codeSpan(repoPath)}.`,
        "",
        `Each sighting is a comment below. A second sighting within ${WINDOW_DAYS} days labels this \`bug\` and quarantines the spec for at most ${MAX_QUARANTINE_DAYS} days, owned by \`${OWNER}\`, unless it is a security test. The daily triage agent picks up every open \`${LABEL}\` issue first and hands it to the patch agent ([patch-triage](https://github.com/${R}/blob/main/.claude/skills/patch-triage/SKILL.md)); the fix PR runs \`bun scripts/ci/flake.mjs release <this issue>\` to take it out of quarantine.`,
        "",
        labels.includes(AGENT_OK)
          ? `It carries \`${AGENT_OK}\` because the first sighting is a failed run of this repository, read from GitHub: a push or dispatch on \`main\` or a release branch, or a scheduled run on \`main\`. The fix still needs its review tier, an independent review and the markers to merge.`
          : `The first sighting could not be confirmed as a failed run of this repository (a push or dispatch on \`main\` or a release branch, or a scheduled run on \`main\`), so a person decides whether to add \`${AGENT_OK}\`; a later sighting does not add it.`,
        "",
        "Recorded by `scripts/ci/flake.mjs`.",
      ].join("\n"),
    });
  }
  const n = issue.number;

  const comments = await paginate(`/repos/${R}/issues/${n}/comments`);
  const prior = parseSightings(comments);
  if (!prior.some((s) => s.runUrl === runUrl)) {
    const posted = await request("POST", `/repos/${R}/issues/${n}/comments`, {
      body: sightingComment({ runUrl, at, error }),
    });
    prior.push(...parseSightings([posted]));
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

  const security = securityReason(repoPath);
  if (security) {
    await upsertComment(
      n,
      "<!-- ci:flake security-path -->",
      `Seen ${recent.length} times in ${WINDOW_DAYS} days, but ${codeSpan(repoPath)} is a security test (${noMentions(security)}), so it is **not quarantined**: the test stays blocking and must be fixed first.`,
    );
    return { ...result, action: "security-blocking" };
  }
  if (!serverPath) {
    await upsertComment(
      n,
      "<!-- ci:flake not-quarantinable -->",
      `Seen ${recent.length} times in ${WINDOW_DAYS} days. The quarantine covers the server suites only, so ${codeSpan(repoPath)} stays blocking and is fixed first.`,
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
      backstop: backstopReason(repoPath, root),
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
  backstop,
}) {
  const R = repo();
  const owner = R.split("/")[0];
  const branch = `ci/flake-quarantine-${issue}`;

  const pulls = await paginate(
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
  const listed = doc.files.find((f) => f.path === serverPath);
  if (listed?.issues.some((i) => i.issue === issue)) {
    return { action: "already-quarantined" };
  }
  // A spec that is not on main cannot be listed: this throws on a 404.
  await request("GET", `/repos/${R}/contents/${repoPath}?ref=main`);

  let expiresAt;
  if (listed) {
    // A second flaky test in a listed file joins its entry, expiry unchanged.
    listed.issues.push({ issue, test });
    expiresAt = listed.expiresAt;
  } else {
    expiresAt = utcDate(now, MAX_QUARANTINE_DAYS);
    doc.files.push({
      path: serverPath,
      issues: [{ issue, test }],
      owner: OWNER,
      quarantinedAt: utcDate(now),
      expiresAt,
    });
  }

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
      `Refs #${issue}: ${codeSpan(test)} flaked twice within ${WINDOW_DAYS} days.`,
      "",
      `${listed ? "Adds the issue to the entry for" : "Adds"} ${codeSpan(serverPath)} in \`${QUARANTINE_REPO_PATH}\`, owned by \`${OWNER}\` and expiring on ${expiresAt}. Until then it runs in \`Linux: quarantined tests (not required)\` and no longer fails required CI. On ${expiresAt} it blocks again and the drift tier fails naming #${issue}, unless the fix has merged and released it (\`bun scripts/ci/flake.mjs release ${issue}\`).`,
      "",
      ...(backstop && !listed
        ? [
            `**Needs a security review.** This spec ${noMentions(backstop)}. It merges only once a security reviewer comments a line reading exactly \`${SECURITY_REVIEW_LINE}\` on this PR; the \`Release\` check (\`scripts/ci/quarantine-review.mjs\`) refuses it until then, at merge time too.`,
            "",
          ]
        : []),
      "Opened by `scripts/ci/flake.mjs sighting`.",
    ].join("\n"),
  });
  await upsertComment(
    issue,
    "<!-- ci:flake quarantine -->",
    `Second sighting in ${WINDOW_DAYS} days: #${pr.number} quarantines ${codeSpan(serverPath)} until ${expiresAt}, owned by \`${OWNER}\`. The daily triage agent fixes it first; quarantine is the backstop.`,
  );
  return {
    action: "quarantine-pr-opened",
    pr: pr.number,
    needsSecurityReview: Boolean(backstop && !listed),
  };
}

/** Whether a GitHub issue is closed. */
async function issueClosed(number) {
  const issue = await request("GET", `/repos/${repo()}/issues/${number}`);
  return issue.state === "closed";
}

/**
 * Take `issue` off its file's entry in the local quarantine list, for the fix
 * PR to commit. The entry is removed only when every other issue on it has
 * closed. Returns { path, removed, open }: whether the entry went, and the
 * issues still holding it. Throws when no entry names the issue.
 */
export async function releaseEntry(
  issue,
  path = QUARANTINE_FILE,
  isClosed = issueClosed,
) {
  const doc = JSON.parse(readFileSync(path, "utf8"));
  const entry = doc.files.find((f) => f.issues.some((i) => i.issue === issue));
  if (!entry) {
    throw new Error(`no quarantine entry names #${issue} in ${path}`);
  }
  const others = entry.issues.filter((i) => i.issue !== issue);
  const open = [];
  for (const other of others) {
    if (!(await isClosed(other.issue))) open.push(other.issue);
  }
  if (open.length === 0) {
    doc.files = doc.files.filter((f) => f !== entry);
  } else {
    entry.issues = others;
  }
  writeFileSync(path, `${JSON.stringify(doc, null, 3)}\n`);
  return { path: entry.path, removed: open.length === 0, open };
}

async function release(issue, pr) {
  const { path, removed, open } = await releaseEntry(issue);
  console.log(
    removed
      ? `removed ${path} from the quarantine list (#${issue})`
      : `took #${issue} off ${path}; it stays quarantined for ${open.map((n) => `#${n}`).join(", ")}`,
  );
  if (pr) {
    await upsertComment(
      issue,
      "<!-- ci:flake release -->",
      removed
        ? `#${pr} fixes the flake and takes ${codeSpan(path)} out of quarantine; it blocks again once that merges.`
        : `#${pr} fixes this flake; ${codeSpan(path)} stays quarantined for ${open.map((n) => `#${n}`).join(", ")}.`,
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
      ensureToken();
      await release(Number(arg), values.pr ? Number(values.pr) : null);
    } else {
      throw new Error(USAGE);
    }
  } catch (err) {
    console.error(`flake: ${err.message}`);
    process.exit(1);
  }
}
