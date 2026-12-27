// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Which GitHub identity the release scripts act as, and whose review markers
// they accept (docs/agents/github-apps.md).
//
// PUBLISHER_AGENT_IDENTITY=apps turns the agent GitHub Apps on. Unset (or any
// other value), nothing changes: the scripts act as whoever `gh` is logged in
// as, and keep their own marker rules. With it on:
//
//   - a review marker counts only from the reviewer App's bot or a maintainer
//     in agent-identities.json (trustedMarkerAuthor);
//   - a merge into `release/*` runs `gh` with the reviewer App's token
//     (mergeEnv), and a merge into any other branch is refused: those are the
//     maintainer's;
//   - ghEnv(role) gives any other `gh` call the author's or reviewer's token.
//
// Tokens come from app-token.mjs in a child process and stay in this
// process's memory only.

import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { isTransient, TransientError } from "./required-checks.mjs";

export const IDENTITY_ENV = "PUBLISHER_AGENT_IDENTITY";
const APP_TOKEN = fileURLToPath(new URL("./app-token.mjs", import.meta.url));

/** The checked-in allowlist: `{ authorApp, reviewerApp, maintainers }`. */
export const IDENTITIES = JSON.parse(
  readFileSync(new URL("./agent-identities.json", import.meta.url), "utf8"),
);

/** Whether the agent Apps are on. */
export const appsOn = (env = process.env) => env[IDENTITY_ENV] === "apps";

const lower = (s) =>
  String(s ?? "")
    .replace(/^@/, "")
    .toLowerCase();

/** A role's bot login as REST spells it: `<slug>[bot]`. */
export const botLogin = (role, ids = IDENTITIES) =>
  `${ids[`${role}App`]}[bot]`.toLowerCase();

/** A `gh` author object's numeric user id: REST `id`, GraphQL `databaseId`. */
const userId = (author) => Number(author?.databaseId ?? author?.id ?? NaN);

const isBotAuthor = (author) =>
  author?.__typename === "Bot" ||
  author?.type === "Bot" ||
  author?.is_bot === true;

/** Whether `author` is a maintainer: matched by user id, never by login alone. */
export function isMaintainer(author, ids = IDENTITIES) {
  const id = userId(author);
  return Number.isFinite(id) && ids.maintainers.some((m) => m.id === id);
}

/** Whether `author` is the `role` App's bot (`<slug>[bot]`, or `<slug>` typed `Bot`). */
export function isAppBot(author, role, ids = IDENTITIES) {
  const who = lower(author?.login);
  const slug = lower(ids[`${role}App`]);
  if (!who || !slug) return false;
  return who === `${slug}[bot]` || (who === slug && isBotAuthor(author));
}

/**
 * Whether a comment or review by `author` may carry a review marker: the
 * reviewer App's bot, or a maintainer by user id. `author` is a `gh` author
 * object. REST names the bot `<slug>[bot]`, which no person can register.
 * GraphQL, and so `gh pr view --json`, names it `<slug>`, which a person can
 * register, so that form counts only with proof it is a Bot. A login can be
 * renamed and then taken by someone else, so a maintainer needs the id
 * (prComments reads it).
 */
export function trustedMarkerAuthor(author, ids = IDENTITIES) {
  return isMaintainer(author, ids) || isAppBot(author, "reviewer", ids);
}

const PR_COMMENTS = `query($owner: String!, $repo: String!, $pr: Int!, $endCursor: String) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $pr) {
      comments(first: 100, after: $endCursor) {
        pageInfo { hasNextPage endCursor }
        nodes { author { __typename login ... on User { databaseId } ... on Bot { databaseId } } authorAssociation body isMinimized createdAt lastEditedAt editor { login } }
      }
    }
  }
}`;

/**
 * A PR's conversation comments in `gh pr view --json comments` shape, with
 * each author's `__typename` and `databaseId`, so trustedMarkerAuthor can
 * tell the reviewer App's bot from a person who took its slug, and a
 * maintainer by id. `gh` is `(args) => { status, stdout }`.
 */
export function prComments(gh, pr) {
  const r = gh([
    "api",
    "graphql",
    "--paginate",
    "-F",
    "owner={owner}",
    "-F",
    "repo={repo}",
    "-F",
    `pr=${Number(pr)}`,
    "-f",
    `query=${PR_COMMENTS}`,
    "--jq",
    ".data.repository.pullRequest.comments.nodes[]",
  ]);
  if (isTransient(r))
    throw new TransientError(
      `gh api graphql (comments of #${pr}): ${String(r.stderr ?? "").trim().split("\n").pop()}`,
    );
  if (r.status !== 0)
    throw new Error(
      `gh api graphql (comments of #${pr}) exited ${r.status}: ${String(r.stderr ?? "").trim()}`,
    );
  return String(r.stdout)
    .split("\n")
    .filter(Boolean)
    .map((l) => JSON.parse(l));
}

const tokens = new Map();
const TOKEN_TTL_MS = 50 * 60 * 1000;

/** Drop every cached token (for specs). */
export function clearTokens() {
  tokens.clear();
}

/** Run app-token.mjs; its stdout is the token, its stderr the reason it refused. */
function runAppToken(role, repo) {
  const r = spawnSync(process.execPath, [APP_TOKEN, role, "--repo", repo], {
    encoding: "utf8",
  });
  return {
    status: r.status ?? 1,
    stdout: r.stdout ?? "",
    stderr: r.stderr ?? "",
  };
}

/**
 * The installation token for `role` on `repo`, minted on first use and kept
 * in memory for 50 minutes (GitHub's last an hour). Throws with app-token's
 * own reason, which never holds a token.
 */
export function appToken(
  role,
  {
    repo = process.env.GH_REPO || "malloydata/publisher",
    run = runAppToken,
    now = Date.now,
  } = {},
) {
  const key = `${role} ${repo}`.toLowerCase();
  const hit = tokens.get(key);
  if (hit && hit.until > now()) return hit.token;
  const r = run(role, repo);
  const token = r.stdout.trim();
  if (r.status !== 0 || !token) {
    throw new Error(
      `no ${role} App token for ${repo}: ${r.stderr.trim() || `app-token exited ${r.status}`}`,
    );
  }
  tokens.set(key, { token, until: now() + TOKEN_TTL_MS });
  return token;
}

/**
 * The environment for a `gh` call made as `role`: with the Apps off, `env`
 * itself (gh's own login); with them on, `env` plus that App's GH_TOKEN.
 */
export function ghEnv(role, { env = process.env, ...opts } = {}) {
  if (!appsOn(env)) return env;
  return { ...env, GH_TOKEN: appToken(role, opts) };
}

/**
 * The environment for `gh pr merge` into `base`. With the Apps on, the
 * reviewer App merges into `release/*` and nothing else; a merge into `main`
 * (or any other branch) throws, because it is the maintainer's.
 */
export function mergeEnv(base, { env = process.env, ...opts } = {}) {
  if (!appsOn(env)) return env;
  if (!/^release\/[^/]+$/.test(String(base ?? ""))) {
    throw new Error(
      `${IDENTITY_ENV}=apps: the reviewer App merges into release/* only, not ${base}; this merge is the maintainer's`,
    );
  }
  return ghEnv("reviewer", { env, ...opts });
}

const noreplyOf = (email) =>
  lower(email).match(/^(?:\d+\+)?([^@]+)@users\.noreply\.github\.com$/)?.[1];

/** Whether a git identity `{ name, email }` is the reviewer App's bot. */
function gitIsReviewer(person, ids) {
  const bot = `${lower(ids.reviewerApp)}[bot]`;
  return lower(person?.name) === bot || noreplyOf(person?.email) === bot;
}

/**
 * Refuse to merge a PR whose head the reviewer App may have written. Reads the
 * PR's timeline and throws when the reviewer App's bot force-pushed the head
 * branch (`head_ref_force_pushed`), or authored or committed the head commit
 * (`committed`), or when the timeline does not list the head commit at all.
 * With the Apps off it does nothing.
 *
 * This is a check, not the control: an ordinary push leaves no pusher on the
 * timeline, and a commit's git author and committer are whatever the pusher
 * wrote. What keeps the reviewer App from pushing is the `agent-branches`
 * ruleset (docs/agents/github-apps.md, section 4).
 */
export function assertHeadNotPushedByReviewer(
  pr,
  { gh, head, env = process.env, ids = IDENTITIES } = {},
) {
  if (!appsOn(env)) return;
  const r = gh([
    "api",
    "--paginate",
    `repos/{owner}/{repo}/issues/${Number(pr)}/timeline?per_page=100`,
    "--jq",
    ".[]",
  ]);
  if (r.status !== 0) {
    throw new Error(
      `#${pr}: could not read the timeline (gh exited ${r.status}); not merging`,
    );
  }
  const events = String(r.stdout)
    .split("\n")
    .filter(Boolean)
    .map((l) => JSON.parse(l));
  for (const e of events) {
    if (
      e.event === "head_ref_force_pushed" &&
      isAppBot(e.actor, "reviewer", ids)
    ) {
      throw new Error(
        `#${pr}: the reviewer App force-pushed its head branch; not merging`,
      );
    }
  }
  const sha = lower(head);
  const commit = events.find(
    (e) => e.event === "committed" && lower(e.sha) === sha,
  );
  if (!commit) {
    throw new Error(
      `#${pr}: the timeline does not list head ${sha.slice(0, 10)}; not merging`,
    );
  }
  if (
    gitIsReviewer(commit.author, ids) ||
    gitIsReviewer(commit.committer, ids)
  ) {
    throw new Error(
      `#${pr}: head ${sha.slice(0, 10)} was written by the reviewer App; not merging`,
    );
  }
}
