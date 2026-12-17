#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Keeps opted-in pull requests mergeable while `main` moves, for
// `.github/workflows/pr-update.yml`. A pull request opts in with the
// `auto-update` label. Three subcommands, one per step of the workflow:
//
//   pr-update.mjs plan  --out <dir>   which PRs conflict with main, and how
//   pr-update.mjs merge --out <dir>   regenerate the generated files that conflict
//   pr-update.mjs apply --out <dir>   push the merges, write the comments, re-queue
//
// `plan` and `merge` run with a read-only token; `merge` runs the PR's own
// regeneration script, so it holds no key. `apply` holds the App token and runs
// only git and the GitHub API: it merges again itself and takes from `merge`
// only the regenerated files' bytes.
//
// A PR that is merely behind `main` is left alone: the `main-2` ruleset does not
// require branches to be up to date, so it merges as it is, and updating it
// would start a full CI run on every push to `main`. Only a conflict blocks a
// merge, so only a conflict is acted on.

import { execFileSync, spawnSync } from "node:child_process";
import { copyFileSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { pathToFileURL } from "node:url";

export const LABEL = "auto-update";
export const MARKER = "<!-- publisher-pr-update -->";

/**
 * The committed generated files a conflict may be resolved in by regenerating,
 * each with the command that regenerates it from the merged tree. A conflict in
 * any other file needs a person.
 */
export const REGENERABLE = {
  "packages/server/src/service/skills/skills_bundle.json": {
    cwd: "packages/server",
    command: [
      "bun",
      "run",
      "src/service/skills/build_skills_bundle.ts",
      "../../skills",
    ],
  },
};

/** What to do about one PR, from the files its merge with main conflicts in. */
export function decide(conflicts) {
  if (conflicts.length === 0) return "none";
  return conflicts.every((file) => file in REGENERABLE)
    ? "regenerate"
    : "comment";
}

/**
 * The comment for a PR, or null when it should carry none. `conflicts` is
 * null once the conflict is gone; a PR that never had a comment gets none then.
 */
export function commentBody(conflicts, hadComment) {
  if (conflicts === null || conflicts.length === 0) {
    return hadComment ? "The conflict with `main` is resolved." : null;
  }
  return [
    "This PR conflicts with `main` in:",
    "",
    ...conflicts.map((file) => `- \`${file}\``),
    "",
    "Merge `main` into the branch and resolve them. The update bot resolves only conflicts in generated files it can rebuild, so it has left this one to you.",
  ].join("\n");
}

function login(actor) {
  return (actor?.login ?? "").replace(/\[bot\]$/, "");
}

/**
 * Whether to put a PR back in the merge queue. Only when the queue itself
 * dropped it (not a person, and not because it merged), and only when a
 * person had queued it: a PR the bot re-queued that drops again stays out
 * until someone queues it, so a PR that keeps failing is retried once.
 * `events` are the PR's queue and auto-merge timeline items, oldest first.
 */
export function shouldRequeue(pr, events, botLogin) {
  if (pr.isInMergeQueue || pr.autoMergeRequest) return false;
  const last = events.at(-1);
  if (last?.__typename !== "RemovedFromMergeQueueEvent") return false;
  if (login(last.actor) !== "github-merge-queue") return false;
  if (["merged", "manual"].includes(last.reason)) return false;
  const added = events.findLast(
    (e) => e.__typename === "AddedToMergeQueueEvent",
  );
  return Boolean(added) && login(added.enqueuer) !== botLogin;
}

// --- GitHub and git -------------------------------------------------------

function repo() {
  return process.env.GITHUB_REPOSITORY ?? "malloydata/publisher";
}

async function graphql(query, variables) {
  const response = await fetch("https://api.github.com/graphql", {
    method: "POST",
    headers: {
      authorization: `Bearer ${process.env.GH_TOKEN}`,
      "content-type": "application/json",
    },
    body: JSON.stringify({ query, variables }),
  });
  const json = await response.json();
  if (!response.ok || json.errors) {
    throw new Error(`graphql: ${response.status} ${JSON.stringify(json)}`);
  }
  return json.data;
}

async function rest(method, path, body) {
  const response = await fetch(`https://api.github.com${path}`, {
    method,
    headers: {
      authorization: `Bearer ${process.env.GH_TOKEN}`,
      accept: "application/vnd.github+json",
      ...(body ? { "content-type": "application/json" } : {}),
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  if (!response.ok) {
    throw new Error(
      `${method} ${path}: ${response.status} ${await response.text()}`,
    );
  }
  return response.status === 204 ? null : response.json();
}

const PRS = `
query($owner: String!, $name: String!, $cursor: String) {
  repository(owner: $owner, name: $name) {
    pullRequests(states: OPEN, baseRefName: "main", first: 100, after: $cursor) {
      pageInfo { hasNextPage endCursor }
      nodes {
        number headRefName headRefOid isDraft isCrossRepository isInMergeQueue
        autoMergeRequest { enabledAt }
        labels(first: 50) { nodes { name } }
        timelineItems(last: 20, itemTypes: [ADDED_TO_MERGE_QUEUE_EVENT,
            REMOVED_FROM_MERGE_QUEUE_EVENT, AUTO_MERGE_ENABLED_EVENT,
            AUTO_MERGE_DISABLED_EVENT]) {
          nodes {
            __typename
            ... on AddedToMergeQueueEvent { enqueuer { login } }
            ... on RemovedFromMergeQueueEvent { reason actor { login } }
          }
        }
      }
    }
  }
}`;

/** The open, non-draft PRs against main from this repository with the label. */
export async function optedIn(only) {
  const [owner, name] = repo().split("/");
  const prs = [];
  let cursor = null;
  do {
    const data = await graphql(PRS, { owner, name, cursor });
    const page = data.repository.pullRequests;
    prs.push(...page.nodes);
    cursor = page.pageInfo.hasNextPage ? page.pageInfo.endCursor : null;
  } while (cursor);
  return prs.filter(
    (pr) =>
      !pr.isDraft &&
      !pr.isCrossRepository &&
      pr.labels.nodes.some((l) => l.name === LABEL) &&
      (!only || pr.number === only),
  );
}

function git(...args) {
  return execFileSync("git", args, { encoding: "utf8" }).trim();
}

/** The files merging `main` into `head` conflicts in, without a checkout. */
function conflictsOf(main, head) {
  const result = spawnSync(
    "git",
    ["merge-tree", "--write-tree", "--name-only", "--no-messages", main, head],
    { encoding: "utf8" },
  );
  if (result.status === 0) return [];
  if (result.status !== 1) throw new Error(result.stderr);
  return result.stdout.trim().split("\n").slice(1);
}

/** Start merging `main` into `head`, in the checkout; leaves conflicts staged. */
function startMerge(main, head) {
  git("checkout", "--quiet", "--detach", head);
  spawnSync("git", ["merge", "--no-ff", "--no-commit", main], {
    stdio: "inherit",
  });
}

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

// --- Steps ----------------------------------------------------------------

async function plan(out) {
  const main = git("rev-parse", "origin/main");
  const only = option("pr") ? Number(option("pr")) : undefined;
  const entries = [];
  for (const pr of await optedIn(only)) {
    git(
      "fetch",
      "--quiet",
      "--no-tags",
      "origin",
      `+refs/heads/${pr.headRefName}:refs/pr-update/${pr.number}`,
    );
    const head = git("rev-parse", `refs/pr-update/${pr.number}`);
    const conflicts = conflictsOf(main, head);
    const action = decide(conflicts);
    console.log(`#${pr.number}: ${action} ${conflicts.join(" ")}`);
    entries.push({
      number: pr.number,
      branch: pr.headRefName,
      head,
      conflicts,
      action,
    });
  }
  mkdirSync(out, { recursive: true });
  writeFileSync(join(out, "plan.json"), JSON.stringify({ main, entries }));
  const regenerate = entries.some((e) => e.action === "regenerate");
  if (process.env.GITHUB_OUTPUT) {
    writeFileSync(process.env.GITHUB_OUTPUT, `regenerate=${regenerate}\n`, {
      flag: "a",
    });
  }
}

async function merge(out) {
  const planned = JSON.parse(readFileSync(join(out, "plan.json")));
  for (const entry of planned.entries.filter(
    (e) => e.action === "regenerate",
  )) {
    try {
      startMerge(planned.main, entry.head);
      for (const file of entry.conflicts) {
        const { cwd, command } = REGENERABLE[file];
        execFileSync(command[0], command.slice(1), { cwd, stdio: "inherit" });
        const target = join(out, String(entry.number), file);
        mkdirSync(dirname(target), { recursive: true });
        copyFileSync(file, target);
      }
    } catch (error) {
      // The generator failed on the merged tree: a person has to look.
      console.error(`#${entry.number}: could not regenerate: ${error.message}`);
      entry.action = "comment";
    }
    spawnSync("git", ["merge", "--abort"]);
  }
  writeFileSync(join(out, "plan.json"), JSON.stringify(planned));
}

async function apply(out) {
  const { main, entries } = JSON.parse(readFileSync(join(out, "plan.json")));
  const botLogin = process.env.BOT_LOGIN ?? "";
  const current = new Map((await optedIn()).map((pr) => [pr.number, pr]));
  let failed = false;
  for (const entry of entries) {
    const pr = current.get(entry.number);
    // Closed, unlabelled or pushed to since `plan`: the next run sees it fresh.
    if (!pr || pr.headRefOid !== entry.head) continue;
    try {
      await applyOne(entry, pr, main, out, botLogin);
    } catch (error) {
      console.error(`#${entry.number}: ${error.message}`);
      spawnSync("git", ["merge", "--abort"]);
      failed = true;
    }
  }
  if (failed) process.exitCode = 1;
}

async function applyOne(entry, pr, main, out, botLogin) {
  if (entry.action === "regenerate") {
    startMerge(main, entry.head);
    for (const file of entry.conflicts) {
      copyFileSync(join(out, String(entry.number), file), file);
      git("add", "--", file);
    }
    if (git("diff", "--name-only", "--diff-filter=U") !== "") {
      throw new Error(`#${entry.number}: unresolved files after regenerating`);
    }
    git(
      "commit",
      "--quiet",
      "--signoff",
      "-m",
      `Merge main into ${entry.branch}`,
      "-m",
      `Regenerated from the merged tree: ${entry.conflicts.join(", ")}.`,
    );
    // Not forced: if the author pushed since `plan`, this is refused and the
    // next run starts again from their commit.
    const pushed = spawnSync(
      "git",
      ["push", "origin", `HEAD:refs/heads/${entry.branch}`],
      { stdio: "inherit" },
    );
    if (pushed.status !== 0) {
      console.log(`#${entry.number}: push refused; the next run retries`);
      return;
    }
    console.log(`#${entry.number}: pushed the merge with main`);
  }

  const comments = await rest(
    "GET",
    `/repos/${repo()}/issues/${entry.number}/comments?per_page=100`,
  );
  const existing = comments.find((c) => c.body.startsWith(MARKER));
  const wanted = commentBody(
    entry.action === "comment" ? entry.conflicts : null,
    Boolean(existing),
  );
  const body = wanted && `${MARKER}\n${wanted}`;
  if (body && existing && existing.body !== body) {
    await rest("PATCH", `/repos/${repo()}/issues/comments/${existing.id}`, {
      body,
    });
  } else if (body && !existing) {
    await rest("POST", `/repos/${repo()}/issues/${entry.number}/comments`, {
      body,
    });
  }

  if (
    entry.action !== "comment" &&
    shouldRequeue(pr, pr.timelineItems.nodes, botLogin)
  ) {
    // `gh pr merge --auto` enables auto-merge, which joins the queue once
    // the checks on the new head pass, or joins it now if they already have.
    execFileSync(
      "gh",
      ["pr", "merge", String(entry.number), "--auto", "--repo", repo()],
      { stdio: "inherit" },
    );
    console.log(`#${entry.number}: re-queued after the queue dropped it`);
  }
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  const steps = { plan, merge, apply };
  const step = steps[process.argv[2]];
  if (!step) {
    console.error("usage: pr-update.mjs plan|merge|apply --out <dir>");
    process.exit(2);
  }
  await step(option("out") ?? "pr-update");
}
