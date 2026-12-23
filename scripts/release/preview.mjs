#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The "Next release" issue: which merged changes the next release would
// publish and which still wait on the release gates, rewritten on every push
// to main, after every gate run and after every release. A `hold-release`
// label on it holds the release.
//
//   node scripts/release/preview.mjs update --creator <login>
//        rewrites the issue for the checkout's HEAD, which is main's head
//   node scripts/release/preview.mjs show --creator <login>
//        prints that issue body instead (GH_TOKEN: any token that reads the
//        repository)
//   node scripts/release/preview.mjs held      prints held=true or held=false
//   node scripts/release/preview.mjs hold --reason <text>
//        adds the hold-release label, with a comment saying why
//
// It is an issue rather than a PR because nothing about it merges: a release is
// a tag on a commit already on main. The workflow's GITHUB_TOKEN writes it.

import { execFileSync } from "node:child_process";
import process from "node:process";
import { fileURLToPath } from "node:url";
import { namedSha } from "./gate-reuse.mjs";
import { commitsBetween, lastRelease } from "./git.mjs";
import { hasToken, repo, request } from "./github.mjs";
import { nextRelease, npmLatest, planWithAuthors } from "./next-release.mjs";
import { isShipped, LINES } from "./paths.mjs";
import {
  GATES,
  GATES_PROSE,
  latestByContext,
  passed,
  readStatuses,
} from "./statuses.mjs";

export const LABEL = "release-preview";
export const HOLD = "hold-release";
export const MARKER = "<!-- publisher-release-preview -->";
export const GATES_WORKFLOW = "release-gates.yml";
const TITLE = "Next release";
// GitHub refuses an issue body over 65,536 characters.
const LIMIT = 60_000;

/**
 * What the gates say about each commit since the last release, newest first,
 * down to the newest one that passed them, which is what a release takes.
 * `commits` are newest first; `marksOf(sha)` gives a commit's newest gate
 * marks by context; `runOf(sha)` gives the newest gate run started on it
 * ({ status, url }) or null. Each commit gets a `gate`:
 *   passed   every gate marked it a success
 *   failed   a gate marked it a failure; `failures` names those gates and
 *            `url` the run
 *   running, queued
 *            a gate run on it has not finished; `url` is the run
 *   none     no gate run of its own. A run tests a commit with everything
 *            before it, so a later commit's run decides it too.
 */
export async function gateStates(commits, marksOf, runOf) {
  const states = [];
  for (const commit of commits) {
    const marks = await marksOf(commit.sha);
    const failures = GATES.filter(
      (context) => marks.get(context)?.state === "failure",
    );
    let state;
    if (passed(marks)) {
      state = { gate: "passed" };
    } else if (failures.length) {
      state = {
        gate: "failed",
        failures,
        url: marks.get(failures[0]).target_url ?? null,
      };
    } else {
      const run = runOf(commit.sha);
      state =
        run && run.status !== "completed"
          ? {
              gate: run.status === "in_progress" ? "running" : "queued",
              url: run.url,
            }
          : { gate: "none" };
    }
    states.push({ ...commit, ...state });
    if (state.gate === "passed") break;
  }
  return states;
}

const short = (sha) => sha.slice(0, 7);

function gateCell(commit) {
  const run = commit.url ? ` ([run](${commit.url}))` : "";
  switch (commit.gate) {
    case "failed":
      return `**failed** ${commit.failures.map((c) => c.replace(/^publisher\//, "")).join(", ")}${run}`;
    case "running":
      return `**running**${run}`;
    case "queued":
      return `queued${run}`;
    default:
      return "no run of its own";
  }
}

/**
 * The issue body. `head` is main's head; `since` the last release's tag;
 * `states` as gateStates() gives them; `plan` and `notes` are the plan of the
 * newest commit that passed (null when none has); `held` whether the issue
 * carries the hold label; `repoUrl` the repository's web address.
 */
export function previewBody({
  head,
  since,
  states,
  plan,
  notes,
  held,
  repoUrl,
}) {
  const gated = states.find((c) => c.gate === "passed") ?? null;
  const waiting = states.filter((c) => c.gate !== "passed");
  const lead = [
    MARKER,
    `What a release would publish now, as of \`main\` at ${short(head)}. This issue is rewritten on every push to main, after every gate run and after every release. Add the \`${HOLD}\` label to hold releases; remove it to let the next run release.`,
    "",
  ];
  if (held) {
    lead.push(
      "> [!WARNING]",
      `> **Releases are held.** This issue carries \`${HOLD}\`, so no run releases anything until the label is removed.`,
      "",
    );
  }

  const ships = ["## Ships in the next release", ""];
  if (!gated) {
    ships.push(
      "> [!CAUTION]",
      `> **Nothing can release.** No commit since ${since} has passed the release gates (${GATES_PROSE}). Every change below waits.`,
      "",
    );
  } else if (!plan.releases.length) {
    ships.push(
      `A release now would take ${short(gated.sha)}, the newest commit that passed the release gates, but nothing that ships has merged since ${since}.`,
      "",
    );
  } else {
    ships.push(
      `A release now tags **${short(gated.sha)}**, the newest commit that passed the release gates (${GATES_PROSE}), and publishes:`,
      "",
      "| Package | Last release | Next |",
      "| --- | --- | --- |",
      ...plan.releases.map(
        (r) =>
          `| ${r.line === "publisher" ? "Publisher" : `\`${r.packages[0]}\``} | ${r.previous ?? "—"} | **${r.version}** (${r.level}) |`,
      ),
      "",
      notes,
      "",
    );
  }

  const wait = ["## Waiting on the release gates", ""];
  if (!waiting.length) {
    wait.push("Nothing: `main`'s head has passed them.", "");
  } else {
    wait.push(
      `Merged ${gated ? `after ${short(gated.sha)}` : `since ${since}`}. A gate run tests a commit with everything before it, so each of these ships once a run on it, or on a later commit, passes.`,
      "",
      "| Commit | Gates |",
      "| --- | --- |",
      ...waiting.map(
        (c) =>
          `| [\`${short(c.sha)}\`](${repoUrl}/commit/${c.sha}) ${c.subject.replaceAll("|", "\\|")}${c.ships ? "" : " _(ships nothing)_"} | ${gateCell(c)} |`,
      ),
      "",
    );
    const pending = waiting.some(
      (c) => c.gate === "running" || c.gate === "queued",
    );
    if (
      !pending &&
      waiting[0].gate === "none" &&
      waiting.some((c) => c.ships)
    ) {
      wait.push(
        "> [!TIP]",
        `> No gate run is testing ${short(head)}, \`main\`'s head: the gates run only on a release candidate, never on a push. To release it, dispatch [Release gates](${repoUrl}/actions/workflows/${GATES_WORKFLOW}) on it: \`gh workflow run release-gates.yml --ref main -f commit=${head}\`.`,
        "",
      );
    }
  }

  return [...lead, ...ships, ...wait].join("\n");
}

/** previewBody(), with the notes cut to their headings when it is too long. */
export function fittedBody(args) {
  const body = previewBody(args);
  if (body.length <= LIMIT || !args.notes) return body.slice(0, LIMIT);
  const headings = args.notes
    .split("\n")
    .filter((line) => /^#{3,4} /.test(line))
    .map((line) =>
      line.startsWith("### ")
        ? `\n**${line.slice(4)}**\n`
        : `- ${line.slice(5)}`,
    );
  return previewBody({
    ...args,
    notes: [
      "The notes are too long for an issue; their headings:",
      ...headings,
    ].join("\n"),
  }).slice(0, LIMIT);
}

/** The newest gate run of each commit it tested (the sha its name carries,
 * else its head commit), by SHA. */
async function gateRuns() {
  const { workflow_runs: runs } = await request(
    "GET",
    `/repos/${repo()}/actions/workflows/${GATES_WORKFLOW}/runs?branch=main&per_page=100`,
  );
  const bySha = new Map();
  for (const run of runs) {
    const sha = namedSha(run) ?? run.head_sha;
    if (!bySha.has(sha)) {
      bySha.set(sha, { status: run.status, url: run.html_url });
    }
  }
  return bySha;
}

/** The REST path that lists the candidates for the Next release issue. */
export function issuesPath(repository) {
  return `/repos/${repository}/issues?state=open&labels=${LABEL}&per_page=10`;
}

/** The Next release issue among `issues`, or null. */
export function nextReleaseIssue(issues) {
  return (
    issues.find(
      (issue) => !issue.pull_request && issue.body?.startsWith(MARKER),
    ) ?? null
  );
}

/** Whether an issue carries the hold-release label. */
export function isHeld(issue) {
  return Boolean(issue?.labels?.some((label) => label.name === HOLD));
}

async function findIssue() {
  return nextReleaseIssue(await request("GET", issuesPath(repo())));
}

/**
 * The commits a release could take after `base` up to `head`, newest first, as
 * many as a release run looks back over. They are main's own first-parent
 * commits: a release-branch landing is the landing commit, which the gates
 * mark, not the branch's commits, which only the notes read.
 */
export function releaseCandidates(base, head, cwd = process.cwd()) {
  return commitsBetween(base, head, cwd, { landings: false })
    .reverse()
    .slice(0, 200)
    .map(({ sha, subject, files }) => ({
      sha,
      subject,
      ships: files.some(isShipped),
    }));
}

/**
 * The issue body for the checkout's HEAD, which is main's head, and the issue
 * it replaces (null when there is none yet).
 */
async function render(creator) {
  const head = execFileSync("git", ["rev-parse", "HEAD"], {
    encoding: "utf8",
  }).trim();
  const publisher = LINES.find((line) => line.id === "publisher");
  const last = lastRelease(publisher, { ref: head });
  if (!last) throw new Error("preview: no Publisher release to count from");
  const commits = releaseCandidates(last.base, head);
  const runs = await gateRuns();
  const states = await gateStates(
    commits,
    async (sha) => latestByContext(await readStatuses(sha), creator),
    (sha) => runs.get(sha) ?? null,
  );
  const gated = states.find((c) => c.gate === "passed");
  // The plan a release run makes of the commit it would take.
  const plan = gated
    ? await planWithAuthors(
        nextRelease({ ref: gated.sha, fallbackVersion: npmLatest }),
      )
    : null;
  const existing = await findIssue();
  const body = fittedBody({
    head,
    since: last.tag,
    states,
    plan,
    notes: plan?.notes ?? "",
    held: Boolean(existing?.labels.some((label) => label.name === HOLD)),
    repoUrl: `https://github.com/${repo()}`,
  });
  return { body, existing };
}

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const command = process.argv[2];
  if (!hasToken()) {
    console.error("preview: no token");
    process.exit(command === "held" ? 1 : 0);
  }
  if (command === "held") {
    const issue = await findIssue();
    console.log(`held=${isHeld(issue)}`);
  } else if (command === "hold") {
    const issue = await findIssue();
    if (!issue) {
      console.error("preview: there is no Next release issue to hold");
      process.exit(1);
    }
    await request("POST", `/repos/${repo()}/issues/${issue.number}/labels`, {
      labels: [HOLD],
    });
    await request("POST", `/repos/${repo()}/issues/${issue.number}/comments`, {
      body: `${option("reason")} Remove the \`${HOLD}\` label to let the next run release.`,
    });
    console.log(`#${issue.number} carries ${HOLD}`);
  } else if (command === "show") {
    console.log((await render(option("creator"))).body);
  } else if (command === "update") {
    const { body, existing } = await render(option("creator"));
    if (existing) {
      await request("PATCH", `/repos/${repo()}/issues/${existing.number}`, {
        body,
      });
      console.log(`updated #${existing.number}`);
    } else {
      try {
        await request("POST", `/repos/${repo()}/labels`, {
          name: LABEL,
          color: "ededed",
          description: "The issue showing what the next release publishes",
        });
      } catch (error) {
        if (!/: 422 /.test(error.message)) throw error; // 422: it exists
      }
      const created = await request("POST", `/repos/${repo()}/issues`, {
        title: TITLE,
        body,
        labels: [LABEL],
      });
      console.log(`created #${created.number}`);
    }
  } else {
    console.error(`preview: unknown command "${command}"`);
    process.exit(1);
  }
}
