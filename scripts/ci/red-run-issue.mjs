// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Gives every red scheduled or `main` run an owner: one issue per workflow,
// opened on a red run, kept current while the workflow stays red, and closed
// when its next counted run is green. .github/workflows/red-run-issue.yml runs
// it on each completed run of a watched workflow; the patch-triage skill reads
// the issues it opens.
//
//   RUN_JSON='<github.event.workflow_run>' node scripts/ci/red-run-issue.mjs
//   node scripts/ci/red-run-issue.mjs --startup-failures
//
// A run counts when it ran on this repository's `main`, from its schedule or
// from a push: a pull request's run belongs to its PR, and a release branch's
// to the branch watcher. Among counted runs, `failure`, `timed_out` and
// `startup_failure` are red, `success` is green, and every other conclusion
// (`cancelled`, `skipped`) says nothing.
//
// A run that fails at startup (an invalid workflow file, a trigger an Actions
// policy blocks) has no job and shows no check, and it does not fire
// `workflow_run`: GitHub's docs do not say it does, and build.yml's startup
// failure on `main` on 2026-12-07 (run 47900178572) woke no run of
// rerun-preempted.yml, which watches build. Most such workflows are not
// watched, or run on a pull request event, so `--startup-failures` sweeps on a
// rule of its own: any workflow with a `startup_failure` in the last
// SWEEP_DAYS days, on any event and any branch, or with its startup issue
// open, is read; one whose last STARTUP_RUNS completed runs all failed at
// startup gets one issue, `CI: <file> fails at startup`, labelled as above,
// closed once its newest completed run starts. red-run-issue.yml runs the
// sweep whenever a watched workflow completes on `main`.
//
// The issue's state follows the workflow's newest counted run, read from its
// run history rather than from the run that woke this script, so runs that
// finish out of order cannot close an issue a newer red run opened.
//
// GitHub calls go through scripts/release/github.mjs with GH_TOKEN (or
// GITHUB_TOKEN).

import { fileURLToPath } from "node:url";
import { repo, request } from "../release/github.mjs";

export const LABEL = "ci:red-run";
/** The labels an opened issue carries: `triage` hands it to the triage agent. */
export const LABELS = [LABEL, "triage", "internal", "area:ci"];
/** How many of a workflow's newest `main` runs are read for its history. */
export const HISTORY = 100;
/** The most failing jobs an issue lists; the run link has the rest. */
export const MAX_JOBS = 20;
/** How far back the startup-failure sweep looks. */
export const SWEEP_DAYS = 7;
/** How many newest runs, all `startup_failure`, mark a workflow that cannot start. */
export const STARTUP_RUNS = 3;
const WORKFLOW_FILE = ".github/workflows/red-run-issue.yml";

/**
 * The issue title for a workflow, from its file name: fixed, so the issue is
 * found by it, where a run's name can change with a `run-name`.
 */
export function issueTitle(workflowPath) {
  return `CI: ${workflowPath.split("/").pop()} is red on main`;
}

/** Whether a run is counted: this repository's `main`, by schedule or push. */
export function counted(run, repository) {
  return (
    (run.event === "schedule" || run.event === "push") &&
    run.head_branch === "main" &&
    run.head_repository?.full_name === repository
  );
}

/** `red`, `green`, or null for a conclusion that says nothing. */
export function colour(conclusion) {
  if (
    conclusion === "failure" ||
    conclusion === "timed_out" ||
    conclusion === "startup_failure"
  ) {
    return "red";
  }
  if (conclusion === "success") return "green";
  return null;
}

/**
 * The workflow's state from its counted runs (any order, the woken run among
 * them): `green` with the newest run, or `red` with the newest red run, the
 * first red run of the streak, the streak's length, whether the history ran
 * out inside the streak, and the last green run before it.
 */
export function summarize(runs, repository) {
  const seen = new Set();
  const history = runs
    .filter((run) => {
      if (seen.has(run.id)) return false;
      seen.add(run.id);
      return counted(run, repository) && colour(run.conclusion) !== null;
    })
    .sort((a, b) => b.run_number - a.run_number);
  if (history.length === 0) return { state: "none" };
  const newest = history[0];
  if (colour(newest.conclusion) === "green") return { state: "green", newest };
  const greenAt = history.findIndex(
    (run) => colour(run.conclusion) === "green",
  );
  const streak = greenAt < 0 ? history : history.slice(0, greenAt);
  return {
    state: "red",
    newest,
    first: streak[streak.length - 1],
    count: streak.length,
    atLeast: greenAt < 0,
    lastGreen: greenAt < 0 ? null : history[greenAt],
  };
}

/**
 * What to do with the issue: `open` (or reopen the newest closed one),
 * `update`, `close`, or `none`. `existing`
 * is the open issue for the workflow, or null.
 */
export function decide(summary, existing) {
  if (summary.state === "red") return existing ? "update" : "open";
  if (summary.state === "green" && existing) return "close";
  return "none";
}

const day = (iso) => iso.slice(0, 10);
const HOW = {
  timed_out: "timed out",
  startup_failure: "failed at startup, before any job ran",
};
const link = (run) => `[#${run.run_number}](${run.html_url})`;
/** `@` with a word joiner (U+2060) after it, so no name here mentions anyone. */
const noMentions = (text) => String(text).replace(/@/g, "@\u2060");

/** The issue body for a red summary and the newest red run's failing jobs. */
export function issueBody(workflow, summary, failingJobs) {
  const { newest, first, count, atLeast, lastGreen } = summary;
  const lines = [
    `<!-- ci:red-run workflow=${workflow.path} -->`,
    `\`${noMentions(workflow.name)}\` (\`${workflow.path}\`) is red on \`main\`: its newest scheduled or \`main\` push run did not pass.`,
    "",
    `- **Newest red run:** ${link(newest)}, ${newest.event}, ${day(newest.created_at)}, commit \`${newest.head_sha.slice(0, 10)}\`, ${HOW[newest.conclusion] ?? "failed"}.`,
  ];
  if (newest.conclusion === "startup_failure") {
    lines.push(
      "- **Failing jobs:** none ran. Open the run for its annotation: usually an invalid workflow file (actionlint finds most) or an event an Actions policy blocks.",
    );
  } else if (failingJobs.length === 0) {
    lines.push(
      "- **Failing jobs:** none reported failed; open the run for the reason.",
    );
  } else {
    lines.push("- **Failing jobs:**");
    for (const job of failingJobs.slice(0, MAX_JOBS)) {
      const how = job.conclusion === "timed_out" ? " (timed out)" : "";
      lines.push(`  - [${noMentions(job.name)}](${job.html_url})${how}`);
    }
    if (failingJobs.length > MAX_JOBS) {
      lines.push(`  - and ${failingJobs.length - MAX_JOBS} more, in the run`);
    }
  }
  lines.push(
    `- **Red since:** ${link(first)}, ${day(first.created_at)}: ${atLeast ? "at least " : ""}${count} red run${count === 1 ? "" : "s"} in a row (cancelled runs not counted).`,
    lastGreen
      ? `- **Last green run:** ${link(lastGreen)}, ${day(lastGreen.created_at)}, commit \`${lastGreen.head_sha.slice(0, 10)}\`.`
      : `- **Last green run:** none in the newest ${HISTORY} runs on \`main\`.`,
    "",
    `Opened and kept current by \`${WORKFLOW_FILE}\`, which closes this issue when the workflow's next scheduled or \`main\` run is green. The triage agent owns it (the patch-triage skill): find the cause from the failing jobs, and fix it or route it.`,
  );
  return `${lines.join("\n")}\n`;
}

/**
 * The issue carrying the label and the workflow's title in `state` (`open` or
 * `closed`), newest first, or null.
 */
async function findIssue(title, state = "open") {
  const R = repo();
  // Listed by label, not searched: search lags, and a lag would duplicate.
  for (let page = 1; ; page++) {
    const issues = await request(
      "GET",
      `/repos/${R}/issues?state=${state}&labels=${encodeURIComponent(LABEL)}&sort=created&direction=desc&per_page=100&page=${page}`,
    );
    const hit = issues.find((i) => !i.pull_request && i.title === title);
    if (hit) return hit;
    if (issues.length < 100) return null;
  }
}

async function failingJobs(run) {
  // A startup failure created no job, and its attempt's job list is empty.
  if (run.conclusion === "startup_failure") return [];
  const R = repo();
  const jobs = [];
  for (let page = 1; ; page++) {
    const { jobs: some } = await request(
      "GET",
      `/repos/${R}/actions/runs/${run.id}/attempts/${run.run_attempt ?? 1}/jobs?per_page=100&page=${page}`,
    );
    jobs.push(...some);
    if (some.length < 100) break;
  }
  return jobs.filter((job) => colour(job.conclusion) === "red");
}

async function ensureLabel() {
  try {
    await request("POST", `/repos/${repo()}/labels`, {
      name: LABEL,
      color: "D93F0B",
      description:
        "A scheduled or main run is red: one issue per workflow, closed when it is green (red-run-issue.yml)",
    });
  } catch (err) {
    // 422: it exists already.
    if (!/: 422 /.test(err.message)) throw err;
  }
}

/** Open, update or close the workflow's issue for one completed run. */
export async function report(run) {
  const R = repo();
  if (!counted(run, R) || colour(run.conclusion) === null) {
    return { action: "ignored" };
  }
  const workflow = { id: run.workflow_id, name: run.name, path: run.path };
  const title = issueTitle(workflow.path);
  const existing = await findIssue(title);
  // A green run with no issue open has nothing to do: skip the history.
  if (colour(run.conclusion) === "green" && !existing) {
    return { action: "none" };
  }
  const { workflow_runs: runs } = await request(
    "GET",
    `/repos/${R}/actions/workflows/${workflow.id}/runs?branch=main&status=completed&per_page=${HISTORY}`,
  );
  const summary = summarize([run, ...runs], R);
  const action = decide(summary, existing);
  if (action === "close") {
    await request("POST", `/repos/${R}/issues/${existing.number}/comments`, {
      body: `Green again: ${link(summary.newest)}, ${day(summary.newest.created_at)}, commit \`${summary.newest.head_sha.slice(0, 10)}\`. Closed by \`${WORKFLOW_FILE}\`.`,
    });
    await request("PATCH", `/repos/${R}/issues/${existing.number}`, {
      state: "closed",
      state_reason: "completed",
    });
    return { action, issue: existing.number };
  }
  if (action === "none") return { action };
  const body = issueBody(workflow, summary, await failingJobs(summary.newest));
  if (action === "update") {
    if (existing.body !== body) {
      await request("PATCH", `/repos/${R}/issues/${existing.number}`, { body });
    }
    return { action, issue: existing.number };
  }
  // A workflow that goes red again reopens its newest closed issue, so a
  // flaky workflow keeps one issue and its history, not one per red streak.
  const closed = await findIssue(title, "closed");
  if (closed) {
    await request("PATCH", `/repos/${R}/issues/${closed.number}`, {
      state: "open",
      body,
    });
    await request("POST", `/repos/${R}/issues/${closed.number}/comments`, {
      body: `Red again: ${link(summary.newest)}, ${day(summary.newest.created_at)}, commit \`${summary.newest.head_sha.slice(0, 10)}\`. Reopened by \`${WORKFLOW_FILE}\`.`,
    });
    return { action: "reopen", issue: closed.number };
  }
  await ensureLabel();
  const created = await request("POST", `/repos/${R}/issues`, {
    title,
    body,
    labels: LABELS,
  });
  return { action, issue: created.number };
}

/** The issue title for a workflow that keeps failing at startup. */
export function startupTitle(workflowPath) {
  return `CI: ${workflowPath.split("/").pop()} fails at startup`;
}

/** The marker naming a startup issue's workflow, so a sweep can re-check it. */
const startupMarker = (workflow) =>
  `<!-- ci:startup-failure workflow_id=${workflow.id} workflow=${workflow.path} -->`;

/** The workflow a startup issue's body names, or null. */
export function startupWorkflow(body) {
  const m = /<!-- ci:startup-failure workflow_id=(\d+) workflow=(\S+) -->/.exec(
    body ?? "",
  );
  return m ? { id: Number(m[1]), path: m[2] } : null;
}

/**
 * Whether a workflow's newest completed runs (newest first, any event, any
 * branch) say it cannot start: STARTUP_RUNS of them, all `startup_failure`.
 */
export function failsAtStartup(runs) {
  return (
    runs.length >= STARTUP_RUNS &&
    runs.slice(0, STARTUP_RUNS).every((r) => r.conclusion === "startup_failure")
  );
}

/** What to do with a workflow's startup issue: `open`, `update`, `close` or `none`. */
export function decideStartup(runs, existing) {
  if (failsAtStartup(runs)) return existing ? "update" : "open";
  // Closed once its newest completed run started, whatever its outcome.
  if (existing && runs.length > 0 && runs[0].conclusion !== "startup_failure") {
    return "close";
  }
  return "none";
}

/** The body of a workflow's startup issue. */
export function startupBody(workflow, runs) {
  const newest = runs[0];
  return `${[
    startupMarker(workflow),
    `\`${noMentions(workflow.name)}\` (\`${workflow.path}\`) fails at startup: its last ${STARTUP_RUNS} runs all ended in \`startup_failure\`, so none of its jobs ran and no check showed it.`,
    "",
    `- **Newest:** ${link(newest)}, ${newest.event} on \`${noMentions(newest.head_branch ?? "")}\`, ${day(newest.created_at)}.`,
    "- **Why:** open the run for its annotation: usually an invalid workflow file (actionlint finds most) or an event an Actions policy blocks (actionlint cannot see that).",
    "",
    `Opened and kept current by \`${WORKFLOW_FILE}\`'s startup sweep, which closes this issue once the workflow's newest completed run starts. The triage agent owns it (the patch-triage skill).`,
  ].join("\n")}\n`;
}

/**
 * Check every workflow that failed at startup in the last SWEEP_DAYS days, on
 * any event and any branch, and every workflow with a startup issue open, and
 * open, update, reopen or close its startup issue. `now` is for the spec.
 */
export async function sweepStartupFailures(now = new Date()) {
  const R = repo();
  const since = new Date(now.getTime() - SWEEP_DAYS * 86_400_000);
  const workflows = new Map();
  for (let page = 1; ; page++) {
    const { workflow_runs: some } = await request(
      "GET",
      `/repos/${R}/actions/runs?status=startup_failure&created=${encodeURIComponent(`>=${day(since.toISOString())}`)}&per_page=100&page=${page}`,
    );
    for (const run of some) {
      if (!workflows.has(run.workflow_id)) {
        workflows.set(run.workflow_id, { id: run.workflow_id, path: run.path });
      }
    }
    if (some.length < 100) break;
  }
  const open = [];
  for (let page = 1; ; page++) {
    const issues = await request(
      "GET",
      `/repos/${R}/issues?state=open&labels=${encodeURIComponent(LABEL)}&per_page=100&page=${page}`,
    );
    for (const issue of issues) {
      const workflow = !issue.pull_request && startupWorkflow(issue.body);
      if (!workflow) continue;
      open.push(issue);
      if (!workflows.has(workflow.id)) workflows.set(workflow.id, workflow);
    }
    if (issues.length < 100) break;
  }
  const results = [];
  for (const workflow of workflows.values()) {
    const { workflow_runs: runs } = await request(
      "GET",
      `/repos/${R}/actions/workflows/${workflow.id}/runs?status=completed&per_page=${STARTUP_RUNS}`,
    );
    const title = startupTitle(workflow.path);
    const existing = open.find((i) => i.title === title) ?? null;
    const action = decideStartup(runs, existing);
    const result = { workflow: workflow.path, action };
    results.push(result);
    if (action === "none") continue;
    if (action === "close") {
      await request("POST", `/repos/${R}/issues/${existing.number}/comments`, {
        body: `Starts again: ${link(runs[0])}, ${day(runs[0].created_at)}. Closed by \`${WORKFLOW_FILE}\`.`,
      });
      await request("PATCH", `/repos/${R}/issues/${existing.number}`, {
        state: "closed",
        state_reason: "completed",
      });
      result.issue = existing.number;
      continue;
    }
    const named = { ...workflow, name: runs[0].name };
    const body = startupBody(named, runs);
    if (action === "update") {
      if (existing.body !== body) {
        await request("PATCH", `/repos/${R}/issues/${existing.number}`, {
          body,
        });
      }
      result.issue = existing.number;
      continue;
    }
    const closed = await findIssue(title, "closed");
    if (closed) {
      await request("PATCH", `/repos/${R}/issues/${closed.number}`, {
        state: "open",
        body,
      });
      result.action = "reopen";
      result.issue = closed.number;
      continue;
    }
    await ensureLabel();
    const created = await request("POST", `/repos/${R}/issues`, {
      title,
      body,
      labels: LABELS,
    });
    result.issue = created.number;
  }
  return results;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    if (!process.env.GH_TOKEN && !process.env.GITHUB_TOKEN) {
      throw new Error("set GH_TOKEN");
    }
    const result = process.argv.includes("--startup-failures")
      ? await sweepStartupFailures()
      : await report(JSON.parse(process.env.RUN_JSON ?? ""));
    console.log(JSON.stringify(result));
  } catch (err) {
    console.error(`red-run-issue: ${err.message}`);
    process.exit(1);
  }
}
