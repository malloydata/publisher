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
// rule of its own, per workflow and event, reading this repository's own runs
// only (never a fork's): any pair with a `startup_failure` in the last
// SWEEP_DAYS days, on any branch, or with its startup issue open, is read; one
// whose last STARTUP_RUNS completed runs on that event all failed at startup
// gets one issue, `CI: <file> fails at startup on <event>`, labelled as above,
// closed once its newest run on that event starts, and closed as not planned
// once the workflow file on main no longer runs on that event (a retired
// trigger has no newer run to close it). At most MAX_STARTUP_OPENS
// issues open per sweep. red-run-issue.yml runs the sweep whenever a watched
// workflow completes on `main`.
//
// A red-run issue it creates carries `agent-ok` too when the newest red run,
// scheduled or a push, on this repository's `main`, ran and failed
// (admitsAgent), so the fix agent may claim it without waiting for a person.
// Security Scan and Image Scan (by workflow file), a startup failure (a workflow-file fault,
// which an automatic patch may not fix) and every startup-sweep issue open
// without it. Only creation adds the
// label; a reopen or an update leaves the labels as they are.
//
// The issue's state follows the workflow's newest counted run, read from its
// run history rather than from the run that woke this script, so runs, or
// attempts of one run, that finish out of order cannot close an issue a newer
// red one opened.
//
// GitHub calls go through scripts/release/github.mjs with GH_TOKEN (or
// GITHUB_TOKEN).

import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { repo, request } from "../release/github.mjs";

export const LABEL = "ci:red-run";
/** The labels an opened issue carries: `triage` hands it to the triage agent. */
export const LABELS = [LABEL, "triage", "internal", "area:ci"];
/**
 * The label that admits an issue for an agent fix. An issue this script opens
 * carries it only when the run behind it is admitsAgent's: the issue's text is
 * then this repository's own code and branches talking, so it may go straight
 * to the fix agent. A fix still needs its review tier, an independent review
 * and the markers to merge (docs/release-process.md, "Issues, labels and
 * states").
 */
export const AGENT_OK = "agent-ok";
/**
 * The events whose runs ran this repository's own commit on one of its
 * branches. A scheduled run qualifies (maintainer, 2026-12-21);
 * AGENT_OK_EXCLUDED_WORKFLOWS keeps the scans out.
 */
export const AGENT_OK_EVENTS = ["push", "workflow_dispatch", "schedule"];
/**
 * Workflows never admitted, by file: a scan finding's fix is a dependency or
 * an accepted risk, both outside what an automatic patch may change. Matched
 * on the run's `path`, which names the workflow file, not on its name, which
 * a `run-name:` can change.
 */
export const AGENT_OK_EXCLUDED_WORKFLOWS = [
  ".github/workflows/security-scan.yml",
  ".github/workflows/image-scan.yml",
];

/**
 * A run's workflow file, without a leading `./` or the `@<ref>` GitHub may
 * append; null when the run names none (missing or empty).
 */
const workflowFile = (run) =>
  !run.path || typeof run.path !== "string"
    ? null
    : run.path.replace(/^\.\//, "").replace(/@.*$/, "") || null;
/** The conclusions of a run that ran and failed. */
const AGENT_OK_CONCLUSIONS = ["failure", "timed_out"];
/** `main`, or a release branch: `release/<x.y>` or `release/<x.y.z>`. */
const AGENT_OK_BRANCH = /^(main|release\/\d+\.\d+(\.\d+)?)$/;
/** How many of a workflow's newest `main` runs are read for its history. */
export const HISTORY = 100;
/** The most failing jobs an issue lists; the run link has the rest. */
export const MAX_JOBS = 20;
/** How far back the startup-failure sweep looks. */
export const SWEEP_DAYS = 7;
/** How many newest runs, all `startup_failure`, mark a workflow that cannot start. */
export const STARTUP_RUNS = 3;
/** How many of a workflow's newest runs on one event the sweep reads. */
export const STARTUP_HISTORY = 30;
/** The most startup issues one sweep opens or reopens; the rest wait. */
export const MAX_STARTUP_OPENS = 5;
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

/**
 * Whether an issue opened from `run` carries `agent-ok` at creation: a push, a
 * dispatch or a scheduled run, on `main` or a release branch, of this
 * repository itself, that ran and failed, of a workflow not excluded. A pull
 * request's run, a fork's, a startup failure and any other branch do not. Only an
 * issue's creation reads it: a later run never adds the label, and never takes
 * it away.
 */
export function admitsAgent(run, repository) {
  return (
    AGENT_OK_EVENTS.includes(run?.event) &&
    AGENT_OK_CONCLUSIONS.includes(run.conclusion) &&
    workflowFile(run) !== null &&
    !AGENT_OK_EXCLUDED_WORKFLOWS.includes(workflowFile(run)) &&
    typeof run.head_branch === "string" &&
    AGENT_OK_BRANCH.test(run.head_branch) &&
    run.head_repository?.full_name === repository
  );
}

/** The labels an issue opened from `run` carries. */
export function labelsFor(run, repository) {
  return admitsAgent(run, repository) ? [...LABELS, AGENT_OK] : LABELS;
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
 * out inside the streak, and the last green run before it. Of a run listed
 * more than once, its newest red or green attempt counts, so a late event for
 * an older attempt changes nothing.
 */
export function summarize(runs, repository) {
  const byId = new Map();
  for (const run of runs) {
    if (!counted(run, repository) || colour(run.conclusion) === null) continue;
    const kept = byId.get(run.id);
    if (!kept || (run.run_attempt ?? 1) > (kept.run_attempt ?? 1)) {
      byId.set(run.id, run);
    }
  }
  const history = [...byId.values()].sort(
    (a, b) => b.run_number - a.run_number,
  );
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
  // `agent-ok` from the newest red run, at creation only: a reopened issue
  // keeps whatever labels a person left on it.
  const created = await request("POST", `/repos/${R}/issues`, {
    title,
    body,
    labels: labelsFor(summary.newest, R),
  });
  return { action, issue: created.number };
}

/** A workflow file path as the base repository names it, or null. */
const WORKFLOW_PATH = /^\.github\/workflows\/[A-Za-z0-9._-]+\.ya?ml$/;
/** An event name as GitHub writes one. */
const EVENT = /^[a-z_]+$/;

/** The issue title for a workflow that keeps failing at startup on an event. */
export function startupTitle(workflowPath, event) {
  return `CI: ${workflowPath.split("/").pop()} fails at startup on ${event}`;
}

/** The marker naming a startup issue's workflow and event, for later sweeps. */
const startupMarker = (key) =>
  `<!-- ci:startup-failure workflow_id=${key.id} workflow=${key.path} event=${key.event} -->`;

/** The workflow and event a startup issue's body names, or null. */
export function startupWorkflow(body) {
  const m =
    /<!-- ci:startup-failure workflow_id=(\d+) workflow=(\S+) event=([a-z_]+) -->/.exec(
      body ?? "",
    );
  if (!m || !WORKFLOW_PATH.test(m[2])) return null;
  return { id: Number(m[1]), path: m[2], event: m[3] };
}

/**
 * A workflow's runs on one event that this script reads: this repository's
 * own runs only, newest first, so a fork's pull request never feeds it.
 */
export function ownRuns(runs, repository) {
  return runs
    .filter((run) => run.head_repository?.full_name === repository)
    .sort((a, b) => b.run_number - a.run_number);
}

/**
 * Whether a workflow's newest completed runs on one event (newest first, this
 * repository's own) say it cannot start there: STARTUP_RUNS of them, all
 * `startup_failure`.
 */
export function failsAtStartup(runs) {
  return (
    runs.length >= STARTUP_RUNS &&
    runs.slice(0, STARTUP_RUNS).every((r) => r.conclusion === "startup_failure")
  );
}

/** What to do with a startup issue: `open`, `update`, `close` or `none`. */
export function decideStartup(runs, existing) {
  if (failsAtStartup(runs)) return existing ? "update" : "open";
  // Closed once its newest completed run on the event started, whatever its outcome.
  if (existing && runs.length > 0 && runs[0].conclusion !== "startup_failure") {
    return "close";
  }
  return "none";
}

/**
 * The body of a startup issue. It holds the workflow's path and event, checked
 * against fixed patterns, and links and dates; no text a run supplies (its
 * `name:`, its branch) goes in it.
 */
export function startupBody(key, runs) {
  const newest = runs[0];
  return `${[
    startupMarker(key),
    `\`${key.path}\` fails at startup on \`${key.event}\`: its last ${STARTUP_RUNS} runs on that event all ended in \`startup_failure\`, so none of their jobs ran and no check showed it.`,
    "",
    `- **Newest:** ${link(newest)}, ${day(newest.created_at)}.`,
    "- **Why:** open the run for its annotation: usually an invalid workflow file (actionlint finds most) or an event an Actions policy blocks (actionlint cannot see that).",
    "",
    `Opened and kept current by \`${WORKFLOW_FILE}\`'s startup sweep, which closes this issue once the workflow's newest completed run on that event starts. The triage agent owns it (the patch-triage skill).`,
  ].join("\n")}\n`;
}

/**
 * Whether a workflow file's text still names an event, so that the workflow
 * can run on it. Comments are stripped first: a file may say in a comment which
 * trigger it moved off of. `null` (no such file) names none.
 */
export function stillTriggers(text, event) {
  if (text === null) return false;
  const code = text.replace(/(^|\s)#.*$/gm, "$1");
  return new RegExp(`(^|[^A-Za-z0-9_-])${event}([^A-Za-z0-9_-]|$)`).test(code);
}

const ROOT = fileURLToPath(new URL("../..", import.meta.url));

/** Whether main's copy of a workflow, as checked out here, runs on an event. */
function triggersOnMain(path, event) {
  let text = null;
  try {
    text = readFileSync(join(ROOT, path), "utf8");
  } catch {
    // Deleted: it runs on nothing.
  }
  return stillTriggers(text, event);
}

/**
 * Check every workflow and event with a startup failure of this repository's
 * own in the last SWEEP_DAYS days, on any branch, and every one with a startup
 * issue open, and open, update, reopen or close its startup issue. At most
 * MAX_STARTUP_OPENS issues are opened or reopened per sweep; the rest are
 * logged and wait for the next. A pair whose workflow file on main no longer
 * runs on its event is retired: no issue opens for it, and its open issue is
 * closed as not planned. `now` and `triggers` are for the spec.
 */
export async function sweepStartupFailures(
  now = new Date(),
  triggers = triggersOnMain,
) {
  const R = repo();
  const since = new Date(now.getTime() - SWEEP_DAYS * 86_400_000);
  const keys = new Map();
  const add = (key) => {
    if (!WORKFLOW_PATH.test(key.path) || !EVENT.test(key.event)) return;
    const k = `${key.id}/${key.event}`;
    if (!keys.has(k)) keys.set(k, key);
  };
  for (let page = 1; ; page++) {
    const { workflow_runs: some } = await request(
      "GET",
      `/repos/${R}/actions/runs?status=startup_failure&created=${encodeURIComponent(`>=${day(since.toISOString())}`)}&per_page=100&page=${page}`,
    );
    for (const run of ownRuns(some, R)) {
      add({ id: run.workflow_id, path: run.path, event: run.event });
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
      const key = !issue.pull_request && startupWorkflow(issue.body);
      if (!key) continue;
      open.push(issue);
      add(key);
    }
    if (issues.length < 100) break;
  }
  const results = [];
  let opened = 0;
  for (const key of keys.values()) {
    const title = startupTitle(key.path, key.event);
    const existing = open.find((i) => i.title === title) ?? null;
    if (!triggers(key.path, key.event)) {
      const result = {
        workflow: key.path,
        event: key.event,
        action: existing ? "retire" : "none",
      };
      results.push(result);
      if (!existing) continue;
      await request("POST", `/repos/${R}/issues/${existing.number}/comments`, {
        body: `\`${key.path}\` no longer runs on \`${key.event}\` on main, so no later run can start there. Closed by \`${WORKFLOW_FILE}\`.`,
      });
      await request("PATCH", `/repos/${R}/issues/${existing.number}`, {
        state: "closed",
        state_reason: "not_planned",
      });
      result.issue = existing.number;
      continue;
    }
    const { workflow_runs: some } = await request(
      "GET",
      `/repos/${R}/actions/workflows/${key.id}/runs?status=completed&event=${key.event}&per_page=${STARTUP_HISTORY}`,
    );
    const runs = ownRuns(some, R);
    const action = decideStartup(runs, existing);
    const result = { workflow: key.path, event: key.event, action };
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
    const body = startupBody(key, runs);
    if (action === "update") {
      if (existing.body !== body) {
        await request("PATCH", `/repos/${R}/issues/${existing.number}`, {
          body,
        });
      }
      result.issue = existing.number;
      continue;
    }
    if (opened >= MAX_STARTUP_OPENS) {
      result.action = "capped";
      console.log(
        `red-run-issue: not opening "${title}": ${MAX_STARTUP_OPENS} startup issues opened this sweep; the next sweep opens it.`,
      );
      continue;
    }
    opened++;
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
