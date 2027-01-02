#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The release-state ledger (docs/release-process.md, "The ledger"): one
// `ledger.json` and a `SUMMARY.md` generated from it, at the root of the
// `release-state/<version>` branch.
//
//   ledger.mjs validate [<ledger.json or its directory>] [--now <ISO time>]
//   ledger.mjs summary  [<ledger.json or its directory>] [--check]
//
//   ledger.mjs claim <step> --by <name> [<dir>] [--now <ISO time>]
//   ledger.mjs done <step> [--pr N] [--merge <sha>] [--commit <sha>] [--evidence <text>]... [<dir>]
//   ledger.mjs route-out <issue> --to <version|backlog> --why <text> [<dir>]
//   ledger.mjs except [<dir>] --issue N --pr N --approved-by <login> --what <text>
//              --consumer-row <text> --add <surface>:<id> [--add ...]
//   ledger.mjs run [<dir>] --pr N --kind <kind> --model <id> [--step <step>]
//              [--usage-from <transcript.jsonl>]
//   ledger.mjs cost [<ledger.json or its directory>] [--prices <prices.json>]
//
// `except` records a named exception when its PR passes review (--approved-by is
// the account that posted the review marker), with its `adds` as patch-gate ids,
// so the gate's --allow reads them from the ledger.
// `run` records one agent run against the PR it worked on; with --usage-from
// it sums the token usage of a Claude Code transcript (only the five totals
// are written, never the transcript's content or path). `cost` prices the
// recorded runs per PR and per kind.
//
// The write commands change ledger.json, refuse a change that would not
// validate (nothing is written then), rewrite SUMMARY.md, and print the commit
// and push command the release-run skill's "Every ledger write" gives. They
// never commit or push themselves.
//
// `validate` checks the file against the schema below and exits 1, listing
// every problem, when it does not hold: run it before each ledger commit, so a
// malformed write never reaches the branch. `summary` writes SUMMARY.md beside
// the ledger from it; with --check it writes nothing and exits 1 when the
// summary on disk is not the one the ledger gives.
//
// The schema is the release-run skill's shape plus, per step, `regressionTest`
// and `rolloutCheck` (required on a patch's `fix-` steps), and per release
// `patchGates` (required on a patch), `namedExceptions`, `routedOut` (to a
// version or "backlog") and `waivers` (a process rule set aside, by whom; one
// of PATCH_LIMITS also has `items` and `quote`).
// `caps.fixes` (required on a patch) counts a patch's user-visible `fix-` steps; a step with
// `"userVisible": false` is behaviour-preserving work (refactor, dead code,
// tests, docs) that rides without a slot, and once done it must record a
// patch-gate pass in its evidence (patchGatePassed).
// A done `gates-on-main` step records the commit the gates passed on in
// `outputs.commit`. A claim's lease is two hours (LEASE_MS), renewed while the
// step is worked.

import { createHash } from "node:crypto";
import { existsSync, readFileSync, statSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { SURFACES } from "./patch-gate.mjs";

/** A claim's lease: two hours, renewed while the step is worked. */
export const LEASE_MS = 2 * 60 * 60 * 1000;
export const STATUSES = [
  "pending",
  "claimed",
  "done",
  "blocked",
  "failed",
  "deferred",
];

const RELEASE_KEYS = {
  release: "required",
  plan: "required",
  previous: "optional",
  patchGates: "optional",
  caps: "optional",
  spent: "optional",
  train: "optional",
  namedExceptions: "optional",
  routedOut: "optional",
  runs: "optional",
  waivers: "optional",
  steps: "required",
};
const STEP_KEYS = {
  id: "required",
  dependsOn: "required",
  inputs: "required",
  doneCheck: "required",
  status: "required",
  claimedBy: "required",
  leaseUntil: "required",
  outputs: "required",
  evidence: "required",
  regressionTest: "optional",
  rolloutCheck: "optional",
  crossPlatform: "optional",
  userVisible: "optional",
};
const EXCEPTION_KEYS = [
  "issue",
  "pr",
  "what",
  "approvedBy",
  "adds",
  "consumerRow",
];
const ROUTED_KEYS = ["to", "issue", "why"];
/** What an agent run did for its PR. */
export const RUN_KINDS = [
  "implement",
  "review",
  "security",
  "mechanical",
  "plan",
  "doc",
];
/** A run's token counts. `cacheWriteTokens` are five-minute cache writes (or
 * every cache write, when a transcript does not split them) and
 * `cacheWrite1hTokens` one-hour ones, which are billed higher. */
const USAGE_KEYS = [
  "inputTokens",
  "cacheWriteTokens",
  "cacheWrite1hTokens",
  "cacheReadTokens",
  "outputTokens",
];
const RUN_KEYS = [
  "pr",
  "release",
  "step",
  "model",
  "kind",
  "startedAt",
  "transcriptHash",
  ...USAGE_KEYS,
];
/** A patch-gate id: `<surface>:<item>`, the surface one the gate reports. */
const SURFACE_NAMES = SURFACES.map(([name]) => name);
const WAIVER_KEYS = ["rule", "why", "approvedBy", "date", "items", "quote"];
/** The most user-visible fixes in one patch. */
export const FIX_LIMIT = 5;
/**
 * The two limits of a patch that its landing is held to (patch-landing.mjs). A
 * waiver of one names, in `items`, what goes past it (patch-gate ids, or the
 * `fix-` steps beyond the limit), and quotes the maintainer's yes in `quote`.
 */
export const PATCH_LIMITS = { gate: "patch gate", fixes: "five fixes" };
/** Where a fix routed out of a release goes: another release, or the backlog. */
export const BACKLOG = "backlog";
const isRouteTarget = (v) => v === BACKLOG || VERSION.test(String(v));
/** The step whose done record names the commit the release gates passed on. */
export const GATES_STEP = "gates-on-main";
/**
 * A minor's step near its end: main merged into its release branch
 * through a PR (scripts/release/sync-release-branch.mjs). Done, it records
 * that PR's number.
 */
export const SYNC_STEP = "sync-release-branch";
/** A commit a ledger names for good: a full SHA, or one of at least 10 characters. */
const RECORDED_SHA = /^[0-9a-f]{10,64}$/i;
/** A calendar date written YYYY-MM-DD, one that exists (not 2026-02-31). */
export const isDate = (v) =>
  /^\d{4}-\d{2}-\d{2}$/.test(String(v)) &&
  !Number.isNaN(Date.parse(v)) &&
  new Date(v).toISOString().slice(0, 10) === v;

const VERSION = /^\d+\.\d+\.\d+$/;
const ISO =
  /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2})$/;

const isObject = (v) =>
  v !== null && typeof v === "object" && !Array.isArray(v);
const isText = (v) => typeof v === "string" && v.trim() !== "";
const isIssue = (v) => Number.isInteger(v) && v > 0;

/** Whether a release version is a patch (its last number is not 0). */
export function isPatch(release) {
  return VERSION.test(release ?? "") && !release.endsWith(".0");
}

/** The user-visible fix steps of a patch, the ones that take a slot. */
export const fixSlots = (ledger) =>
  (Array.isArray(ledger?.steps) ? ledger.steps : []).filter(
    (s) => isObject(s) && /^fix-/.test(s.id ?? "") && s.userVisible !== false,
  );

/** Whether one evidence item records a patch-gate pass: an object with
 * `"patchGate": "pass"` and a `run` link. */
export function patchGatePassed(item) {
  return isObject(item) && item.patchGate === "pass" && isText(item.run);
}

/** The ledger's problems (empty when it holds) and warnings (never fatal).
 * `now` bounds a lease: one that ends more than LEASE_MS after it was not
 * written by a claim or a renewal. */
export function validate(ledger, { now = new Date() } = {}) {
  const problems = [];
  const warnings = [];
  const bad = (msg) => problems.push(msg);
  if (!isObject(ledger))
    return { problems: ["the ledger is not a JSON object"], warnings };

  for (const k of Object.keys(ledger)) {
    if (!(k in RELEASE_KEYS)) bad(`unknown key "${k}"`);
  }
  for (const [k, need] of Object.entries(RELEASE_KEYS)) {
    if (need === "required" && !(k in ledger)) bad(`missing "${k}"`);
  }
  if ("release" in ledger && !VERSION.test(String(ledger.release))) {
    bad(`release "${ledger.release}" is not a version such as 0.29.0`);
  }
  if ("plan" in ledger && !isText(ledger.plan)) bad("plan must be text");
  if ("previous" in ledger && !VERSION.test(String(ledger.previous))) {
    bad(`previous "${ledger.previous}" is not a version`);
  }
  const patch = isPatch(ledger.release);
  if ("patchGates" in ledger && !isText(ledger.patchGates)) {
    bad("patchGates must be text");
  }
  if (patch && !("patchGates" in ledger)) {
    bad(`${ledger.release} is a patch: it needs "patchGates"`);
  }
  for (const k of ["caps", "spent"]) {
    if (!(k in ledger)) continue;
    if (!isObject(ledger[k])) {
      bad(`${k} must be an object of numbers`);
      continue;
    }
    for (const [n, v] of Object.entries(ledger[k])) {
      if (typeof v !== "number" || !Number.isFinite(v) || v < 0) {
        bad(`${k}.${n} must be a number of at least 0`);
      }
    }
  }
  if ("train" in ledger) {
    const t = ledger.train;
    if (!isObject(t)) bad("train must be an object");
    else {
      if (!/^train\/\S+$/.test(String(t.branch))) {
        bad(`train.branch "${t.branch}" must name a train/ branch`);
      }
      if (!Array.isArray(t.boarded) || t.boarded.some((n) => !isIssue(n))) {
        bad("train.boarded must be a list of PR numbers");
      }
    }
  }
  if ("namedExceptions" in ledger) {
    if (!Array.isArray(ledger.namedExceptions)) {
      bad("namedExceptions must be a list");
    } else {
      for (const [i, e] of ledger.namedExceptions.entries()) {
        const at = `namedExceptions[${i}]`;
        if (!isObject(e)) {
          bad(`${at} must be an object`);
          continue;
        }
        for (const k of Object.keys(e)) {
          if (!EXCEPTION_KEYS.includes(k)) bad(`${at}: unknown key "${k}"`);
        }
        if (!isIssue(e.issue)) bad(`${at}.issue must be an issue number`);
        if (e.pr !== null && !isIssue(e.pr)) {
          bad(`${at}.pr must be a PR number or null`);
        }
        for (const k of ["what", "approvedBy", "consumerRow"]) {
          if (!isText(e[k])) bad(`${at}.${k} must be text`);
        }
        const adds = e.adds;
        if (
          !isText(adds) &&
          !(Array.isArray(adds) && adds.length && adds.every(isText))
        ) {
          bad(`${at}.adds must be text or a non-empty list of text`);
        }
      }
    }
  }
  if ("routedOut" in ledger) {
    if (!Array.isArray(ledger.routedOut)) bad("routedOut must be a list");
    else {
      for (const [i, r] of ledger.routedOut.entries()) {
        const at = `routedOut[${i}]`;
        if (!isObject(r)) {
          bad(`${at} must be an object`);
          continue;
        }
        for (const k of Object.keys(r)) {
          if (!ROUTED_KEYS.includes(k)) bad(`${at}: unknown key "${k}"`);
        }
        if (!isIssue(r.issue)) bad(`${at}.issue must be an issue number`);
        if (!isRouteTarget(r.to)) {
          bad(`${at}.to must be a version or "${BACKLOG}"`);
        }
        if (!isText(r.why)) bad(`${at}.why must be text`);
      }
    }
  }

  if ("runs" in ledger) {
    if (!Array.isArray(ledger.runs)) bad("runs must be a list");
    else {
      for (const [i, r] of ledger.runs.entries()) {
        const at = `runs[${i}]`;
        if (!isObject(r)) {
          bad(`${at} must be an object`);
          continue;
        }
        for (const k of Object.keys(r)) {
          if (!RUN_KEYS.includes(k)) bad(`${at}: unknown key "${k}"`);
        }
        if (!isIssue(r.pr)) bad(`${at}.pr must be a PR number`);
        if (!VERSION.test(String(r.release))) {
          bad(`${at}.release must be a version`);
        }
        if ("step" in r && !isText(r.step)) bad(`${at}.step must be text`);
        if (!isText(r.model)) bad(`${at}.model must be text`);
        if (!RUN_KINDS.includes(r.kind)) {
          bad(`${at}.kind "${r.kind}" is not one of ${RUN_KINDS.join(", ")}`);
        }
        if (
          !ISO.test(String(r.startedAt)) ||
          Number.isNaN(Date.parse(r.startedAt))
        ) {
          bad(`${at}.startedAt must be an ISO 8601 time with a zone`);
        }
        if (
          "transcriptHash" in r &&
          !/^[0-9a-f]{64}$/.test(String(r.transcriptHash))
        ) {
          bad(`${at}.transcriptHash must be a sha256`);
        }
        for (const k of USAGE_KEYS) {
          if (k in r && !(Number.isInteger(r[k]) && r[k] >= 0)) {
            bad(`${at}.${k} must be a whole number of at least 0`);
          }
        }
      }
    }
  }

  if ("waivers" in ledger) {
    if (!Array.isArray(ledger.waivers)) bad("waivers must be a list");
    else {
      for (const [i, w] of ledger.waivers.entries()) {
        const at = `waivers[${i}]`;
        if (!isObject(w)) {
          bad(`${at} must be an object`);
          continue;
        }
        for (const k of Object.keys(w)) {
          if (!WAIVER_KEYS.includes(k)) bad(`${at}: unknown key "${k}"`);
        }
        for (const k of ["rule", "why", "approvedBy"]) {
          if (!isText(w[k])) bad(`${at}.${k} must be text`);
        }
        const limit = Object.values(PATCH_LIMITS).includes(w.rule);
        if ((limit || "quote" in w) && !isText(w.quote)) {
          bad(`${at}.quote must be the maintainer's words`);
        }
        if (
          (limit || "items" in w) &&
          !(Array.isArray(w.items) && w.items.length && w.items.every(isText))
        ) {
          bad(`${at}.items must list what goes past the rule`);
        }
        if (!isDate(w.date)) {
          bad(`${at}.date must be a date such as 2026-12-20`);
        }
      }
    }
  }

  const steps = Array.isArray(ledger.steps) ? ledger.steps : [];
  if ("steps" in ledger && !Array.isArray(ledger.steps))
    bad("steps must be a list");
  const ids = new Set();
  for (const [i, s] of steps.entries()) {
    const at = isObject(s) && isText(s.id) ? `step ${s.id}` : `steps[${i}]`;
    if (!isObject(s)) {
      bad(`${at} must be an object`);
      continue;
    }
    for (const k of Object.keys(s)) {
      if (!(k in STEP_KEYS)) bad(`${at}: unknown key "${k}"`);
    }
    for (const [k, need] of Object.entries(STEP_KEYS)) {
      if (need === "required" && !(k in s)) bad(`${at}: missing "${k}"`);
    }
    if (!isText(s.id)) bad(`${at}.id must be text`);
    else if (ids.has(s.id)) bad(`${at} is listed twice`);
    else ids.add(s.id);
    if (!Array.isArray(s.dependsOn) || !s.dependsOn.every(isText)) {
      bad(`${at}.dependsOn must be a list of step ids`);
    }
    if ("inputs" in s && !isObject(s.inputs))
      bad(`${at}.inputs must be an object`);
    if ("outputs" in s && !isObject(s.outputs))
      bad(`${at}.outputs must be an object`);
    if ("doneCheck" in s && !isText(s.doneCheck))
      bad(`${at}.doneCheck must be text`);
    if ("evidence" in s) {
      if (
        !Array.isArray(s.evidence) ||
        !s.evidence.every((e) => isText(e) || isObject(e))
      ) {
        bad(`${at}.evidence must be a list of links or objects`);
      }
    }
    for (const k of ["regressionTest", "rolloutCheck"]) {
      if (k in s && !isText(s[k])) bad(`${at}.${k} must be text`);
      if (patch && /^fix-/.test(s.id ?? "") && !(k in s)) {
        bad(`${at}: a patch's fix step needs "${k}"`);
      }
    }
    if ("userVisible" in s) {
      if (typeof s.userVisible !== "boolean") {
        bad(`${at}.userVisible must be true or false`);
      } else if (!patch || !/^fix-/.test(s.id ?? "")) {
        bad(`${at}.userVisible is only for a patch's fix- steps`);
      } else if (
        !s.userVisible &&
        s.status === "done" &&
        !(Array.isArray(s.evidence) && s.evidence.some(patchGatePassed))
      ) {
        bad(
          `${at} is not user-visible, so it rides without a fix slot only if it records a patch-gate pass in its evidence ({"patchGate": "pass"})`,
        );
      }
    }
    if ("crossPlatform" in s && typeof s.crossPlatform !== "boolean") {
      bad(`${at}.crossPlatform must be true or false`);
    }
    if (
      s.id === GATES_STEP &&
      s.status === "done" &&
      !RECORDED_SHA.test(String(s.outputs?.commit ?? ""))
    ) {
      bad(
        `${at} is done but records no outputs.commit: name the commit the gates passed on (a full SHA, or at least 10 characters)`,
      );
    }
    if (
      s.id === SYNC_STEP &&
      s.status === "done" &&
      !(Number.isInteger(s.outputs?.pr) && s.outputs.pr > 0)
    ) {
      bad(
        `${at} is done but records no outputs.pr: name the PR that merges main into the release branch`,
      );
    }
    if ("status" in s && !STATUSES.includes(s.status)) {
      bad(`${at}.status "${s.status}" is not one of ${STATUSES.join(", ")}`);
    }
    if (
      s.claimedBy !== null &&
      s.claimedBy !== undefined &&
      !isText(s.claimedBy)
    ) {
      bad(`${at}.claimedBy must be text or null`);
    }
    if (s.leaseUntil !== null && s.leaseUntil !== undefined) {
      const t = Date.parse(s.leaseUntil);
      if (!ISO.test(String(s.leaseUntil)) || Number.isNaN(t)) {
        bad(
          `${at}.leaseUntil "${s.leaseUntil}" is not an ISO 8601 time with a zone`,
        );
      } else if (t - now.getTime() > LEASE_MS + 60_000) {
        bad(
          `${at}.leaseUntil ${s.leaseUntil} is more than two hours after ${now.toISOString()}: a lease is two hours, renewed while working`,
        );
      }
    }
    if (s.status === "claimed") {
      if (!isText(s.claimedBy)) bad(`${at} is claimed but names no claimedBy`);
      if (s.leaseUntil === null)
        warnings.push(`${at} is claimed with no lease`);
    } else if (s.status === "pending" && (s.claimedBy || s.leaseUntil)) {
      bad(`${at} is pending but carries a claim`);
    }
  }
  // A patch's fixes cap counts only its user-visible fix steps.
  const slots = fixSlots(ledger).length;
  if (patch && !Number.isFinite(ledger.caps?.fixes)) {
    bad(`${ledger.release} is a patch: it needs "caps.fixes"`);
  } else if (patch && slots > ledger.caps.fixes) {
    bad(
      `${slots} user-visible fix steps exceed caps.fixes ${ledger.caps.fixes}; mark behaviour-preserving ones "userVisible": false, or route the rest out`,
    );
  }
  // Dependencies: a step of this ledger, or `<version>/<step>` in another.
  const deps = new Map();
  for (const s of steps) {
    if (!isObject(s) || !isText(s.id) || !Array.isArray(s.dependsOn)) continue;
    const local = [];
    for (const d of s.dependsOn) {
      if (typeof d !== "string") continue;
      const other = /^(\d+\.\d+\.\d+)\/(\S+)$/.exec(d);
      if (other) {
        if (other[1] === ledger.release)
          bad(`step ${s.id}: write "${other[2]}", not "${d}"`);
        continue;
      }
      if (!ids.has(d))
        bad(`step ${s.id} depends on "${d}", which is not a step`);
      else local.push(d);
    }
    deps.set(s.id, local);
    const byId = new Map(steps.filter(isObject).map((x) => [x.id, x]));
    if (s.status === "done" || s.status === "claimed") {
      const open = local.filter((d) => byId.get(d)?.status !== "done");
      if (open.length) {
        bad(`step ${s.id} is ${s.status} but ${open.join(", ")} is not done`);
      }
    }
  }
  const cycle = findCycle(deps);
  if (cycle)
    bad(`the steps depend on each other in a cycle: ${cycle.join(" → ")}`);
  return { problems, warnings };
}

/** A dependency cycle among the steps, as a path of ids, or null. */
export function findCycle(deps) {
  const state = new Map();
  const stack = [];
  const visit = (id) => {
    if (state.get(id) === "done") return null;
    if (state.get(id) === "open")
      return [...stack.slice(stack.indexOf(id)), id];
    state.set(id, "open");
    stack.push(id);
    for (const d of deps.get(id) ?? []) {
      const c = visit(d);
      if (c) return c;
    }
    stack.pop();
    state.set(id, "done");
    return null;
  };
  for (const id of deps.keys()) {
    const c = visit(id);
    if (c) return c;
  }
  return null;
}

const CAP_TEXT = {
  fixes: (n) => `at most ${n} user-visible fix${n === 1 ? "" : "es"}`,
  patchesPerDay: (n) => (n === 1 ? "one patch a day" : `${n} patches a day`),
  linuxMinutes: (n) => `${n} Linux minutes`,
  crossPlatformMinutes: (n) => `${n} macOS and Windows minutes`,
  concurrentAgents: (n) => `${n} concurrent agents`,
  toolCalls: (n) => `${n} tool calls`,
};
const capText = (k, n) => (CAP_TEXT[k] ? CAP_TEXT[k](n) : `${k} ${n}`);
const stop = (text) => (/[.!?]$/.test(text) ? text : `${text}.`);
const cell = (text) => String(text).replace(/\|/g, "\\|").replace(/\n/g, " ");

/** SUMMARY.md, from the ledger. */
export function summary(ledger) {
  const kind = isPatch(ledger.release) ? "patch" : "release";
  const out = [`# ${ledger.release} ${kind} ledger`, ""];
  out.push(
    [
      ledger.previous ? `Previous release: ${ledger.previous}.` : null,
      `Plan: ${stop(ledger.plan)}`,
    ]
      .filter(Boolean)
      .join(" "),
  );
  const caps = Object.entries(ledger.caps ?? {}).filter(([, n]) => n > 0);
  const limits = [
    ledger.patchGates ? `Patch gates: ${stop(ledger.patchGates)}` : null,
    caps.length
      ? `Caps: ${caps.map(([k, n]) => capText(k, n)).join(", ")}.`
      : null,
  ].filter(Boolean);
  if (limits.length) out.push("", limits.join(" "));
  const spent = Object.entries(ledger.spent ?? {}).filter(([, n]) => n > 0);
  if (spent.length) {
    out.push("", `Spent: ${spent.map(([k, n]) => capText(k, n)).join(", ")}.`);
  }
  if (ledger.train) {
    const b = ledger.train.boarded ?? [];
    out.push(
      "",
      `Train: \`${ledger.train.branch}\`, ${b.length ? `boarded ${b.map((n) => `#${n}`).join(", ")}` : "nothing boarded yet"}.`,
    );
  }
  if (ledger.namedExceptions?.length) {
    out.push("", "## Named exceptions", "");
    for (const e of ledger.namedExceptions) {
      const adds = Array.isArray(e.adds) ? e.adds.join("; ") : e.adds;
      out.push(
        `- #${e.issue}: ${stop(e.what)} Approved by ${stop(e.approvedBy)} ` +
          `Adds: ${stop(adds)} Consumer row: ${stop(e.consumerRow)}`,
      );
    }
  }
  if (ledger.routedOut?.length) {
    out.push("", "## Routed out", "");
    for (const r of ledger.routedOut) {
      out.push(`- #${r.issue} to ${r.to}: ${stop(r.why)}`);
    }
  }
  if (ledger.waivers?.length) {
    out.push("", "## Waivers", "");
    for (const w of ledger.waivers) {
      out.push(
        `- ${w.rule}: waived, ${stop(w.why)} Approved by ${w.approvedBy} on ${w.date}${w.quote ? `: "${w.quote}"` : ""}.${w.items ? ` Covers: ${w.items.join("; ")}.` : ""}`,
      );
    }
  }
  out.push(
    "",
    "## Steps",
    "",
    "| Step | Depends on | Status | Done when |",
    "|---|---|---|---|",
  );
  for (const s of ledger.steps ?? []) {
    out.push(
      `| ${cell(s.id)} | ${s.dependsOn?.length ? cell(s.dependsOn.join(", ")) : "—"} | ` +
        `${cell(s.status)} | ${cell(s.doneCheck)} |`,
    );
  }
  out.push(
    "",
    "Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.",
  );
  return `${out.join("\n")}\n`;
}

/** The ledger file a CLI argument names: the file, or ledger.json in a directory. */
export function ledgerPath(arg = ".") {
  return existsSync(arg) && statSync(arg).isDirectory()
    ? path.join(arg, "ledger.json")
    : arg;
}

/** A refused write: the message names what to fix. */
export class LedgerError extends Error {}

const SHA = /^[0-9a-f]{7,40}$/i;

function stepNamed(ledger, id) {
  const step = (ledger.steps ?? []).find((s) => s.id === id);
  if (!step) {
    throw new LedgerError(
      `no step "${id}"; the steps are ${(ledger.steps ?? []).map((s) => s.id).join(", ")}`,
    );
  }
  return step;
}

/** The ledger with `step` claimed by `by` for a lease from `now`. A pending
 * step, or one whose lease has expired, may be claimed; the claimant renews
 * its own live claim. */
export function claim(ledger, id, { by, now = new Date() }) {
  if (!isText(by)) throw new LedgerError("claim needs --by <name>");
  const next = structuredClone(ledger);
  const step = stepNamed(next, id);
  if (step.status === "claimed") {
    const live = step.leaseUntil && Date.parse(step.leaseUntil) > now.getTime();
    if (live && step.claimedBy !== by) {
      throw new LedgerError(
        `step ${id} is claimed by ${step.claimedBy} until ${step.leaseUntil}`,
      );
    }
  } else if (step.status !== "pending") {
    throw new LedgerError(`step ${id} is ${step.status}, not pending`);
  }
  step.status = "claimed";
  step.claimedBy = by;
  step.leaseUntil = new Date(now.getTime() + LEASE_MS).toISOString();
  return next;
}

/** The ledger with `step` done: its claim cleared, `pr`, `mergeCommit` and
 * `commit` recorded under outputs (where the schema keeps them), and each
 * `evidence` text appended. */
export function markDone(
  ledger,
  id,
  { pr, merge, commit, evidence = [], by, now = new Date() } = {},
) {
  const next = structuredClone(ledger);
  const step = stepNamed(next, id);
  if (step.status === "done")
    throw new LedgerError(`step ${id} is already done`);
  // One writer per step: a live claim by another run is not this run's to close.
  if (
    step.status === "claimed" &&
    step.leaseUntil &&
    Date.parse(step.leaseUntil) > now.getTime() &&
    step.claimedBy !== by
  ) {
    throw new LedgerError(
      `step ${id} is claimed by ${step.claimedBy} until ${step.leaseUntil}; pass --by ${step.claimedBy} to record it as that run`,
    );
  }
  step.outputs ??= {};
  step.evidence ??= [];
  if (pr !== undefined) {
    if (!/^\d+$/.test(String(pr)) || Number(pr) < 1) {
      throw new LedgerError(`--pr ${pr} is not a PR number`);
    }
    step.outputs.pr = Number(pr);
  }
  for (const [flag, key, value] of [
    ["--merge", "mergeCommit", merge],
    ["--commit", "commit", commit],
  ]) {
    if (value === undefined) continue;
    if (!SHA.test(String(value))) {
      throw new LedgerError(`${flag} ${value} is not a commit SHA`);
    }
    step.outputs[key] = value;
  }
  for (const e of evidence) {
    if (!isText(e)) throw new LedgerError("--evidence needs text");
    step.evidence.push(e);
  }
  step.status = "done";
  step.claimedBy = null;
  step.leaseUntil = null;
  return next;
}

/** The ledger with fix `issue` recorded as routed out to release `to`. */
export function routeOut(ledger, issue, { to, why }) {
  if (!/^\d+$/.test(String(issue)) || Number(issue) < 1) {
    throw new LedgerError(`${issue} is not an issue number`);
  }
  if (!isRouteTarget(to)) {
    throw new LedgerError(
      `route-out needs --to <version>, such as 0.29.0, or --to ${BACKLOG}`,
    );
  }
  if (!isText(why)) throw new LedgerError("route-out needs --why <text>");
  if (to === ledger.release) {
    throw new LedgerError(
      `#${issue} cannot be routed out to ${to}, this release`,
    );
  }
  const next = structuredClone(ledger);
  next.routedOut ??= [];
  if (next.routedOut.some((r) => r.issue === Number(issue))) {
    throw new LedgerError(`#${issue} is already routed out`);
  }
  next.routedOut.push({ to, issue: Number(issue), why });
  return next;
}

/** Whether `id` is a patch-gate id: `<surface>:<item>` with a known surface. */
export function isGateId(id) {
  const m = /^([a-z][a-z0-9-]*):(.+)$/.exec(String(id));
  return Boolean(m && SURFACE_NAMES.includes(m[1]) && m[2].trim() !== "");
}

/** The ledger with a named exception appended, once its PR passed review:
 * each `adds` id must be a patch-gate id no exception already lists. */
export function except(
  ledger,
  { issue, pr, approvedBy, what, consumerRow, adds = [] },
) {
  const number = (flag, v) => {
    if (!/^\d+$/.test(String(v)) || Number(v) < 1) {
      throw new LedgerError(`except needs ${flag} <number>, not ${v}`);
    }
    return Number(v);
  };
  const entry = {
    issue: number("--issue", issue),
    pr: number("--pr", pr),
    what,
    approvedBy,
    adds,
    consumerRow,
  };
  for (const [flag, v] of [
    ["--approved-by", approvedBy],
    ["--what", what],
    ["--consumer-row", consumerRow],
  ]) {
    if (!isText(v)) throw new LedgerError(`except needs ${flag} <text>`);
  }
  if (!adds.length) {
    throw new LedgerError("except needs at least one --add <surface>:<id>");
  }
  const listed = new Set(
    (ledger.namedExceptions ?? []).flatMap((e) =>
      Array.isArray(e.adds) ? e.adds : [],
    ),
  );
  const seen = new Set();
  for (const id of adds) {
    if (!isGateId(id)) {
      throw new LedgerError(
        `--add "${id}" is not a patch-gate id: write <surface>:<item>, the surface one of ${SURFACE_NAMES.join(", ")}`,
      );
    }
    if (listed.has(id) || seen.has(id)) {
      throw new LedgerError(`--add "${id}" is already a named exception's add`);
    }
    seen.add(id);
  }
  const next = structuredClone(ledger);
  (next.namedExceptions ??= []).push(entry);
  return next;
}

/** The token usage of a Claude Code transcript (JSONL): the sum, over each
 * assistant message, of its `message.usage`. A message streamed as several
 * lines repeats its id, so each id counts once, with its last usage. Cache
 * writes are split into five-minute and one-hour ones when the usage carries
 * `cache_creation`; otherwise all count as five-minute. Only the totals, the
 * first timestamp and `transcriptHash` come back, never the content:
 * `transcriptHash` is a sha256 of the session id and the first message id,
 * which tells a transcript already recorded without naming it. */
export function transcriptUsage(text) {
  const byId = new Map();
  let startedAt;
  let sessionId;
  let firstId;
  let anonymous = 0;
  for (const line of text.split("\n")) {
    if (!line.trim()) continue;
    let entry;
    try {
      entry = JSON.parse(line);
    } catch {
      continue;
    }
    if (!startedAt && isText(entry?.timestamp)) startedAt = entry.timestamp;
    if (!sessionId && isText(entry?.sessionId)) sessionId = entry.sessionId;
    const usage = entry?.message?.usage;
    if (entry?.type !== "assistant" || !isObject(usage)) continue;
    const id = entry.message.id ?? `#${anonymous++}`;
    firstId ??= id;
    byId.set(id, usage);
  }
  const count = (n) => (Number.isInteger(n) && n > 0 ? n : 0);
  const totals = Object.fromEntries(USAGE_KEYS.map((k) => [k, 0]));
  for (const u of byId.values()) {
    totals.inputTokens += count(u.input_tokens);
    totals.cacheReadTokens += count(u.cache_read_input_tokens);
    totals.outputTokens += count(u.output_tokens);
    const split = u.cache_creation;
    if (
      isObject(split) &&
      ("ephemeral_5m_input_tokens" in split ||
        "ephemeral_1h_input_tokens" in split)
    ) {
      totals.cacheWriteTokens += count(split.ephemeral_5m_input_tokens);
      totals.cacheWrite1hTokens += count(split.ephemeral_1h_input_tokens);
    } else {
      totals.cacheWriteTokens += count(u.cache_creation_input_tokens);
    }
  }
  const transcriptHash = firstId
    ? createHash("sha256")
        .update(`${sessionId ?? ""}\n${firstId}`)
        .digest("hex")
    : undefined;
  return { usage: totals, startedAt, transcriptHash, messages: byId.size };
}

/** The ledger with one agent run appended to `runs`. */
export function recordRun(
  ledger,
  { pr, kind, model, step, usage, startedAt, transcriptHash, now = new Date() },
) {
  if (!/^\d+$/.test(String(pr)) || Number(pr) < 1) {
    throw new LedgerError(`run needs --pr <number>, not ${pr}`);
  }
  if (!RUN_KINDS.includes(kind)) {
    throw new LedgerError(`run needs --kind, one of ${RUN_KINDS.join(", ")}`);
  }
  if (!isText(model)) throw new LedgerError("run needs --model <model id>");
  if (step !== undefined) stepNamed(ledger, step);
  if (
    transcriptHash !== undefined &&
    (ledger.runs ?? []).some((r) => r.transcriptHash === transcriptHash)
  ) {
    throw new LedgerError(
      "this transcript is already recorded (a run has its transcriptHash)",
    );
  }
  const run = {
    pr: Number(pr),
    release: ledger.release,
    ...(step !== undefined ? { step } : {}),
    model,
    kind,
    startedAt: new Date(startedAt ?? now).toISOString(),
    ...(transcriptHash !== undefined ? { transcriptHash } : {}),
    ...(usage ?? {}),
  };
  const next = structuredClone(ledger);
  (next.runs ??= []).push(run);
  return next;
}

// Dollars per million tokens, from Anthropic's list prices as of 2026-12-20.
// A five-minute cache write is billed at 1.25 times the input price and a
// one-hour one at 2 times. A cache read is listed at 0.05 times input for
// these models; 0.1 times is only the fallback for a row that omits it.
// --prices <file> replaces this table: the same shape, keyed by model id. A
// row needs `input`; a missing field takes its ratio to `input` (output 5x).
export const DEFAULT_PRICES = {
  "claude-opus-5-5": {
    input: 4,
    output: 20,
    cacheRead: 0.2,
    cacheWrite: 5,
    cacheWrite1h: 8,
  },
  "claude-sonnet-5-5": {
    input: 2,
    output: 10,
    cacheRead: 0.1,
    cacheWrite: 2.5,
    cacheWrite1h: 4,
  },
};
const PRICE_RATIOS = {
  output: 5,
  cacheRead: 0.1,
  cacheWrite: 1.25,
  cacheWrite1h: 2,
};

/** The price row for a model id: an exact key, else the longest key the id
 * extends at a `-` or `[` (claude-opus-5-5-20261201, claude-opus-5-5[1m]),
 * never one it merely starts with (claude-opus-5-50). */
function priceFor(prices, model) {
  const id = String(model);
  if (Object.hasOwn(prices, id)) return prices[id];
  const key = Object.keys(prices)
    .filter((k) => id.startsWith(`${k}-`) || id.startsWith(`${k}[`))
    .sort((a, b) => b.length - a.length)[0];
  return key ? prices[key] : undefined;
}

/** A complete price row for a model: every field, a missing one taken from
 * its ratio to `input`. Throws on an unknown model or a bad row. */
function fullPrice(prices, model) {
  const p = priceFor(prices, model);
  if (!isObject(p)) {
    throw new LedgerError(
      `no price for model "${model}"; add it with --prices <file>`,
    );
  }
  const price = (v) => typeof v === "number" && Number.isFinite(v) && v >= 0;
  if (!price(p.input)) {
    throw new LedgerError(`the price for "${model}" needs an input price`);
  }
  const row = { input: p.input };
  for (const [k, ratio] of Object.entries(PRICE_RATIOS)) {
    if (k in p && !price(p[k])) {
      throw new LedgerError(`the price for "${model}" has a bad ${k}`);
    }
    row[k] = k in p ? p[k] : p.input * ratio;
  }
  return row;
}

/** The dollar cost of one run, or null when it records no usage. Throws on a
 * model with no price. */
export function runCost(run, prices = DEFAULT_PRICES) {
  if (!USAGE_KEYS.some((k) => k in run)) return null;
  const p = fullPrice(prices, run.model);
  return (
    ((run.inputTokens ?? 0) * p.input +
      (run.cacheWriteTokens ?? 0) * p.cacheWrite +
      (run.cacheWrite1hTokens ?? 0) * p.cacheWrite1h +
      (run.cacheReadTokens ?? 0) * p.cacheRead +
      (run.outputTokens ?? 0) * p.output) /
    1e6
  );
}

/** The ledger's runs priced: totals per PR and per kind, and the runs that
 * record no usage. Throws on a model with no price. */
export function cost(ledger, prices = DEFAULT_PRICES) {
  const byPr = new Map();
  const byKind = new Map();
  let total = 0;
  const unpriced = [];
  for (const run of ledger.runs ?? []) {
    const c = runCost(run, prices);
    if (c === null) {
      unpriced.push(run);
      continue;
    }
    total += c;
    byPr.set(run.pr, (byPr.get(run.pr) ?? 0) + c);
    byKind.set(run.kind, (byKind.get(run.kind) ?? 0) + c);
  }
  return { byPr, byKind, total, unpriced };
}

/** The cost report `ledger.mjs cost` prints. */
export function formatCost(ledger, report) {
  const usd = (n) => `$${n.toFixed(2)}`;
  const out = [
    `${ledger.release}: ${usd(report.total)} over ${(ledger.runs ?? []).length - report.unpriced.length} priced runs`,
  ];
  out.push("", "Per PR:");
  for (const [pr, c] of [...report.byPr].sort((a, b) => b[1] - a[1])) {
    out.push(`  #${pr}  ${usd(c)}`);
  }
  out.push("", "Per kind:");
  for (const [kind, c] of [...report.byKind].sort((a, b) => b[1] - a[1])) {
    out.push(`  ${kind}  ${usd(c)}`);
  }
  if (report.unpriced.length) {
    out.push(
      "",
      `Not priced (no usage recorded): ${report.unpriced.length} run${report.unpriced.length === 1 ? "" : "s"}`,
    );
  }
  return out.join("\n");
}

/** The commit-and-push command the release-run skill gives for a ledger write. */
export function commitCommand(ledger, dir, what) {
  const v = ledger.release.replaceAll(".", "");
  const q = (x) => `'${String(x).replaceAll("'", "'\\''")}'`;
  return [
    `git -C ${q(dir)} add ledger.json SUMMARY.md &&`,
    `  git -C ${q(dir)} commit -m ${q(`ledger: ${what} [skip ci]`)} &&`,
    `  git -C ${q(dir)} push origin HEAD:refs/heads/release-state/${v}`,
  ].join("\n");
}

const WRITE_COMMANDS = ["claim", "done", "route-out", "except", "run"];
/** Write commands whose first positional is the ledger, not a step or issue. */
const LEDGER_FIRST = ["except", "run"];
const VALUE_FLAGS = [
  "now",
  "by",
  "pr",
  "merge",
  "commit",
  "evidence",
  "to",
  "why",
  "issue",
  "approved-by",
  "what",
  "consumer-row",
  "add",
  "kind",
  "model",
  "step",
  "usage-from",
  "prices",
];
const REPEATED = { evidence: "evidence", add: "add" };

/** Split argv into positionals and flags; --evidence and --add may repeat. */
function parseArgs(rest) {
  const positional = [];
  const flags = {};
  for (let i = 0; i < rest.length; i++) {
    const a = rest[i];
    if (a === "--check") flags.check = true;
    else if (a.startsWith("--")) {
      const name = a.slice(2);
      if (!VALUE_FLAGS.includes(name))
        throw new LedgerError(`unknown flag ${a}`);
      const value = rest[++i];
      if (value === undefined) {
        throw new LedgerError(`${a} needs a value`);
      }
      if (name in REPEATED) (flags[name] ??= []).push(value);
      else flags[name] = value;
    } else positional.push(a);
  }
  return { positional, flags };
}

function write(command, ledger, positional, flags, now) {
  if (command === "except") {
    const next = except(ledger, {
      issue: flags.issue,
      pr: flags.pr,
      approvedBy: flags["approved-by"],
      what: flags.what,
      consumerRow: flags["consumer-row"],
      adds: flags.add,
    });
    return { next, what: `named exception #${flags.issue}` };
  }
  if (command === "run") {
    let read = {};
    if (flags["usage-from"] !== undefined) {
      let text;
      try {
        text = readFileSync(flags["usage-from"], "utf8");
      } catch (error) {
        throw new LedgerError(`cannot read --usage-from: ${error.message}`);
      }
      read = transcriptUsage(text);
      if (!read.messages) {
        throw new LedgerError(
          "--usage-from holds no assistant message with usage",
        );
      }
    }
    const next = recordRun(ledger, {
      pr: flags.pr,
      kind: flags.kind,
      model: flags.model,
      step: flags.step,
      usage: read.usage,
      startedAt: read.startedAt,
      transcriptHash: read.transcriptHash,
      now,
    });
    return { next, what: `${flags.kind} run on #${flags.pr}` };
  }
  const [first] = positional;
  if (!first)
    throw new LedgerError(
      `${command} needs a ${command === "route-out" ? "issue number" : "step"}`,
    );
  let next;
  let what;
  if (command === "claim") {
    next = claim(ledger, first, { by: flags.by, now });
    what = `claim ${first}`;
  } else if (command === "done") {
    next = markDone(ledger, first, {
      pr: flags.pr,
      merge: flags.merge,
      commit: flags.commit,
      evidence: flags.evidence,
      by: flags.by,
      now,
    });
    what = `${first} done`;
  } else {
    next = routeOut(ledger, first, flags);
    what = `route #${first} out to ${flags.to}`;
  }
  return { next, what };
}

function main(argv) {
  const [command, ...rest] = argv;
  if (!["validate", "summary", "cost", ...WRITE_COMMANDS].includes(command)) {
    console.error(
      "usage: ledger.mjs validate|summary [<ledger.json or dir>] [--now <ISO>] [--check]\n" +
        "       ledger.mjs claim <step> --by <name> [<dir>]\n" +
        "       ledger.mjs done <step> [--pr N] [--merge <sha>] [--commit <sha>] [--evidence <text>] [<dir>]\n" +
        "       ledger.mjs route-out <issue> --to <version|backlog> --why <text> [<dir>]\n" +
        "       ledger.mjs except [<dir>] --issue N --pr N --approved-by <login> --what <text> --consumer-row <text> --add <surface>:<id>...\n" +
        "       ledger.mjs run [<dir>] --pr N --kind <kind> --model <id> [--step <step>] [--usage-from <transcript.jsonl>]\n" +
        "       ledger.mjs cost [<ledger.json or dir>] [--prices <prices.json>]",
    );
    return 1;
  }
  let parsed;
  try {
    parsed = parseArgs(rest);
  } catch (error) {
    console.error(`ledger: ${error.message}`);
    return 1;
  }
  const { positional, flags } = parsed;
  const now = flags.now ? new Date(flags.now) : new Date();
  if (Number.isNaN(now.getTime())) {
    console.error(`ledger: --now ${flags.now} is not a time`);
    return 1;
  }
  const writing = WRITE_COMMANDS.includes(command);
  const target =
    writing && !LEDGER_FIRST.includes(command) ? positional[1] : positional[0];
  const file = ledgerPath(target ?? ".");
  let ledger;
  try {
    ledger = JSON.parse(readFileSync(file, "utf8"));
  } catch (error) {
    console.error(`ledger: cannot read ${file}: ${error.message}`);
    return 1;
  }
  if (writing) {
    let result;
    try {
      result = write(command, ledger, positional, flags, now);
    } catch (error) {
      if (!(error instanceof LedgerError)) throw error;
      console.error(`ledger: ${error.message}`);
      return 1;
    }
    const { problems } = validate(result.next, { now });
    if (problems.length) {
      console.error(
        `${command} would leave ${file} not holding; nothing written:`,
      );
      for (const p of problems) console.error(`  ${p}`);
      return 1;
    }
    const dir = path.dirname(file);
    writeFileSync(file, `${JSON.stringify(result.next, null, 2)}\n`);
    writeFileSync(path.join(dir, "SUMMARY.md"), summary(result.next));
    console.log(`wrote ${file} and SUMMARY.md; commit and push with:\n`);
    console.log(commitCommand(result.next, path.resolve(dir), result.what));
    console.log(
      "\nIf the push is rejected, fetch and re-read: a rejected claim is never rebased (release-run skill, 'Every ledger write').",
    );
    return 0;
  }
  if (command === "cost") {
    let prices = DEFAULT_PRICES;
    if (flags.prices !== undefined) {
      try {
        prices = JSON.parse(readFileSync(flags.prices, "utf8"));
      } catch (error) {
        console.error(`ledger: cannot read --prices: ${error.message}`);
        return 1;
      }
    }
    let report;
    try {
      report = cost(ledger, prices);
    } catch (error) {
      if (!(error instanceof LedgerError)) throw error;
      console.error(`ledger: ${error.message}`);
      return 1;
    }
    console.log(formatCost(ledger, report));
    return 0;
  }
  if (command === "validate") {
    const { problems, warnings } = validate(ledger, { now });
    for (const w of warnings) console.error(`warning: ${w}`);
    if (problems.length) {
      console.error(`${file} does not hold:`);
      for (const p of problems) console.error(`  ${p}`);
      return 1;
    }
    console.log(`${file}: ${ledger.steps.length} steps, valid`);
    return 0;
  }
  if (validate(ledger).problems.length) {
    console.error(`${file} does not hold; run validate`);
    return 1;
  }
  const out = path.join(path.dirname(file), "SUMMARY.md");
  const text = summary(ledger);
  if (flags.check) {
    const have = existsSync(out) ? readFileSync(out, "utf8") : "";
    if (have !== text) {
      console.error(`${out} is stale: run ledger.mjs summary`);
      return 1;
    }
    console.log(`${out} is current`);
    return 0;
  }
  writeFileSync(out, text);
  console.log(`wrote ${out}`);
  return 0;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  process.exit(main(process.argv.slice(2)));
}
