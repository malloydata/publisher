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
// `validate` checks the file against the schema below and exits 1, listing
// every problem, when it does not hold: run it before each ledger commit, so a
// malformed write never reaches the branch. `summary` writes SUMMARY.md beside
// the ledger from it; with --check it writes nothing and exits 1 when the
// summary on disk is not the one the ledger gives.
//
// The schema is the release-run skill's shape plus, per step, `regressionTest`
// and `rolloutCheck` (required on a patch's `fix-` steps), and per release
// `patchGates` (required on a patch), `namedExceptions` and `routedOut`.
// `caps.fixes` (required on a patch) counts a patch's user-visible `fix-` steps; a step with
// `"userVisible": false` is behaviour-preserving work (refactor, dead code,
// tests, docs) that rides without a slot, and once done it must record a
// patch-gate pass in its evidence (patchGatePassed).
// A claim's lease is two hours (LEASE_MS), renewed while the step is worked.

import { existsSync, readFileSync, statSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

/** A claim's lease: two hours, renewed while the step is worked. */
export const LEASE_MS = 2 * 60 * 60 * 1000;
export const STATUSES = ["pending", "claimed", "done", "blocked", "failed"];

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
        if (!VERSION.test(String(r.to))) bad(`${at}.to must be a version`);
        if (!isText(r.why)) bad(`${at}.why must be text`);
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
  const slots = steps.filter(
    (s) => isObject(s) && /^fix-/.test(s.id ?? "") && s.userVisible !== false,
  ).length;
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

function main(argv) {
  const [command, ...rest] = argv;
  const opt = (name) => {
    const i = rest.indexOf(`--${name}`);
    return i === -1 ? undefined : rest[i + 1];
  };
  const positional = rest.filter(
    (a, i) => !a.startsWith("--") && rest[i - 1] !== "--now",
  );
  if (command !== "validate" && command !== "summary") {
    console.error(
      "usage: ledger.mjs validate|summary [<ledger.json or dir>] [--now <ISO>] [--check]",
    );
    return 1;
  }
  const file = ledgerPath(positional[0] ?? ".");
  let ledger;
  try {
    ledger = JSON.parse(readFileSync(file, "utf8"));
  } catch (error) {
    console.error(`ledger: cannot read ${file}: ${error.message}`);
    return 1;
  }
  if (command === "validate") {
    const now = opt("now") ? new Date(opt("now")) : new Date();
    if (Number.isNaN(now.getTime())) {
      console.error(`ledger: --now ${opt("now")} is not a time`);
      return 1;
    }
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
  const target = path.join(path.dirname(file), "SUMMARY.md");
  const text = summary(ledger);
  if (rest.includes("--check")) {
    const have = existsSync(target) ? readFileSync(target, "utf8") : "";
    if (have !== text) {
      console.error(`${target} is stale: run ledger.mjs summary`);
      return 1;
    }
    console.log(`${target} is current`);
    return 0;
  }
  writeFileSync(target, text);
  console.log(`wrote ${target}`);
  return 0;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  process.exit(main(process.argv.slice(2)));
}
