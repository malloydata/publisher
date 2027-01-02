#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The kickoff gate, per PR row (docs/release-process.md, "Review before
// kickoff"), and the run it generates when the plan merges.
//
//   plan-check.mjs <plan.md> [--json]
//   plan-check.mjs <plan.md> --row <order> [--stage start|land] [--json]
//   plan-check.mjs <plan.md> --generate [--ledger-dir <dir>] [--apply]
//                  [--repo <owner/name>]
//
// It reads Part 4 (PR breakdown) of a plan written from
// docs/plans/TEMPLATE-plan.md and reports, for each PR row:
//
//   ready to start  its Feature, Design and Reservations cells are filled;
//   ready to land   it is ready to start, and its Consumers, Rollout and
//                   Monitoring cells are filled.
//
// A cell is filled when it says something: "none" counts, an empty cell, a
// dash, "TBD", "TODO", "unknown", "unset", "pending", "not drafted", "to
// confirm" or a trailing "?" does not. A row whose PR cell starts "deferred",
// "dropped" or "moved" is skipped. It warns, without failing, on a row that
// names more than one domain directory (docs/design/server-structure.md §2)
// or is likely over 100 files (CodeRabbit's limit): split it. From 0.31.0 it
// warns on a plan with no "Target date" row holding a date (YYYY-MM-DD).
//
// Exit codes:
//   report    0 every row is ready to land; 1 the plan parsed and some row is
//             not ready to land (the report says which can start); 2 the plan
//             could not be read or parsed, or the arguments are wrong.
//   --row     0 the row is ready for --stage (default start); 1 it is not;
//             2 unparsable plan, unknown row or bad arguments.
//   --generate 0 printed (dry run), or applied; 1 --apply failed part way
//             (every issue made so far is recorded, so a re-run resumes
//             without duplicates); 2 unparsable plan, every row skipped, a
//             Part 16 step that does not resolve, a generated ledger that
//             does not validate (a dependency cycle, say), an existing
//             ledger.json that is not a valid ledger or is for another
//             release (never overwritten), an issue the ledger or the plan
//             names that is not this account's open issue or is gone (the
//             run stops before editing or creating anything for it), or bad
//             arguments.
//
// From 0.31.0 a plan must also carry a "People do" section: a table of the
// steps only the maintainer can take (Step, When, Agents wait on), with at
// least one row. Plans for earlier releases are grandfathered.
//
// It fails closed: a plan without Part 4, without a table there, missing one
// of the template's columns, with a row of the wrong width, or with an order
// listed twice is unparsable (exit 2), never "nothing to check".
//
// --generate builds the run from the plan (decision 2, 2026-12-21): one
// ledger step per PR row (`pr-<order>`, its dependencies from the "Depends on"
// cell only), plus Part 16's steps; one tracking issue per row; and one agent
// brief per row, which is the issue's body. A row not ready to start is a
// `blocked` step naming what it lacks; a re-run after the plan is fixed moves
// it to `pending`. Without --apply it writes nothing and prints the ledger,
// the `gh issue create` commands and the briefs. The ledger is validated by
// ledger.mjs before anything is printed or written. With --apply it writes
// ledger.json and SUMMARY.md into --ledger-dir (a worktree of
// `release-state/<v>`) and reads back each issue the ledger or the plan
// already names: each must be an open issue, not a PR, that the account
// running it opened, or the run stops with exit 2. It then gives each row
// without one the open issue that account opened with the row's
// `<!-- plan-row: <release> <order> -->` marker, or a new one, writing the
// ledger again after each. A row it unblocks becomes pending only once its
// issue carries the new brief. Apply owns only the section between the row's
// `<!-- plan-brief: <release> <order> begin/end -->` markers, in every issue:
// a new issue starts as that section alone, an existing one gets it appended
// once and replaced in place after that, and every byte outside it is kept.
// A body whose markers are not one begin before one end is refused, not
// edited (the run stops with exit 1). It prints the
// commit command, and never commits, pushes or labels. An existing ledger
// keeps every step it holds: new steps are added, unstarted ones get their
// dependencies refreshed, a blocked one the plan made ready becomes pending,
// and an unstarted one whose row the plan has since deferred becomes
// `deferred`, and returns to blocked or pending by readiness when the plan
// takes it out of deferral.

import { spawnSync } from "node:child_process";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { commitCommand, isDate, summary, validate } from "./ledger.mjs";

export const START_FIELDS = ["feature", "design", "reservations"];
export const LAND_FIELDS = ["consumers", "rollout", "monitoring"];
const REQUIRED = [
  "order",
  "pr",
  "feature",
  "domains",
  "size",
  "depends",
  ...START_FIELDS.slice(1),
  ...LAND_FIELDS,
];
const LABELS = {
  order: "Order",
  pr: "PR",
  issue: "Issue",
  feature: "Feature",
  domains: "Domains",
  size: "Size",
  depends: "Depends on",
  design: "Design",
  reservations: "Reservations",
  consumers: "Consumers",
  rollout: "Rollout",
  monitoring: "Monitoring",
};
/** CodeRabbit skips a PR over this many files. */
export const MAX_FILES = 100;

export class PlanError extends Error {}

/** The column a header cell names, or null. */
function columnOf(header) {
  const h = header
    .toLowerCase()
    .replace(/\(.*?\)/g, "")
    .trim();
  if (h === "order") return "order";
  if (h === "pr") return "pr";
  if (h === "issue") return "issue";
  for (const [key, prefix] of [
    ["feature", "feature"],
    ["domains", "domain"],
    ["size", "size"],
    ["depends", "depends"],
    ["design", "design"],
    ["reservations", "reservation"],
    ["consumers", "consumer"],
    ["rollout", "rollout"],
    ["monitoring", "monitoring"],
  ]) {
    if (h.startsWith(prefix)) return key;
  }
  return null;
}

/** A markdown table row's cells; `\|` is a literal bar. */
export function splitRow(line) {
  const body = line.trim().replace(/^\|/, "").replace(/\|$/, "");
  const cells = [];
  let cur = "";
  for (let i = 0; i < body.length; i++) {
    if (body[i] === "\\" && body[i + 1] === "|") {
      cur += "|";
      i++;
    } else if (body[i] === "|") {
      cells.push(cur.trim());
      cur = "";
    } else cur += body[i];
  }
  cells.push(cur.trim());
  return cells;
}

/** The lines of a `## <n>.` part, up to the next `## ` heading. */
function partLines(lines, n) {
  const start = lines.findIndex((l) => new RegExp(`^##\\s+${n}\\.\\s`).test(l));
  if (start < 0) return null;
  let end = lines.findIndex((l, i) => i > start && /^##\s/.test(l));
  if (end < 0) end = lines.length;
  return { start, lines: lines.slice(start + 1, end) };
}

/** The first table in a part: its header and rows, each with its line number. */
function firstTable(part) {
  const i = part.lines.findIndex((l) => /^\s*\|/.test(l));
  if (i < 0) return null;
  const rows = [];
  let j = i;
  while (j < part.lines.length && /^\s*\|/.test(part.lines[j])) {
    rows.push({ line: part.start + 2 + j, cells: splitRow(part.lines[j]) });
    j++;
  }
  const [header, sep, ...data] = rows;
  if (!sep || !sep.cells.every((c) => /^:?-+:?$/.test(c))) {
    throw new PlanError(
      `line ${header.line}: the table has no separator row under its header`,
    );
  }
  return { header, data };
}

/** Whether a cell says something: "none" does, a placeholder does not. */
export function filled(cell) {
  const t = String(cell ?? "")
    .replace(/[*_`~]/g, "")
    .trim();
  if (!t || /^[-—–]+$/.test(t)) return false;
  if (/\?\s*$/.test(t)) return false;
  return !/\b(tbd|todo|unknown|unset|pending|not drafted|to confirm)\b/i.test(
    t,
  );
}

/** The release a plan is for: its title, else its file name. */
function minorOf(text, file) {
  const title = /^#\s+Release plan:\s*(\S+)/m.exec(text)?.[1];
  const base = /(\d+\.\d+(?:\.\d+)?)-plan\.md$/.exec(file ?? "")?.[1];
  for (const v of [title, base]) {
    if (!v) continue;
    const m = /^v?(\d+)\.(\d+)(?:\.(\d+))?$/.exec(v);
    if (m) return `${m[1]}.${m[2]}.${m[3] ?? "0"}`;
  }
  throw new PlanError(
    "no release version: the title is not `# Release plan: <x.y.z>` and the file is not `<x.y.z>-plan.md`",
  );
}

/** A step id from a row's order: `pr-` and the order, lower case. */
export function stepId(order) {
  const slug = order
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-|-$/g, "");
  return `pr-${slug}`;
}

/** The domain directories a Domains cell names; "none" names none. */
export function domainsOf(cell) {
  const t = String(cell ?? "").trim();
  if (!filled(t) || /^none\b/i.test(t.replace(/[`*]/g, ""))) return [];
  return t
    .split(/[,;]|\band\b/)
    .map((d) => d.replace(/[`*]/g, "").trim())
    .filter(Boolean);
}

/** A Size cell's file count, or Infinity for "large", or null. */
export function sizeOf(cell) {
  const t = String(cell ?? "");
  if (/\blarge\b|>\s*\d+/i.test(t)) {
    const over = />\s*(\d+)/.exec(t);
    return over ? Number(over[1]) + 1 : Infinity;
  }
  const n = /\d+/.exec(t);
  return n ? Number(n[0]) : null;
}

/** The first release whose plan must carry a "People do" section. */
export const PEOPLE_DO_FROM = "0.31.0";
/** The first release whose plan must carry a target date. */
export const TARGET_DATE_FROM = "0.31.0";

/** Whether version `a` is at or after version `b` (both x.y.z). */
function atOrAfter(a, b) {
  const [x, y] = [a, b].map((v) => v.split(".").map(Number));
  for (let i = 0; i < 3; i++) if (x[i] !== y[i]) return x[i] > y[i];
  return true;
}

/**
 * The "People do" section, required from PEOPLE_DO_FROM on: a table with
 * Step, When and "Agents wait on" columns and at least one row. Earlier plans
 * are grandfathered. Throws PlanError.
 */
function checkPeopleDo(lines, minor) {
  if (!atOrAfter(minor, PEOPLE_DO_FROM)) return;
  const start = lines.findIndex((l) => /^##\s+People do\s*$/i.test(l));
  if (start < 0) {
    throw new PlanError(
      `no "## People do" section, required from ${PEOPLE_DO_FROM}: copy it from docs/plans/TEMPLATE-plan.md`,
    );
  }
  let end = lines.findIndex((l, i) => i > start && /^##\s/.test(l));
  if (end < 0) end = lines.length;
  const table = firstTable({ start, lines: lines.slice(start + 1, end) });
  const cols = table?.header.cells.map((c) => c.toLowerCase()) ?? [];
  const missing = [
    ["step", "Step"],
    ["when", "When"],
    ["agents wait", "Agents wait on"],
  ].filter(([prefix]) => !cols.some((c) => c.startsWith(prefix)));
  if (missing.length) {
    throw new PlanError(
      `"People do" has no ${missing.map(([, l]) => `"${l}"`).join(", ")} column: copy it from docs/plans/TEMPLATE-plan.md`,
    );
  }
  if (!table.data.some((r) => r.cells.some(filled))) {
    throw new PlanError(
      '"People do" lists no step: every minor has at least the landing approval',
    );
  }
}

/** Parse a plan: its release and Part 4's rows. Throws PlanError. */
export function parsePlan(text, file = "") {
  const lines = text.split(/\r?\n/);
  const minor = minorOf(text, file);
  const part = partLines(lines, 4);
  if (!part) throw new PlanError("no Part 4 (`## 4. PR breakdown`)");
  const table = firstTable(part);
  if (!table) throw new PlanError("Part 4 has no table");
  const cols = table.header.cells.map(columnOf);
  const missing = REQUIRED.filter((k) => !cols.includes(k));
  if (missing.length) {
    throw new PlanError(
      `Part 4's table has no ${missing.map((k) => `"${LABELS[k]}"`).join(", ")} column: copy Part 4's header from docs/plans/TEMPLATE-plan.md`,
    );
  }
  const rows = [];
  const seen = new Set();
  for (const r of table.data) {
    if (r.cells.length !== cols.length) {
      throw new PlanError(
        `line ${r.line}: ${r.cells.length} cells where the header has ${cols.length}`,
      );
    }
    if (r.cells.every((c) => c === "")) continue;
    const row = { line: r.line };
    cols.forEach((k, i) => {
      if (k) row[k] = r.cells[i];
    });
    row.order = row.order.replace(/[*`]/g, "").trim();
    if (!row.order) throw new PlanError(`line ${r.line}: a row with no Order`);
    const id = stepId(row.order);
    if (seen.has(id)) {
      throw new PlanError(
        `line ${r.line}: order "${row.order}" is listed twice`,
      );
    }
    seen.add(id);
    rows.push(row);
  }
  if (!rows.length) throw new PlanError("Part 4's table has no PR rows");
  checkPeopleDo(lines, minor);
  return { minor, rows, lines };
}

const SKIP = /^\W*(deferred|dropped|moved)\b/i;

/** One row's verdict: skipped, or what it lacks to start and to land. */
export function checkRow(row) {
  if (SKIP.test(row.pr ?? "")) {
    return { order: row.order, skipped: row.pr.replace(/[*`]/g, "").trim() };
  }
  const lacks = (fields) =>
    fields.filter((k) => !filled(row[k])).map((k) => LABELS[k]);
  const startMissing = lacks(START_FIELDS);
  const landMissing = [...startMissing, ...lacks(LAND_FIELDS)];
  const warnings = [];
  const domains = domainsOf(row.domains);
  if (!filled(row.domains)) warnings.push("names no domain (or none)");
  if (domains.length > 1) {
    warnings.push(
      `crosses ${domains.length} domains (${domains.join(", ")}): split it, one domain per PR`,
    );
  }
  const size = sizeOf(row.size);
  if (size === null) warnings.push("has no size estimate (files)");
  else if (size > MAX_FILES) {
    warnings.push(
      `is likely over ${MAX_FILES} files (${row.size.trim()}), CodeRabbit's limit: split it`,
    );
  }
  return {
    order: row.order,
    step: stepId(row.order),
    start: { ready: startMissing.length === 0, missing: startMissing },
    land: { ready: landMissing.length === 0, missing: landMissing },
    warnings,
  };
}

/** Plan-wide warnings. */
function planWarnings({ lines, minor }) {
  if (!atOrAfter(minor, TARGET_DATE_FROM)) return [];
  const dated = /^\s*\|\s*Target date\s*\|[^|]*\b(\d{4}-\d{2}-\d{2})\b/i;
  if (lines.some((l) => isDate(dated.exec(l)?.[1]))) return [];
  return [
    `no "Target date" row with a date (YYYY-MM-DD), needed from ${TARGET_DATE_FROM}: set one before kickoff`,
  ];
}

/** The whole report for a plan's text. Throws PlanError. */
export function checkPlan(text, file = "") {
  const plan = parsePlan(text, file);
  const rows = plan.rows.map(checkRow);
  const live = rows.filter((r) => !r.skipped);
  if (!live.length) {
    throw new PlanError(
      "every PR row is skipped (deferred, dropped or moved): there is nothing to check",
    );
  }
  return {
    plan: file,
    release: plan.minor,
    rows,
    warnings: planWarnings(plan),
    readyToStart: live.filter((r) => r.start.ready).length,
    readyToLand: live.filter((r) => r.land.ready).length,
    total: live.length,
  };
}

export function formatReport(report) {
  const out = [
    `plan-check: ${report.plan || "(plan)"} (${report.release}), ${report.total} PR rows`,
  ];
  const w = Math.max(...report.rows.map((r) => r.order.length), 5);
  for (const r of report.rows) {
    const o = r.order.padEnd(w);
    if (r.skipped) {
      out.push(`  ${o}  skipped (${r.skipped})`);
      continue;
    }
    const start = r.start.ready
      ? "ready to start"
      : `not ready to start: ${r.start.missing.join(", ")}`;
    const land = r.land.ready
      ? "ready to land"
      : r.start.ready
        ? `not ready to land: ${r.land.missing.join(", ")}`
        : "not ready to land";
    out.push(`  ${o}  ${start}; ${land}`);
    for (const x of r.warnings) out.push(`  ${" ".repeat(w)}  warning: ${x}`);
  }
  for (const x of report.warnings) out.push(`warning: ${x}`);
  out.push(
    `${report.readyToStart} of ${report.total} rows ready to start, ${report.readyToLand} ready to land.`,
  );
  return out.join("\n");
}

// ---------------------------------------------------------------------------
// --generate

const ISSUE_URL = /\/issues\/(\d+)/;
const PULL_URL = /\/pull\/(\d+)/;

function prNumber(cell) {
  const m = PULL_URL.exec(cell ?? "");
  if (m) return Number(m[1]);
  if (ISSUE_URL.test(cell ?? "")) return null;
  const bare = /^\W*#(\d+)/.exec(cell ?? "");
  return bare ? Number(bare[1]) : null;
}

function issueNumber(row) {
  const col = /#(\d+)/.exec(row.issue ?? "") ?? ISSUE_URL.exec(row.issue ?? "");
  if (col) return Number(col[1]);
  const inPr = ISSUE_URL.exec(row.pr ?? "");
  return inPr ? Number(inPr[1]) : null;
}

const escape = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

/** The row orders a Depends-on cell names, and the text it names outside the plan. */
export function dependsOf(cell, orders) {
  const t = String(cell ?? "").trim();
  if (!filled(t) || /^none\b/i.test(t)) return { rows: [], external: null };
  const rows = [];
  let rest = t;
  for (const o of orders) {
    const numeric = /^\d+[a-z]?$/i.test(o);
    const re = numeric
      ? new RegExp(`\\b(?:PR|row)s?\\s+${escape(o)}(?![\\w.-])`, "gi")
      : new RegExp(`(?<![\\w.#/-])${escape(o)}(?![\\w.-])`, "g");
    if (re.test(t)) {
      rows.push(o);
      rest = rest.replace(re, " ");
    }
  }
  // Whatever is left beyond the rows (an upstream release, another repo's
  // PR) is not a ledger dependency; it is kept as text for the brief.
  const left = rest
    .replace(/\b(PRs?|rows?|and|merged|first)\b/gi, " ")
    .replace(/[^\w#]+/g, " ")
    .trim();
  return { rows, external: left ? t : null };
}

/** Part 16's steps, for the ledger: Step | Depends on | Inputs | Done check. */
export function partSixteen(lines, rowIds) {
  const part = partLines(lines, 16);
  if (!part) return [];
  const table = firstTable(part);
  if (!table) return [];
  const cols = table.header.cells.map((h) => h.toLowerCase());
  const at = (name) => cols.findIndex((c) => c.startsWith(name));
  const [iStep, iDep, iIn, iDone] = ["step", "depends", "inputs", "done"].map(
    at,
  );
  if ([iStep, iDep, iIn, iDone].some((i) => i < 0)) {
    throw new PlanError(
      "Part 16's table needs Step, Depends on, Inputs and Done check columns",
    );
  }
  const steps = [];
  for (const r of table.data) {
    if (r.cells.every((c) => c === "")) continue;
    if (r.cells.length !== cols.length) {
      throw new PlanError(
        `line ${r.line}: ${r.cells.length} cells where Part 16's header has ${cols.length}`,
      );
    }
    const id = r.cells[iStep].replace(/[*`]/g, "").trim().toLowerCase();
    if (!/^[a-z0-9][a-z0-9._-]*$/.test(id)) {
      throw new PlanError(
        `line ${r.line}: Part 16's step "${r.cells[iStep]}" is not a step id (letters, digits, ".", "_", "-")`,
      );
    }
    steps.push({
      line: r.line,
      id,
      depends: r.cells[iDep],
      inputs: r.cells[iIn],
      doneCheck: r.cells[iDone],
    });
  }
  const known = new Set([...rowIds, ...steps.map((s) => s.id)]);
  for (const s of steps) {
    const t = s.depends.replace(/[*`]/g, "").trim();
    s.dependsOn =
      !filled(t) || /^none$/i.test(t)
        ? []
        : t.split(/\s*,\s*/).map((d) => {
            const row = /^(?:PR|row)\s+(\S+)$/i.exec(d);
            const id = row ? stepId(row[1]) : d.toLowerCase();
            if (!known.has(id)) {
              throw new PlanError(
                `line ${s.line}: step ${s.id} depends on "${d}", which is neither a Part 16 step nor a PR row`,
              );
            }
            return id;
          });
    if (!filled(s.doneCheck)) {
      throw new PlanError(`line ${s.line}: step ${s.id} has no done check`);
    }
  }
  return steps;
}

const releaseBranch = (v) => `release/${v.split(".").slice(0, 2).join(".")}`;
const ledgerBranch = (v) => `release-state/${v.replaceAll(".", "")}`;

/** The agent brief for one row: the tracking issue's body. */
export function brief(release, planFile, row, verdict, deps) {
  const base = releaseBranch(release);
  const id = verdict.step;
  const pr = prNumber(row.pr);
  const line = (k) => `- **${LABELS[k]}:** ${row[k]?.trim() || "—"}`;
  const ready = (x) => (x.ready ? "yes" : `no, lacks ${x.missing.join(", ")}`);
  return [
    `<!-- plan-row: ${release} ${row.order} -->`,
    `**Plan:** [\`${planFile}\`](../blob/main/${planFile}), Part 4 row **${row.order}**. ` +
      `**Ledger step:** \`${id}\` on \`${ledgerBranch(release)}\`. **Base:** \`${base}\`: open the PR against it from the start.`,
    "",
    `**Ready to start:** ${ready(verdict.start)}. **Ready to land:** ${ready(verdict.land)}. ` +
      `Re-check with \`node scripts/release/plan-check.mjs ${planFile} --row ${row.order}\` before you claim the step.`,
    "",
    "## The row",
    "",
    line("feature"),
    pr ? `- **PR:** #${pr}` : "- **PR:** none yet",
    line("domains"),
    line("size"),
    `- **Depends on:** ${
      deps.rows.length
        ? deps.rows.map((o) => `row ${o} (\`${stepId(o)}\`)`).join(", ")
        : "no other row"
    }${deps.external ? `; outside the plan: ${deps.external}` : ""}`,
    line("design"),
    line("reservations"),
    ...verdict.warnings.map((w) => `- **Warning:** this row ${w}.`),
    "",
    "## Before you write code",
    "",
    "Fill these in as the first comment on this issue, from the code at the base:",
    "",
    "- **Impact:** what a user or operator sees when this lands.",
    "- **The change in two lines,** with `file:line` for each place it touches.",
    "- **The failing test first,** its file and its tier (red at the base, green at the head).",
    "- **Size:** files, against the row's estimate; over 100, stop and split the row in the plan.",
    `- **Conflicts** with in-flight PRs: \`gh pr list --base ${base}\` and the open drafts touching the same files.`,
    "- **Ask categories** it touches (public behavior, API shape, an annotation, a removal, a security property, a consumer contract): each goes into the plan PR's daily digest, never decided alone.",
    "",
    "## Landing",
    "",
    line("consumers"),
    line("rollout"),
    line("monitoring"),
    "",
    "## Rules",
    "",
    `- One feature, one PR into \`${base}\`, with a conventional title and a DCO sign-off. \`Closes #<this issue>\` only when the PR does the whole row; otherwise \`Part of\`.`,
    `- Claim and record the step with \`ledger.mjs claim ${id}\` and \`ledger.mjs done ${id} --pr <n> --merge <sha>\`, through the release-run skill's ledger chain.`,
    "- Code runs on Opus 5.5; tag every run with the PR (`#<PR>:`, or `#<this issue>:` before the PR exists) and record it with `ledger.mjs run`.",
    "- The review is `pr-review` at the tier `review-tier.mjs` derives; the reviewer runs the local checks.",
    "- The full runs: once the head under review is final, dispatch `gh workflow run build.yml --ref <branch>` and `gh workflow run connection-integration-tests.yml --ref <branch>`. `merge-when-green.mjs` merges only when both passed on that head; a documentation-only PR needs none.",
    "- Parallel rows: when two rows touch the same state (the same table, cache or store record), the second row's author and its reviewer read the first row's diff. Two green rows can break each other without a merge conflict.",
    "- The heaviest read: name the heaviest read this change could reach for (every live version's stored record for a count, say) and do not use it. Use a narrow, tested query.",
    "- Concurrency: a fix that adds or changes concurrency proves itself by repeated runs. Run the affected spec class at least 10 times and report the count in the PR.",
    "- A running suite: never edit or compile in a worktree whose full suite is running.",
    "- Never: merge to `main`, approve your own PR, post a marker for a review you did not receive, or name a deployment cell, customer or metric value here.",
    "",
  ].join("\n");
}

/** What --generate produces: the ledger (merged into `existing`), issues and briefs. */
export function generate(text, file, existing = undefined) {
  const plan = parsePlan(text, file);
  const release = plan.minor;
  if (existing !== undefined) {
    // An existing ledger is read, never replaced: refuse one that is not a
    // ledger rather than overwrite it.
    if (
      existing === null ||
      typeof existing !== "object" ||
      Array.isArray(existing) ||
      !Array.isArray(existing.steps)
    ) {
      throw new PlanError(
        "the existing ledger.json is not a ledger (no steps list); fix or remove it by hand, it is not overwritten",
      );
    }
    const { problems } = validate(existing);
    if (problems.length) {
      throw new PlanError(
        `the existing ledger.json does not validate: ${problems.join("; ")}`,
      );
    }
  }
  if (existing && existing.release !== release) {
    throw new PlanError(
      `the ledger is for ${existing.release}, the plan for ${release}`,
    );
  }
  const orders = plan.rows.map((r) => r.order);
  const live = plan.rows
    .map((row) => ({ row, verdict: checkRow(row) }))
    .filter((x) => !x.verdict.skipped);
  if (!live.length) {
    throw new PlanError(
      "every PR row is skipped (deferred, dropped or moved): there is nothing to generate",
    );
  }
  const rowIds = live.map((x) => x.verdict.step);
  const extra = partSixteen(plan.lines, rowIds);
  const liveOrders = new Set(live.map((x) => x.row.order));
  const items = [];
  const steps = [];
  for (const { row, verdict } of live) {
    const deps = dependsOf(
      row.depends,
      orders.filter((o) => o !== row.order),
    );
    // A dependency on a skipped row is no dependency: it will not be built here.
    deps.rows = deps.rows.filter((o) => liveOrders.has(o));
    const inputs = {
      row: row.order,
      feature: row.feature,
      pr: prNumber(row.pr),
      issue: issueNumber(row),
      base: releaseBranch(release),
      domains: domainsOf(row.domains),
      size: row.size,
      design: row.design,
      reservations: row.reservations,
      consumers: row.consumers,
      rollout: row.rollout,
      monitoring: row.monitoring,
    };
    if (deps.external) inputs.waitsOn = deps.external;
    if (!verdict.start.ready) inputs.blockedBy = verdict.start.missing;
    steps.push({
      id: verdict.step,
      dependsOn: deps.rows.map(stepId),
      inputs,
      doneCheck: `The row's PR is squash-merged into ${releaseBranch(release)} with its review marker at the head (merge-when-green.mjs)`,
      status: verdict.start.ready ? "pending" : "blocked",
      claimedBy: null,
      leaseUntil: null,
      outputs: {},
      evidence: [],
    });
    items.push({
      step: verdict.step,
      order: row.order,
      title:
        `${release} ${row.order}: ${row.feature.replace(/\s+/g, " ").trim()}`.slice(
          0,
          200,
        ),
      issue: inputs.issue,
      body: brief(release, file, row, verdict, deps),
    });
  }
  for (const s of extra) {
    steps.push({
      id: s.id,
      dependsOn: s.dependsOn,
      inputs: filled(s.inputs) ? { text: s.inputs } : {},
      doneCheck: s.doneCheck,
      status: "pending",
      claimedBy: null,
      leaseUntil: null,
      outputs: {},
      evidence: [],
    });
  }
  const ledger = existing
    ? structuredClone(existing)
    : { release, plan: file, steps: [] };
  const have = new Map(ledger.steps.map((s) => [s.id, s]));
  const unstarted = (s) =>
    (s.status === "pending" || s.status === "blocked") && s.claimedBy == null;
  const added = [];
  const unblocked = [];
  const deferred = [];
  const restored = [];
  for (const s of steps) {
    const old = have.get(s.id);
    if (!old) {
      ledger.steps.push(s);
      added.push(s.id);
    } else if (unstarted(old)) {
      // Refresh a step nobody has started: its dependencies (a row since
      // deferred drops out of them), and a blocked row the plan has since
      // made ready, keeping its issue.
      old.dependsOn = s.dependsOn;
      if (old.status === "blocked") {
        const issue = old.inputs?.issue ?? null;
        old.inputs = { ...s.inputs, issue: s.inputs.issue ?? issue };
        old.status = s.status;
        if (s.status === "pending") unblocked.push(s.id);
      }
    } else if (old.status === "deferred" && old.claimedBy == null) {
      // A row taken out of deferral: back to blocked or pending by readiness.
      const issue = old.inputs?.issue ?? null;
      Object.assign(old, {
        dependsOn: s.dependsOn,
        inputs: { ...s.inputs, issue: s.inputs.issue ?? issue },
        status: s.status,
      });
      restored.push(s.id);
      if (s.status === "pending") unblocked.push(s.id);
    }
  }
  // A row the plan has since deferred: a step nobody started becomes
  // `deferred`; one already started is left for a person.
  const skipped = new Map(
    plan.rows
      .map((row) => ({ row, v: checkRow(row) }))
      .filter((x) => x.v.skipped)
      .map((x) => [stepId(x.row.order), x.v.skipped]),
  );
  for (const old of ledger.steps) {
    if (skipped.has(old.id) && unstarted(old)) {
      old.status = "deferred";
      old.inputs = { ...old.inputs, deferred: skipped.get(old.id) };
      delete old.inputs.blockedBy;
      deferred.push(old.id);
    }
  }
  const { problems } = validate(ledger);
  if (problems.length) {
    throw new PlanError(
      `the generated ledger does not validate: ${problems.join("; ")}`,
    );
  }
  // Issues already recorded in the ledger are not created again.
  for (const it of items) {
    const recorded = ledger.steps.find((s) => s.id === it.step)?.inputs?.issue;
    if (!it.issue && recorded) {
      it.issue = recorded;
      it.recorded = true;
    }
  }
  return { release, ledger, items, added, unblocked, deferred, restored };
}

/** The marker that names a row's tracking issue, first line of its brief. */
export const rowMarker = (release, order) =>
  `<!-- plan-row: ${release} ${order} -->`;

function gh(runGh, args, what) {
  const r = runGh(args);
  if (r.status !== 0) {
    throw new PlanError(
      `gh ${what} failed: ${(r.stderr || r.stdout || "").trim()}`,
    );
  }
  return r.stdout ?? "";
}

/** The login `gh` runs as: only its own issues are ever reused. */
function ghLogin(runGh) {
  const login = gh(runGh, ["api", "user", "--jq", ".login"], "api user").trim();
  if (!/^[\w-]+(\[bot\])?$/.test(login)) {
    throw new PlanError(`gh api user gave no login: "${login.slice(0, 80)}"`);
  }
  return login;
}

/**
 * The release's open tracking issues by row marker, among those the account
 * running --apply opened. Another author's issue, or a closed one, is never
 * taken as a row's tracking issue, whatever its body says.
 */
export function ownTrackingIssue(issue, login) {
  return (
    issue !== null &&
    typeof issue === "object" &&
    issue.author?.login === login &&
    issue.state === "OPEN" &&
    // `gh issue view` answers for a pull request too; a PR is never one.
    issue.isPullRequest !== true &&
    typeof issue.url === "string" &&
    /\/issues\/\d+$/.test(issue.url)
  );
}

/** A named issue that cannot be this run's: the run stops (exit 2). */
export class IssueRefused extends PlanError {}

function existingIssues(repo, release, login, runGh) {
  const out = gh(
    runGh,
    [
      "issue",
      "list",
      "--repo",
      repo,
      "--state",
      "open",
      "--author",
      login,
      "--search",
      `"plan-row: ${release}" in:body`,
      "--json",
      "number,body,author,state,url",
      "--limit",
      "1000",
    ],
    "issue list",
  );
  let list;
  try {
    list = JSON.parse(out || "[]");
  } catch {
    throw new PlanError(`gh issue list gave no JSON: "${out.slice(0, 200)}"`);
  }
  const found = new Map();
  for (const i of Array.isArray(list) ? list : []) {
    if (!ownTrackingIssue(i, login)) continue;
    const m = /<!-- plan-row: (\S+) (.+?) -->/.exec(i.body ?? "");
    if (m && m[1] === release && !found.has(m[2])) found.set(m[2], i.number);
  }
  return found;
}

/** Read an issue back: its number, state, author and URL; null if gone. */
function viewIssue(repo, n, order, runGh) {
  const r = runGh([
    "issue",
    "view",
    String(n),
    "--repo",
    repo,
    "--json",
    "number,state,author,url",
  ]);
  if (r.status !== 0) {
    const why = (r.stderr || r.stdout || "").trim();
    if (/could not resolve|not found/i.test(why)) return null;
    throw new PlanError(`gh issue view #${n} for ${order} failed: ${why}`);
  }
  const out = r.stdout ?? "";
  try {
    const v = JSON.parse(out);
    return v?.number === n ? v : null;
  } catch {
    throw new PlanError(`gh issue view #${n} gave no JSON`);
  }
}

/** The markers around the brief apply keeps in an issue it did not create. */
export const briefMarkers = (release, order) => [
  `<!-- plan-brief: ${release} ${order} begin -->`,
  `<!-- plan-brief: ${release} ${order} end -->`,
];

/** A brief section whose markers are not one begin before one end. */
export class BriefMarkersRefused extends PlanError {}

const occurrences = (body, s) => body.split(s).length - 1;

/**
 * The body an issue gets for a row's brief (decision 2026-12-21: apply never
 * overwrites what people wrote). Apply owns only the section between the
 * row's begin and end markers, in every issue, the ones it created included:
 * a body with neither marker gets the section appended, and a body with one
 * begin before one end gets the text between them replaced. Every byte
 * outside the markers is kept as it is. Any other arrangement (a doubled
 * begin, a second pair, an end alone, a begin alone, an end before its begin)
 * is refused, and the issue is left as it is, never guessed at.
 */
export function briefBody(current, release, order, brief) {
  const body = current ?? "";
  const [begin, end] = briefMarkers(release, order);
  const section = `${begin}\n${brief}\n${end}`;
  const nb = occurrences(body, begin);
  const ne = occurrences(body, end);
  if (nb === 0 && ne === 0) {
    return body === "" ? section : `${body}\n\n${section}`;
  }
  const b = body.indexOf(begin);
  const e = body.indexOf(end);
  if (nb === 1 && ne === 1 && b < e) {
    return body.slice(0, b) + section + body.slice(e + end.length);
  }
  throw new BriefMarkersRefused(
    `row ${order}'s issue has ${nb} brief begin and ${ne} end marker(s)` +
      (nb === 1 && ne === 1 ? ", the end before the begin" : "") +
      `: not edited; leave exactly one \`${begin}\` before one \`${end}\` (or neither) by hand, then re-run`,
  );
}

/** An issue's current body, read just before apply edits it. */
function issueBody(repo, n, order, runGh) {
  const out = gh(
    runGh,
    ["issue", "view", String(n), "--repo", repo, "--json", "body"],
    `issue view #${n} for ${order}`,
  );
  let body;
  try {
    body = JSON.parse(out)?.body;
  } catch {
    body = undefined;
  }
  if (typeof body === "string") return body;
  throw new PlanError(`gh issue view #${n} for ${order} gave no body`);
}

function ghCreate(repo, release, item, runGh) {
  const out = gh(
    runGh,
    [
      "issue",
      "create",
      "--repo",
      repo,
      "--title",
      item.title,
      "--body",
      briefBody("", release, item.order, item.body),
    ],
    `issue create for ${item.order}`,
  );
  const n = /\/issues\/(\d+)/.exec(out);
  if (!n) {
    throw new PlanError(
      `gh issue create for ${item.order}: no issue URL in "${out}"`,
    );
  }
  return Number(n[1]);
}

const defaultGh = (args) => spawnSync("gh", args, { encoding: "utf8" });

function writeLedger(dir, ledger) {
  writeFileSync(
    path.join(dir, "ledger.json"),
    `${JSON.stringify(ledger, null, 2)}\n`,
  );
  writeFileSync(path.join(dir, "SUMMARY.md"), summary(ledger));
}

/**
 * Apply a generated run (already validated by generate). Every issue the
 * ledger or the plan already names is read back first, and must be an open
 * issue, not a PR, that the running account opened (ownTrackingIssue); one
 * that is not, or that no longer exists, stops the run (`stop`, exit 2)
 * before anything is edited or created, so it never falls back to a search
 * that could duplicate it. A row without an issue then takes the open issue
 * this account opened with its marker, or a new one. The ledger is written
 * before anything and again after each issue, so a failure part way leaves
 * every issue made so far recorded. A row this run unblocked stays blocked
 * until its issue carries the new brief: a new issue does at once, an
 * existing one once its edit succeeds. Apply edits only the brief's marked
 * section of an issue body (briefBody), never the text outside it.
 */
export function applyRun(gen, dir, { repo, runGh = defaultGh } = {}) {
  const created = [];
  const reused = [];
  const updated = [];
  const warnings = [];
  const stepOf = (id) => gen.ledger.steps.find((s) => s.id === id);
  const unblocked = gen.items.filter((it) => gen.unblocked.includes(it.step));
  for (const it of unblocked) stepOf(it.step).status = "blocked";
  writeLedger(dir, gen.ledger);
  try {
    const login = ghLogin(runGh);
    // The issues already named come first, read back rather than searched
    // for, so a re-run never depends on the search index.
    for (const it of gen.items) {
      if (!it.issue) continue;
      const v = viewIssue(repo, it.issue, it.order, runGh);
      if (ownTrackingIssue(v, login)) continue;
      throw new IssueRefused(
        `#${it.issue}, named for row ${it.order} by the ${it.recorded ? "ledger" : "plan"}, ${
          v
            ? `is not an open issue (not a PR) opened by ${login}`
            : "no longer exists"
        }: stopping, nothing edited or created for it; fix the plan cell or the ledger by hand`,
      );
    }
    const missing = gen.items.filter((it) => !it.issue);
    const found = missing.length
      ? existingIssues(repo, gen.release, login, runGh)
      : new Map();
    for (const it of gen.items) {
      let fresh = false;
      if (!it.issue) {
        const have = found.get(it.order);
        if (have) {
          it.issue = have;
          reused.push({ step: it.step, issue: have });
        } else {
          it.issue = ghCreate(repo, gen.release, it, runGh);
          created.push({ step: it.step, issue: it.issue });
          fresh = true;
        }
        stepOf(it.step).inputs.issue = it.issue;
        writeLedger(dir, gen.ledger);
      }
      if (!unblocked.includes(it)) continue;
      if (!fresh) {
        const current = issueBody(repo, it.issue, it.order, runGh);
        const body = briefBody(current, gen.release, it.order, it.body);
        if (body !== current) {
          gh(
            runGh,
            ["issue", "edit", String(it.issue), "--repo", repo, "--body", body],
            `issue edit #${it.issue} for ${it.order}`,
          );
        }
        updated.push({ step: it.step, issue: it.issue });
      }
      stepOf(it.step).status = "pending";
      writeLedger(dir, gen.ledger);
    }
  } catch (e) {
    if (!(e instanceof PlanError)) throw e;
    return {
      created,
      reused,
      updated,
      warnings,
      failure: e.message,
      stop: e instanceof IssueRefused,
    };
  }
  return { created, reused, updated, warnings, failure: null };
}

function shellQuote(s) {
  return `'${String(s).replaceAll("'", "'\\''")}'`;
}

function formatDryRun(gen, repo) {
  const out = [
    `# Generated run for ${gen.release} (dry run: nothing written)`,
    "",
    `Ledger steps to add: ${gen.added.length ? gen.added.join(", ") : "none"}` +
      (gen.unblocked.length ? `; unblocked: ${gen.unblocked.join(", ")}` : "") +
      (gen.deferred.length ? `; deferred: ${gen.deferred.join(", ")}` : "") +
      (gen.restored.length
        ? `; out of deferral: ${gen.restored.join(", ")}`
        : ""),
    "Issues: each row without one reuses the issue carrying its `<!-- plan-row -->` marker, or gets a new one.",
    "",
    "## ledger.json",
    "",
    "```json",
    JSON.stringify(gen.ledger, null, 2),
    "```",
  ];
  for (const it of gen.items) {
    out.push("", `## ${it.step}`, "");
    if (it.issue) out.push(`Tracking issue: #${it.issue} (exists)`, "");
    else {
      out.push(
        "```bash",
        `gh issue create --repo ${repo} --title ${shellQuote(it.title)} --body-file <brief below, between its plan-brief markers>`,
        "```",
        "",
      );
    }
    out.push(briefBody("", gen.release, it.order, it.body));
  }
  return out.join("\n");
}

const USAGE =
  "usage: plan-check.mjs <plan.md> [--json]\n" +
  "       plan-check.mjs <plan.md> --row <order> [--stage start|land] [--json]\n" +
  "       plan-check.mjs <plan.md> --generate [--ledger-dir <dir>] [--apply] [--repo <owner/name>]";

export function main(
  argv,
  { runGh = defaultGh, log = console.log, err = console.error } = {},
) {
  const flags = { stage: "start", repo: "malloydata/publisher" };
  const positional = [];
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (["--json", "--generate", "--apply"].includes(a))
      flags[a.slice(2)] = true;
    else if (["--row", "--stage", "--ledger-dir", "--repo"].includes(a)) {
      const v = argv[++i];
      if (v === undefined) {
        err(`plan-check: ${a} needs a value\n${USAGE}`);
        return 2;
      }
      flags[a.slice(2)] = v;
    } else if (a.startsWith("--")) {
      err(`plan-check: unknown flag ${a}\n${USAGE}`);
      return 2;
    } else positional.push(a);
  }
  if (positional.length !== 1 || !["start", "land"].includes(flags.stage)) {
    err(USAGE);
    return 2;
  }
  if (flags.apply && !(flags.generate && flags["ledger-dir"])) {
    err(`plan-check: --apply needs --generate and --ledger-dir\n${USAGE}`);
    return 2;
  }
  const file = positional[0];
  let text;
  try {
    text = readFileSync(file, "utf8");
  } catch (e) {
    err(`plan-check: cannot read ${file}: ${e.message}`);
    return 2;
  }
  const rel = path.relative(process.cwd(), path.resolve(file)) || file;
  try {
    if (flags.generate) {
      let existing;
      const dir = flags["ledger-dir"];
      const lj = dir ? path.join(dir, "ledger.json") : null;
      if (lj && existsSync(lj)) {
        try {
          existing = JSON.parse(readFileSync(lj, "utf8"));
        } catch (e) {
          throw new PlanError(
            `${lj} is not JSON (${e.message}); it is not overwritten`,
          );
        }
      }
      const gen = generate(text, rel, existing);
      if (!flags.apply) {
        log(formatDryRun(gen, flags.repo));
        return 0;
      }
      const res = applyRun(gen, dir, { repo: flags.repo, runGh });
      for (const w of res.warnings ?? []) err(`plan-check: warning: ${w}`);
      for (const c of res.reused) log(`reused #${c.issue} for ${c.step}`);
      for (const c of res.created) log(`created #${c.issue} for ${c.step}`);
      for (const c of res.updated) log(`updated #${c.issue} for ${c.step}`);
      if (res.failure) {
        err(`plan-check: ${res.failure}`);
        return res.stop ? 2 : 1;
      }
      log(`wrote ${lj} and SUMMARY.md: added ${gen.added.length} steps`);
      log(commitCommand(gen.ledger, dir, `generate the run from ${rel}`));
      return 0;
    }
    const report = checkPlan(text, rel);
    if (flags.row !== undefined) {
      const r = report.rows.find(
        (x) => x.order.toLowerCase() === flags.row.toLowerCase(),
      );
      if (!r) {
        err(`plan-check: no row "${flags.row}" in Part 4`);
        return 2;
      }
      const ok = !r.skipped && r[flags.stage].ready;
      if (flags.json) log(JSON.stringify(r, null, 2));
      else if (r.skipped) log(`${r.order}: skipped (${r.skipped})`);
      else {
        log(
          `${r.order}: ${ok ? `ready to ${flags.stage}` : `not ready to ${flags.stage}: lacks ${r[flags.stage].missing.join(", ")}`}`,
        );
        for (const w of r.warnings) log(`warning: ${w}`);
      }
      return ok ? 0 : 1;
    }
    log(flags.json ? JSON.stringify(report, null, 2) : formatReport(report));
    return report.readyToLand === report.total ? 0 : 1;
  } catch (e) {
    if (e instanceof PlanError || e instanceof SyntaxError) {
      err(`plan-check: ${rel} cannot be checked: ${e.message}`);
      return 2;
    }
    throw e;
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  process.exit(main(process.argv.slice(2)));
}
