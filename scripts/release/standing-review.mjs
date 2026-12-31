#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The weekly standing review's file list (docs/release-process.md, "Standing
// reviews"). The reviews rotate by area, one a week, in AREAS order; each
// reads only the files of its area changed since that area's last review,
// plus the open gaps list, as one batch job. The security paths
// (security-paths.mjs) are read every week, whatever the rotation.
//
//   node scripts/release/standing-review.mjs --area <area> | --next [--json]
//   node scripts/release/standing-review.mjs --record <area|security> <sha>
//
// The last review of each area, and of the security paths ("security"), is a
// `{ sha, date }` in standing-reviews.json beside this script; `--record`
// writes one after a review, committed with the review's own PR. An area
// never reviewed reads the files changed in the last ROTATION_WEEKS weeks.

import { spawnSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import process from "node:process";
import { fileURLToPath } from "node:url";
import { patternToRegex } from "./merge-when-green.mjs";
import { ALL_SECURITY_PATHS as SECURITY_PATHS } from "./security-paths.mjs";

export const RECORD = new URL("./standing-reviews.json", import.meta.url);
export const SECURITY = "security";

/** The areas, in rotation order, each with its CODEOWNERS-style path patterns. */
export const AREAS = [
  [
    "governance",
    [
      "/packages/server/src/service/governance/",
      "/packages/server/src/service/core/annotations/",
      "/docs/authorize.md",
      "/docs/row-level-access.md",
      "/docs/givens.md",
      "/docs/access-record.md",
      "/docs/classification.md",
      "/docs/discovery-and-access.md",
    ],
  ],
  [
    "materialization",
    [
      "/packages/server/src/service/materialization/",
      "/packages/server/src/service/extracts/",
      "/packages/server/src/materialization_*",
      "/docs/materialization.md",
      "/docs/preaggregation.md",
    ],
  ],
  [
    "surface",
    [
      "/packages/server/src/mcp/",
      "/packages/server/src/routes/",
      "/packages/server/src/controller/",
      "/api-doc.yaml",
      "/api-doc.v1.yaml",
    ],
  ],
  [
    "storage",
    ["/packages/server/src/storage/", "/packages/server/src/service/versions/"],
  ],
  ["console-sdk", ["/packages/app/", "/packages/sdk/"]],
  ["ci-release", ["/.github/", "/scripts/"]],
];

export const ROTATION_WEEKS = AREAS.length;

const matcher = (patterns) => {
  const res = patterns.map(patternToRegex);
  return (f) => res.some((re) => re.test(f));
};

/** The area a path belongs to, or null. */
export function areaOf(file) {
  for (const [name, patterns] of AREAS)
    if (matcher(patterns)(file)) return name;
  return null;
}

/** Whether a path is a security path. */
export const isSecurityPath = (file) => matcher(SECURITY_PATHS)(file);

/** The area after the one reviewed most recently, in rotation order; the first when none was. */
export function nextArea(record) {
  let last = -1;
  let at = "";
  AREAS.forEach(([name], i) => {
    const d = record[name]?.date ?? "";
    if (d && d >= at) {
      at = d;
      last = i;
    }
  });
  return AREAS[(last + 1) % AREAS.length][0];
}

/**
 * The review's files: `{ area, base, files, security: { base, files } }`.
 * `changedSince(base)` lists the paths changed from `base` to the head that
 * still exist (base null: the last ROTATION_WEEKS weeks).
 */
export function reviewFiles({ area, record, changedSince }) {
  const patterns = AREAS.find(([n]) => n === area)?.[1];
  if (!patterns)
    throw new Error(
      `unknown area ${area}; one of ${AREAS.map(([n]) => n).join(", ")}`,
    );
  const inArea = matcher(patterns);
  const base = record[area]?.sha ?? null;
  const secBase = record[SECURITY]?.sha ?? null;
  return {
    area,
    base,
    files: changedSince(base).filter(inArea),
    security: {
      base: secBase,
      files: changedSince(secBase).filter(isSecurityPath),
    },
  };
}

function git(args) {
  const r = spawnSync("git", args, { encoding: "utf8", maxBuffer: 64 << 20 });
  if (r.status !== 0) throw new Error(`git ${args.join(" ")}: ${r.stderr}`);
  return r.stdout;
}

function changedSinceGit(head) {
  return (base) => {
    const from =
      base ??
      git([
        "rev-list",
        "-1",
        `--before=${ROTATION_WEEKS}.weeks.ago`,
        head,
      ]).trim();
    const out = from
      ? git(["diff", "--name-only", "--diff-filter=d", `${from}..${head}`])
      : git(["ls-tree", "-r", "--name-only", head]);
    return out.split(/\r?\n/).filter(Boolean).sort();
  };
}

export function readRecord(file = RECORD) {
  return JSON.parse(readFileSync(file, "utf8"));
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const args = process.argv.slice(2);
  const record = readRecord();
  const after = (flag, n = 1) => args[args.indexOf(flag) + n];
  if (args.includes("--record")) {
    const area = after("--record");
    const sha = after("--record", 2);
    if (!(area === SECURITY || AREAS.some(([n]) => n === area)) || !sha) {
      console.error(
        "usage: standing-review.mjs --record <area|security> <sha>",
      );
      process.exit(2);
    }
    record[area] = { sha, date: new Date().toISOString().slice(0, 10) };
    writeFileSync(RECORD, `${JSON.stringify(record, null, 2)}\n`);
    process.exit(0);
  }
  const area = args.includes("--next") ? nextArea(record) : after("--area");
  if (!area || area.startsWith("--")) {
    console.error(
      "usage: standing-review.mjs --area <area> | --next [--json]; --record <area|security> <sha>",
    );
    process.exit(2);
  }
  const head = git(["rev-parse", "origin/main"]).trim();
  const r = reviewFiles({ area, record, changedSince: changedSinceGit(head) });
  if (args.includes("--json")) {
    console.log(JSON.stringify({ head, ...r }, null, 2));
  } else {
    const since = (b) => b ?? `${ROTATION_WEEKS} weeks ago`;
    console.log(
      [
        `area: ${r.area} (since ${since(r.base)}), head ${head.slice(0, 10)}`,
        ...r.files.map((f) => `  ${f}`),
        `security paths, every week (since ${since(r.security.base)}):`,
        ...r.security.files.map((f) => `  ${f}`),
        "and the open gaps list: gh issue list --label gap --state open",
      ].join("\n"),
    );
  }
}
