#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The surface report for a minor's release review: what the release branch
// changes, in two parts, as markdown.
//
//   node scripts/release/surface-report.mjs <prevTag> [<ref>] [--out <file>]
//
// <prevTag> is the newest release the branch contains (the last tag merged
// into it, normally a patch of the previous minor); <ref> defaults to HEAD,
// normally `origin/release/<minor>`.
//
// 1. Security-path changes, first, commit by commit on the branch's
//    first-parent history: each PR's squash (and each forward merge of main)
//    that touches a SECURITY_PATHS file, with the files and their line counts.
//    The maintainer reads these PR by PR; there was no per-PR human review.
// 2. Every consumer-contract surface the patch gate reads (patch-gate.mjs:
//    the REST and v1 specs, MCP tools, settings, codes, reasons, messages,
//    deprecations, migrations, the errors golden), each item added, removed or
//    changed, with no allow list and no pass or fail: in a minor these are
//    expected, and the review is that each is intended and has its upgrade
//    row and Consumers row.
//
// docs/release-process.md, section 3, is where it is read. Exit status: 0 the
// report was written, 2 the command could not run.

import { execFileSync } from "node:child_process";
import { writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { patternToRegex } from "./merge-when-green.mjs";
import { compare, snapshotsAt, stable } from "./patch-gate.mjs";
import { ALL_SECURITY_PATHS as SECURITY_PATHS } from "./security-paths.mjs";

function git(args, cwd) {
  return execFileSync("git", args, {
    cwd,
    maxBuffer: 1024 * 1024 * 1024,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  });
}

/**
 * The commits on `ref`'s first-parent line since `prev`, oldest first, each
 * `{ sha, parents, subject, pr }`, `pr` from a squash title's `(#123)` or a
 * merge's "Merge pull request #123".
 */
export function firstParentCommits(prev, ref, cwd) {
  const out = git(
    [
      "log",
      "--first-parent",
      "--reverse",
      "--format=%H%x09%P%x09%s",
      `${prev}..${ref}`,
    ],
    cwd,
  );
  return out
    .split("\n")
    .filter(Boolean)
    .map((line) => {
      const [sha, parents, ...rest] = line.split("\t");
      const subject = rest.join("\t");
      const pr =
        subject.match(/\(#(\d+)\)\s*$/)?.[1] ??
        subject.match(/^Merge pull request #(\d+)/)?.[1] ??
        null;
      return {
        sha,
        parents: parents.split(" ").filter(Boolean),
        subject,
        pr: pr && Number(pr),
      };
    });
}

/** The security-path files one commit changed against its first parent, with line counts. */
export function securityChanges(commit, cwd, patterns = SECURITY_PATHS) {
  const res = patterns.map(patternToRegex);
  const base = commit.parents[0];
  if (!base) return [];
  // -z: paths unquoted (a non-ASCII name would otherwise come back quoted
  // and match no pattern), one NUL-terminated record per file.
  const numstat = git(
    ["diff", "--numstat", "-z", "--no-renames", base, commit.sha],
    cwd,
  );
  return numstat
    .split("\0")
    .map((r) => r.replace(/^\n+/, ""))
    .filter(Boolean)
    .map((line) => {
      const [added, deleted, ...file] = line.split("\t");
      return { file: file.join("\t"), added, deleted };
    })
    .filter(({ file }) => res.some((re) => re.test(file)));
}

function clip(text, width = 200) {
  const one = typeof text === "string" ? text : stable(text);
  return one.length > width ? `${one.slice(0, width - 1)}…` : one;
}

/** Inline code; text holding a backtick takes a double-backtick span. */
const code = (text) =>
  String(text).includes("`") ? `\`\` ${text} \`\`` : `\`${text}\``;

/** The security section's markdown lines. */
export function formatSecurity(entries) {
  const lines = ["## Security-path changes", ""];
  if (entries.length === 0) {
    lines.push("No commit on the branch touches a security path.", "");
    return lines;
  }
  lines.push(
    `${entries.length} commits touch a security path (scripts/release/security-paths.mjs). ` +
      "Each PR had an agent security review and no human review; read each diff here.",
    "",
  );
  for (const { commit, files } of entries) {
    const kind = commit.parents.length > 1 ? "merge" : "squash";
    lines.push(
      `### ${commit.subject} (${kind} ${commit.sha.slice(0, 10)})`,
      "",
    );
    for (const f of files)
      lines.push(`- ${code(f.file)} (+${f.added} −${f.deleted})`);
    lines.push("");
  }
  return lines;
}

/** The consumer-contract section's markdown lines, from patch-gate `compare`. */
export function formatSurfaces(surfaces) {
  const lines = ["## Consumer-contract surfaces", ""];
  for (const s of surfaces) {
    const count =
      s.added.length + s.removed.length + s.changed.length + s.notices.length;
    if (count === 0) {
      lines.push(`### ${s.title}: unchanged`, "");
      continue;
    }
    const tally = [
      s.added.length && `${s.added.length} added`,
      s.removed.length && `${s.removed.length} removed`,
      s.changed.length && `${s.changed.length} changed`,
      s.notices.length && `${s.notices.length} notices`,
    ]
      .filter(Boolean)
      .join(", ");
    lines.push(`### ${s.title}: ${tally}`, "");
    for (const i of s.added) lines.push(`- added ${code(clip(i.id))}`);
    for (const i of s.removed) lines.push(`- removed ${code(clip(i.id))}`);
    for (const i of s.changed) {
      if (s.name === "messages") {
        lines.push(`- changed ${code(clip(i.id))}`);
        for (const t of i.before) lines.push(`  - was ${code(clip(t))}`);
        for (const t of i.after) lines.push(`  - now ${code(clip(t))}`);
      } else {
        const where = i.paths?.length
          ? ` at ${code(clip(i.paths.join(", "), 160))}`
          : "";
        lines.push(`- changed ${code(clip(i.id))}${where}`);
      }
    }
    for (const i of s.notices) lines.push(`- notice ${code(clip(i.id))}`);
    lines.push("");
  }
  return lines;
}

/** Build the report: `{ markdown, security, surfaces }`. */
export function surfaceReport({ prev, ref = "HEAD", cwd = process.cwd() }) {
  const { prevSha, headSha, before, after } = snapshotsAt({
    prev,
    head: ref,
    cwd,
  });
  const commits = firstParentCommits(prevSha, headSha, cwd);
  const security = commits
    .map((commit) => ({ commit, files: securityChanges(commit, cwd) }))
    .filter(({ files }) => files.length);
  const { surfaces } = compare(before, after);
  const prs = commits.filter((c) => c.pr).length;
  const markdown = [
    `# Surface report: ${prev} (${prevSha.slice(0, 10)}) .. ${ref} (${headSha.slice(0, 10)})`,
    "",
    `${commits.length} commits on the first-parent line, ${prs} of them naming a PR. ` +
      "Generated by `scripts/release/surface-report.mjs` for the release review " +
      "(docs/release-process.md, section 3).",
    "",
    ...formatSecurity(security),
    ...formatSurfaces(surfaces),
  ].join("\n");
  return { markdown, security, surfaces, prevSha, headSha };
}

function usage() {
  return "usage: node scripts/release/surface-report.mjs <prevTag> [<ref>] [--out <file>]";
}

export function parseArgs(argv) {
  const options = { positional: [], out: null };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "--out") {
      if (argv[i + 1] === undefined) throw new Error("--out needs a file.");
      options.out = argv[++i];
    } else if (arg === "-h" || arg === "--help") options.help = true;
    else if (arg.startsWith("-")) throw new Error(`unknown option ${arg}`);
    else options.positional.push(arg);
  }
  if (
    !options.help &&
    (options.positional.length < 1 || options.positional.length > 2)
  ) {
    throw new Error("give the previous release tag, and optionally the ref.");
  }
  return options;
}

if (
  process.argv[1] &&
  fileURLToPath(import.meta.url) === path.resolve(process.argv[1])
) {
  let options;
  try {
    options = parseArgs(process.argv.slice(2));
  } catch (error) {
    console.error(`${error.message}\n${usage()}`);
    process.exit(2);
  }
  if (options.help) {
    console.log(usage());
    process.exit(0);
  }
  try {
    const { markdown } = surfaceReport({
      prev: options.positional[0],
      ref: options.positional[1] ?? "HEAD",
    });
    if (options.out) writeFileSync(options.out, `${markdown}\n`);
    else console.log(markdown);
  } catch (error) {
    console.error(error.message);
    process.exitCode = 2;
  }
}
