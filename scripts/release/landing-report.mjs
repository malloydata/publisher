#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The landing report: what a release branch, or a patch, carries to `main`,
// read from GitHub and git, with the gaps that stop it.
//
//   node scripts/release/landing-report.mjs <minor> [options]
//   node scripts/release/landing-report.mjs --patch <version> <prev-tag>..<commit> [options]
//
// Options:
//   --json                   print the report as JSON instead of Markdown
//   --private-out <path>     also write the private appendix there (never to GitHub)
//   --consumer-rows <path>   the consumer rows the private appendix quotes
//   --exception <text>       a named exception, flagged for the maintainer (repeatable)
//   --ledger <ledger.json>   flag the ledger's `waivers` as named exceptions
//
// `<minor>` (`0.30`) reports `release/<minor>` against its merge base with
// `origin/main`; `--patch` reports the range on `main`. The Markdown is the
// landing PR's body (or the patch's announcement), and is public: it never
// holds the consumer rows, which go only to `--private-out`.
//
// It opens with "Flagged for the maintainer": security-path changes,
// annotation- and API-surface changes (.github/CODEOWNERS), migrations,
// changes under .github/, and named exceptions. Then each PR with its review
// summary, reverts and fix-forwards, migrations, changesets and upgrade rows,
// and the CI runs and gate marks on the tip.
//
// Exit 1 lists the gaps: a PR without an independent review summary naming
// its merged head, a security-path PR without a security review naming it, a
// commit without a DCO sign-off, or a tip whose latest CI is not green.
// Otherwise exit 3 ("maintainer read required") when anything is flagged,
// and 0 ("no maintainer read required") when nothing is. Exit 2 is a usage
// error. docs/release-process.md has the comment conventions.

import { execFileSync } from "node:child_process";
import fs from "node:fs";
import { fileURLToPath } from "node:url";
import { repo } from "./github.mjs";
import { GATES } from "./statuses.mjs";

export const MIGRATIONS_PATH = "packages/server/src/storage/migrations";
const MIGRATION_FILE = /^\d{4}_[a-z0-9_]+\.ts$/;

/**
 * Paths whose change needs a security review, in CODEOWNERS glob syntax:
 * the access controls, the request guards, secrets and settings, the image
 * and its scan, and the security docs. Defined here, for this report; keep it
 * in step when one of them moves.
 */
export const SECURITY_PATHS = [
  "/packages/server/src/service/governance/",
  "/packages/server/src/routes/role_guard.ts",
  "/packages/server/src/routes/host_origin_guard.ts",
  "/packages/server/src/routes/authorize_bypass_header.ts",
  "/packages/server/src/mcp/package_scope.ts",
  "/packages/server/src/settings/",
  "/Dockerfile",
  "/.trivyignore.yaml",
  "/SECURITY.md",
  "/docs/security-posture.md",
];

export const REVIEW_SUMMARY = "Independent review summary at";
export const SECURITY_REVIEW = "Security review at";
export const MAINTAINER_READ = "Maintainer read";

/** A CODEOWNERS pattern as a regular expression over a repository path. */
export function globToRegex(pattern) {
  const anchored = pattern.startsWith("/");
  const dir = pattern.endsWith("/");
  const body = pattern
    .replace(/^\//, "")
    .replace(/\/$/, "")
    .replace(/[.+?^${}()|[\]\\]/g, "\\$&")
    .replace(/\*\*/g, "\u0000")
    .replace(/\*/g, "[^/]*")
    .replace(/\u0000/g, ".*");
  return new RegExp(`${anchored ? "^" : "(^|/)"}${body}${dir ? "/" : "(/|$)"}`);
}

/** The patterns a CODEOWNERS file lists. */
export function codeownersPatterns(text) {
  return text
    .split("\n")
    .map((l) => l.trim())
    .filter((l) => l && !l.startsWith("#"))
    .map((l) => l.split(/\s+/)[0]);
}

export function matching(files, patterns) {
  const res = patterns.map(globToRegex);
  return files.filter((f) => res.some((re) => re.test(f)));
}

function short(sha) {
  return (sha ?? "").slice(0, 10);
}

/** The newest comment that starts with `prefix` and names `sha`'s first ten characters. */
export function commentAt(comments, prefix, sha) {
  const want = short(sha);
  return (
    [...(comments ?? [])]
      .reverse()
      .find(
        (c) =>
          want.length === 10 &&
          (c.body ?? "").trimStart().startsWith(prefix) &&
          (c.body ?? "").split("\n")[0].includes(want),
      ) ?? null
  );
}

/** The lines under `Local checks:` in a review summary, up to the first blank line. */
export function localChecks(body) {
  const lines = (body ?? "").split("\n");
  const at = lines.findIndex((l) => /^\s*\**local checks:?\**:?\s*$/i.test(l));
  if (at === -1) return [];
  const out = [];
  for (const l of lines.slice(at + 1)) {
    if (!l.trim()) break;
    out.push(l.trim());
  }
  return out;
}

function parseArgs(argv) {
  const opts = { exceptions: [], json: false };
  const rest = [];
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const value = () => {
      if (!argv[i + 1]) throw new Error(`${a} needs a value`);
      return argv[++i];
    };
    if (a === "--json") opts.json = true;
    else if (a === "--patch") opts.patch = value();
    else if (a === "--private-out") opts.privateOut = value();
    else if (a === "--consumer-rows") opts.consumerRows = value();
    else if (a === "--exception") opts.exceptions.push(value());
    else if (a === "--ledger") opts.ledger = value();
    else if (a.startsWith("--")) throw new Error(`unknown option ${a}`);
    else rest.push(a);
  }
  if (opts.patch) {
    if (!/^\d+\.\d+\.\d+$/.test(opts.patch)) {
      throw new Error("--patch takes a version, such as 0.29.3");
    }
    const m = /^(.+)\.\.(.+)$/.exec(rest[0] ?? "");
    if (!m || rest.length !== 1) {
      throw new Error("--patch needs one <prev-tag>..<commit> range");
    }
    opts.from = m[1];
    opts.to = m[2];
    opts.minor = opts.patch.split(".").slice(0, 2).join(".");
  } else {
    if (rest.length !== 1 || !/^\d+\.\d+$/.test(rest[0])) {
      throw new Error("name one minor, such as 0.30, or use --patch");
    }
    opts.minor = rest[0];
  }
  return opts;
}

const SEP = "\u0001";
const END = "\u0002";

function parseLog(text) {
  return text
    .split(END)
    .map((r) => r.replace(/^\n/, ""))
    .filter((r) => r.trim())
    .map((r) => {
      const [sha, parents, subject, body] = r.split(SEP);
      return {
        sha,
        parents: parents.split(" ").filter(Boolean),
        subject,
        body: body ?? "",
      };
    });
}

function json(io, args) {
  return JSON.parse(io.gh(args));
}

/** Read everything the report needs. `io.git` and `io.gh` take an argument list and return stdout. */
export function collect(opts, io) {
  const fullRepo = io.repo ?? repo();
  const branch = opts.patch ? "main" : `release/${opts.minor}`;
  const tip = io
    .git(["rev-parse", opts.patch ? opts.to : `origin/${branch}`])
    .trim();
  const base = opts.patch
    ? io.git(["rev-parse", opts.from]).trim()
    : io.git(["merge-base", "origin/main", tip]).trim();
  const fmt = `--format=%H${SEP}%P${SEP}%s${SEP}%b${END}`;
  const commits = parseLog(io.git(["log", fmt, `${base}..${tip}`]));
  const firstParent = parseLog(
    io.git(["log", "--first-parent", fmt, `${base}..${tip}`]),
  );

  const numbers = [];
  for (const c of firstParent) {
    const m = /\(#(\d+)\)\s*$/.exec(c.subject);
    if (m && c.parents.length === 1) numbers.push(Number(m[1]));
  }
  const notes = [];
  if (!opts.patch) {
    const listed = json(io, [
      "pr",
      "list",
      "--repo",
      fullRepo,
      "--base",
      branch,
      "--state",
      "merged",
      "--limit",
      "500",
      "--json",
      "number",
    ]).map((p) => p.number);
    for (const n of listed) {
      if (!numbers.includes(n)) {
        notes.push(
          `#${n} merged into ${branch} but no commit on it names it (squashed under another title, or reverted by a force-push)`,
        );
      }
    }
    for (const n of numbers) {
      if (!listed.includes(n)) {
        notes.push(
          `#${n} is named by a commit but did not merge into ${branch}`,
        );
      }
    }
  }

  const prs = numbers.map((n) => {
    const p = json(io, [
      "pr",
      "view",
      String(n),
      "--repo",
      fullRepo,
      "--json",
      "number,title,url,headRefOid,files,labels,comments",
    ]);
    return {
      number: p.number,
      title: p.title,
      url: p.url,
      head: p.headRefOid,
      files: (p.files ?? []).map((f) => f.path),
      labels: (p.labels ?? []).map((l) => l.name),
      comments: p.comments ?? [],
    };
  });

  const changed = io
    .git(["diff", "--name-only", base, tip])
    .split("\n")
    .filter(Boolean);
  const added = (prefix) =>
    io
      .git(["diff", "--name-only", "--diff-filter=A", base, tip, "--", prefix])
      .split("\n")
      .filter(Boolean);
  const migrations = added(MIGRATIONS_PATH)
    .map((f) => f.split("/").pop())
    .filter((f) => MIGRATION_FILE.test(f))
    .map((f) => f.replace(/\.ts$/, ""));
  const changesets = added(".changeset")
    .filter((f) => f.endsWith(".md") && !f.endsWith("README.md"))
    .map((file) => {
      const text = io.git(["show", `${tip}:${file}`]);
      const level = /:\s*(patch|minor|major)\s*$/m.exec(text)?.[1] ?? "?";
      const note =
        text
          .replace(/^---[\s\S]*?---\s*/, "")
          .split("\n")
          .find((l) => l.trim()) ?? "";
      return { file, level, note: note.trim() };
    });
  const upgradeDoc = `docs/upgrading-to-${opts.minor}.md`;
  const upgradeRows = io
    .git(["diff", base, tip, "--", upgradeDoc])
    .split("\n")
    .filter((l) => /^\+\s*(\||- )/.test(l) && !/^\+\s*\|\s*-+/.test(l))
    .map((l) => l.slice(1).trim());

  const codeowners = (() => {
    try {
      return io.git(["show", `${tip}:.github/CODEOWNERS`]);
    } catch {
      return "";
    }
  })();

  const runs = json(io, [
    "run",
    "list",
    "--repo",
    fullRepo,
    "--commit",
    tip,
    "--limit",
    "100",
    "--json",
    "databaseId,workflowName,status,conclusion,url,createdAt",
  ]);
  const statuses = json(io, [
    "api",
    `repos/${fullRepo}/commits/${tip}/statuses?per_page=100`,
  ]);

  let waivers = [];
  if (opts.ledger) {
    const ledger = JSON.parse(io.readFile(opts.ledger));
    waivers = (ledger.waivers ?? []).map(
      (w) => `${w.rule}: ${w.why} (approved by ${w.approvedBy}, ${w.date})`,
    );
  }

  return {
    mode: opts.patch ? "patch" : "release",
    version: opts.patch ?? opts.minor,
    branch,
    base,
    tip,
    commits,
    mainMerges: firstParent.filter((c) => c.parents.length > 1),
    prs,
    notes,
    changed,
    migrations,
    changesets,
    upgradeDoc,
    upgradeRows,
    surfacePatterns: codeownersPatterns(codeowners),
    runs,
    statuses,
    exceptions: [...opts.exceptions, ...waivers],
  };
}

/** The latest run of each workflow on the tip, and whether every one passed. */
export function ciState(runs) {
  const latest = new Map();
  for (const r of [...runs].sort((a, b) =>
    (a.createdAt ?? "").localeCompare(b.createdAt ?? ""),
  )) {
    latest.set(r.workflowName, r);
  }
  const list = [...latest.values()];
  const green =
    list.length > 0 &&
    list.every(
      (r) =>
        r.status === "completed" &&
        ["success", "skipped", "neutral"].includes(r.conclusion),
    );
  return { list, green };
}

/** Each gate mark's latest state on the tip. */
export function gateMarks(statuses) {
  const out = {};
  for (const gate of GATES) {
    out[gate] = statuses.find((s) => s.context === gate)?.state ?? "missing";
  }
  return out;
}

/** What the maintainer must read, and the gaps that stop the landing. */
export function assess(data) {
  const security = (files) => matching(files, SECURITY_PATHS);
  const surface = (files) => matching(files, data.surfacePatterns);
  const prs = data.prs.map((pr) => {
    const summary = commentAt(pr.comments, REVIEW_SUMMARY, pr.head);
    return {
      ...pr,
      securityFiles: security(pr.files),
      surfaceFiles: surface(pr.files),
      summary,
      checks: localChecks(summary?.body),
      securityReview: commentAt(pr.comments, SECURITY_REVIEW, pr.head),
    };
  });
  const flagged = {
    security: security(data.changed),
    surface: surface(data.changed),
    migrations: data.migrations,
    infra: data.changed.filter((f) => f.startsWith(".github/")),
    exceptions: data.exceptions,
  };
  const anyFlagged = Object.values(flagged).some((l) => l.length > 0);

  const gaps = [];
  for (const pr of prs) {
    if (!pr.summary) {
      gaps.push(
        `#${pr.number}: no "${REVIEW_SUMMARY} ${short(pr.head)}" comment for its merged head`,
      );
    }
    if (pr.securityFiles.length > 0 && !pr.securityReview) {
      gaps.push(
        `#${pr.number}: changes a security path (${pr.securityFiles.join(", ")}) and has no "${SECURITY_REVIEW} ${short(pr.head)}" comment`,
      );
    }
  }
  for (const c of data.commits) {
    if (c.parents.length > 1) continue; // DCO skips merge commits.
    if (!/^Signed-off-by: .+ <.+>/m.test(c.body)) {
      gaps.push(`${short(c.sha)} "${c.subject}": no DCO Signed-off-by`);
    }
  }
  const ci = ciState(data.runs);
  if (!ci.green) {
    gaps.push(
      ci.list.length === 0
        ? `${short(data.tip)}: no CI run on the tip`
        : `${short(data.tip)}: the tip's latest CI is not green (${ci.list
            .filter((r) => r.conclusion !== "success")
            .map((r) => `${r.workflowName}: ${r.conclusion || r.status}`)
            .join(", ")})`,
    );
  }
  const reverts = data.commits.filter((c) => /^revert\b/i.test(c.subject));
  const fixForwards = prs.filter(
    (p) => p.labels.includes("fix-forward") || /fix-forward/i.test(p.title),
  );
  return {
    ...data,
    prs,
    flagged,
    anyFlagged,
    gaps,
    ci,
    marks: gateMarks(data.statuses),
    reverts,
    fixForwards,
  };
}

function prLine(pr) {
  return `- [#${pr.number}](${pr.url}) ${pr.title} (head \`${short(pr.head)}\`)`;
}

function list(lines, empty = "- None.") {
  return lines.length ? lines.join("\n") : empty;
}

/** The public Markdown. It never holds the consumer rows. */
export function renderMarkdown(r) {
  const verdict = r.anyFlagged
    ? "**maintainer read required**"
    : "**no maintainer read required**";
  const title =
    r.mode === "patch"
      ? `# Landing report: patch ${r.version} (\`${short(r.base)}..${short(r.tip)}\`)`
      : `# Landing report: \`${r.branch}\` → \`main\` at \`${short(r.tip)}\``;
  const security = new Set(r.prs.filter((p) => p.securityFiles.length));
  const surface = new Set(
    r.prs.filter((p) => !security.has(p) && p.surfaceFiles.length),
  );
  const other = r.prs.filter((p) => !security.has(p) && !surface.has(p));
  const flaggedLines = [
    ...r.flagged.security.map((f) => `- Security path: \`${f}\``),
    ...r.flagged.surface.map(
      (f) => `- Annotation or API surface (CODEOWNERS): \`${f}\``,
    ),
    ...r.flagged.migrations.map((m) => `- Migration: \`${m}\``),
    ...r.flagged.infra.map((f) => `- Infrastructure: \`${f}\``),
    ...r.flagged.exceptions.map((e) => `- Named exception: ${e}`),
  ];
  const out = [
    title,
    "",
    verdict,
    "",
    "## Flagged for the maintainer",
    "",
    list(flaggedLines, "- Nothing flagged."),
    "",
  ];
  if (r.gaps.length) {
    out.push("## Gaps", "", list(r.gaps.map((g) => `- ${g}`)), "");
  }
  out.push(
    "## 1. Security-path PRs",
    "",
    list(
      [...security].map(
        (p) =>
          `${prLine(p)}\n  - Paths: ${p.securityFiles.map((f) => `\`${f}\``).join(", ")}\n  - Security review: ${p.securityReview ? `[${p.securityReview.body.split("\n")[0].trim()}](${p.securityReview.url ?? p.url})` : "missing"}`,
      ),
    ),
    "",
    "## 2. Annotation- and API-surface PRs",
    "",
    list(
      [...surface].map(
        (p) =>
          `${prLine(p)}\n  - Paths: ${p.surfaceFiles.map((f) => `\`${f}\``).join(", ")}`,
      ),
    ),
    "",
    "## 3. Every other PR",
    "",
    list(
      other.map((p) => {
        const lines = [
          prLine(p),
          `  - Review summary: ${p.summary ? p.summary.body.split("\n")[0].trim() : "missing"}`,
        ];
        for (const c of p.checks) lines.push(`    > ${c}`);
        return lines.join("\n");
      }),
    ),
    "",
    "## 4. Reverts and fix-forwards",
    "",
    list([
      ...r.reverts.map((c) => `- Revert \`${short(c.sha)}\`: ${c.subject}`),
      ...r.fixForwards.map((p) => `- Fix-forward: ${prLine(p).slice(2)}`),
      ...r.mainMerges.map(
        (c) => `- Main merged in at \`${short(c.sha)}\`: ${c.subject}`,
      ),
    ]),
    "",
    "## 5. Migrations added",
    "",
    list(r.migrations.map((m) => `- \`${m}\``)),
    "",
    "## 6. Changesets and upgrade rows",
    "",
    list(
      r.changesets.map((c) => `- \`${c.file}\` (${c.level}): ${c.note}`),
      "- No changesets.",
    ),
    "",
    `Rows added to \`${r.upgradeDoc}\`:`,
    "",
    list(
      r.upgradeRows.map((l) => `    ${l}`),
      "- None.",
    ),
    "",
    "## 7. CI and gate marks on the tip",
    "",
    list(
      r.ci.list.map(
        (x) =>
          `- ${x.workflowName}: ${x.conclusion || x.status}${x.url ? ` ([run](${x.url}))` : ""}`,
      ),
      "- No CI run on the tip.",
    ),
    "",
    list(Object.entries(r.marks).map(([g, s]) => `- \`${g}\`: ${s}`)),
    "",
  );
  if (r.notes.length) {
    out.push("## Notes", "", list(r.notes.map((n) => `- ${n}`)), "");
  }
  return out.join("\n");
}

/** The private appendix: consumer rows and scan counts. Written only to a local file. */
export function renderPrivate(r, consumerRows, scanCounts) {
  return [
    `# Private appendix: ${r.mode} ${r.version} at ${short(r.tip)}`,
    "",
    "Not for GitHub.",
    "",
    "## Consumer rows",
    "",
    consumerRows?.trim() || "None given.",
    "",
    "## Scan counts",
    "",
    scanCounts
      ? Object.entries(scanCounts)
          .map(([k, v]) => `- ${k}: ${v}`)
          .join("\n") || "- No open alerts."
      : "- Unavailable.",
    "",
  ].join("\n");
}

function scanCountsOf(io, r) {
  try {
    const alerts = json(io, [
      "api",
      `repos/${io.repo ?? repo()}/code-scanning/alerts?state=open&per_page=100&ref=${r.mode === "patch" ? r.tip : `refs/heads/${r.branch}`}`,
    ]);
    const counts = {};
    for (const a of alerts) {
      const sev =
        a.rule?.security_severity_level ?? a.rule?.severity ?? "unknown";
      counts[sev] = (counts[sev] ?? 0) + 1;
    }
    return counts;
  } catch {
    return null;
  }
}

/** Run the command; returns `{ code, out, err }`. */
export function run(argv, io) {
  let opts;
  try {
    opts = parseArgs(argv);
  } catch (e) {
    return {
      code: 2,
      out: "",
      err: `${e.message}\nUsage: landing-report.mjs <minor> | --patch <version> <prev-tag>..<commit> [--json] [--private-out <path>] [--consumer-rows <path>] [--exception <text>] [--ledger <path>]`,
    };
  }
  const report = assess(collect(opts, io));
  const out = opts.json
    ? JSON.stringify(
        {
          mode: report.mode,
          version: report.version,
          base: report.base,
          tip: report.tip,
          maintainerReadRequired: report.anyFlagged,
          flagged: report.flagged,
          gaps: report.gaps,
          prs: report.prs.map((p) => ({
            number: p.number,
            title: p.title,
            head: p.head,
            securityFiles: p.securityFiles,
            surfaceFiles: p.surfaceFiles,
            reviewSummary: p.summary?.body.split("\n")[0] ?? null,
            localChecks: p.checks,
            securityReview: p.securityReview?.body.split("\n")[0] ?? null,
          })),
          migrations: report.migrations,
          changesets: report.changesets,
          upgradeRows: report.upgradeRows,
          ci: report.ci.list,
          marks: report.marks,
          notes: report.notes,
        },
        null,
        2,
      )
    : renderMarkdown(report);
  if (opts.privateOut) {
    const rows = opts.consumerRows ? io.readFile(opts.consumerRows) : "";
    io.writeFile(
      opts.privateOut,
      renderPrivate(report, rows, scanCountsOf(io, report)),
    );
  }
  let code = 0;
  let err = "no maintainer read required";
  if (report.gaps.length) {
    code = 1;
    err = `landing blocked:\n${report.gaps.map((g) => `  ${g}`).join("\n")}`;
  } else if (report.anyFlagged) {
    code = 3;
    err = "maintainer read required";
  }
  return { code, out, err };
}

function sh(cmd) {
  return (args) =>
    execFileSync(cmd, args, {
      encoding: "utf8",
      maxBuffer: 64 * 1024 * 1024,
      stdio: ["ignore", "pipe", "pipe"],
    });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { code, out, err } = run(process.argv.slice(2), {
    git: sh("git"),
    gh: sh("gh"),
    readFile: (p) => fs.readFileSync(p, "utf8"),
    writeFile: (p, t) => fs.writeFileSync(p, t, { mode: 0o600 }),
  });
  if (out) console.log(out);
  if (err) console.error(err);
  process.exit(code);
}
