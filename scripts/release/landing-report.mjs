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
//   --owner-account <login>  an owner account whose review markers count (repeatable;
//                            also LANDING_REPORT_OWNER_ACCOUNTS; default: the
//                            repository's admin collaborators, else kylenesbit)
//   --agent-account <login>  an agent account whose review markers count (repeatable;
//                            also LANDING_REPORT_AGENT_ACCOUNTS, comma-separated)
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
// A review marker counts only from an owner account or a named agent
// account, whose association is OWNER, MEMBER or COLLABORATOR, on a comment
// that is not hidden. Main arrives on a release branch only through a sync PR
// (head `sync/…`, one commit, a merge whose second parent is on main), merged
// as a merge commit: it is listed under main merges, and main's own changes
// are not counted as the branch's. A sync is clean when `git merge-tree` of
// its parents has no conflict and gives its tree; a clean one needs no review,
// and any other needs a review summary of the resolution. The PR body is
// never read for this.
//
// Exit 1 lists the gaps: a PR without an independent review summary naming
// its merged head, a security-path PR without a security review naming it, a
// conflicted sync without a review, a first-parent commit that is neither a
// PR's squash nor a sync PR's merge, a commit without a DCO sign-off, a tip
// whose latest CI is not green, or a gate mark missing or failing.
// Otherwise exit 3 ("maintainer read required") when anything is flagged,
// and 0 ("no maintainer read required") when nothing is. Exit 2 is a usage
// error. docs/release-process.md has the comment conventions.

import { execFileSync } from "node:child_process";
import fs from "node:fs";
import { fileURLToPath } from "node:url";
import { repo } from "./github.mjs";
import { appsOn, prComments, trustedMarkerAuthor } from "./identities.mjs";
import { GATES } from "./statuses.mjs";

export const MIGRATIONS_PATH = "packages/server/src/storage/migrations";
const MIGRATION_FILE = /^\d{4}_[a-z0-9_]+\.ts$/;

// TODO(#2912): import security-paths.mjs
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
// With PUBLISHER_AGENT_IDENTITY=apps, identities.mjs decides instead: a marker
// counts only from a maintainer pinned by user id or the reviewer App's bot
// (agent-identities.json), and the lists below are not read.
/**
 * The owner's account, trusted to write a review marker when neither
 * `--owner-account`, LANDING_REPORT_OWNER_ACCOUNTS nor the repository's admin
 * collaborators can be read.
 */
export const OWNER_ACCOUNT = "kylenesbit";
/** Owner accounts, comma-separated (with `--owner-account`); else the repository's admins. */
export const OWNER_ACCOUNTS_ENV = "LANDING_REPORT_OWNER_ACCOUNTS";
/** Agent accounts trusted to write a review marker, comma-separated (with `--agent-account`). */
export const AGENT_ACCOUNTS_ENV = "LANDING_REPORT_AGENT_ACCOUNTS";
const TRUSTED_ASSOCIATIONS = ["OWNER", "MEMBER", "COLLABORATOR"];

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

function listed(value) {
  return (value ?? "")
    .split(",")
    .map((a) => a.trim())
    .filter(Boolean);
}

/**
 * The owner accounts: those named by `--owner-account`, else by
 * LANDING_REPORT_OWNER_ACCOUNTS, else the repository's admin collaborators,
 * else OWNER_ACCOUNT.
 */
export function ownerAccounts(owners, env, readAdmins) {
  if (owners.length > 0) return owners;
  const fromEnv = listed(env[OWNER_ACCOUNTS_ENV]);
  if (fromEnv.length > 0) return fromEnv;
  try {
    const admins = readAdmins();
    if (admins.length > 0) return admins;
  } catch {
    // Reading collaborators needs push access; fall back to the default.
  }
  return [OWNER_ACCOUNT];
}

/** The accounts whose markers count: the owners, then the agent accounts named. */
export function trustedAccounts(
  agents = [],
  env = process.env,
  owners = [OWNER_ACCOUNT],
) {
  return new Set([
    ...owners,
    ...agents,
    ...(env[AGENT_ACCOUNTS_ENV] ?? "")
      .split(",")
      .map((a) => a.trim())
      .filter(Boolean),
  ]);
}

/**
 * Whether a comment's author may write a review marker. With the agent Apps
 * on, identities.mjs's trustedMarkerAuthor (a maintainer by user id, or the
 * reviewer App's bot); otherwise an account in `accounts` whose association
 * with the repository is OWNER, MEMBER or COLLABORATOR.
 */
export function markerTrust({ apps, accounts }) {
  if (apps) return (c) => trustedMarkerAuthor(c.author);
  const set = new Set(accounts);
  return (c) =>
    set.has(c.author?.login) &&
    TRUSTED_ASSOCIATIONS.includes(c.authorAssociation);
}

/**
 * The newest comment that starts with `prefix` and names `sha`'s first ten
 * characters, by an author `trusted` accepts (markerTrust, or a set of
 * accounts), and not hidden. Anyone can comment on a public PR, so a marker
 * from anyone else counts for nothing.
 */
export function commentAt(comments, prefix, sha, trusted) {
  const trust =
    typeof trusted === "function"
      ? trusted
      : markerTrust({ apps: false, accounts: trusted });
  const want = short(sha);
  return (
    [...(comments ?? [])]
      .reverse()
      .find(
        (c) =>
          want.length === 10 &&
          trust(c) &&
          !c.isMinimized &&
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
  const opts = { exceptions: [], agents: [], owners: [], json: false };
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
    else if (a === "--agent-account") opts.agents.push(value());
    else if (a === "--owner-account") opts.owners.push(value());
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
  const apps = appsOn(io.env ?? process.env);
  // With the Apps on, comments come with each author's id and type.
  const commentsOf = (n, viewed) =>
    apps
      ? prComments((args) => {
          // The report's repository, not the working directory's: the query
          // names its owner and repo as -F fields.
          const [owner, name] = fullRepo.split("/");
          const pinned = args.map((a) =>
            a === "owner={owner}"
              ? `owner=${owner}`
              : a === "repo={repo}"
                ? `repo=${name}`
                : a,
          );
          try {
            return { status: 0, stdout: io.gh(pinned), stderr: "" };
          } catch (e) {
            return { status: 1, stdout: "", stderr: String(e.message) };
          }
        }, n)
      : (viewed ?? []);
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

  const view = (n, fields) =>
    json(io, ["pr", "view", String(n), "--repo", fullRepo, "--json", fields]);
  const onMain = (sha) => {
    try {
      io.git(["merge-base", "--is-ancestor", sha, "origin/main"]);
      return true;
    } catch {
      return false;
    }
  };
  const numbers = [];
  const syncs = [];
  const unattributed = [];
  for (const c of firstParent) {
    const squash = /\(#(\d+)\)\s*$/.exec(c.subject);
    if (c.parents.length === 1 && squash) {
      numbers.push(Number(squash[1]));
      continue;
    }
    // A sync PR merged as a merge commit: its head branch is sync/…, and its
    // one commit of its own (the others it lists are main's) is a merge whose
    // second parent is on main.
    const merged = /^Merge pull request #(\d+) from /.exec(c.subject);
    if (c.parents.length === 2 && merged) {
      const p = view(
        merged[1],
        "number,title,url,headRefName,headRefOid,commits,body,comments",
      );
      const head = p.headRefOid;
      const headParents = io
        .git(["rev-list", "--parents", "-n", "1", head])
        .trim()
        .split(" ");
      const second = headParents.length === 3 ? headParents[2] : undefined;
      const own = (p.commits ?? [])
        .map((x) => x.oid)
        .filter((oid) => oid === head || !onMain(oid));
      if (
        (p.headRefName ?? "").startsWith("sync/") &&
        c.parents[1] === head &&
        own.length === 1 &&
        own[0] === head &&
        second &&
        onMain(second)
      ) {
        // Clean from git, never from the PR body: redo the merge of the
        // sync commit's parents; it is clean only when that merge has no
        // conflict and its tree is the sync commit's tree.
        let autoTree = null;
        let conflicted = false;
        try {
          autoTree = io
            .git(["merge-tree", "--write-tree", headParents[1], second])
            .split("\n")[0]
            .trim();
        } catch (e) {
          conflicted = true;
          autoTree =
            String(e.stdout ?? "")
              .split("\n")[0]
              .trim() || null;
        }
        let resolved = [];
        if (autoTree) {
          resolved = io
            .git(["diff", "--name-only", autoTree, head])
            .split("\n")
            .filter(Boolean);
        }
        if (conflicted && resolved.length === 0 && !autoTree) {
          resolved = ["(the merge could not be recomputed)"];
        }
        syncs.push({
          number: p.number,
          title: p.title,
          url: p.url,
          head: p.headRefOid,
          mergeSha: c.sha,
          mainSha: second,
          clean: !conflicted && resolved.length === 0,
          conflicted,
          resolved,
          comments: commentsOf(p.number, p.comments),
        });
        continue;
      }
    }
    unattributed.push(c);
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
      if (!numbers.includes(n) && !syncs.some((x) => x.number === n)) {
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
    const p = view(n, "number,title,url,headRefOid,files,labels,comments");
    return {
      number: p.number,
      title: p.title,
      url: p.url,
      head: p.headRefOid,
      files: (p.files ?? []).map((f) => f.path),
      labels: (p.labels ?? []).map((l) => l.name),
      comments: commentsOf(p.number, p.comments),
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
    syncs,
    unattributed,
    apps,
    trusted: [
      ...trustedAccounts(
        opts.agents,
        io.env ?? process.env,
        ownerAccounts(opts.owners, io.env ?? process.env, () =>
          json(io, [
            "api",
            `repos/${fullRepo}/collaborators?permission=admin&per_page=100`,
          ]).map((u) => u.login),
        ),
      ),
    ],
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
  const trusted = markerTrust({ apps: data.apps, accounts: data.trusted });
  const prs = data.prs.map((pr) => {
    const summary = commentAt(pr.comments, REVIEW_SUMMARY, pr.head, trusted);
    return {
      ...pr,
      securityFiles: security(pr.files),
      surfaceFiles: surface(pr.files),
      summary,
      checks: localChecks(summary?.body),
      securityReview: commentAt(pr.comments, SECURITY_REVIEW, pr.head, trusted),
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
  // A clean sync needs no review; a conflicted one needs a review of its
  // resolutions, at its head.
  const syncs = data.syncs.map((x) => ({
    ...x,
    summary: commentAt(x.comments, REVIEW_SUMMARY, x.head, trusted),
  }));
  for (const x of syncs) {
    if (!x.clean && !x.summary) {
      gaps.push(
        `#${x.number}: a sync whose merge is not the clean merge of its parents (${x.conflicted ? "it conflicts" : "its tree differs"}${x.resolved.length ? `: ${x.resolved.join(", ")}` : ""}), with no "${REVIEW_SUMMARY} ${short(x.head)}" comment reviewing the resolution`,
      );
    }
  }
  // Fail closed: every first-parent commit is a PR's squash or a sync PR's merge.
  for (const c of data.unattributed) {
    gaps.push(
      `${short(c.sha)} "${c.subject}": on the branch's first-parent line but not a PR's squash or a sync PR's merge`,
    );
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
  const marks = gateMarks(data.statuses);
  for (const [gate, state] of Object.entries(marks)) {
    if (state !== "success") {
      gaps.push(`${short(data.tip)}: gate mark ${gate} is ${state}`);
    }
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
    marks,
    syncs,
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
      ...r.syncs.map(
        (x) =>
          `- Main merged in by [#${x.number}](${x.url}) at \`${short(x.mergeSha)}\` (main \`${short(x.mainSha)}\`): ${
            !x.clean
              ? `${x.conflicted ? "conflicted" : "not the clean merge"}, resolved in ${x.resolved.map((f) => `\`${f}\``).join(", ") || "(unknown)"}; review ${x.summary ? "done" : "missing"}`
              : "clean"
          }`,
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
      err: `${e.message}\nUsage: landing-report.mjs <minor> | --patch <version> <prev-tag>..<commit> [--json] [--private-out <path>] [--consumer-rows <path>] [--exception <text>] [--ledger <path>] [--owner-account <login>] [--agent-account <login>]`,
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
          syncs: report.syncs.map((x) => ({
            number: x.number,
            mainSha: x.mainSha,
            clean: x.clean,
            resolved: x.resolved,
            reviewSummary: x.summary?.body.split("\n")[0] ?? null,
          })),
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
