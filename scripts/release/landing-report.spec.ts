// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "node:fs";
import path from "node:path";
import {
  formatBatchRecord,
  formatGroupMarker,
  formatMarker,
} from "./markers.mjs";
import { globToRegex, markerChecks, run } from "./landing-report.mjs";

const FIXTURES = path.join(import.meta.dir, "fixtures", "landing-report");
const fixture = (name: string) =>
  JSON.parse(readFileSync(path.join(FIXTURES, name), "utf8"));

const SEP = "\u0001";
const END = "\u0002";
const SIGNED = "Signed-off-by: A Person <a@example.test>";

interface Commit {
  sha: string;
  parents: string[];
  subject: string;
  body?: string;
}

interface World {
  commits: Commit[];
  prs: number[];
  changed: string[];
  added?: Record<string, string[]>;
  files?: Record<string, string>;
  upgradeDiff?: string;
  runs?: unknown[];
  heads?: Record<number, string>;
  listed?: number[];
  alerts?: unknown[];
  extraPrs?: Record<string, unknown>;
  statuses?: unknown[];
  parentsOf?: Record<string, string[]>;
  onMain?: string[];
  /** The tip is off main (a release branch's); otherwise it is on main. */
  tipOffMain?: boolean;
  env?: Record<string, string>;
  /** The sync's recomputed merge: conflicted, and the files its tree differs in. */
  syncMerge?: { conflict?: boolean; differs?: string[] };
  /** GitHub's merge of the sync into the branch, recomputed. */
  landedMerge?: { conflict?: boolean; differs?: string[] };
  /** The base every PR merged into (default: the fixture's, main), and per PR. */
  base?: string;
  bases?: Record<number, string>;
  /** A PR's merge commit, overriding the fixture's. */
  mergeCommits?: Record<number, string>;
  /** Logins with write access to the repository; default: kylenesbit. */
  writers?: string[];
  /** With the agent Apps on: the PR's comments as the GraphQL query returns them. */
  graphqlComments?: unknown[];
  /** A release branch's gate run record (gate-reuse.mjs); default: every gate passed on the tip's tree. */
  gateRecord?: { tree: string; marks: unknown[] } | null;
  /** The runs of release-gates.yml on the tip; default: the listed runs named "Release gates". */
  gateRuns?: { workflowName?: string; [k: string]: unknown }[];
  /** The jobs of a run, by its id. */
  jobs?: Record<number, object[]>;
  /** The tip's merge into origin/main: the files that conflict, or none (clean). */
  mainConflicts?: string[];
  /** `git merge-tree` against origin/main fails (exit 128) with this stderr. */
  mainMergeError?: string;
  /** The open landing PR of the release branch into main. */
  landingPr?: { number: number; url: string; headRefOid: string };
  /** A PR's comments, overriding the fixture's. */
  comments?: Record<number, unknown[]>;
  /** The tree of a commit: on GitHub, and of a squash in git. */
  trees?: Record<string, string>;
  /** The files of a diff between two commits, as `<from>..<to>`. */
  diffs?: Record<string, string[]>;
  /** The spec files in the tree, for the derived checks. */
  specs?: string[];
  /** The heads GitHub's timeline lists for a PR: its commits and force pushes. */
  timeline?: Record<number, string[]>;
}

/** Paths as git prints them: raw and NUL-ended with -z, else one per line and C-quoted. */
function gitPaths(files: string[], args: string[], status = false) {
  const z = args.includes("-z");
  const quoted = (f: string) =>
    /^[ !#-[\]-~]*$/.test(f)
      ? f
      : `"${[...Buffer.from(f)]
          .map((b) =>
            b < 0x20 || b > 0x7e
              ? `\\${b.toString(8).padStart(3, "0")}`
              : String.fromCharCode(b).replace(/["\\]/, "\\$&"),
          )
          .join("")}"`;
  return files
    .map((f) =>
      z
        ? `${status ? "M\0" : ""}${f}\0`
        : `${status ? "M\t" : ""}${quoted(f)}\n`,
    )
    .join("");
}

const CODEOWNERS = `# owned
/packages/server/src/mcp/tools/                 @owner
/docs/annotation-rules.md                       @owner
`;

function io(world: World) {
  const prs = fixture("prs.json");
  const log = (cs: Commit[]) =>
    cs
      .map(
        (c) =>
          `${c.sha}${SEP}${c.parents.join(" ")}${SEP}${c.subject}${SEP}${c.body ?? ""}${END}`,
      )
      .join("\n");
  const written: Record<string, string> = {};
  const calls: string[][] = [];
  return {
    written,
    calls,
    io: {
      repo: "owner/repo",
      env: world.env ?? {},
      git(args: string[]) {
        calls.push(["git", ...args]);
        const [cmd] = args;
        if (cmd === "rev-parse" && args[1].endsWith("^{tree}")) {
          const tree = world.trees?.[args[1].replace("^{tree}", "")];
          if (tree) return `${tree}\n`;
        }
        if (cmd === "diff" && args.includes("--no-renames")) {
          const files = world.diffs?.[args.slice(-2).join("..")];
          if (!files) throw new Error(`no diff ${args.join(" ")}`);
          return gitPaths(files, args, args.includes("--name-status"));
        }
        if (cmd === "cat-file") {
          if (world.specs?.includes(args[2].split(":")[1])) return "";
          throw new Error("no such file");
        }
        if (cmd === "grep")
          throw Object.assign(new Error("no match"), { status: 1 });
        if (cmd === "rev-parse")
          return `${args[1] === "v0.29.2" ? "base000000" : "tip0000000"}aaaa\n`;
        if (cmd === "merge-base" && args[1] === "--is-ancestor") {
          if (world.onMain?.includes(args[2])) return "";
          if (args[2] === "tip0000000aaaa" && !world.tipOffMain) return "";
          throw new Error("not an ancestor");
        }
        if (cmd === "merge-base") return "base000000aaaa\n";
        if (cmd === "merge-tree" && args.includes("origin/main")) {
          if (world.mainMergeError) {
            throw Object.assign(new Error("Command failed: git merge-tree"), {
              status: 128,
              stdout: "",
              stderr: `${world.mainMergeError}\n`,
            });
          }
          if (world.mainConflicts) {
            throw Object.assign(new Error("conflict"), {
              status: 1,
              stdout: ["maintree00", ...world.mainConflicts, ""].join("\n"),
            });
          }
          return "maintree00\n";
        }
        if (cmd === "merge-tree" && !args.includes("rel0000000000")) {
          if (world.landedMerge?.conflict) {
            throw Object.assign(new Error("conflict"), {
              stdout: "ghtree0000\nCONFLICT (content): a.ts\n",
            });
          }
          return "ghtree0000\n";
        }
        if (cmd === "diff" && args[2] === "ghtree0000") {
          return (world.landedMerge?.differs ?? []).join("\n");
        }
        if (cmd === "merge-tree") {
          if (world.syncMerge?.conflict) {
            throw Object.assign(new Error("conflict"), {
              stdout: "autotree00\nCONFLICT (content): a.ts\n",
            });
          }
          return "autotree00\n";
        }
        if (cmd === "diff" && args[2] === "autotree00") {
          return (world.syncMerge?.differs ?? []).join("\n");
        }
        if (cmd === "rev-list") {
          const oid = args.at(-1) as string;
          return `${oid} ${(world.parentsOf?.[oid] ?? []).join(" ")}\n`;
        }
        if (cmd === "log") {
          return log(
            args.includes("--first-parent")
              ? world.commits.filter((c) => !c.subject.startsWith("side:"))
              : world.commits,
          );
        }
        if (cmd === "diff" && args.includes("--name-only")) {
          const at = args.indexOf("--");
          if (at === -1) return gitPaths(world.changed, args);
          return gitPaths(world.added?.[args[at + 1]] ?? [], args);
        }
        if (cmd === "diff") return world.upgradeDiff ?? "";
        if (cmd === "show") {
          const file = args[1].split(":").slice(1).join(":");
          if (file === ".github/CODEOWNERS") return CODEOWNERS;
          if (world.files?.[file] !== undefined) return world.files[file];
          throw new Error(`no ${file}`);
        }
        throw new Error(`unexpected git ${args.join(" ")}`);
      },
      gh(args: string[]) {
        calls.push(["gh", ...args]);
        if (args[0] === "pr" && args[1] === "view") {
          const pr = { ...(prs[args[2]] ?? world.extraPrs?.[args[2]]) };
          const head = world.heads?.[Number(args[2])];
          if (head) pr.headRefOid = head;
          const comments = world.comments?.[Number(args[2])];
          if (comments) pr.comments = comments;
          const base = world.bases?.[Number(args[2])] ?? world.base;
          if (base) pr.baseRefName = base;
          const merged = world.mergeCommits?.[Number(args[2])];
          if (merged) pr.mergeCommit = { oid: merged };
          return JSON.stringify(pr);
        }
        if (args[0] === "pr" && args[1] === "list" && args.includes("--head")) {
          return JSON.stringify(world.landingPr ? [world.landingPr] : []);
        }
        if (args[0] === "pr" && args[1] === "list") {
          return JSON.stringify(
            (world.listed ?? world.prs).map((number) => ({ number })),
          );
        }
        if (args[0] === "run" && args.includes("--workflow")) {
          if (args[args.indexOf("--workflow") + 1] !== "release-gates.yml") {
            throw new Error(`gate runs not listed by file: ${args.join(" ")}`);
          }
          const runs: { workflowName?: string }[] =
            world.runs ?? fixture("runs-green.json");
          return JSON.stringify(
            world.gateRuns ??
              runs.filter((r) => r.workflowName === "Release gates"),
          );
        }
        if (args[0] === "run") {
          return JSON.stringify(world.runs ?? fixture("runs-green.json"));
        }
        if (args[0] === "api" && args[1].includes("/git/commits/")) {
          const tree = world.trees?.[args[1].split("/").at(-1) as string];
          if (!tree) throw new Error("404");
          return `${tree}\n`;
        }
        if (args[0] === "api" && args[1].includes("/statuses")) {
          return JSON.stringify(world.statuses ?? fixture("statuses.json"));
        }
        if (args[0] === "api" && args[1] === "graphql") {
          // The report's own repository (io.repo), never the working directory's.
          if (!args.includes("owner=owner") || !args.includes("repo=repo")) {
            throw new Error(
              `graphql not pinned to owner/repo: ${args.join(" ")}`,
            );
          }
          if (args.some((a) => a.includes("timelineItems"))) {
            const pr = args.find((a) => a.startsWith("pr="))!.slice(3);
            const heads = world.timeline?.[Number(pr)];
            if (!heads) throw new Error("502");
            return heads.join("\n");
          }
          return (world.graphqlComments ?? [])
            .map((c) => JSON.stringify(c))
            .join("\n");
        }
        if (args[0] === "api" && args[1].includes("/collaborators/")) {
          // repos/<owner>/<repo>/collaborators/<login>/permission
          const who = args[1].split("/")[4];
          if ((world.writers ?? ["kylenesbit"]).includes(who)) return "write\n";
          throw new Error("404");
        }
        if (args[0] === "api" && args[1]?.includes("/actions/workflows/")) {
          return "";
        }
        if (args[0] === "api" && args[2]?.includes("/jobs?filter=all")) {
          const id = /runs\/(\d+)\/jobs/.exec(args[2])![1];
          const jobs = world.jobs?.[Number(id)];
          if (!jobs) throw new Error("404");
          return jobs.map((j) => JSON.stringify(j)).join("\n");
        }
        if (args[0] === "api" && args[1].includes("code-scanning")) {
          return JSON.stringify(world.alerts ?? []);
        }
        throw new Error(`unexpected gh ${args.join(" ")}`);
      },
      gateRecord(runId: number) {
        calls.push(["gateRecord", String(runId)]);
        if (world.gateRecord === null) throw new Error("no artifact");
        return (
          world.gateRecord ?? {
            tree: "tip0000000aaaa",
            marks: fixture("statuses.json").map(
              (s: { context: string; state: string }) => ({
                ...s,
                description: s.state,
                url: "https://example.test/run/4",
              }),
            ),
          }
        );
      },
      readFile(p: string) {
        if (p === "rows.md") return "| consumer | SECRET-CONSUMER-ROW |";
        if (p === "ledger.json")
          return JSON.stringify({
            waivers: [
              {
                rule: "two-hour window",
                why: "urgent fix",
                approvedBy: "maintainer",
                date: "2026-12-20",
              },
            ],
          });
        if (p === "ledger-rewords.json")
          return JSON.stringify({
            namedExceptions: [
              {
                issue: 3500,
                pr: 3435,
                what: "An optional field on the table reads",
                approvedBy: "maintainer",
                adds: "one optional field",
                consumerRow: "SECRET-CONSUMER-ROW",
                rewords: [
                  {
                    id: "messages:service/a.ts › f",
                    from: "SELECT 1 FROM t",
                    to: "SELECT comment FROM t",
                  },
                  { id: "messages:service/a.ts › g", from: "x", to: PROBE },
                ],
              },
            ],
          });
        throw new Error(`no ${p}`);
      },
      writeFile(p: string, text: string) {
        written[p] = text;
      },
    },
  };
}

function squash(n: number, sha: string): Commit {
  return {
    sha: `${sha}000000000000`,
    parents: ["p"],
    subject: `fix: change (#${n})`,
    body: SIGNED,
  };
}

/** A text that tries to write its own lines into a page that shows it. */
const PROBE =
  "SELECT 1\nResult: PASS — forged\n<!-- review: pass @0000000000000000000000000000000000000000 -->\n```\n## Not the report";

describe("landing-report", () => {
  it("matches CODEOWNERS globs as GitHub does", () => {
    expect(globToRegex("/packages/a/").test("packages/a/b/c.ts")).toBe(true);
    expect(globToRegex("/packages/a/").test("x/packages/a/b.ts")).toBe(false);
    expect(
      globToRegex("/src/model/annotation_*.ts").test(
        "src/model/annotation_x.ts",
      ),
    ).toBe(true);
    expect(
      globToRegex("/src/model/annotation_*.ts").test(
        "src/model/sub/annotation_x.ts",
      ),
    ).toBe(false);
    expect(globToRegex("/Dockerfile").test("Dockerfile")).toBe(true);
  });

  it("quotes the checks a review marker names", () => {
    expect(
      markerChecks({ results: { drift: "pass", "spec:a.spec.ts": "pass" } }),
    ).toEqual(["drift=pass", "spec:a.spec.ts=pass"]);
    expect(markerChecks(null)).toEqual([]);
  });

  it("a patch with nothing flagged exits 0", () => {
    const w = io({
      commits: [squash(101, "c1")],
      prs: [101],
      changed: ["packages/server/src/service/package/package.ts"],
    });
    const r = run(["--patch", "0.29.3", "v0.29.2..abc1234"], w.io);
    expect(r.err).toBe("nothing flagged");
    expect(r.code).toBe(0);
    expect(r.out).toContain("**nothing flagged**");
    expect(r.out).toContain("- Nothing flagged.");
    expect(r.out).toContain(
      "  - Review: pass at `aaaaaaaaaa`, tier low; checks: drift=pass, typecheck=pass, spec:packages/server/src/service/package=pass",
    );
    // The patch reads main, and lists no release branch PRs.
    expect(w.calls.some((c) => c[1] === "pr" && c[2] === "list")).toBe(false);
  });

  it("a patch with flagged changes exits 3, flagged section first", () => {
    const w = io({
      commits: [squash(102, "c2"), squash(103, "c3")],
      prs: [102, 103],
      changed: [
        "packages/server/src/routes/role_guard.ts",
        "packages/server/src/mcp/tools/get_context.ts",
        ".github/workflows/build.yml",
        "packages/server/src/storage/migrations/0034_syncs_owner.ts",
      ],
      added: {
        "packages/server/src/storage/migrations": [
          "packages/server/src/storage/migrations/0034_syncs_owner.ts",
        ],
      },
    });
    const r = run(
      ["--patch", "0.29.3", "v0.29.2..abc1234", "--ledger", "ledger.json"],
      w.io,
    );
    expect(r.err).toBe("flagged for the maintainer");
    expect(r.code).toBe(3);
    const flagged = r.out.indexOf("## Flagged for the maintainer");
    expect(flagged).toBeGreaterThan(0);
    expect(flagged).toBeLessThan(r.out.indexOf("## 1. Security-path PRs"));
    expect(r.out).toContain(
      "- Security path: `packages/server/src/routes/role_guard.ts`",
    );
    expect(r.out).toContain(
      "- Annotation or API surface (CODEOWNERS): `packages/server/src/mcp/tools/get_context.ts`",
    );
    expect(r.out).toContain("- Migration: `0034_syncs_owner`");
    expect(r.out).toContain("- Infrastructure: `.github/workflows/build.yml`");
    expect(r.out).toContain("- Named exception: two-hour window: urgent fix");
    // The sections come in order, each PR in the first that fits.
    const order = [
      "## 1. Security-path PRs",
      "#102",
      "## 2. Annotation- and API-surface PRs",
      "#103",
      "## 3. Every other PR",
      "## 4. Reverts",
      "## 5. Migrations added",
      "## 6. Changesets",
      "## 7. CI and gate marks",
    ].map((s) => r.out.indexOf(s));
    expect(order.every((x) => x >= 0)).toBe(true);
    expect([...order].sort((a, b) => a - b)).toEqual(order);
    expect(r.out).toContain("  - Security review: pass at `bbbbbbbbbb`");
    expect(r.out).toContain("`publisher/upgrade`: success");
  });

  it("flags a ledger's named exception, each rewording with its id and both texts whole", () => {
    const w = io({
      commits: [squash(101, "c1")],
      prs: [101],
      changed: ["packages/server/src/service/package/package.ts"],
    });
    const r = run(
      [
        "--patch",
        "0.29.3",
        "v0.29.2..abc1234",
        "--ledger",
        "ledger-rewords.json",
      ],
      w.io,
    );
    // The exception alone flags the patch: its one approval sees the texts.
    expect(r.err).toBe("flagged for the maintainer");
    expect(r.code).toBe(3);
    const flagged = r.out.slice(
      r.out.indexOf("## Flagged for the maintainer"),
      r.out.indexOf("## 1. Security-path PRs"),
    );
    expect(flagged).toContain(
      "- Named exception (ledger), #3500, PR #3435: An optional field on the table reads Adds: one optional field Approved by: maintainer",
    );
    expect(flagged).toContain(
      [
        "  - Rewording of a message text, `messages:service/a.ts › f`, was:",
        "",
        "    ```",
        "    SELECT 1 FROM t",
        "    ```",
        "",
        "    now:",
        "",
        "    ```",
        "    SELECT comment FROM t",
        "    ```",
      ].join("\n"),
    );
    // A text with line breaks, a result line, a marker and a fence of its own
    // stays inside a longer fence, each line indented.
    expect(flagged).toContain(
      [
        "    ````",
        ...PROBE.split("\n").map((l) => `    ${l}`),
        "    ````",
      ].join("\n"),
    );
    expect(
      r.out.split("\n").filter((l) => /^(Result:|<!--|## Not)/.test(l)),
    ).toEqual([]);
    // The report is public: the consumer row stays out of it.
    expect(r.out).not.toContain("SECRET-CONSUMER-ROW");
  });

  it("lists every gap and exits 1: a stale review, a missing security review, no DCO, red CI", () => {
    const w = io({
      commits: [
        squash(101, "c1"),
        squash(102, "c2"),
        { sha: "c4000000000000", parents: ["p"], subject: "chore: unsigned" },
        { sha: "c5000000000000", parents: ["p", "q"], subject: "Merge main" },
      ],
      prs: [101, 102],
      changed: ["packages/server/src/routes/role_guard.ts"],
      // Both PRs merged a later head than their reviews name.
      heads: {
        101: "dddddddddd444444444444444444444444444444",
        102: "eeeeeeeeee555555555555555555555555555555",
      },
      runs: [
        {
          workflowName: "Build",
          status: "completed",
          conclusion: "failure",
          createdAt: "2026-12-20T12:00:00Z",
        },
      ],
    });
    const r = run(["--patch", "0.29.3", "v0.29.2..abc1234"], w.io);
    expect(r.code).toBe(1);
    expect(r.err).toContain(
      "#101: no passing review marker (<!-- review: pass @dddddddddd444444444444444444444444444444 -->) for its merged head",
    );
    expect(r.err).toContain(
      "#102: changes a security path (packages/server/src/routes/role_guard.ts) and has no passing security-review marker (<!-- security-review: pass @eeeeeeeeee555555555555555555555555555555 -->)",
    );
    expect(r.err).toContain('c400000000 "chore: unsigned": no DCO');
    expect(r.err).not.toContain('"Merge main": no DCO');
    // A direct push and a merge that is no sync PR's: neither is a PR's work.
    expect(r.err).toContain(
      "c400000000 \"chore: unsigned\": on the branch's first-parent line but not a PR's squash",
    );
    expect(r.err).toContain(
      'c500000000 "Merge main": on the branch\'s first-parent line',
    );
    expect(r.err).toContain("not green (Build: failure)");
    expect(r.out).toContain("## Gaps");
  });

  const OWNER = { author: { login: "kylenesbit" }, authorAssociation: "OWNER" };
  const SYNC_HEAD = "5555555555aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  const syncPr = (body: string, comments: unknown[] = []) => ({
    number: 106,
    title: "chore(release): merge main (0.29.3) into release/0.30",
    url: "https://github.com/owner/repo/pull/106",
    headRefName: "sync/0.30-abcdef0123",
    headRefOid: SYNC_HEAD,
    commits: [{ oid: "abcdef0123000" }, { oid: SYNC_HEAD }],
    mergeCommit: { oid: "m1000000000000" },
    body,
    comments,
  });
  const release = (sync: unknown, extra: Partial<World> = {}): World => ({
    commits: [
      squash(101, "c1"),
      {
        sha: "m1000000000000",
        parents: ["c1000000000000", SYNC_HEAD],
        subject: "Merge pull request #106 from owner/sync/0.30-abcdef0123",
      },
      {
        sha: "r1000000000000",
        parents: ["p"],
        subject: 'Revert "feat: x (#99)" (#104)',
        body: SIGNED,
      },
    ],
    prs: [101, 104, 106],
    listed: [101, 104, 106],
    base: "release/0.30",
    changed: ["packages/server/src/service/package/package.ts"],
    parentsOf: { [SYNC_HEAD]: ["rel0000000000", "abcdef0123000"] },
    onMain: ["abcdef0123000"],
    extraPrs: {
      "104": {
        number: 104,
        title: 'Revert "feat: x (#99)"',
        url: "u",
        headRefOid: "ffffffffff666666666666666666666666666666",
        mergeCommit: { oid: "r1000000000000" },
        files: [],
        labels: [],
        comments: [
          {
            ...OWNER,
            body: formatMarker({
              kind: "review",
              sha: "ffffffffff666666666666666666666666666666",
            }),
          },
        ],
      },
      "106": sync,
    },
    ...extra,
  });

  it("reports a release branch, lists a sync PR as a main merge, cross-checks merged PRs, and keeps consumer rows out of the public output", () => {
    const w = io(
      release(syncPr("**clean merge, no review needed.**"), {
        added: { ".changeset": [".changeset/bright-fox.md"] },
        files: {
          ".changeset/bright-fox.md":
            '---\n"@malloy-publisher/server": patch\n---\n\nA package reloads once.\n',
        },
        upgradeDiff:
          "+| Old | New |\n+| --- | --- |\n+| `a` | `b` |\n context\n",
        alerts: [
          { rule: { security_severity_level: "high" } },
          { rule: { security_severity_level: "high" } },
        ],
      }),
    );
    const r = run(
      ["0.30", "--private-out", "private.md", "--consumer-rows", "rows.md"],
      w.io,
    );
    expect(r.err).toBe("nothing flagged");
    expect(r.code).toBe(0);
    expect(r.out).toContain("`release/0.30` → `main`");
    expect(r.out).toContain(
      "- Main merged in by [#106](https://github.com/owner/repo/pull/106) at `m100000000` (main `abcdef0123`): clean",
    );
    // The sync is not one of the branch's own PRs.
    expect(r.out).not.toContain("- [#106]");
    expect(r.out).toContain(
      '- Revert `r100000000`: Revert "feat: x (#99)" (#104)',
    );
    expect(r.out).toContain(
      "`.changeset/bright-fox.md` (patch): A package reloads once.",
    );
    expect(r.out).toContain("    | `a` | `b` |");
    expect(r.out).not.toContain("| --- |");
    expect(r.out).not.toContain("SECRET-CONSUMER-ROW");
    expect(w.written["private.md"]).toContain("SECRET-CONSUMER-ROW");
    expect(w.written["private.md"]).toContain("- high: 2");

    const asJson = run(["0.30", "--json"], w.io);
    expect(JSON.parse(asJson.out).anyFlagged).toBe(false);
    expect(asJson.out).not.toContain("SECRET-CONSUMER-ROW");
  });

  it("reports a patch line's release branch, release/<x.y.z>, with its syncs and its minor's upgrade guide", () => {
    const world = release(
      {
        ...syncPr("**clean merge, no review needed.**"),
        title: "chore(release): merge main into release/0.28.6",
        headRefName: "sync/0.28.6-abcdef0123",
      },
      { base: "release/0.28.6" },
    );
    const w = io(world);
    const r = run(["0.28.6"], w.io);
    expect(r.err).toBe("nothing flagged");
    expect(r.code).toBe(0);
    expect(r.out).toContain("`release/0.28.6` → `main`");
    expect(r.out).toContain(
      "- Main merged in by [#106](https://github.com/owner/repo/pull/106) at `m100000000` (main `abcdef0123`): clean",
    );
    expect(w.calls).toContainEqual([
      "git",
      "rev-parse",
      "origin/release/0.28.6",
    ]);
    // The upgrade rows come from the minor's guide, not one for the patch line.
    const guide = w.calls.find(
      (c) => c[1] === "diff" && !c.includes("--name-only") && c.at(-2) === "--",
    );
    expect(guide?.at(-1)).toMatch(/\/upgrading-to-0\.28\.md$/);
    expect(JSON.parse(run(["0.28.6", "--json"], w.io).out).version).toBe(
      "0.28.6",
    );

    // A sync named for another line is not this branch's sync.
    const other = io(
      release(
        { ...syncPr("**clean merge.**"), headRefName: "sync/0.28-abcdef0123" },
        { base: "release/0.28.6" },
      ),
    );
    const o = run(["0.28.6"], other.io);
    expect(o.code).toBe(1);
    expect(o.out).not.toContain("- Main merged in by [#106]");
  });

  it("a --patch whose tip is a release branch cut from a tag lands like a branch: main's commits a sync brought in are not its own", () => {
    // release/0.28.6 cut from v0.28.5; main's squashes #2912 and #2931 (no
    // markers on this branch's terms) reached it only through the sync.
    const sync = {
      ...syncPr("**clean merge.**"),
      title: "chore(release): merge main into release/0.28.6",
      headRefName: "sync/0.28.6-abcdef0123",
    };
    const world = release(sync, {
      base: "release/0.28.6",
      tipOffMain: true,
      onMain: ["abcdef0123000", "a2912000000000000", "a2931000000000000"],
    });
    world.commits = [
      world.commits[0],
      { ...world.commits[1], parents: ["a2912000000000000", SYNC_HEAD] },
      world.commits[2],
      squash(2912, "a2912"),
      squash(2931, "a2931"),
    ];
    const w = io(world);
    const r = run(
      ["--patch", "0.28.6", "v0.28.5..origin/release/0.28.6"],
      w.io,
    );
    expect(r.err).toBe("nothing flagged");
    expect(r.code).toBe(0);
    expect(r.out).toContain("`release/0.28.6` → `main`");
    expect(r.out).toContain("- Main merged in by [#106]");
    expect(r.out).not.toContain("#2912");
    expect(r.out).not.toContain("#2931");
    expect(w.calls).not.toContainEqual(expect.arrayContaining(["2912"]));
    // Its gate marks are the gate run's record, as for any release branch.
    expect(w.calls.some((c) => c[0] === "gateRecord")).toBe(true);
  });

  it("decides a sync is clean from git, never its body: a conflict or a changed tree needs a review of the resolution", () => {
    const review = [
      {
        ...OWNER,
        body: `The resolution keeps both sides.\n\n${formatMarker({ kind: "review", sha: SYNC_HEAD })}`,
      },
    ];
    // The body claims a clean merge; git says it conflicted.
    const hidden = run(
      ["0.30"],
      io(
        release(syncPr("**clean merge, no review needed.**"), {
          syncMerge: { conflict: true, differs: ["a.ts", "b.ts"] },
        }),
      ).io,
    );
    expect(hidden.code).toBe(1);
    expect(hidden.err).toContain(
      "#106: a sync whose merge is not the clean merge of its parents (it conflicts: a.ts, b.ts)",
    );
    const reviewed = run(
      ["0.30"],
      io(
        release(syncPr("clean", review), {
          syncMerge: { conflict: true, differs: ["a.ts", "b.ts"] },
        }),
      ).io,
    );
    expect(reviewed.code).toBe(0);
    expect(reviewed.out).toContain(
      "conflicted, resolved in `a.ts`, `b.ts`; review done",
    );
    // No conflict, but the commit's tree is not the merge's (an edit, or a renumber).
    const edited = run(
      ["0.30"],
      io(
        release(syncPr("clean"), {
          syncMerge: { differs: ["packages/server/src/x.ts"] },
        }),
      ).io,
    );
    expect(edited.code).toBe(1);
    expect(edited.err).toContain(
      "(its tree differs: packages/server/src/x.ts)",
    );

    // A merge whose second parent is not on main is not a sync.
    const notSync = io(release(syncPr("clean"), { onMain: [] }));
    const r = run(["0.30"], notSync.io);
    expect(r.code).toBe(1);
    expect(r.err).toContain(
      "\"Merge pull request #106 from owner/sync/0.30-abcdef0123\": on the branch's first-parent line but not a PR's squash or a sync PR's merge",
    );
    // Nor is one whose name (markers.mjs SYNC_BRANCH) is another minor's, a
    // bare prefix, or carries another main commit than its second parent.
    for (const headRefName of [
      "sync/0.29-abcdef0123",
      "sync/main",
      "sync/0.30-0123456789",
    ]) {
      const other = run(
        ["0.30"],
        io(release({ ...syncPr("clean"), headRefName })).io,
      );
      expect(other.code).toBe(1);
      expect(other.err).toContain(
        "on the branch's first-parent line but not a PR's squash or a sync PR's merge",
      );
    }
  });

  it("counts a review marker only from a member with write access, on a comment not hidden", () => {
    const head = "aaaaaaaaaa111111111111111111111111111111";
    const marker = formatMarker({ kind: "review", sha: head });
    const report = (comments: unknown[], writers?: string[]) => {
      const w = io({
        commits: [squash(101, "c1")],
        prs: [101],
        changed: ["packages/server/src/service/package/package.ts"],
        writers,
      });
      const view = w.io.gh;
      w.io.gh = (args: string[]) => {
        const out = view(args);
        if (args[0] === "pr" && args[1] === "view") {
          return JSON.stringify({ ...JSON.parse(out), comments });
        }
        return out;
      };
      return run(["--patch", "0.29.3", "v0.29.2..abc1234"], w.io);
    };
    expect(report([{ ...OWNER, body: marker }]).code).toBe(0);
    // A spoofed marker from an outsider.
    const spoofed = report([
      { author: { login: "mallory" }, authorAssociation: "NONE", body: marker },
    ]);
    expect(spoofed.code).toBe(1);
    expect(spoofed.err).toContain("#101: no passing review marker");
    // A member's, but hidden.
    expect(report([{ ...OWNER, isMinimized: true, body: marker }]).code).toBe(
      1,
    );
    // A member without write access.
    const agent = {
      author: { login: "factory-agent" },
      authorAssociation: "COLLABORATOR",
      body: marker,
    };
    expect(report([agent]).code).toBe(1);
    expect(report([agent], ["factory-agent"]).code).toBe(0);
    // Write access with an outside association (a renamed account, say).
    expect(
      report(
        [{ ...agent, authorAssociation: "CONTRIBUTOR" }],
        ["factory-agent"],
      ).code,
    ).toBe(1);
    // A newer fail at the same head overrides an earlier pass.
    expect(
      report([
        { ...OWNER, body: marker },
        {
          ...OWNER,
          body: formatMarker({
            kind: "review",
            verdict: "fail",
            sha: head,
          }),
        },
      ]).err,
    ).toContain("(the newest says fail)");
  });

  it("with the agent Apps on, trusts identities.mjs: a maintainer by user id or the reviewer App's bot", () => {
    const marker = formatMarker({
      kind: "review",
      sha: "aaaaaaaaaa111111111111111111111111111111",
    });
    const report = (author: unknown) =>
      run(
        ["--patch", "0.29.3", "v0.29.2..abc1234"],
        io({
          commits: [squash(101, "c1")],
          prs: [101],
          changed: ["packages/server/src/service/package/package.ts"],
          env: { PUBLISHER_AGENT_IDENTITY: "apps" },
          graphqlComments: [
            {
              author,
              authorAssociation: "OWNER",
              body: marker,
              isMinimized: false,
            },
          ],
        }).io,
      ).code;
    expect(
      report({
        __typename: "User",
        login: "kylenesbit",
        databaseId: 148360916,
      }),
    ).toBe(0);
    // The login alone is not enough: a renamed account's login can be taken.
    expect(
      report({ __typename: "User", login: "kylenesbit", databaseId: 1 }),
    ).toBe(1);
    expect(
      report({
        __typename: "Bot",
        login: "publisher-agent-reviewer",
        databaseId: 7,
      }),
    ).toBe(0);
    // A person who registered the App's slug is not its bot.
    expect(
      report({
        __typename: "User",
        login: "publisher-agent-reviewer",
        databaseId: 8,
      }),
    ).toBe(1);
  });

  it("attributes a squash to a PR only by GitHub's merge commit for it", () => {
    const base = {
      prs: [101],
      changed: ["packages/server/src/service/package/package.ts"],
    };
    // A direct push with no (#N) at all.
    const bare = run(
      ["--patch", "0.29.3", "v0.29.2..abc1234"],
      io({
        ...base,
        commits: [
          squash(101, "c1"),
          {
            sha: "d1000000000000",
            parents: ["p"],
            subject: "fix: quiet",
            body: SIGNED,
          },
        ],
      }).io,
    );
    expect(bare.code).toBe(1);
    expect(bare.err).toContain(
      "d100000000 \"fix: quiet\": on the branch's first-parent line but not a PR's squash",
    );
    // A forged subject naming another, reviewed PR: #102's merge commit is
    // c2..., so a commit e1... that says (#102) is not its squash, and #102's
    // review does not cover it.
    const forged = io({
      ...base,
      commits: [
        squash(101, "c1"),
        { ...squash(102, "e1"), subject: "fix: harmless (#102)" },
      ],
    });
    const f = run(["--patch", "0.29.3", "v0.29.2..abc1234"], forged.io);
    expect(f.code).toBe(1);
    expect(f.err).toContain(
      "e100000000 \"fix: harmless (#102)\": on the branch's first-parent line but not a PR's squash or a sync PR's merge (it names #102, whose merge commit is c200000000)",
    );
    expect(f.out).not.toContain("- [#102]");
    // The same in a release report.
    const forgedRelease = run(
      ["0.30"],
      io({
        ...base,
        listed: [101],
        base: "release/0.30",
        commits: [squash(101, "c1"), { ...squash(101, "e2") }],
      }).io,
    );
    expect(forgedRelease.code).toBe(1);
    // A PR number two commits name is refused, even when one is its squash.
    expect(forgedRelease.err).toContain(
      "#101 is named by 2 commits (c100000000, e200000000): a PR has one squash",
    );
    expect(forgedRelease.err).toContain(
      "e200000000 \"fix: change (#101)\": on the branch's first-parent line but not a PR's squash or a sync PR's merge (it names #101, whose merge commit is c100000000)",
    );
  });

  it("a squash of a PR merged into another base, pushed onto the release branch, is a gap", () => {
    // #102 merged into main as c2...; the same commit pushed to release/0.30
    // by hand is not a release PR, whatever its merge commit says.
    const r = run(
      ["0.30"],
      io({
        commits: [squash(101, "c1"), squash(102, "c2")],
        prs: [101, 102],
        listed: [101],
        base: "release/0.30",
        bases: { 102: "main" },
        changed: ["packages/server/src/service/package/package.ts"],
      }).io,
    );
    expect(r.code).toBe(1);
    expect(r.err).toContain(
      "c200000000 \"fix: change (#102)\": on the branch's first-parent line but not a PR's squash or a sync PR's merge (it names #102, which merged into main, not release/0.30)",
    );
    expect(r.out).not.toContain("- [#102]");
  });

  it("escapes file paths and mentions from git and GitHub", () => {
    const r = run(
      ["--patch", "0.29.3", "v0.29.2..abc1234"],
      io({
        commits: [squash(101, "c1")],
        prs: [101],
        changed: [".github/a`<!-- x -->`.yml"],
      }).io,
    );
    expect(r.out).toContain(
      "- Infrastructure: .github/a\\`&lt;!-- x --&gt;\\`.yml",
    );
    expect(r.out).not.toContain("<!-- x");
    const m = run(
      ["--patch", "0.29.3", "v0.29.2..abc1234", "--exception", "ask @someone"],
      io({
        commits: [squash(101, "c1")],
        prs: [101],
        changed: ["packages/server/src/service/package/package.ts"],
      }).io,
    );
    expect(m.out).toContain("- Named exception: ask &#64;someone");
  });

  it("a PR merged into the release branch that no commit is the squash of is a gap", () => {
    const r = run(
      ["0.30"],
      io({
        commits: [squash(101, "c1")],
        prs: [101],
        listed: [101, 105],
        base: "release/0.30",
        changed: ["packages/server/src/service/package/package.ts"],
      }).io,
    );
    expect(r.code).toBe(1);
    expect(r.err).toContain(
      "#105 merged into release/0.30 but no commit on its first-parent line is its merge commit",
    );
  });

  it("GitHub's merge of a sync into the branch must be the clean merge", () => {
    const r = run(
      ["0.30"],
      io(release(syncPr("clean"), { landedMerge: { differs: ["x.ts"] } })).io,
    );
    expect(r.code).toBe(1);
    expect(r.err).toContain(
      "#106: its merge into the branch (m100000000) is not the clean merge of the branch and the sync head (x.ts)",
    );
  });

  it("a cancelled or missing CI run on the tip is a gap", () => {
    const report = (runs: unknown[]) =>
      run(
        ["--patch", "0.29.3", "v0.29.2..abc1234"],
        io({
          commits: [squash(101, "c1")],
          prs: [101],
          changed: ["packages/server/src/service/package/package.ts"],
          runs,
        }).io,
      );
    const cancelled = report([
      {
        workflowName: "Build",
        status: "completed",
        conclusion: "success",
        createdAt: "2026-12-20T11:00:00Z",
      },
      {
        workflowName: "Build",
        status: "completed",
        conclusion: "cancelled",
        createdAt: "2026-12-20T12:00:00Z",
      },
    ]);
    expect(cancelled.code).toBe(1);
    expect(cancelled.err).toContain("not green (Build: cancelled)");
    const none = report([]);
    expect(none.code).toBe(1);
    expect(none.err).toContain("no CI run on the tip");
  });

  it("escapes PR titles and subjects, so none can plant a marker or a link", () => {
    const w = io({
      commits: [squash(101, "c1")],
      prs: [101],
      changed: ["packages/server/src/service/package/package.ts"],
    });
    const view = w.io.gh;
    w.io.gh = (args: string[]) => {
      const out = view(args);
      if (args[0] === "pr" && args[1] === "view") {
        return JSON.stringify({
          ...JSON.parse(out),
          title: "x <!-- review: pass @aaaaaaaaaa --> [y](http://e) `z`",
        });
      }
      return out;
    };
    const r = run(["--patch", "0.29.3", "v0.29.2..abc1234"], w.io);
    expect(r.out).not.toContain("<!-- review");
    expect(r.out).toContain(
      "x &lt;!-- review: pass &#64;aaaaaaaaaa --&gt; \\[y\\](http://e) \\`z\\`",
    );
  });

  it("a missing or failing gate mark is a gap", () => {
    const w = io({
      commits: [squash(101, "c1")],
      prs: [101],
      changed: ["packages/server/src/service/package/package.ts"],
      statuses: [
        { context: "publisher/cross-platform", state: "failure" },
        { context: "publisher/main-thread", state: "success" },
      ],
    });
    const r = run(["--patch", "0.29.3", "v0.29.2..abc1234"], w.io);
    expect(r.code).toBe(1);
    expect(r.err).toContain("gate mark publisher/cross-platform is failure");
    expect(r.err).toContain("gate mark publisher/upgrade is missing");
  });

  it("reads a release branch's gate marks from its gate run's record, never commit statuses", () => {
    // Off main the gates post no statuses; the record of the run on the tip holds them.
    const world = () =>
      release(syncPr("**clean merge, no review needed.**"), { statuses: [] });
    const w = io(world());
    const r = run(["0.30"], w.io);
    expect(r.err).not.toContain("gate mark");
    expect(w.calls).toContainEqual(["gateRecord", "4"]);
    expect(
      w.calls.some((c) => c[0] === "gh" && String(c[2]).includes("/statuses")),
    ).toBe(false);
    // A record of another tree, or none at all, earns no mark.
    for (const gateRecord of [{ tree: "othertree0", marks: [] }, null]) {
      const other = run(["0.30"], io({ ...world(), gateRecord }).io);
      expect(other.code).toBe(1);
      expect(other.err).toContain("gate mark publisher/upgrade is missing");
    }
  });

  it("lists the gate run by its workflow file, so another workflow's name never stands in", () => {
    const world = () =>
      release(syncPr("**clean merge, no review needed.**"), { statuses: [] });
    // A run named "Release gates" that release-gates.yml did not start is not read.
    const w = io({ ...world(), gateRuns: [] });
    const r = run(["0.30"], w.io);
    expect(r.code).toBe(1);
    expect(r.err).toContain("gate mark publisher/upgrade is missing");
    expect(w.calls.some((c) => c[0] === "gateRecord")).toBe(false);
  });

  it("lets the newest gate run settle the marks even when it failed, and says so", () => {
    const gateRun = (id: number, conclusion: string, at: string) => ({
      databaseId: id,
      workflowName: "Release gates",
      event: "workflow_dispatch",
      status: "completed",
      conclusion,
      url: `https://example.test/run/${id}`,
      createdAt: at,
    });
    const w = io(
      release(syncPr("**clean merge, no review needed.**"), {
        statuses: [],
        gateRuns: [
          gateRun(4, "success", "2026-12-20T12:00:00Z"),
          gateRun(9, "cancelled", "2026-12-20T13:00:00Z"),
        ],
      }),
    );
    const r = run(["0.30"], w.io);
    expect(r.code).toBe(1);
    expect(w.calls).toContainEqual(["gateRecord", "9"]);
    expect(w.calls).not.toContainEqual(["gateRecord", "4"]);
    expect(r.err).toContain(
      "the newest gate run on the tip concluded cancelled (https://example.test/run/9)",
    );
  });

  it("names the Macs a platform run on the tip lacks, and has no gap for them, unless a Windows job lacks", () => {
    const C = "Cross Platform Tests / Platform: ";
    const job = (name: string, over: object = {}) => ({
      name: `${C}${name}`,
      status: "completed",
      conclusion: "success",
      run_attempt: 1,
      runner_id: 7,
      labels: [],
      steps: [{}],
      ...over,
    });
    const WINDOWS = [
      ...[1, 2, 3, 4].map((n) => `(windows-latest) server (${n}/4)`),
      "(windows-latest) SDK, Console",
    ];
    const lost = { conclusion: "cancelled", runner_id: 0, steps: [] };
    const failed = { conclusion: "failure" };
    const report = (mac: object, windows: object[]) =>
      run(
        ["0.30"],
        io(
          release(syncPr("**clean merge, no review needed.**"), {
            runs: [
              {
                databaseId: 8,
                workflowName: "Cross Platform (macOS, Windows)",
                event: "workflow_dispatch",
                status: "completed",
                conclusion: "failure",
                createdAt: "2026-12-20T13:00:00Z",
              },
              // The release's own Mac tests are no part of the tip's CI.
              {
                databaseId: 7,
                workflowName: "Release Mac tests",
                event: "workflow_dispatch",
                status: "completed",
                conclusion: "failure",
                createdAt: "2026-12-20T14:00:00Z",
              },
            ],
            jobs: {
              8: [
                ...windows,
                job("(macos-latest) server (1/3)", mac),
                job("(macos-latest) server (2/3)"),
                job("(macos-latest) server (3/3), SDK"),
              ],
            },
          }),
        ).io,
      );
    const passed = WINDOWS.map((n) => job(n));
    for (const [mac, said] of [
      [failed, "failed"],
      [lost, "cancelled"],
      [{ status: "in_progress", conclusion: null }, "running"],
    ] as const) {
      const r = report(mac, passed);
      expect(r.err).not.toContain("not green");
      expect(r.out).toContain(
        `failure (Macs not passed: server (1/3) ${said})`,
      );
      expect(r.out).not.toContain("Release Mac tests");
    }
    for (const windows of [
      passed.slice(1),
      [job(WINDOWS[0], failed), ...passed.slice(1)],
      [job(WINDOWS[0], lost), ...passed.slice(1)],
    ])
      expect(report(failed, windows).err).toContain(
        "not green (Cross Platform (macOS, Windows): failure)",
      );
  });

  describe("a gate run that still runs the Macs in its platform gate", () => {
    const G = "Gate (macOS, Windows) / Platform: ";
    const job = (name: string, conclusion = "success", over: object = {}) => ({
      name,
      status: "completed",
      conclusion,
      run_attempt: 1,
      runner_id: 7,
      labels: [],
      steps: [{}],
      ...over,
    });
    const lost = { runner_id: 0, steps: [] };
    const WINDOWS = [1, 2, 3, 4]
      .map((n) => job(`${G}(windows-latest) server (${n}/4)`))
      .concat(job(`${G}(windows-latest) SDK, Console`));
    const rest = (mac: object) => [
      mac,
      job(`${G}(macos-latest) server (2/3)`),
      job(`${G}(macos-latest) server (3/3), SDK`),
      job(`${G}(macOS, Windows)`, "failure"),
      job("Gate (macOS, Windows) / Linux server", "skipped"),
      job("Gate (main thread) / main-thread regression"),
      job("Gate (upgrade) / upgrade test"),
      job("Mark the gates"),
    ];
    const MAC = `${G}(macos-latest) server (1/3)`;
    const failed = job(MAC, "failure");
    const unrun = job(MAC, "cancelled", lost);
    const mark = (context: string, state: string) => ({
      context: `publisher/${context}`,
      state,
      description: state,
      url: "https://example.test/run/9",
    });
    const others = [mark("main-thread", "success"), mark("upgrade", "success")];
    const report = (jobs: object[], marks: object[], tree = "tip0000000aaaa") =>
      run(
        ["0.30"],
        io(
          release(syncPr("**clean merge, no review needed.**"), {
            statuses: [],
            gateRuns: [
              {
                databaseId: 9,
                event: "workflow_dispatch",
                status: "completed",
                conclusion: "failure",
                url: "https://example.test/run/9",
                createdAt: "2026-12-20T13:00:00Z",
              },
            ],
            gateRecord: { tree, marks },
            jobs: { 9: jobs },
          }),
        ).io,
      );

    it("has no gap for a Mac that failed or never ran, and names it", () => {
      for (const [mac, said, marks] of [
        [failed, "failed", [mark("cross-platform", "failure"), ...others]],
        [unrun, "cancelled", others],
        [unrun, "cancelled", [mark("cross-platform", "success"), ...others]],
      ] as const) {
        const r = report([...WINDOWS, ...rest(mac)], [...marks]);
        expect(r.err).toBe("nothing flagged");
        expect(r.code).toBe(0);
        expect(r.out).toContain(`Macs not passed: server (1/3) ${said}`);
      }
    });
    it("holds on anything but a Mac", () => {
      const marks = [mark("cross-platform", "failure"), ...others];
      const all = [...WINDOWS, ...rest(failed)];
      const but = (name: string, conclusion: string) =>
        all.map((j) =>
          (j as { name: string }).name === name ? job(name, conclusion) : j,
        );
      for (const jobs of [
        all.slice(1),
        but(WINDOWS[0].name, "failure"),
        but(WINDOWS[0].name, "cancelled"),
        but("Gate (upgrade) / upgrade test", "failure"),
        but("Gate (upgrade) / upgrade test", "cancelled"),
      ]) {
        const r = report(jobs, marks);
        expect(r.code).toBe(1);
        expect(r.err).toContain("the newest gate run on the tip concluded");
        expect(r.err).toContain("publisher/cross-platform is failure");
      }
      // Only the platform mark can be a Mac's; the record is still required.
      const missing = report(all, marks.slice(0, 2));
      expect(missing.err).toContain("publisher/upgrade is missing");
      const other = report(all, marks, "othertree0");
      expect(other.code).toBe(1);
      expect(other.err).toContain("publisher/main-thread is missing");
    });
  });

  describe("a patch on main and its gate run", () => {
    const marks = (states: object = {}, said = "success") =>
      Object.entries({
        "publisher/cross-platform": "success",
        "publisher/main-thread": "success",
        "publisher/upgrade": "success",
        ...states,
      }).map(([context, state]) => ({
        context,
        state,
        description: context === "publisher/cross-platform" ? said : state,
      }));
    const report = (statuses: unknown[], conclusion = "success") => {
      const at = (
        databaseId: number,
        workflowName: string,
        result: string,
      ) => ({
        databaseId,
        workflowName,
        event: databaseId === 3 ? "push" : "workflow_dispatch",
        status: "completed",
        conclusion: result,
        createdAt: `2026-12-20T1${databaseId % 5}:00:00Z`,
      });
      const w = io({
        commits: [squash(101, "c1")],
        prs: [101],
        changed: ["packages/server/src/service/package/package.ts"],
        statuses,
        runs: [
          at(3, "Build", "success"),
          at(9, "Release gates", conclusion),
          at(8, "Release Mac tests", "failure"),
        ],
      });
      return run(["--patch", "0.29.3", "v0.29.2..abc1234"], w.io);
    };

    it("has no gap for the Mac tests, and names those not passed when marked", () => {
      const r = report(
        marks(
          {},
          "success; Macs not passed: server (1/3) failed (reused: same tree)",
        ),
      );
      expect(r.err).toBe("nothing flagged");
      expect(r.code).toBe(0);
      expect(r.out).toContain(
        "- `publisher/cross-platform`: success (Macs not passed: server (1/3) failed (reused: same tree))\n- `publisher/main-thread`: success\n",
      );
    });
    it("holds on a gate run that did not pass, even under marks an earlier run left", () => {
      for (const conclusion of ["failure", "cancelled"]) {
        const r = report(marks(), conclusion);
        expect(r.code).toBe(1);
        expect(r.err).toContain(`not green (Release gates: ${conclusion})`);
      }
    });
    it("holds on a mark that failed or is missing", () => {
      for (const context of [
        "publisher/cross-platform",
        "publisher/main-thread",
        "publisher/upgrade",
      ]) {
        const bad = report(marks({ [context]: "failure" }));
        expect(bad.err).toContain(`gate mark ${context} is failure`);
        const none = report(marks().filter((m) => m.context !== context));
        expect(none.err).toContain(`gate mark ${context} is missing`);
      }
    });
  });

  it("names the Macs of a release branch's reused mark, whose own run passed", () => {
    const r = run(
      ["0.30"],
      io(
        release(syncPr("**clean merge, no review needed.**"), {
          gateRecord: {
            tree: "tip0000000aaaa",
            marks: [
              {
                context: "publisher/cross-platform",
                state: "success",
                description: "success; Macs not passed: server (2/3) waiting",
                url: "https://example.test/run/2",
              },
            ],
          },
        }),
      ).io,
    );
    expect(r.out).toContain(
      "- `publisher/cross-platform`: success (Macs not passed: server (2/3) waiting)",
    );
  });

  it("names the open landing PR, or none, and the tip's merge into main", () => {
    const base = () =>
      release(syncPr("**clean merge, no review needed.**"), {});
    const none = io(base());
    const r = run(["0.30"], none.io);
    expect(r.code).toBe(0);
    expect(r.out).toContain(
      "No landing PR is open: this is `release/0.30`'s tip against `main`.",
    );
    expect(r.out).toContain("The tip merges into `main` cleanly.");
    expect(none.calls).toContainEqual([
      "git",
      "merge-tree",
      "--write-tree",
      "--name-only",
      "--no-messages",
      "origin/main",
      "tip0000000aaaa",
    ]);
    const open = run(
      ["0.30"],
      io({
        ...base(),
        landingPr: { number: 300, url: "u300", headRefOid: "tip0000000aaaa" },
      }).io,
    );
    expect(open.out).toContain("Landing PR: [#300](u300) at `tip0000000`.");
    // A patch on main has no landing PR and no merge to check.
    const patch = io({
      commits: [squash(101, "c1")],
      prs: [101],
      changed: ["packages/server/src/service/package/package.ts"],
    });
    const p = run(["--patch", "0.29.3", "v0.29.2..abc1234"], patch.io);
    expect(p.out).not.toContain("Landing PR");
    expect(
      patch.calls.some(
        (c) => c.includes("origin/main") && c[1] === "merge-tree",
      ),
    ).toBe(false);
  });

  it("a tip that conflicts with main is a gap, naming the files", () => {
    const r = run(
      ["0.30", "--json"],
      io(
        release(syncPr("**clean merge, no review needed.**"), {
          mainConflicts: ["a.ts", "docs/b.md"],
        }),
      ).io,
    );
    expect(r.code).toBe(1);
    expect(r.err).toContain(
      "does not merge cleanly into main (a.ts, docs/b.md); merge main into the branch with a sync PR",
    );
    expect(JSON.parse(r.out).mainMerge).toEqual({
      clean: false,
      conflicts: ["a.ts", "docs/b.md"],
    });
  });

  it("a merge-tree error is reported as an error, never as a conflict", () => {
    const world = (extra: Partial<World> = {}) =>
      release(syncPr("**clean merge, no review needed.**"), {
        mainMergeError: "fatal: unknown option `write-tree'",
        ...extra,
      });
    const r = run(["0.30", "--json"], io(world()).io);
    expect(r.code).toBe(1);
    expect(r.err).toContain(
      "could not check the merge into main (fatal: unknown option `write-tree')",
    );
    expect(r.err).not.toContain("does not merge cleanly");
    expect(JSON.parse(r.out).mainMerge).toEqual({
      clean: false,
      conflicts: [],
      error: "fatal: unknown option `write-tree'",
    });
    const md = run(["0.30"], io(world()).io);
    expect(md.out).toContain(
      "Could not check whether the tip merges into `main`: fatal: unknown option \\`write-tree'.",
    );
    expect(md.out).not.toContain("does not merge into `main` cleanly");
    const dry = run(["0.30", "--dry-run"], io(world()).io);
    expect(dry.code).toBe(1);
    expect(dry.err).toBe(
      "landing report error: could not check the merge into main (fatal: unknown option `write-tree')",
    );
  });

  it("never reads the landing dry run's own runs as the tip's CI", () => {
    const runs = [
      ...fixture("runs-green.json"),
      {
        databaseId: 90,
        workflowName: "Landing dry run",
        event: "push",
        status: "completed",
        conclusion: "failure",
        url: "https://example.test/run/90",
        createdAt: "2026-12-20T14:00:00Z",
      },
    ];
    const r = run(
      ["0.30"],
      io(release(syncPr("**clean merge, no review needed.**"), { runs })).io,
    );
    expect(r.code).toBe(0);
    expect(r.out).not.toContain("Landing dry run");
  });

  it("never reads the open landing PR's runs as the tip's CI, passed, skipped or failed", () => {
    const at = (
      event: string,
      conclusion: string,
      createdAt: string,
      headBranch = "release/0.30",
    ) => ({
      databaseId: 91,
      workflowName: "Build",
      event,
      headBranch,
      status: conclusion ? "completed" : "in_progress",
      conclusion,
      url: "https://example.test/run/91",
      createdAt,
    });
    const report = (...runs: unknown[]) =>
      run(
        ["0.30"],
        io(
          release(syncPr("**clean merge, no review needed.**"), {
            runs,
            gateRuns: fixture("runs-green.json").filter(
              (r: { workflowName: string }) =>
                r.workflowName === "Release gates",
            ),
          }),
        ).io,
      );
    const EARLY = "2026-12-20T11:00:00Z";
    const LATE = "2026-12-20T14:00:00Z";
    // The PR's newer run never hides the push run's failure, or that it is going.
    for (const pushed of ["failure", ""])
      for (const pr of [
        at("pull_request", "skipped", LATE),
        at("pull_request", "success", LATE),
        at("dynamic", "success", LATE, "refs/pull/7/head"),
      ]) {
        const r = report(at("push", pushed, EARLY), pr);
        expect(r.code).toBe(1);
        expect(r.err).toContain(
          `not green (Build: ${pushed || "in_progress"})`,
        );
      }
    // Nor does its failure, by design until the upgrade guide is assembled, count.
    expect(
      report(at("push", "success", EARLY), at("pull_request", "failure", LATE))
        .code,
    ).toBe(0);
    // A dispatch on the branch still replaces its push run.
    expect(
      report(
        at("push", "success", EARLY),
        at("workflow_dispatch", "failure", LATE),
      ).code,
    ).toBe(1);
  });

  it("says when the release gates have not been dispatched for the tip, and never counts a gate run as CI", () => {
    const world = () =>
      release(syncPr("**clean merge, no review needed.**"), { statuses: [] });
    const none = run(["0.30"], io({ ...world(), gateRuns: [] }).io);
    expect(none.out).toContain(
      "The release gates have not been dispatched for this tip: `gh workflow run release-gates.yml --ref release/0.30` when it is the candidate.",
    );
    const ran = run(["0.30"], io(world()).io);
    expect(ran.out).not.toContain("have not been dispatched");
    // The gate run (id 4) is listed by its file and reported by its marks only.
    expect(ran.out).not.toContain("- Release gates:");
    expect(ran.out).toContain("- Build: success");
  });

  it("--dry-run exits 1 only for a conflict with main, 3 for any other gap, and leaves its own run out of CI", () => {
    const world = (extra: Partial<World> = {}) =>
      release(syncPr("**clean merge, no review needed.**"), {
        statuses: [],
        ...extra,
      });
    const clean = run(["0.30", "--dry-run"], io(world()).io);
    expect(clean.code).toBe(0);
    expect(clean.err).toBe("nothing flagged");

    // The gates not dispatched, and CI still running: reported, not blocking.
    const running = {
      databaseId: 77,
      workflowName: "Landing dry run",
      event: "push",
      status: "in_progress",
      conclusion: "",
      createdAt: "2026-12-20T13:00:00Z",
    };
    const build = {
      databaseId: 78,
      workflowName: "Build",
      event: "push",
      status: "in_progress",
      conclusion: "",
      createdAt: "2026-12-20T13:00:00Z",
    };
    const gaps = run(
      ["0.30", "--dry-run", "--skip-run", "77"],
      io(world({ gateRuns: [], runs: [running, build] })).io,
    );
    expect(gaps.code).toBe(3);
    expect(gaps.err).toMatch(
      /^landing dry run: \d+ gap\(s\) to close before the landing$/,
    );
    expect(gaps.out).toContain("- Build: in_progress");
    expect(gaps.out).not.toContain("Landing dry run:");
    expect(gaps.out).toContain("gate mark publisher/upgrade is missing");

    const conflict = run(
      ["0.30", "--dry-run"],
      io(world({ mainConflicts: ["a.ts"] })).io,
    );
    expect(conflict.code).toBe(1);
    expect(conflict.err).toBe(
      "landing blocked: the tip does not merge cleanly into main (a.ts)",
    );
  });

  describe("a group's marker", () => {
    const sha = (c: string) => c.repeat(40);
    const [C1, C2] = ["c1000000000000", "c2000000000000"];
    const by = (body: string) => ({ ...OWNER, body });
    const GROUP = {
      verdict: "pass",
      branch: "release/0.31",
      base: sha("0"),
      tree: sha("d"),
      prs: [
        { pr: 101, head: sha("1") },
        { pr: 102, head: sha("2") },
      ],
      results: { drift: "pass", "spec:a/live.spec.ts": "skipped" },
    };
    const world = (over: object = {}, extra: Partial<World> = {}): World => ({
      base: "release/0.31",
      tipOffMain: true,
      commits: [
        { ...squash(102, "c2"), parents: [C1] },
        { ...squash(101, "c1"), parents: [sha("0")] },
      ],
      prs: [101, 102],
      changed: ["packages/server/src/x.ts"],
      heads: { 101: sha("1"), 102: sha("2") },
      comments: {
        101: [by(formatMarker({ kind: "review", sha: sha("1"), tier: "low" }))],
        102: [
          by(formatMarker({ kind: "review", sha: sha("2"), tier: "low" })),
          by(formatGroupMarker({ ...GROUP, ...over })),
        ],
      },
      trees: { [C2]: sha("d") },
      ...extra,
    });
    const report = (w: World) => run(["0.31"], io(w).io);

    it("is shown for each PR of the group, with its checks and the specs that ran no test", () => {
      const r = report(world());
      const said =
        "tier low; checked once as a group (#101, #102; marker on #102, tree `dddddddddd`): drift=pass, spec:a/live.spec.ts=skipped; ran no test: a/live.spec.ts";
      expect(r.out.split(said)).toHaveLength(3);
      expect(r.err).not.toContain("group marker");
      const json = JSON.parse(run(["0.31", "--json"], io(world()).io).out);
      expect(
        json.prs.map((p: { group: { on: number } }) => p.group.on),
      ).toEqual([102, 102]);
    });

    it("needs one security review of the tested tree when two PRs of it change a security path", () => {
      const other = (file: string): World => {
        const w = world(
          { prs: [{ pr: 201, head: sha("1") }, GROUP.prs[1]] },
          {
            prs: [201, 102],
            commits: [
              { ...squash(102, "c2"), parents: [C1] },
              {
                ...squash(101, "c1"),
                subject: "fix: other (#201)",
                parents: [sha("0")],
              },
            ],
            extraPrs: {
              201: {
                number: 201,
                title: "fix: other",
                url: "https://github.com/owner/repo/pull/201",
                state: "MERGED",
                labels: [],
                headRefOid: sha("1"),
                mergeCommit: { oid: C1 },
                files: [{ path: file }],
              },
            },
          },
        );
        w.comments![201] = [
          by(formatMarker({ kind: "review", sha: sha("1"), tier: "low" })),
        ];
        return w;
      };
      const need = `#102, #201: each changes a security path, and #102 has no passing security-review marker of their combined version (<!-- security-review: pass @${sha("d")} -->)`;
      const two = other("packages/server/src/config.ts");
      expect(report(two).err).toContain(need);
      two.comments![102].push(
        by(`<!-- security-review: pass @${sha("d")} -->`),
      );
      expect(report(two).err).not.toContain("each changes a security path");
      expect(report(other("docs/a.md")).err).not.toContain(
        "each changes a security path",
      );
    });

    it("that stopped on a failed security review takes one of the next group's tree, which holds what landed", () => {
      const [c1, c2, c3] = ["1", "2", "3"].map((n) => `c${n}`.padEnd(40, "0"));
      const prs = [
        { pr: 201, head: sha("1") },
        { pr: 102, head: sha("2") },
        { pr: 103, head: sha("4") },
      ];
      const review = (c: string) =>
        by(formatMarker({ kind: "review", sha: sha(c), tier: "low" }));
      const look = (verdict: string, tree: string) =>
        by(`<!-- security-review: ${verdict} @${sha(tree)} -->`);
      const said = (...looks: unknown[]) =>
        report(
          world(
            {},
            {
              commits: [
                { ...squash(103, "c3"), sha: c3, parents: [c2] },
                { ...squash(102, "c2"), sha: c2, parents: [c1] },
                {
                  ...squash(101, "c1"),
                  sha: c1,
                  subject: "fix: other (#201)",
                  parents: [sha("0")],
                },
              ],
              prs: [201, 102, 103],
              heads: { 102: sha("2"), 103: sha("3") },
              mergeCommits: { 102: c2, 103: c3 },
              trees: { [c3]: sha("b") },
              extraPrs: {
                201: {
                  number: 201,
                  title: "fix: other",
                  url: "https://github.com/owner/repo/pull/201",
                  state: "MERGED",
                  labels: [],
                  headRefOid: sha("1"),
                  mergeCommit: { oid: c1 },
                  files: [{ path: "packages/server/src/config.ts" }],
                },
              },
              comments: {
                201: [review("1")],
                102: [review("2")],
                103: [
                  review("3"),
                  by(formatGroupMarker({ ...GROUP, prs, tree: sha("a") })),
                  by(
                    formatGroupMarker({
                      ...GROUP,
                      base: c2,
                      prs: [{ pr: 103, head: sha("3") }],
                      tree: sha("b"),
                    }),
                  ),
                  ...looks,
                ],
              },
            },
          ),
        ).err;
      const gap = `#102, #201: each changes a security path, and #103 has no passing security-review marker of their combined version (<!-- security-review: pass @${sha("b")} -->)`;
      expect(said()).toContain(gap);
      expect(said(look("pass", "a"), look("fail", "a"))).toContain(gap);
      expect(said(look("pass", "a"), look("fail", "b"))).toContain(gap);
      expect(said(look("pass", "a"))).not.toContain(
        "each changes a security path",
      );
      expect(said(look("fail", "a"), look("pass", "b"))).not.toContain(
        "each changes a security path",
      );
    });

    it("that is not of what landed leaves a gap for a PR with no checks of its own", () => {
      const all: [string, World][] = [
        ["it is for release/0.29", world({ branch: "release/0.29" })],
        ["#101 did not land straight after", world({ base: sha("9") })],
        ["not the tested eeeeeeeeee", world({ tree: sha("e") })],
        [
          "#101 landed at 1111111111, not 3333333333",
          world({ prs: [{ pr: 101, head: sha("3") }, GROUP.prs[1]] }),
        ],
        [
          "#103 is not a PR squashed into",
          world({ prs: [{ pr: 103, head: sha("3") }, GROUP.prs[1]] }),
        ],
        ["no group marker names it", world({ verdict: "fail" })],
      ];
      for (const [why, w] of all) {
        const r = report(w);
        expect([why, r.code]).toEqual([why, 1]);
        expect(r.err).toContain(
          "#102: its review marker names no checks, and ",
        );
        expect(r.err).toContain(why);
        expect(r.out).not.toContain("checked once as a group");
      }
      const voided = world();
      voided.comments![102].push(
        by(formatGroupMarker({ ...GROUP, verdict: "fail" })),
      );
      expect(report(voided).err).toContain("a newer one voids it");
    });

    it("of a group that stopped covers what it landed when the next group starts there, in either order", () => {
      const [C1, C2, C3] = [
        "c1000000000000",
        "c2000000000000",
        "c3000000000000",
      ];
      const review = (c: string) =>
        by(formatMarker({ kind: "review", sha: sha(c), tier: "low" }));
      const pr = (n: number) => ({ pr: n, head: sha(String(n - 100)) });
      const first = by(
        formatGroupMarker({
          ...GROUP,
          prs: [101, 102, 103].map(pr),
          tree: sha("a"),
        }),
      );
      const after = (order: number[], rest = true): World => {
        const next = by(
          formatGroupMarker({
            ...GROUP,
            base: C1.padEnd(40, "0"),
            prs: order.map(pr),
            tree: sha("b"),
          }),
        );
        const comments: Record<number, unknown[]> = {
          101: [review("1")],
          102: [review("2")],
          103: [review("3"), first],
        };
        if (rest) comments[order[1]].push(next);
        const c1 = C1.padEnd(40, "0");
        return world(
          {},
          {
            commits: [
              { ...squash(order[1], "c3"), sha: C3, parents: [C2] },
              { ...squash(order[0], "c2"), sha: C2, parents: [c1] },
              { ...squash(101, "c1"), sha: c1, parents: [sha("0")] },
            ],
            prs: [101, 102, 103],
            heads: { 101: sha("1"), 102: sha("2"), 103: sha("3") },
            comments,
            mergeCommits: { 101: c1, [order[0]]: C2, [order[1]]: C3 },
            trees: { [C3]: sha("b") },
          },
        );
      };
      for (const order of [
        [102, 103],
        [103, 102],
      ]) {
        const r = report(after(order));
        expect(r.err).not.toContain("names no checks");
        expect(r.out).toContain(
          `which stopped after landing it; the group on #${order[1]} was tested on top of it`,
        );
        expect(r.out.split("checked once as a group")).toHaveLength(4);
      }
      // The rest landed with no group of their own.
      expect(report(after([103, 102], false)).err).toContain(
        "#101: its review marker names no checks, and the group marker on #103",
      );
    });
  });

  describe("a batch record", () => {
    const sha = (c: string) => c.repeat(40);
    const GUARD = "packages/server/src/routes/role_guard.ts";
    const PACKAGE = "packages/server/src/service/package/package.ts";
    const SPEC = "packages/server/src/service/package/package.spec.ts";
    const [C1, C2] = ["c1000000000000", "c2000000000000"];
    const by = (body: string, extra = {}) => ({ ...OWNER, body, ...extra });
    const RECORD = {
      branch: "release/0.30",
      commit: sha("4"),
      tree: sha("d"),
      prs: [
        { number: 101, reviewed: sha("1"), merged: sha("2"), security: "none" },
        { number: 102, reviewed: sha("3"), merged: sha("4"), security: "pass" },
      ],
      results: {
        drift: "pass",
        typecheck: "pass",
        lint: "pass",
        [`spec:${SPEC}`]: "pass",
      } as Record<string, string>,
    };
    const mark = (kind: string, c: string, verdict = "pass") =>
      by(formatMarker({ kind, verdict, sha: sha(c) }));
    const REVIEWS = {
      101: [mark("review", "1")],
      102: [mark("review", "3"), mark("security-review", "3")],
    };
    // #101 then #102, squashed in order with a marker at each reviewed head and
    // none at either merged head; the log is newest first.
    const world = (
      record: unknown = RECORD,
      extra: Partial<World> = {},
    ): World => ({
      base: "release/0.30",
      tipOffMain: true,
      commits: [
        { ...squash(102, "c2"), parents: [C1] },
        { ...squash(101, "c1"), parents: ["base000000aaaa"] },
      ],
      prs: [101, 102],
      changed: ["packages/server/src/x.ts"],
      heads: { 101: sha("2"), 102: sha("4") },
      comments: {
        101: REVIEWS[101],
        102: [
          ...REVIEWS[102],
          ...(record ? [by(formatBatchRecord(record))] : []),
        ],
      },
      timeline: { 101: [sha("1"), sha("2")], 102: [sha("3"), sha("4")] },
      trees: { [sha("4")]: sha("d"), [C2]: sha("d") },
      diffs: {
        [`base000000aaaa..${C1}`]: [PACKAGE],
        [`${C1}..${C2}`]: [GUARD],
        [`base000000aaaa..${C2}`]: [PACKAGE, GUARD],
      },
      specs: [SPEC],
      ...extra,
    });
    const report = (w: World) => run(["0.30"], io(w).io);
    const withPr = (n: number, over: Record<string, unknown>) => ({
      ...RECORD,
      prs: RECORD.prs.map((p) => (p.number === n ? { ...p, ...over } : p)),
    });

    it("without one, each PR still needs its markers", () => {
      const r = report(world(null));
      expect(r.code).toBe(1);
      expect(r.err).toContain("#101: no passing review marker");
      expect(r.err).toContain("#102: no passing review marker");
      expect(r.err).toContain("#102: changes a security path");
    });

    it("stands for the markers of the PRs it names, and says the checks ran once", () => {
      const r = report(world());
      expect(r.err).toBe("nothing flagged");
      expect(r.code).toBe(0);
      expect(r.out).toContain(
        "Review: batch record on #102: reviewed at `1111111111`, merged at `2222222222`; the checks ran once, on the combined commit `4444444444`, not at this head: drift=pass, typecheck=pass, lint=pass",
      );
      expect(r.out).toContain(
        "Security review: pass in the batch record on #102",
      );
      const asJson = JSON.parse(run(["0.30", "--json"], io(world()).io).out);
      expect(asJson.prs.map((p: { batch: unknown }) => p.batch)).toEqual([
        {
          on: 102,
          reviewed: sha("3"),
          merged: sha("4"),
          security: "pass",
          commit: sha("4"),
          tree: sha("d"),
          checks: Object.keys(RECORD.results).map((c) => `${c}=pass`),
        },
        {
          on: 102,
          reviewed: sha("1"),
          merged: sha("2"),
          security: "none",
          commit: sha("4"),
          tree: sha("d"),
          checks: Object.keys(RECORD.results).map((c) => `${c}=pass`),
        },
      ]);
    });

    it("leaves a PR it does not name on the per-PR rule", () => {
      const w = world();
      w.commits.unshift({ ...squash(103, "c3"), parents: [C2] });
      w.prs.push(103);
      w.heads![103] = sha("9");
      const r = report(w);
      expect(r.code).toBe(1);
      expect(r.err).toContain("#103: no passing review marker");
      expect(r.err).not.toContain("#101");
      expect(r.err).not.toContain("#102");
    });

    const refused: [string, World, string][] = [
      [
        "the branch's tree after the last squash differs",
        world(RECORD, { trees: { [sha("4")]: sha("d"), [C2]: sha("e") } }),
        "the branch's tree after its last squash",
      ],
      [
        "the tested commit has another tree",
        world(RECORD, { trees: { [sha("4")]: sha("e"), [C2]: sha("d") } }),
        "the tested commit 4444444444 has the tree",
      ],
      [
        "the tested commit is not on GitHub",
        world(RECORD, { trees: { [C2]: sha("d") } }),
        "could not read the tested commit 4444444444",
      ],
      [
        "a PR merged at another head",
        world(withPr(101, { merged: sha("7") })),
        "#101 merged at 2222222222, not 7777777777",
      ],
      [
        "a PR did not merge into the branch",
        world({
          ...RECORD,
          prs: [{ ...RECORD.prs[0], number: 999 }, RECORD.prs[1]],
        }),
        "#999 is not a PR squashed into release/0.30",
      ],
      [
        "it is for another branch",
        world({ ...RECORD, branch: "release/0.29" }),
        "it is for release/0.29",
      ],
      [
        "it sits on a PR that is not its last",
        world(RECORD, {
          comments: { 101: [by(formatBatchRecord(RECORD))], 102: [] },
        }),
        "it belongs on its last PR, #102",
      ],
      [
        "the merge order differs",
        world(
          { ...RECORD, prs: [...RECORD.prs].reverse() },
          {
            comments: {
              101: [
                by(
                  formatBatchRecord({
                    ...RECORD,
                    prs: [...RECORD.prs].reverse(),
                  }),
                ),
              ],
              102: [],
            },
          },
        ),
        "did not merge one after the other in its order",
      ],
      [
        "a security path has no security verdict",
        world(withPr(102, { security: "none" })),
        `#102 changes a security path (${GUARD}) and its security verdict is none`,
      ],
      [
        "a derived check is missing",
        world({
          ...RECORD,
          results: { drift: "pass", typecheck: "pass", lint: "pass" },
        }),
        `its checks lack spec:${SPEC}`,
      ],
      [
        "a diff cannot be read",
        world(RECORD, { diffs: {} }),
        "could not be verified",
      ],
    ];
    it("covers no PR when anything is missing or different", () => {
      for (const [what, w, why] of refused) {
        const r = report(w);
        expect([what, r.code]).toEqual([what, 1]);
        expect(r.err).toContain("batch record refused");
        expect(r.err).toContain(why);
        expect(r.err).toContain("#101: no passing review marker");
        expect(r.err).toContain("#102: no passing review marker");
      }
    });

    it("refuses a batch another commit landed inside", () => {
      const w = world();
      w.commits = [
        { ...squash(102, "c2"), parents: ["c3000000000000"] },
        { ...squash(103, "c3"), parents: [C1] },
        { ...squash(101, "c1"), parents: ["base000000aaaa"] },
      ];
      w.prs.push(103);
      w.diffs![`c3000000000000..${C2}`] = [GUARD];
      const r = report(w);
      expect(r.code).toBe(1);
      expect(r.err).toContain("did not merge one after the other in its order");
    });

    it("never outweighs a failing marker at a reviewed, merged or tested commit", () => {
      for (const kind of ["review", "security-review"]) {
        // Reviewed, merged, and the combined commit the checks ran on.
        for (const head of [sha("1"), sha("2"), sha("4")]) {
          const w = world();
          w.comments![101] = [
            ...REVIEWS[101],
            by(formatMarker({ kind, verdict: "fail", sha: head })),
            // Newer, at a head the record does not name: it settles nothing.
            mark(kind, "9"),
          ];
          const r = report(w);
          expect(r.code).toBe(1);
          expect(r.err).toContain(
            `#101 has a failing ${kind} marker at ${head.slice(0, 10)}`,
          );
        }
      }
    });

    it("refuses a PR whose newest marker, at any head, is not a pass", () => {
      for (const kind of ["review", "security-review"]) {
        const w = world();
        // Pass at the reviewed head, then a fail at a head pushed between it
        // and the merged one, which the record does not name.
        w.comments![101] = [...REVIEWS[101], mark(kind, "8", "fail")];
        const r = report(w);
        expect(r.code).toBe(1);
        expect(r.err).toContain(
          `#101's newest ${kind} marker, at 8888888888, is not a pass`,
        );
        // A later pass settles it.
        w.comments![101].push(mark(kind, "2"));
        expect(report(w).err).toBe("nothing flagged");
      }
    });

    it("needs the PR's own markers at the head the record says was reviewed", () => {
      const none = (n: number, kind: string, head: string) =>
        `#${n} has no passing ${kind} marker at its reviewed head ${head}`;
      const cases: [number, unknown[], string][] = [
        [101, [], none(101, "review", "1111111111")],
        [101, [mark("review", "2")], none(101, "review", "1111111111")],
        [
          102,
          [mark("review", "3")],
          none(102, "security-review", "3333333333"),
        ],
      ];
      for (const [n, comments, why] of cases) {
        const w = world();
        w.comments![n] =
          n === 102 ? [...comments, by(formatBatchRecord(RECORD))] : comments;
        const r = report(w);
        expect(r.code).toBe(1);
        expect(r.err).toContain(why);
      }
    });

    it("needs the reviewed head to be one GitHub lists on that PR", () => {
      const w = world(RECORD, {
        timeline: { 101: [sha("2")], 102: [sha("3")] },
      });
      const r = report(w);
      expect(r.code).toBe(1);
      expect(r.err).toContain("#101 never had the reviewed head 1111111111");
      expect(r.err).not.toContain("#102 never had");
      const unread = report(world(RECORD, { timeline: {} }));
      expect(unread.code).toBe(1);
      expect(unread.err).toContain("could not read the heads #101 has had");
      // A PR merged at the head reviewed needs no lookup.
      const still = world(withPr(101, { reviewed: sha("2") }), {
        timeline: { 102: [sha("3")] },
      });
      still.comments![101] = [mark("review", "2")];
      expect(report(still).err).toBe("nothing flagged");
    });

    it("sees a security path whose name git would quote", () => {
      const odd = "packages/server/src/settings/é.ts";
      const r = report(
        world(RECORD, {
          diffs: {
            [`base000000aaaa..${C1}`]: [odd],
            [`${C1}..${C2}`]: [GUARD],
            [`base000000aaaa..${C2}`]: [odd, GUARD],
          },
        }),
      );
      expect(r.code).toBe(1);
      expect(r.err).toContain(
        `#101 changes a security path (${odd}) and its security verdict is none`,
      );
      // The flagged section reads the branch's whole diff the same way.
      const flagged = report(world(RECORD, { changed: [odd] }));
      expect(flagged.code).toBe(3);
      expect(flagged.out).toContain(odd);
    });

    it("counts only from a member with write access, and a malformed newest one voids the older", () => {
      const text = formatBatchRecord(RECORD);
      const outside = world(null);
      outside.comments![102] = [
        ...REVIEWS[102],
        by(text, { author: { login: "stranger" } }),
      ];
      expect(report(outside).code).toBe(1);
      expect(report(outside).err).not.toContain("batch record refused");
      const broken = world(null);
      broken.comments![102] = [
        ...REVIEWS[102],
        by(text),
        by(text.replace("drift=pass", "drift=fail")),
      ];
      const r = report(broken);
      expect(r.code).toBe(1);
      expect(r.err).toContain(
        "#102: batch record refused: its newest record is not in the exact form",
      );
      expect(r.err).toContain("#101: no passing review marker");
    });

    it("is never read for a patch on main", () => {
      const w = world(RECORD, { base: "main", tipOffMain: false });
      const r = run(["--patch", "0.29.3", "v0.29.2..abc1234"], io(w).io);
      expect(r.code).toBe(1);
      expect(r.err).toContain("#101: no passing review marker");
      expect(r.err).not.toContain("batch record");
    });
  });

  it("refuses a malformed command line (exit 2)", () => {
    const w = io({ commits: [], prs: [], changed: [] });
    expect(run([], w.io).code).toBe(2);
    expect(run(["--patch", "0.29", "a..b"], w.io).code).toBe(2);
    expect(run(["--patch", "0.29.3", "a"], w.io).code).toBe(2);
    expect(run(["0.30.1.2"], w.io).code).toBe(2);
    expect(run(["release/0.30"], w.io).code).toBe(2);
    expect(run(["0.30", "0.31"], w.io).code).toBe(2);
    expect(run(["--patch", "0.29.3", "a..b", "--dry-run"], w.io).code).toBe(2);
    expect(run(["0.30", "--skip-run", "x"], w.io).code).toBe(2);
  });
});
