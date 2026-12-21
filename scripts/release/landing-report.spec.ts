// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "node:fs";
import path from "node:path";
import { globToRegex, localChecks, run } from "./landing-report.mjs";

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
  env?: Record<string, string>;
  /** The sync's recomputed merge: conflicted, and the files its tree differs in. */
  syncMerge?: { conflict?: boolean; differs?: string[] };
  admins?: string[] | null;
  /** With the agent Apps on: the PR's comments as the GraphQL query returns them. */
  graphqlComments?: unknown[];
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
        if (cmd === "rev-parse")
          return `${args[1] === "v0.29.2" ? "base000000" : "tip0000000"}aaaa\n`;
        if (cmd === "merge-base" && args[1] === "--is-ancestor") {
          if (world.onMain?.includes(args[2])) return "";
          throw new Error("not an ancestor");
        }
        if (cmd === "merge-base") return "base000000aaaa\n";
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
        if (cmd === "diff" && args[1] === "--name-only") {
          const at = args.indexOf("--");
          if (at === -1) return world.changed.join("\n");
          return (world.added?.[args[at + 1]] ?? []).join("\n");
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
          return JSON.stringify(pr);
        }
        if (args[0] === "pr" && args[1] === "list") {
          return JSON.stringify(
            (world.listed ?? world.prs).map((number) => ({ number })),
          );
        }
        if (args[0] === "run") {
          return JSON.stringify(world.runs ?? fixture("runs-green.json"));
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
          return (world.graphqlComments ?? [])
            .map((c) => JSON.stringify(c))
            .join("\n");
        }
        if (args[0] === "api" && args[1].includes("/collaborators")) {
          if (world.admins === null) throw new Error("403");
          return JSON.stringify(
            (world.admins ?? ["kylenesbit"]).map((login) => ({ login })),
          );
        }
        if (args[0] === "api" && args[1].includes("code-scanning")) {
          return JSON.stringify(world.alerts ?? []);
        }
        throw new Error(`unexpected gh ${args.join(" ")}`);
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

  it("quotes a review summary's local checks", () => {
    expect(
      localChecks(
        "Independent review summary at x\n\nLocal checks:\n- a: pass\n- b: pass\n\nmore",
      ),
    ).toEqual(["- a: pass", "- b: pass"]);
  });

  it("a patch with nothing flagged needs no maintainer read (exit 0)", () => {
    const w = io({
      commits: [squash(101, "c1")],
      prs: [101],
      changed: ["packages/server/src/service/package/package.ts"],
    });
    const r = run(["--patch", "0.29.3", "v0.29.2..abc1234"], w.io);
    expect(r.err).toBe("no maintainer read required");
    expect(r.code).toBe(0);
    expect(r.out).toContain("**no maintainer read required**");
    expect(r.out).toContain("- Nothing flagged.");
    expect(r.out).toContain("    > - bun run test:drift: pass");
    // The patch reads main, and lists no release branch PRs.
    expect(w.calls.some((c) => c[1] === "pr" && c[2] === "list")).toBe(false);
  });

  it("a patch with flagged changes needs a maintainer read (exit 3), flagged section first", () => {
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
    expect(r.err).toBe("maintainer read required");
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
    expect(r.out).toContain("Security review at bbbbbbbbbb");
    expect(r.out).toContain("`publisher/upgrade`: success");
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
        101: "dddddddddd4444444444444444444444444444444",
        102: "eeeeeeeeee5555555555555555555555555555555",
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
      '#101: no "Independent review summary at dddddddddd" comment',
    );
    expect(r.err).toContain(
      '#102: changes a security path (packages/server/src/routes/role_guard.ts) and has no "Security review at eeeeeeeeee" comment',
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
  const SYNC_HEAD = "5555555555aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  const syncPr = (body: string, comments: unknown[] = []) => ({
    number: 106,
    title: "chore(release): merge main (0.29.3) into release/0.30",
    url: "https://github.com/owner/repo/pull/106",
    headRefName: "sync/0.30-main000000",
    headRefOid: SYNC_HEAD,
    commits: [{ oid: "main000000000" }, { oid: SYNC_HEAD }],
    body,
    comments,
  });
  const release = (sync: unknown, extra: Partial<World> = {}): World => ({
    commits: [
      squash(101, "c1"),
      {
        sha: "m1000000000000",
        parents: ["c1000000000000", SYNC_HEAD],
        subject: "Merge pull request #106 from owner/sync/0.30-main000000",
      },
      {
        sha: "r1000000000000",
        parents: ["p"],
        subject: 'Revert "feat: x (#99)" (#104)',
        body: SIGNED,
      },
    ],
    prs: [101, 104, 106],
    listed: [101, 104, 105, 106],
    changed: ["packages/server/src/service/package/package.ts"],
    parentsOf: { [SYNC_HEAD]: ["rel0000000000", "main000000000"] },
    onMain: ["main000000000"],
    extraPrs: {
      "104": {
        number: 104,
        title: 'Revert "feat: x (#99)"',
        url: "u",
        headRefOid: "ffffffffff6666666666666666666666666666666",
        files: [],
        labels: [],
        comments: [
          {
            ...OWNER,
            body: "Independent review summary at ffffffffff: revert only.",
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
    expect(r.err).toBe("no maintainer read required");
    expect(r.code).toBe(0);
    expect(r.out).toContain("`release/0.30` → `main`");
    expect(r.out).toContain(
      "- Main merged in by [#106](https://github.com/owner/repo/pull/106) at `m100000000` (main `main000000`): clean",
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
    expect(r.out).toContain(
      "#105 merged into release/0.30 but no commit on it names it",
    );
    expect(r.out).not.toContain("SECRET-CONSUMER-ROW");
    expect(w.written["private.md"]).toContain("SECRET-CONSUMER-ROW");
    expect(w.written["private.md"]).toContain("- high: 2");

    const asJson = run(["0.30", "--json"], w.io);
    expect(JSON.parse(asJson.out).maintainerReadRequired).toBe(false);
    expect(asJson.out).not.toContain("SECRET-CONSUMER-ROW");
  });

  it("decides a sync is clean from git, never its body: a conflict or a changed tree needs a review of the resolution", () => {
    const review = [
      {
        ...OWNER,
        body: `Independent review summary at ${SYNC_HEAD.slice(0, 10)}: the resolution keeps both sides.`,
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
      "\"Merge pull request #106 from owner/sync/0.30-main000000\": on the branch's first-parent line but not a PR's squash or a sync PR's merge",
    );
  });

  it("counts a review marker only from a trusted account, a member, on a comment not hidden", () => {
    const head = "aaaaaaaaaa1111111111111111111111111111111";
    const marker = `Independent review summary at ${head.slice(0, 10)}: no blocker.`;
    const withComments = (comments: unknown[], env = {}) => {
      const w = io({
        commits: [squash(101, "c1")],
        prs: [101],
        changed: ["packages/server/src/service/package/package.ts"],
        env,
      });
      const view = w.io.gh;
      w.io.gh = (args: string[]) => {
        const out = view(args);
        if (args[0] === "pr" && args[1] === "view") {
          return JSON.stringify({ ...JSON.parse(out), comments });
        }
        return out;
      };
      return w.io;
    };
    // A spoofed marker from an outsider.
    const spoofed = run(
      ["--patch", "0.29.3", "v0.29.2..abc1234"],
      withComments([
        {
          author: { login: "mallory" },
          authorAssociation: "NONE",
          body: marker,
        },
      ]),
    );
    expect(spoofed.code).toBe(1);
    expect(spoofed.err).toContain(
      '#101: no "Independent review summary at aaaaaaaaaa"',
    );
    // The owner's account, but hidden.
    expect(
      run(
        ["--patch", "0.29.3", "v0.29.2..abc1234"],
        withComments([{ ...OWNER, isMinimized: true, body: marker }]),
      ).code,
    ).toBe(1);
    // The owner's login with an outside association (a renamed account, say).
    expect(
      run(
        ["--patch", "0.29.3", "v0.29.2..abc1234"],
        withComments([
          {
            author: { login: "kylenesbit" },
            authorAssociation: "CONTRIBUTOR",
            body: marker,
          },
        ]),
      ).code,
    ).toBe(1);
    // An agent account counts only once named, by flag or environment.
    const agent = {
      author: { login: "factory-agent" },
      authorAssociation: "COLLABORATOR",
      body: marker,
    };
    expect(
      run(["--patch", "0.29.3", "v0.29.2..abc1234"], withComments([agent]))
        .code,
    ).toBe(1);
    expect(
      run(
        [
          "--patch",
          "0.29.3",
          "v0.29.2..abc1234",
          "--agent-account",
          "factory-agent",
        ],
        withComments([agent]),
      ).code,
    ).toBe(0);
    expect(
      run(
        ["--patch", "0.29.3", "v0.29.2..abc1234"],
        withComments([agent], {
          LANDING_REPORT_AGENT_ACCOUNTS: "other, factory-agent",
        }),
      ).code,
    ).toBe(0);
  });

  it("reads the owner accounts from the flag, the environment, or the repository's admins", () => {
    const head = "aaaaaaaaaa1111111111111111111111111111111";
    const marker = `Independent review summary at ${head.slice(0, 10)}: no blocker.`;
    const by = (login: string) => ({
      author: { login },
      authorAssociation: "MEMBER",
      body: marker,
    });
    const report = (extra: Partial<World>, args: string[] = []) => {
      const w = io({
        commits: [squash(101, "c1")],
        prs: [101],
        changed: ["packages/server/src/service/package/package.ts"],
        ...extra,
      });
      const view = w.io.gh;
      w.io.gh = (a: string[]) => {
        const out = view(a);
        return a[0] === "pr" && a[1] === "view"
          ? JSON.stringify({ ...JSON.parse(out), comments: [by("admin-two")] })
          : out;
      };
      return run(["--patch", "0.29.3", "v0.29.2..abc1234", ...args], w.io).code;
    };
    expect(report({ admins: ["kylenesbit", "admin-two"] })).toBe(0);
    expect(report({ admins: ["kylenesbit"] })).toBe(1);
    // Unreadable admins: only the default owner counts.
    expect(report({ admins: null })).toBe(1);
    expect(
      report({
        admins: null,
        env: { LANDING_REPORT_OWNER_ACCOUNTS: "admin-two" },
      }),
    ).toBe(0);
    // A flag replaces the admins.
    expect(
      report({ admins: ["admin-two"] }, ["--owner-account", "kylenesbit"]),
    ).toBe(1);
  });

  it("with the agent Apps on, trusts identities.mjs: a maintainer by user id or the reviewer App's bot", () => {
    const marker = "Independent review summary at aaaaaaaaaa: no blocker.";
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

  it("refuses a malformed command line (exit 2)", () => {
    const w = io({ commits: [], prs: [], changed: [] });
    expect(run([], w.io).code).toBe(2);
    expect(run(["--patch", "0.29", "a..b"], w.io).code).toBe(2);
    expect(run(["--patch", "0.29.3", "a"], w.io).code).toBe(2);
  });
});
