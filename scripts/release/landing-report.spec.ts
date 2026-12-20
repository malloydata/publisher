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
      git(args: string[]) {
        calls.push(["git", ...args]);
        const [cmd] = args;
        if (cmd === "rev-parse")
          return `${args[1] === "v0.29.2" ? "base000000" : "tip0000000"}aaaa\n`;
        if (cmd === "merge-base") return "base000000aaaa\n";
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
          const pr = { ...prs[args[2]] };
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
          return JSON.stringify(fixture("statuses.json"));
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
    expect(r.out).toContain("`publisher/upgrade`: missing");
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
    expect(r.err).not.toContain("Merge main");
    expect(r.err).toContain("not green (Build: failure)");
    expect(r.out).toContain("## Gaps");
  });

  it("reports a release branch, cross-checks merged PRs, and keeps consumer rows out of the public output", () => {
    const w = io({
      commits: [
        squash(101, "c1"),
        {
          sha: "m1000000000000",
          parents: ["a", "b"],
          subject: "Merge origin/main (0.29.3) into release/0.30",
        },
        {
          sha: "r1000000000000",
          parents: ["p"],
          subject: 'Revert "feat: x (#99)" (#104)',
          body: SIGNED,
        },
      ],
      prs: [101],
      listed: [101, 105],
      changed: ["packages/server/src/service/package/package.ts"],
      added: { ".changeset": [".changeset/bright-fox.md"] },
      files: {
        ".changeset/bright-fox.md":
          '---\n"@malloy-publisher/server": patch\n---\n\nA package reloads once.\n',
      },
      upgradeDiff: "+| Old | New |\n+| --- | --- |\n+| `a` | `b` |\n context\n",
      alerts: [
        { rule: { security_severity_level: "high" } },
        { rule: { security_severity_level: "high" } },
      ],
    });
    w.io.gh = ((orig) => (args: string[]) => {
      if (args[0] === "pr" && args[1] === "view" && args[2] === "104") {
        return JSON.stringify({
          number: 104,
          title: 'Revert "feat: x (#99)"',
          url: "u",
          headRefOid: "ffffffffff6666666666666666666666666666666",
          files: [],
          labels: [],
          comments: [
            { body: "Independent review summary at ffffffffff: revert only." },
          ],
        });
      }
      return orig(args);
    })(w.io.gh);
    const r = run(
      ["0.30", "--private-out", "private.md", "--consumer-rows", "rows.md"],
      w.io,
    );
    expect(r.code).toBe(0);
    expect(r.out).toContain("`release/0.30` → `main`");
    expect(r.out).toContain(
      "- Main merged in at `m100000000`: Merge origin/main (0.29.3) into release/0.30",
    );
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

  it("refuses a malformed command line (exit 2)", () => {
    const w = io({ commits: [], prs: [], changed: [] });
    expect(run([], w.io).code).toBe(2);
    expect(run(["--patch", "0.29", "a..b"], w.io).code).toBe(2);
    expect(run(["--patch", "0.29.3", "a"], w.io).code).toBe(2);
  });
});
