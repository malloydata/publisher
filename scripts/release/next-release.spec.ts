// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The release plan read from a real git history: tags as releases, the tags the
// old process put beside main, several PRs in one push, a release that was
// tagged but never finished, which the next release moves past, and a patch
// branch made from an older release tag.

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { prsInPush, releaseBranchLine } from "./git.mjs";
import { nextRelease, releasePlan } from "./next-release.mjs";

let dir: string;
let tick = 0;

function git(...args: string[]) {
  tick += 1;
  const date = new Date(Date.UTC(2026, 11, 1, 0, tick)).toISOString();
  return execFileSync("git", args, {
    cwd: dir,
    encoding: "utf8",
    env: {
      ...process.env,
      GIT_AUTHOR_NAME: "a",
      GIT_AUTHOR_EMAIL: "a@example.com",
      GIT_COMMITTER_NAME: "a",
      GIT_COMMITTER_EMAIL: "a@example.com",
      GIT_AUTHOR_DATE: date,
      GIT_COMMITTER_DATE: date,
    },
  }).trim();
}

/** Commit files (path → text) with a subject, as a squash merge would. */
function land(subject: string, files: Record<string, string>) {
  for (const [file, text] of Object.entries(files)) {
    mkdirSync(path.dirname(path.join(dir, file)), { recursive: true });
    writeFileSync(path.join(dir, file), text);
  }
  git("add", "-A");
  git("commit", "-q", "-m", subject);
  return git("rev-parse", "HEAD");
}

const npm = (name: string) =>
  ({
    "@malloy-publisher/skills": "0.1.65",
    "@malloy-publisher/create-malloy-package": "0.0.80",
  })[name] ?? "0.0.0";

const plan = (ref = "HEAD") =>
  releasePlan(nextRelease({ ref, cwd: dir, fallbackVersion: npm }), {
    repoUrl: "https://github.com/x/y",
  });

beforeAll(() => {
  dir = mkdtempSync(path.join(tmpdir(), "next-release-"));
  git("init", "-q", "-b", "main");
  land("chore: start", { "packages/server/src/a.ts": "1" });
  // The old process: the release commit sits beside main, tagged.
  git("checkout", "-q", "-b", "old-release");
  land("chore(release): 0.18.9", { "packages/server/package.json": "{}" });
  git("tag", "v0.18.9");
  git("checkout", "-q", "main");
});

afterAll(() => rmSync(dir, { recursive: true, force: true }));

describe("the first release after the old process", () => {
  it("counts from the merge base of the old tag, and skills and the scaffolder from npm", () => {
    land("fix(server): answer 400 (#1)", { "packages/server/src/a.ts": "2" });
    land("docs: clearer (#2)", { "docs/a.md": "x" });
    land("feat(skills): a new skill (#3)", { "skills/x/SKILL.md": "x" });
    land("docs(release): a note for #1 (#4)", {
      ".changeset/note.md":
        '---\n"@malloy-publisher/server": patch\n---\n\nRequests answer 400\n\nThe story.\n\nCovers #1\n',
    });

    const p = plan();
    expect(p.releases.map((r) => [r.tag, r.previous, r.level])).toEqual([
      ["v0.18.10", "v0.18.9", "patch"],
      ["@malloy-publisher/skills@0.1.66", null, "patch"],
      ["@malloy-publisher/create-malloy-package@0.0.81", null, "patch"],
    ]);
    expect(p.primary?.tag).toBe("v0.18.10");
    expect(p.notes).toContain("#### Requests answer 400");
    expect(p.notes).toContain("a new skill");
    expect(p.notes).not.toContain("clearer");
    expect(p.prs.sort()).toEqual([1, 3]);
    expect(p.dirs).toContain("packages/create-malloy-package");
    expect(p.versions["@malloy-publisher/app"]).toBe("0.18.10");
  });

  it("has nothing to release once each line is tagged on the commit", () => {
    git("tag", "v0.18.10");
    git("tag", "@malloy-publisher/skills@0.1.66");
    git("tag", "@malloy-publisher/create-malloy-package@0.0.81");
    const p = plan();
    expect(p.releases).toEqual([]);
    expect(p.primary).toBeNull();
    // A package not released keeps its last version, which dependents name.
    expect(p.versions["@malloy-publisher/skills"]).toBe("0.1.66");
  });
});

describe("a push that lands several PRs", () => {
  it("releases them all, and names each for its status comment", () => {
    const before = git("rev-parse", "HEAD");
    land("fix(server): one (#10)", { "packages/server/src/a.ts": "3" });
    land("perf(server): two (#11)", { "packages/server/src/b.ts": "1" });
    const after = git("rev-parse", "HEAD");

    expect(prsInPush(before, after, dir)).toEqual([10, 11]);
    const p = plan();
    expect(p.releases.map((r) => r.tag)).toEqual([
      "v0.18.11",
      "@malloy-publisher/create-malloy-package@0.0.82",
    ]);
    expect(p.prs).toEqual([10, 11]);
    // Skills did not change, so its version stays.
    expect(p.versions["@malloy-publisher/skills"]).toBe("0.1.66");
  });

  it("makes a breaking title a minor", () => {
    land("feat!: the 0.19 breaking release (#12)", {
      "packages/server/src/c.ts": "1",
    });
    expect(plan().primary?.tag).toBe("v0.19.0");
    git("tag", "v0.19.0");
  });

  it("makes a fix after a breaking release a patch of the new line", () => {
    land("fix(server): after (#14)", { "packages/server/src/a.ts": "5" });
    expect(plan().primary?.tag).toBe("v0.19.1");
  });
});

describe("a release tagged but not finished", () => {
  it("is moved past: the next version goes beyond its tag, and its changes are in the next notes", () => {
    git("tag", "v0.19.1");
    land("fix(server): later (#15)", { "packages/server/src/a.ts": "6" });
    const p = releasePlan(
      nextRelease({
        cwd: dir,
        fallbackVersion: npm,
        finished: (tag: string) => tag !== "v0.19.1",
      }),
      { repoUrl: "u" },
    );
    expect(p.primary?.tag).toBe("v0.19.2");
    expect(p.releases[0].previous).toBe("v0.19.0");
    expect(p.abandoned).toEqual(["v0.19.1"]);
    expect(p.prs.sort()).toEqual([14, 15]);
    expect(p.notes).toContain("v0.19.1, tagged but not released");
  });

  it("counts from the tag once its release finished", () => {
    const p = plan();
    expect(p.primary?.tag).toBe("v0.19.2");
    expect(p.abandoned).toEqual([]);
    expect(p.prs).toEqual([15]);
  });

  it("after an abandoned breaking release, a fix is a patch of that version, not a second minor", () => {
    git("tag", "v0.19.2");
    land("feat!: break (#16)", { "packages/server/src/a.ts": "7" });
    git("tag", "v0.20.0");
    land("fix(server): after the break (#17)", {
      "packages/server/src/a.ts": "8",
    });
    const p = releasePlan(
      nextRelease({
        cwd: dir,
        fallbackVersion: npm,
        finished: (tag: string) => tag !== "v0.20.0",
      }),
      { repoUrl: "u" },
    );
    expect(p.primary?.tag).toBe("v0.20.1");
    expect(p.abandoned).toEqual(["v0.20.0"]);
  });
});

describe("a patch branch", () => {
  it("is named release/<major>.<minor>.x, and nothing else is one", () => {
    expect(releaseBranchLine("release/0.19.x")).toBe("0.19");
    for (const name of [
      "main",
      "release/0.19",
      "release/0.19.1",
      "x/release/0.19.x",
    ]) {
      expect(releaseBranchLine(name)).toBeNull();
    }
  });

  it("counts only the tags on its own history: a patch of its line, past every tag", () => {
    git("checkout", "-q", "-b", "release/0.19.x", "v0.19.2");
    land("fix(server): the fix, picked onto 0.19 (#18)", {
      "packages/server/src/a.ts": "9",
    });
    const branch = (reachableOnly: boolean) =>
      releasePlan(
        nextRelease({ cwd: dir, fallbackVersion: npm, reachableOnly }),
        { repoUrl: "u" },
      );
    const p = branch(true);
    expect(p.primary?.tag).toBe("v0.19.3");
    expect(p.releases[0].previous).toBe("v0.19.2");
    expect(p.releases[0].level).toBe("patch");
    expect(p.abandoned).toEqual([]);
    expect(p.prs).toEqual([18]);
    // Counted from main's newer tag, it would be a patch of 0.20.
    expect(branch(false).primary?.tag).toBe("v0.20.1");
    git("checkout", "-q", "main");
  });
});
