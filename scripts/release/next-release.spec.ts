// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The release plan read from a real git history: tags as releases, the tags the
// old process put beside main, several PRs in one push, and a release that was
// tagged but never finished, which the next release moves past.

import { afterAll, beforeAll, describe, expect, it as bunIt } from "bun:test";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { prsInPush } from "./git.mjs";
import { nextRelease, overrideProblems, releasePlan } from "./next-release.mjs";

// The tests here build a git history with tens of real git commands. On a
// Windows runner one git start costs far more and varies widely: "a push that
// lands several PRs" takes about 0.4 s on a laptop and took 1 s to 7.6 s across
// one day's Windows gate runs, failing one at bun's 5 s default. This file's
// tests, and the hook that starts the history, get about four times the
// slowest seen.
const GIT_MS = 30_000;
const it = (name: string, fn: () => void) => bunIt(name, fn, GIT_MS);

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
}, GIT_MS);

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

describe("an admin's version override", () => {
  it("numbers the Publisher line as chosen, keeps the breaking notes, and records both versions", () => {
    land("feat(server)!: a breaking change (#18)", {
      "packages/server/src/a.ts": "9",
      ".changeset/break.md":
        '---\n"@malloy-publisher/server": minor\n---\n\nA breaking change\n\nThe story.\n',
    });
    const computed = plan();
    expect(computed.primary?.tag).toBe("v0.21.0");
    expect(computed.override).toBeNull();

    const p = releasePlan(
      nextRelease({ cwd: dir, fallbackVersion: npm, version: "0.20.2" }),
      { repoUrl: "u" },
    );
    expect(p.primary?.tag).toBe("v0.20.2");
    expect(p.override).toEqual({ computed: "0.21.0", version: "0.20.2" });
    expect(p.releases.find((r) => r.line === "publisher")).toMatchObject({
      version: "0.20.2",
      tag: "v0.20.2",
      level: "minor",
    });
    for (const name of [
      "@malloy-publisher/sdk",
      "@malloy-publisher/app",
      "@malloy-publisher/server",
      "@malloy-publisher/cli",
    ]) {
      expect(p.versions[name]).toBe("0.20.2");
    }
    // The scaffolder keeps its own rule; only the lockstep line is renumbered.
    expect(p.releases.find((r) => r.line === "scaffolder")?.version).toBe(
      computed.releases.find((r) => r.line === "scaffolder")?.version,
    );
    expect(p.notes).toContain("### Breaking");
    expect(p.notes).toContain("#### A breaking change");
  });

  it("refuses to number a release the Publisher line does not have", () => {
    land("feat(skills): only skills (#19)", { "skills/y/SKILL.md": "y" });
    git("tag", "v0.21.0");
    expect(() =>
      nextRelease({ cwd: dir, fallbackVersion: npm, version: "0.21.1" }),
    ).toThrow("the Publisher line ships nothing new");
  });
});

describe("the upgrade guide", () => {
  it("opens the notes, with the versions in its column headers, and leaves the note without the rows", () => {
    const row = "| `GET /old` | answered 200 | answers 404 | Call `GET /new` |";
    land("feat(server)!: rename a route (#20)", {
      "packages/server/src/a.ts": "10",
      ".changeset/rename.md": `---\n"@malloy-publisher/server": minor\n---\n\nA route is renamed\n\nThe story.\n\n## Upgrading\n\n### API clients and hosts\n\n| Situation | Before | After | What to do |\n| --- | --- | --- | --- |\n${row}\n`,
    });
    const { notes } = plan();
    expect(notes).toContain(
      "### Upgrading to 0.22.0\n\nWhat changes from 0.21.x, by who has to act.",
    );
    expect(notes).toContain(
      `#### API clients and hosts\n\n| Situation | 0.21.x | 0.22.0 | What to do |\n| --- | --- | --- | --- |\n${row}\n`,
    );
    expect(notes.split(row)).toHaveLength(2);
    expect(notes.indexOf("### Upgrading")).toBeLessThan(
      notes.indexOf("### Breaking"),
    );
    expect(notes).toContain("#### A route is renamed\n\nThe story.\n\n(");
  });
});

describe("overrideProblems", () => {
  const ok = {
    version: "0.19.1",
    permission: "admin",
    latest: {
      "@malloy-publisher/server": "0.19.0",
      "@malloy-publisher/sdk": "0.19.0",
    },
    onNpm: () => false,
    tags: ["0.18.9", "0.19.0"],
    releases: ["v0.19.0", "@malloy-publisher/skills@0.1.70"],
  };

  it("accepts a plain version above npm latest and every tag, claimed nowhere", () => {
    expect(overrideProblems(ok)).toEqual([]);
  });

  it("refuses a non-admin, whatever the version", () => {
    expect(overrideProblems({ ...ok, permission: "write" })).toEqual([
      "a version override is for repository admins, not write",
    ]);
  });

  it("refuses a malformed version", () => {
    for (const version of [
      "v0.19.1",
      "0.19",
      "0.19.1-rc.1",
      "0.019.1",
      "",
      undefined,
    ]) {
      expect(overrideProblems({ ...ok, version })).toEqual([
        `"${version}" is not a plain major.minor.patch version`,
      ]);
    }
  });

  it("refuses a version at or below npm latest", () => {
    expect(overrideProblems({ ...ok, version: "0.19.0" })).toContain(
      "0.19.0 is not above @malloy-publisher/server's npm latest 0.19.0",
    );
    expect(
      overrideProblems({
        ...ok,
        latest: { ...ok.latest, "@malloy-publisher/sdk": "0.19.2" },
      }),
    ).toEqual([
      "0.19.1 is not above @malloy-publisher/sdk's npm latest 0.19.2",
    ]);
  });

  it("refuses a version at or below any tag of the train, finished or not", () => {
    expect(overrideProblems({ ...ok, tags: [...ok.tags, "0.19.4"] })).toEqual([
      "0.19.1 is not above the newest Publisher tag v0.19.4",
    ]);
  });

  it("refuses a version that already exists as a tag, a release or on npm", () => {
    expect(overrideProblems({ ...ok, tags: [...ok.tags, "0.19.1"] })).toEqual([
      "0.19.1 is not above the newest Publisher tag v0.19.1",
      "v0.19.1 is already a tag",
    ]);
    expect(overrideProblems({ ...ok, releases: ["v0.19.1"] })).toEqual([
      "v0.19.1 is already a GitHub Release",
    ]);
    expect(
      overrideProblems({
        ...ok,
        onNpm: (name: string, version: string) =>
          name === "@malloy-publisher/cli" && version === "0.19.1",
      }),
    ).toEqual(["@malloy-publisher/cli@0.19.1 is on npm"]);
  });
});
