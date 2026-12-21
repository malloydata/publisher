// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The release readers over a release branch that lands on main as a merge
// commit: the minor's own PRs are read from the branch's first-parent line,
// and a sync merge of main into the branch counts nothing twice. A landing is
// trusted only when its second parent is on the branch as fetched, or on the
// tag its release made; the release preview's candidates stay main's own.

import { afterAll, beforeAll, describe, expect, it as bunIt } from "bun:test";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { changesetsBetween, commitsBetween, prsInPush } from "./git.mjs";
import { planRelease } from "./plan.mjs";
import { releaseCandidates } from "./preview.mjs";
import { prNumberOf } from "./titles.mjs";

// Many git starts per test; a Windows runner is slow at them (next-release.spec.ts).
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

/** Commit files (path → text) on the current branch, as a squash merge would. */
function land(subject: string, files: Record<string, string>) {
  for (const [file, text] of Object.entries(files)) {
    mkdirSync(path.dirname(path.join(dir, file)), { recursive: true });
    writeFileSync(path.join(dir, file), text);
  }
  git("add", "-A");
  git("commit", "-q", "-m", subject);
  return git("rev-parse", "HEAD");
}

const changeset = (title: string) =>
  `---\n"@malloy-publisher/server": patch\n---\n\n${title}\n\nThe story.\n`;

const prs = (base: string, ref = "HEAD") =>
  commitsBetween(base, ref, dir).map((c) => prNumberOf(c.subject));

/** The fetched branch, as a checkout with every branch has it. */
const fetched = (branch: string) =>
  git("update-ref", `refs/remotes/origin/${branch}`, branch);

let base: string;

beforeAll(() => {
  dir = mkdtempSync(path.join(tmpdir(), "release-git-"));
  git("init", "-q", "-b", "main");
  base = land("chore: start", { "packages/server/src/a.ts": "1" });
}, GIT_MS);

afterAll(() => rmSync(dir, { recursive: true, force: true }));

describe("a minor's release branch landing on main", () => {
  let before: string;

  it("reads the minor's PRs from the branch, with and without a changeset", () => {
    git("checkout", "-q", "-b", "release/0.29");
    land("feat(server): with a changeset (#101)", {
      "packages/server/src/b.ts": "1",
      ".changeset/b.md": changeset("B is new"),
    });
    land("fix(server): without a changeset (#102)", {
      "packages/server/src/c.ts": "1",
    });
    fetched("release/0.29");
    git("checkout", "-q", "main");
    before = git("rev-parse", "HEAD");
    git(
      "merge",
      "-q",
      "--no-ff",
      "-m",
      "Merge pull request #106 from malloydata/release/0.29",
      "release/0.29",
    );

    expect(prs(base)).toEqual([101, 102]);
    expect(
      changesetsBetween(base, "HEAD", dir).map((c) => [c.id, c.pr]),
    ).toEqual([["b", 101]]);
    expect(prsInPush(before, git("rev-parse", "HEAD"), dir)).toEqual([
      101, 102,
    ]);
    const { entries } = planRelease({
      commits: commitsBetween(base, "HEAD", dir),
      changesets: changesetsBetween(base, "HEAD", dir),
    });
    expect(entries.map((e) => [e.pr, e.changesets.length])).toEqual([
      [101, 1],
      [102, 0],
    ]);
  });

  it("keeps the landing commit, not the branch's, as the preview's candidate", () => {
    const landing = git("rev-parse", "HEAD");
    expect(releaseCandidates(base, "HEAD", dir)).toEqual([
      {
        sha: landing,
        subject: "Merge pull request #106 from malloydata/release/0.29",
        ships: true,
      },
    ]);
  });
});

describe("a landing that includes a sync merge of main", () => {
  it("counts main's patch once, on main, and the branch's PRs once", () => {
    const start = git("rev-parse", "HEAD");
    git("checkout", "-q", "-b", "release/0.30");
    land("feat(server): before the sync (#111)", {
      "packages/server/src/d.ts": "1",
      ".changeset/d.md": changeset("D is new"),
    });
    git("checkout", "-q", "main");
    land("fix(server): a patch on main (#112)", {
      "packages/server/src/e.ts": "1",
      ".changeset/e.md": changeset("E is fixed"),
    });
    // The sync: a sync branch merges main into the release branch, and its
    // PR merges into the branch as a merge commit.
    git("checkout", "-q", "-b", "sync/0.30-0123456789", "release/0.30");
    git("merge", "-q", "--no-ff", "-m", "Merge branch 'main'", "main");
    git("checkout", "-q", "release/0.30");
    git(
      "merge",
      "-q",
      "--no-ff",
      "-m",
      "Merge pull request #113 from malloydata/sync/0.30-0123456789",
      "sync/0.30-0123456789",
    );
    land("fix(server): after the sync (#114)", {
      "packages/server/src/f.ts": "1",
    });
    fetched("release/0.30");
    git("checkout", "-q", "main");
    const before = git("rev-parse", "HEAD");
    git(
      "merge",
      "-q",
      "--no-ff",
      "-m",
      "Merge pull request #115 from malloydata/release/0.30",
      "release/0.30",
    );

    expect(prs(start)).toEqual([112, 111, 114]);
    expect(
      changesetsBetween(start, "HEAD", dir).map((c) => [c.id, c.pr]),
    ).toEqual([
      ["d", 111],
      ["e", 112],
    ]);
    expect(prsInPush(before, git("rev-parse", "HEAD"), dir)).toEqual([
      111, 114,
    ]);
  });
});

describe("a patch line's release branch landing on main", () => {
  it("reads release/x.y.z the same way, from its tag once the branch is deleted", () => {
    const start = git("rev-parse", "HEAD");
    git("checkout", "-q", "-b", "release/0.30.1");
    land("fix(server): a patch-line fix (#121)", {
      "packages/server/src/g.ts": "1",
      ".changeset/g.md": changeset("G is fixed"),
    });
    git("checkout", "-q", "main");
    git("merge", "-q", "--no-ff", "--no-edit", "release/0.30.1");
    // Released from the landing, and the branch deleted after.
    git("tag", "v0.30.1");
    git("branch", "-q", "-D", "release/0.30.1");

    expect(prs(start)).toEqual([121]);
    expect(
      changesetsBetween(start, "HEAD", dir).map((c) => [c.id, c.pr]),
    ).toEqual([["g", 121]]);
  });
});

describe("a merge that names a release branch it did not come from", () => {
  it("is read as one commit, not expanded", () => {
    const start = git("rev-parse", "HEAD");
    git("checkout", "-q", "-b", "elsewhere");
    land("fix(server): not on any release branch (#141)", {
      "packages/server/src/i.ts": "1",
      ".changeset/i.md": changeset("I is fixed"),
    });
    git("checkout", "-q", "main");
    git(
      "merge",
      "-q",
      "--no-ff",
      "-m",
      "Merge pull request #142 from malloydata/release/0.29",
      "elsewhere",
    );
    const merge = git("rev-parse", "HEAD");

    expect(commitsBetween(start, "HEAD", dir).map((c) => c.sha)).toEqual([
      merge,
    ]);
    expect(prsInPush(start, merge, dir)).toEqual([]);
    expect(
      changesetsBetween(start, "HEAD", dir).map((c) => [c.id, c.pr]),
    ).toEqual([["i", null]]);
  });
});

describe("an ordinary squash on main", () => {
  it("is read as before", () => {
    const start = git("rev-parse", "HEAD");
    const sha = land("fix(server): a squash (#131)", {
      "packages/server/src/h.ts": "1",
      ".changeset/h.md": changeset("H is fixed"),
    });

    expect(commitsBetween(start, "HEAD", dir)).toEqual([
      {
        sha,
        committedAt: expect.any(String),
        subject: "fix(server): a squash (#131)",
        files: [".changeset/h.md", "packages/server/src/h.ts"],
      },
    ]);
    expect(
      changesetsBetween(start, "HEAD", dir).map((c) => [c.id, c.pr]),
    ).toEqual([["h", 131]]);
    expect(prsInPush(start, sha, dir)).toEqual([131]);
  });
});
