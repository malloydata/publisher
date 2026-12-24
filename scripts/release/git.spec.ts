// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The release readers over a release branch that lands on main as a merge
// commit: the minor's own PRs are read from the branch's first-parent line,
// and a sync merge of main into the branch counts nothing twice. A merge is a
// landing only when it says so (malloydata's branch), its second parent is on
// the fetched branch's first-parent line and not already on main, and it adds
// no content of its own; any other merge reads as one commit, so nothing it
// carries is dropped. The release preview's candidates stay main's own.

import { afterAll, beforeAll, describe, expect, it as bunIt } from "bun:test";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { changesetsBetween, commitsBetween, hasDltImage } from "./git.mjs";
import { planRelease } from "./plan.mjs";
import { prNumberOf } from "./titles.mjs";

// Many git starts per test; a Windows runner is slow at them (next-release.spec.ts).
const GIT_MS = 30_000;
const it = (name: string, fn: () => void | Promise<void>) =>
  bunIt(name, fn, GIT_MS);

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

/** Write files (path → text) and stage them. */
function write(files: Record<string, string>) {
  for (const [file, text] of Object.entries(files)) {
    mkdirSync(path.dirname(path.join(dir, file)), { recursive: true });
    writeFileSync(path.join(dir, file), text);
  }
  git("add", "-A");
}

/** Commit files on the current branch, as a squash merge would. */
function land(subject: string, files: Record<string, string>) {
  write(files);
  git("commit", "-q", "-m", subject);
  return git("rev-parse", "HEAD");
}

/** Merge `branch` into the current branch as a merge commit. */
const merge = (subject: string, branch: string) => {
  git("merge", "-q", "--no-ff", "-m", subject, branch);
  return git("rev-parse", "HEAD");
};

const changeset = (title: string) =>
  `---\n"@malloy-publisher/server": patch\n---\n\n${title}\n\nThe story.\n`;

const subjects = (base: string) =>
  commitsBetween(base, "HEAD", dir).map((c) => c.subject);
const prs = (base: string) =>
  commitsBetween(base, "HEAD", dir).map((c) => prNumberOf(c.subject));
const changesets = (base: string) =>
  changesetsBetween(base, "HEAD", dir).map((c) => [c.id, c.pr]);

/** The fetched branch, as a checkout with every branch has it. */
const fetched = (branch: string) =>
  git("update-ref", `refs/remotes/origin/${branch}`, branch);

/** Run `fn` with RELEASE_LANDINGS=strict, as the release paths do. */
function strict<T>(fn: () => T): T {
  process.env.RELEASE_LANDINGS = "strict";
  try {
    return fn();
  } finally {
    delete process.env.RELEASE_LANDINGS;
  }
}

/** Start a release branch off main with one squash, and return to main. */
function releaseBranch(name: string, pr: number, file: string) {
  git("checkout", "-q", "-b", name, "main");
  land(`fix(server): on ${name} (#${pr})`, { [file]: "1" });
  git("checkout", "-q", "main");
}

let base: string;

beforeAll(() => {
  dir = mkdtempSync(path.join(tmpdir(), "release-git-"));
  git("init", "-q", "-b", "main");
  base = land("chore: start", { "packages/server/src/a.ts": "1" });
}, GIT_MS);

afterAll(() => rmSync(dir, { recursive: true, force: true }));

describe("a minor's release branch landing on main", () => {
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
    merge(
      "Merge pull request #106 from malloydata/release/0.29",
      "release/0.29",
    );

    expect(prs(base)).toEqual([101, 102]);
    expect(changesets(base)).toEqual([["b", 101]]);
    const { entries } = planRelease({
      commits: commitsBetween(base, "HEAD", dir),
      changesets: changesetsBetween(base, "HEAD", dir),
    });
    expect(entries.map((e) => [e.pr, e.changesets.length])).toEqual([
      [101, 1],
      [102, 0],
    ]);
  });

  it("keeps the landing commit, not the branch's, as the preview's candidate", async () => {
    // Imported here, so the other cases run where preview.mjs lacks it.
    const { releaseCandidates } = await import("./preview.mjs");
    expect(releaseCandidates(base, "HEAD", dir)).toEqual([
      {
        sha: git("rev-parse", "HEAD"),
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
    merge("Merge branch 'main'", "main");
    git("checkout", "-q", "release/0.30");
    merge(
      "Merge pull request #113 from malloydata/sync/0.30-0123456789",
      "sync/0.30-0123456789",
    );
    land("fix(server): after the sync (#114)", {
      "packages/server/src/f.ts": "1",
    });
    fetched("release/0.30");
    git("checkout", "-q", "main");
    merge(
      "Merge pull request #115 from malloydata/release/0.30",
      "release/0.30",
    );

    expect(prs(start)).toEqual([112, 111, 114]);
    expect(changesets(start)).toEqual([
      ["d", 111],
      ["e", 112],
    ]);
  });
});

describe("a patch line's release branch landing on main", () => {
  it("reads release/x.y.z the same way", () => {
    const start = git("rev-parse", "HEAD");
    git("checkout", "-q", "-b", "release/0.30.1");
    land("fix(server): a patch-line fix (#121)", {
      "packages/server/src/g.ts": "1",
      ".changeset/g.md": changeset("G is fixed"),
    });
    fetched("release/0.30.1");
    git("checkout", "-q", "main");
    git("merge", "-q", "--no-ff", "--no-edit", "release/0.30.1");

    expect(subjects(start)).toEqual(["fix(server): a patch-line fix (#121)"]);
    expect(changesets(start)).toEqual([["g", 121]]);
  });
});

describe("git's subject for a merge into another branch", () => {
  it("is a landing candidate, read through the same checks", () => {
    const start = git("rev-parse", "HEAD");
    releaseBranch("release/0.34", 431, "packages/server/src/n.ts");
    fetched("release/0.34");
    merge("Merge branch 'release/0.34' into main", "release/0.34");
    expect(prs(start)).toEqual([431]);

    // The same subject on a merge that fails a check stops a release path.
    const next = git("rev-parse", "HEAD");
    releaseBranch("release/0.35", 441, "packages/server/src/o.ts");
    merge("Merge branch 'release/0.35' into main", "release/0.35");
    expect(() => strict(() => commitsBetween(next, "HEAD", dir))).toThrow(
      /names release\/0\.35 but is not its landing: origin\/release\/0\.35 is not fetched/,
    );
  });
});

describe("a merge that names a release branch but is not its landing", () => {
  it("P1: one whose second parent is already on main keeps its own changeset", () => {
    const start = git("rev-parse", "HEAD");
    // Content of its own on top of main, merged with an old main commit.
    git("checkout", "-q", "-b", "crafted", "main");
    land("tmp", {
      "packages/server/src/crafted.ts": "1",
      ".changeset/crafted.md": changeset("Crafted"),
    });
    const tree = git("rev-parse", "HEAD^{tree}");
    git("checkout", "-q", "main");
    // The tip of a branch that already landed: on its first-parent line.
    const old = git("rev-parse", "release/0.30");
    const sha = git(
      "commit-tree",
      tree,
      "-p",
      start,
      "-p",
      old,
      "-m",
      "Merge branch 'release/0.30'",
    );
    git("reset", "-q", "--hard", sha);

    expect(subjects(start)).toEqual(["Merge branch 'release/0.30'"]);
    expect(changesets(start)).toEqual([["crafted", null]]);
    expect(() => strict(() => commitsBetween(start, "HEAD", dir))).toThrow(
      /names release\/0\.30 but is not its landing: its second parent is already on main/,
    );
  });

  it("P2: one of a line off main is not expanded", () => {
    const start = git("rev-parse", "HEAD");
    git("checkout", "-q", "-b", "release/0.27.9", base);
    land("fix: maint only A (#301)", { "m1.ts": "1" });
    land("fix: maint only B (#302)", { "m2.ts": "1" });
    fetched("release/0.27.9");
    git("checkout", "-q", "main");
    git(
      "merge",
      "-q",
      "--no-ff",
      "-s",
      "ours",
      "-m",
      "Merge pull request #303 from malloydata/release/0.27.9",
      "release/0.27.9",
    );

    expect(prs(start)).toEqual([null]);
  });

  it("one from a fork's branch of the same name is not expanded", () => {
    const start = git("rev-parse", "HEAD");
    releaseBranch("release/0.31", 401, "packages/server/src/j.ts");
    fetched("release/0.31");
    merge("Merge pull request #402 from someone/release/0.31", "release/0.31");

    expect(subjects(start)).toEqual([
      "Merge pull request #402 from someone/release/0.31",
    ]);
  });

  it("one that adds content of its own is not expanded, and its content counts", () => {
    const start = git("rev-parse", "HEAD");
    releaseBranch("release/0.32", 411, "packages/server/src/k.ts");
    fetched("release/0.32");
    git("merge", "-q", "--no-ff", "--no-commit", "release/0.32");
    write({
      "packages/server/src/extra.ts": "1",
      ".changeset/extra.md": changeset("Extra"),
    });
    git(
      "commit",
      "-q",
      "-m",
      "Merge pull request #412 from malloydata/release/0.32",
    );

    expect(subjects(start)).toEqual([
      "Merge pull request #412 from malloydata/release/0.32",
    ]);
    expect(changesets(start)).toEqual([["extra", null]]);
  });

  it("one whose branch was deleted, with no PR head to fetch, is not expanded, and fails a release path", () => {
    const start = git("rev-parse", "HEAD");
    releaseBranch("release/0.33", 421, "packages/server/src/l.ts");
    fetched("release/0.33");
    merge(
      "Merge pull request #422 from malloydata/release/0.33",
      "release/0.33",
    );
    git("branch", "-q", "-D", "release/0.33");
    git("update-ref", "-d", "refs/remotes/origin/release/0.33");

    expect(subjects(start)).toEqual([
      "Merge pull request #422 from malloydata/release/0.33",
    ]);
    expect(() => strict(() => commitsBetween(start, "HEAD", dir))).toThrow(
      /names release\/0\.33 but is not its landing: release\/0\.33 is not on origin and PR #422's head could not be fetched/,
    );
  });
});

describe("a landing whose release branch the checkout has not fetched", () => {
  /** Run `fn` with a bare repository as origin, removed afterwards. */
  function withOrigin(fn: () => void) {
    const bare = mkdtempSync(path.join(tmpdir(), "release-git-origin-"));
    execFileSync("git", ["init", "-q", "--bare", bare]);
    git("remote", "add", "origin", bare);
    try {
      fn();
    } finally {
      git("remote", "remove", "origin");
      rmSync(bare, { recursive: true, force: true });
    }
  }

  it("fetches the branch from origin when it is still there", () =>
    withOrigin(() => {
      const start = git("rev-parse", "HEAD");
      releaseBranch("release/0.36", 451, "packages/server/src/p.ts");
      git("push", "-q", "origin", "release/0.36");
      // A checkout that fetched before the branch was pushed.
      git("update-ref", "-d", "refs/remotes/origin/release/0.36");
      merge(
        "Merge pull request #452 from malloydata/release/0.36",
        "release/0.36",
      );

      expect(strict(() => prs(start))).toEqual([451]);
    }));

  it("reads a deleted branch from its landing PR's head", () => {
    withOrigin(() => {
      const start = git("rev-parse", "HEAD");
      releaseBranch("release/0.28.6", 461, "packages/server/src/q.ts");
      // GitHub deletes the head branch on merge and keeps the PR's head ref.
      git("push", "-q", "origin", "release/0.28.6:refs/pull/462/head");
      merge(
        "Merge pull request #462 from malloydata/release/0.28.6",
        "release/0.28.6",
      );
      git("branch", "-q", "-D", "release/0.28.6");

      expect(strict(() => prs(start))).toEqual([461]);
    });
  });

  it("refuses a deleted branch whose PR head is past the merge's second parent", () => {
    withOrigin(() => {
      const start = git("rev-parse", "HEAD");
      releaseBranch("release/0.28.9", 471, "packages/server/src/r.ts");
      // Another PR's head, one commit on top of the merged branch tip.
      git("checkout", "-q", "-b", "extra", "release/0.28.9");
      land("chore: extra (#999)", { "packages/server/src/s.ts": "s\n" });
      git("push", "-q", "origin", "extra:refs/pull/472/head");
      git("checkout", "-q", "main");
      merge(
        "Merge pull request #472 from malloydata/release/0.28.9",
        "release/0.28.9",
      );
      git("branch", "-q", "-D", "release/0.28.9", "extra");

      expect(() => strict(() => prs(start))).toThrow(
        /names release\/0\.28\.9 but is not its landing: PR #472's head is not its second parent/,
      );
    });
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
    expect(changesets(start)).toEqual([["h", 131]]);
  });
});

describe("hasDltImage", () => {
  it("is false for a commit without the supervisor and true for one with it", () => {
    const before = land("chore: before the -dlt image", { "a.txt": "1" });
    const after = land("feat: the -dlt image", {
      "docker/dlt/publisher-dlt-supervisor": "#!/bin/sh\n",
    });
    expect(hasDltImage(before, dir)).toBe(false);
    expect(hasDltImage(after, dir)).toBe(true);
    // A path given to ls-tree is read from the working directory unless the whole tree is listed.
    expect(hasDltImage(after, path.join(dir, "packages"))).toBe(true);
  });

  it("throws for a sha that is not a commit here, so it cannot read as no image", () => {
    expect(() => hasDltImage("0".repeat(40), dir)).toThrow(/not a commit/);
  });
});
