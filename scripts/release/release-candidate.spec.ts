// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Choosing what a release run does: finish a tagged draft, delete a staging
// that never reached its tag, or take the newest commit whose marks pass.

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { RELEASE_BOT } from "./draft.mjs";
import { formatRecord, verifyRecord } from "./record.mjs";
import {
  destinations,
  chooseCandidate,
  hasDltImage,
  newestPassing,
  reconcile,
  releasesOfTags,
  resumeConflict,
  versionSummary,
} from "./release-candidate.mjs";
import { GATES, latestByContext, passed } from "./statuses.mjs";

const APP = "publisher-release[bot]";

function status(context: string, state: string, login = APP) {
  return { context, state, creator: { login } };
}

describe("latestByContext", () => {
  it("counts only the release App's marks, newest first", () => {
    const latest = latestByContext(
      [
        status("publisher/cross-platform", "success", "someone"),
        status("publisher/cross-platform", "failure"),
        status("publisher/cross-platform", "success"),
      ],
      APP,
    );
    expect(latest.get("publisher/cross-platform")?.state).toBe("failure");
  });

  it("passes a commit only when every gate is a success", () => {
    const both = latestByContext(
      GATES.map((context) => status(context, "success")),
      APP,
    );
    expect(passed(both)).toBe(true);
    const one = latestByContext([status(GATES[0], "success")], APP);
    expect(passed(one)).toBe(false);
  });

  it("holds a commit marked before the upgrade gate, which lacks publisher/upgrade", () => {
    expect(GATES).toContain("publisher/upgrade");
    const before = latestByContext(
      [
        status("publisher/cross-platform", "success"),
        status("publisher/main-thread", "success"),
      ],
      APP,
    );
    expect(passed(before)).toBe(false);
  });
});

describe("newestPassing", () => {
  const green = new Map(GATES.map((c) => [c, { state: "success" }]));
  const red = new Map(GATES.map((c) => [c, { state: "failure" }]));
  const none = new Map();

  it("takes the newest commit whose gates passed, passing over red and unmarked ones", async () => {
    const marks: Record<string, Map<string, { state: string }>> = {
      c3: none,
      c2: red,
      c1: green,
      c0: green,
    };
    expect(
      await newestPassing(["c3", "c2", "c1", "c0"], async (sha) => marks[sha]),
    ).toBe("c1");
  });

  it("is null when no commit passed", async () => {
    expect(await newestPassing(["c1"], async () => red)).toBeNull();
  });
});

describe("chooseCandidate", () => {
  const green = new Map(GATES.map((c) => [c, { state: "success" }]));
  const red = new Map(GATES.map((c) => [c, { state: "failure" }]));
  const sha = (n: string) => n.padEnd(40, "0");
  const shas = [sha("c3"), sha("c2"), sha("c1")];
  const marks: Record<string, Map<string, { state: string }>> = {
    [sha("c3")]: green,
    [sha("c2")]: green,
    [sha("c1")]: red,
  };
  const marksOf = async (s: string) => marks[s];

  it("takes the newest marked commit when none is named", async () => {
    expect(await chooseCandidate({ shas, marksOf })).toBe(sha("c3"));
  });

  it("takes exactly the named commit, though a newer one is marked", async () => {
    expect(await chooseCandidate({ shas, marksOf, commit: "c200000" })).toBe(
      sha("c2"),
    );
  });

  it("refuses a named commit without its marks, skip_gates aside", async () => {
    await expect(
      chooseCandidate({ shas, marksOf, commit: "c100000" }),
    ).rejects.toThrow(/does not carry a passing/);
    expect(
      await chooseCandidate({
        shas,
        marksOf,
        commit: "c100000",
        skipGates: true,
      }),
    ).toBe(sha("c1"));
  });

  it("refuses a commit off main's line since the last release, and a non-sha", async () => {
    await expect(
      chooseCandidate({ shas, marksOf, commit: "abcdef1" }),
    ).rejects.toThrow(/not on main/);
    await expect(
      chooseCandidate({
        shas: [sha("ab1"), sha("ab2")],
        marksOf,
        commit: "ab",
      }),
    ).rejects.toThrow(/not a git sha/);
    await expect(
      chooseCandidate({
        shas: ["abcdef1" + "0".repeat(33), "abcdef2" + "0".repeat(33)],
        marksOf: async () => green,
        commit: "abcdef",
      }),
    ).rejects.toThrow(/not a git sha/);
    await expect(
      chooseCandidate({
        shas: ["abcdef1" + "0".repeat(33), "abcdef1" + "1".repeat(33)],
        marksOf: async () => green,
        commit: "abcdef1",
      }),
    ).rejects.toThrow(/ambiguous/);
    await expect(
      chooseCandidate({ shas, marksOf, commit: "main" }),
    ).rejects.toThrow(/not a git sha/);
  });
});

describe("where a release goes", () => {
  const plan = (line: string, version: string) => ({
    releases: [{ line, version }],
    primary: { line },
  });

  it("a Publisher release: npm latest, its version, GitHub's latest", () => {
    expect(destinations(plan("publisher", "0.19.1"))).toEqual({
      dist_tag: "latest",
      publisher_version: "0.19.1",
      latest: "true",
    });
  });

  it("reads a resumed release's destinations from its tags alone", () => {
    expect(
      destinations(
        releasesOfTags(["v0.19.5", "@malloy-publisher/skills@0.2.0"]),
      ),
    ).toEqual({
      dist_tag: "latest",
      publisher_version: "0.19.5",
      latest: "true",
    });
  });

  it("a skills-only release: no image, and not GitHub's latest release", () => {
    expect(destinations(plan("skills", "0.1.66"))).toEqual({
      dist_tag: "latest",
      publisher_version: "",
      latest: "false",
    });
  });
});

describe("reconcile", () => {
  const release = (
    tag: string,
    id = 1,
    { draft = true, author = RELEASE_BOT } = {},
  ) => ({ id, tag, draft, author });
  const state = (
    tags: string[],
    { finished = [] as string[], recorded = tags } = {},
  ) => ({
    tagExists: (tag: string) => tags.includes(tag),
    firstTagOf: (tag: string) => (recorded.includes(tag) ? tag : null),
    finished: new Set(finished),
  });

  it("finishes a tagged draft, and deletes one whose tag does not exist", () => {
    const { resume, stale } = reconcile(
      [release("v0.19.6", 3), release("v0.19.5", 2)],
      state(["v0.19.5"]),
    );
    expect(resume?.tag).toBe("v0.19.5");
    expect(stale.map((d) => d.tag)).toEqual(["v0.19.6"]);
  });

  it("finishes a release someone published by hand, since its mark is missing", () => {
    const { resume } = reconcile(
      [release("v0.19.5", 2, { draft: false })],
      state(["v0.19.5"]),
    );
    expect(resume?.tag).toBe("v0.19.5");
  });

  it("leaves a finished release, and one whose tag carries no record, alone", () => {
    expect(
      reconcile(
        [release("v0.19.5", 2, { draft: false }), release("v0.18.10", 1)],
        state(["v0.19.5", "v0.18.10"], {
          finished: ["v0.19.5"],
          recorded: ["v0.19.5"],
        }),
      ),
    ).toEqual({ resume: null, stale: [] });
  });

  it("finishes the release created first, when there are several", () => {
    const { resume } = reconcile(
      [release("v0.19.10", 7), release("@malloy-publisher/skills@0.2.0", 5)],
      state(["v0.19.10", "@malloy-publisher/skills@0.2.0"]),
    );
    expect(resume?.tag).toBe("@malloy-publisher/skills@0.2.0");
  });

  it("leaves someone else's draft alone, even one named for a release tag", () => {
    const { resume, stale } = reconcile(
      [
        release("v0.19.5", 4, { author: "a-maintainer" }),
        release("v0.19.6", 5, { author: "a-maintainer" }),
      ],
      state(["v0.19.5"]),
    );
    expect(resume).toBeNull();
    expect(stale).toEqual([]);
  });

  it("leaves a draft that is not named for a release tag alone", () => {
    const { resume, stale } = reconcile([release("notes-draft")], state([]));
    expect(resume).toBeNull();
    expect(stale).toEqual([]);
  });
});

describe("resuming a release whose version was overridden", () => {
  let dir: string;
  const tags = ["v0.19.1", "@malloy-publisher/create-malloy-package@0.0.95"];
  const git = (...args: string[]) =>
    execFileSync("git", args, {
      cwd: dir,
      encoding: "utf8",
      env: {
        ...process.env,
        GIT_AUTHOR_NAME: "a",
        GIT_AUTHOR_EMAIL: "a@example.com",
        GIT_COMMITTER_NAME: "a",
        GIT_COMMITTER_EMAIL: "a@example.com",
      },
    }).trim();

  beforeAll(() => {
    dir = mkdtempSync(path.join(tmpdir(), "resume-override-"));
    git("init", "-q", "-b", "main");
    writeFileSync(path.join(dir, "a.txt"), "a");
    git("add", "-A");
    git("commit", "-q", "-m", "feat(server)!: breaking (#1)");
    const sha = git("rev-parse", "HEAD");
    const message = formatRecord({
      sha,
      tags,
      tarballs: [],
      override: { computed: "0.20.0", version: "0.19.1" },
    });
    for (const tag of tags) git("tag", "-a", tag, sha, "-m", message);
  });

  afterAll(() => rmSync(dir, { recursive: true, force: true }));

  it("takes the version from the record, never recomputing it", () => {
    const { record, problems } = verifyRecord("v0.19.1", "main", dir);
    expect(problems).toEqual([]);
    expect(record?.override).toEqual({ computed: "0.20.0", version: "0.19.1" });
    expect(destinations(releasesOfTags(record!.tags)).publisher_version).toBe(
      "0.19.1",
    );
  });

  it("goes on when the dispatch names no version or the recorded one", () => {
    expect(resumeConflict(tags, null)).toBeNull();
    expect(resumeConflict(tags, "0.19.1")).toBeNull();
  });

  it("fails a second dispatch that names a different version", () => {
    expect(resumeConflict(tags, "0.19.2")).toBe(
      "v0.19.1 is tagged and not finished as Publisher 0.19.1; it is finished at that version before any other is released, so version 0.19.2 cannot be used now",
    );
    expect(
      resumeConflict(["@malloy-publisher/skills@0.2.0"], "0.19.2"),
    ).toContain("@malloy-publisher/skills@0.2.0 is tagged and not finished;");
  });

  it("says in the job summary that the version was overridden, with both values", () => {
    const summary = versionSummary({
      action: "resume",
      primary: "v0.19.1",
      override: { computed: "0.20.0", version: "0.19.1" },
    });
    expect(summary).toContain("resuming v0.19.1");
    expect(summary).toContain("computed **0.20.0**, released as **0.19.1**");
    expect(
      versionSummary({ action: "release", primary: "v0.19.1", override: null }),
    ).not.toContain("overridden");
  });
});

describe("hasDltImage", () => {
  let repo: string;
  const run = (...args: string[]) =>
    execFileSync("git", args, {
      cwd: repo,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
      env: {
        ...process.env,
        GIT_AUTHOR_NAME: "t",
        GIT_AUTHOR_EMAIL: "t@t",
        GIT_COMMITTER_NAME: "t",
        GIT_COMMITTER_EMAIL: "t@t",
      },
    }).trim();

  beforeAll(() => {
    repo = mkdtempSync(path.join(tmpdir(), "dlt-image-"));
    run("init", "-q");
  });
  afterAll(() => rmSync(repo, { recursive: true, force: true }));

  it("is false for a commit without the supervisor and true for one with it", () => {
    writeFileSync(path.join(repo, "Dockerfile"), "FROM scratch\n");
    run("add", "-A");
    run("commit", "-q", "-m", "before");
    const before = run("rev-parse", "HEAD");
    mkdirSync(path.join(repo, "docker/dlt"), { recursive: true });
    writeFileSync(
      path.join(repo, "docker/dlt/publisher-dlt-supervisor"),
      "#!/bin/sh\n",
    );
    run("add", "-A");
    run("commit", "-q", "-m", "after");
    const after = run("rev-parse", "HEAD");
    expect(hasDltImage(before, run)).toBe(false);
    expect(hasDltImage(after, run)).toBe(true);
  });

  it("throws for a sha that is not a commit here, so it cannot read as no image", () => {
    expect(() => hasDltImage("0".repeat(40), run)).toThrow(/not a commit/);
  });
});

describe("the -dlt image's gate", () => {
  it("is on for this tree: the supervisor is committed at HEAD and the Dockerfile has the dlt target", () => {
    // A rename of either would turn the -dlt release off without a failing check.
    expect(hasDltImage("HEAD")).toBe(true);
    const dockerfile = readFileSync(
      new URL("../../Dockerfile", import.meta.url),
      "utf8",
    );
    expect(dockerfile).toMatch(/^FROM .* AS dlt$/m);
  });
});
