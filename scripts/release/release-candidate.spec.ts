// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Choosing what a release run does: finish a tagged draft, delete a staging
// that never reached its tag, or take the newest commit whose marks pass.

import { describe, expect, it } from "bun:test";
import { RELEASE_BOT } from "./draft.mjs";
import {
  branchProblems,
  destinations,
  missingBranchRules,
  newestPassing,
  reconcile,
  releasesOfTags,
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

  it("a Publisher release behind a newer tagged one: its line's dist-tag, not latest", () => {
    expect(
      destinations(plan("publisher", "0.19.2"), ["0.19.1", "0.20.0"]),
    ).toEqual({
      dist_tag: "release-0.19",
      publisher_version: "0.19.2",
      latest: "true",
    });
    expect(
      destinations(plan("publisher", "0.19.1"), ["0.19.0", "0.19.1"]),
    ).toMatchObject({ dist_tag: "latest" });
  });

  it("a skills-only release: no image, and not GitHub's latest release", () => {
    expect(destinations(plan("skills", "0.1.66"))).toEqual({
      dist_tag: "latest",
      publisher_version: "",
      latest: "false",
    });
  });
});

describe("missingBranchRules", () => {
  it("names each protection the branch's rulesets lack", () => {
    expect(missingBranchRules([])).toEqual([
      "pull_request",
      "non_fast_forward",
      "deletion",
    ]);
    expect(
      missingBranchRules([{ type: "deletion" }, { type: "pull_request" }]),
    ).toEqual(["non_fast_forward"]);
    expect(
      missingBranchRules(
        ["pull_request", "non_fast_forward", "deletion", "merge_queue"].map(
          (type) => ({ type }),
        ),
      ),
    ).toEqual([]);
  });
});

describe("branchProblems", () => {
  const release = (line: string, version: string, level = "patch") => ({
    line,
    version,
    level,
    tag: line === "publisher" ? `v${version}` : `${line}@${version}`,
  });
  const plan = (...releases: ReturnType<typeof release>[]) => ({ releases });

  it("takes patches of the branch's own line", () => {
    expect(
      branchProblems(
        plan(release("publisher", "0.19.1"), release("scaffolder", "0.0.87")),
        "release/0.19.x",
      ),
    ).toEqual([]);
  });

  it("refuses a minor, a version outside the line, and a plan without Publisher", () => {
    expect(
      branchProblems(
        plan(release("publisher", "0.20.0", "minor")),
        "release/0.19.x",
      ),
    ).toEqual([
      "release/0.19.x would release v0.20.0, outside 0.19",
      "v0.20.0 would be a minor; release/0.19.x ships patches",
    ]);
    expect(
      branchProblems(plan(release("skills", "0.2.1")), "release/0.19.x"),
    ).toEqual(["release/0.19.x would release no Publisher version"]);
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

  it("finishes only a release this run may resume: a patch branch leaves main's alone", () => {
    const releases = [release("v0.20.0", 2), release("v0.19.1", 3)];
    const onBranch = (tag: string) => tag === "v0.19.1";
    expect(
      reconcile(releases, {
        ...state(["v0.20.0", "v0.19.1"]),
        mayResume: onBranch,
      }).resume?.tag,
    ).toBe("v0.19.1");
    expect(
      reconcile([release("v0.20.0", 2)], {
        ...state(["v0.20.0"]),
        mayResume: onBranch,
      }).resume,
    ).toBeNull();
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
