// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Choosing what a release run does: finish a tagged draft, delete a staging
// that never reached its tag, or take the newest commit whose marks pass.

import { describe, expect, it } from "bun:test";
import { RELEASE_BOT } from "./draft.mjs";
import {
  destinations,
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

  it("a Publisher release: npm latest, Docker latest and the line, GitHub's latest", () => {
    expect(destinations(plan("publisher", "0.19.1"))).toEqual({
      dist_tag: "latest",
      docker_tags: "latest 0.19",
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
      docker_tags: "latest 0.19",
      publisher_version: "0.19.5",
      latest: "true",
    });
  });

  it("a skills-only release: no image, and not GitHub's latest release", () => {
    expect(destinations(plan("skills", "0.1.66"))).toEqual({
      dist_tag: "latest",
      docker_tags: "",
      publisher_version: "",
      latest: "false",
    });
  });
});

describe("reconcile", () => {
  const draft = (tag: string, id = 1, author = RELEASE_BOT) => ({
    id,
    tag,
    draft: true,
    author,
  });
  const published = (tag: string) => ({
    id: 9,
    tag,
    draft: false,
    author: RELEASE_BOT,
  });

  it("finishes a draft whose tag exists, and deletes one whose tag does not", () => {
    const tags = new Set(["v0.19.4", "v0.19.5"]);
    const { resume, stale } = reconcile(
      [draft("v0.19.6", 3), draft("v0.19.5", 2), published("v0.19.4")],
      (tag: string) => tags.has(tag),
    );
    expect(resume?.tag).toBe("v0.19.5");
    expect(stale.map((d) => d.tag)).toEqual(["v0.19.6"]);
  });

  it("finishes the draft created first, when there are several", () => {
    const { resume } = reconcile(
      [draft("v0.19.10", 7), draft("@malloy-publisher/skills@0.2.0", 5)],
      () => true,
    );
    expect(resume?.tag).toBe("@malloy-publisher/skills@0.2.0");
  });

  it("leaves a draft someone else made alone, even one named for a release tag", () => {
    const { resume, stale } = reconcile(
      [
        draft("v0.19.5", 4, "a-maintainer"),
        draft("v0.19.6", 5, "a-maintainer"),
      ],
      (tag: string) => tag === "v0.19.5",
    );
    expect(resume).toBeNull();
    expect(stale).toEqual([]);
  });

  it("leaves a draft that is not named for a release tag alone", () => {
    const { resume, stale } = reconcile([draft("notes-draft")], () => false);
    expect(resume).toBeNull();
    expect(stale).toEqual([]);
  });
});
