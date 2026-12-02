// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Choosing the commit a release takes, from the marks commits carry.

import { describe, expect, it } from "bun:test";
import { destinations, newestPassing, seriesOf } from "./release-candidate.mjs";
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

  it("main: npm latest, Docker latest and the line, GitHub's latest", () => {
    expect(destinations("main", plan("publisher", "0.19.1"))).toEqual({
      dist_tag: "latest",
      docker_tags: "latest 0.19",
      publisher_version: "0.19.1",
      latest: "true",
    });
  });

  it("a release branch: its own dist-tag and line, never latest", () => {
    expect(seriesOf("release/0.19.x")).toBe("0.19");
    expect(destinations("release/0.19.x", plan("publisher", "0.19.8"))).toEqual(
      {
        dist_tag: "release-0.19.x",
        docker_tags: "0.19",
        publisher_version: "0.19.8",
        latest: "false",
      },
    );
  });

  it("a skills-only release: no image, and not GitHub's latest release", () => {
    expect(destinations("main", plan("skills", "0.1.66"))).toEqual({
      dist_tag: "latest",
      docker_tags: "",
      publisher_version: "",
      latest: "false",
    });
  });
});
