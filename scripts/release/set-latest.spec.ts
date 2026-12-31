// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { setLatestPlan } from "./set-latest.mjs";

const world = {
  finished: new Set(["v0.19.3", "v0.19.4"]),
  unfinished: null,
  tagExists: (tag: string) => tag.startsWith("v"),
  lineTagged: () => true,
  onNpm: () => true,
  latestOf: () => "0.19.4",
  scaffolderVersions: {
    "0.0.90": "0.19.3",
    "0.0.91": "0.19.3",
    "0.0.92-canary.1": "0.19.3",
    "0.0.93": "0.19.4",
  },
};

describe("setLatestPlan", () => {
  it("moves the Publisher packages, the scaffolder pinning that server, the image and GitHub back", () => {
    expect(setLatestPlan("v0.19.3", world)).toEqual({
      npm: [
        { name: "@malloy-publisher/sdk", version: "0.19.3" },
        { name: "@malloy-publisher/app", version: "0.19.3" },
        { name: "@malloy-publisher/server", version: "0.19.3" },
        { name: "@malloy-publisher/cli", version: "0.19.3" },
        { name: "@malloy-publisher/create-malloy-package", version: "0.0.91" },
      ],
      warnings: [],
      older: true,
      docker: { version: "0.19.3", tags: ["latest", "0.19"] },
      github: "v0.19.3",
    });
  });

  it("takes the scaffolder its release's record lists, which carries no publisherServer", () => {
    const plan = setLatestPlan("v0.19.3", {
      ...world,
      recordTags: ["v0.19.3", "@malloy-publisher/create-malloy-package@0.0.95"],
      scaffolderVersions: {},
    });
    expect(plan.npm).toContainEqual({
      name: "@malloy-publisher/create-malloy-package",
      version: "0.0.95",
    });
    expect(plan.warnings).toEqual([]);
  });

  it("is refused while a release is tagged but not finished", () => {
    expect(
      setLatestPlan("v0.19.3", { ...world, unfinished: "v0.19.5" }).refused,
    ).toContain("v0.19.5 is tagged but not finished");
  });

  it("is refused for a release that did not finish", () => {
    expect(setLatestPlan("v0.19.2", world).refused).toContain(
      "not a finished release",
    );
  });

  it("moves only skills for a skills version from before tag releases", () => {
    const plan = setLatestPlan("@malloy-publisher/skills@0.1.60", {
      ...world,
      latestOf: () => "0.1.66",
    });
    expect(plan.npm).toEqual([
      { name: "@malloy-publisher/skills", version: "0.1.60" },
    ]);
    expect(plan.older).toBe(true);
    expect(plan.docker).toBeNull();
    expect(plan.github).toBeNull();
  });

  it("is refused for a line whose next version is still counted from npm", () => {
    expect(
      setLatestPlan("@malloy-publisher/skills@0.1.60", {
        ...world,
        lineTagged: () => false,
      }).refused,
    ).toContain("has no release tag yet");
  });
});
