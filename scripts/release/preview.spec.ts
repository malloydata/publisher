// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { gateStates, HOLD, previewBody } from "./preview.mjs";

const sha = (c: string) => c.repeat(40);
const commit = (c: string, ships = true) => ({
  sha: sha(c),
  subject: `change ${c}`,
  ships,
});
const marks = (cross: string, main: string) =>
  new Map([
    ["publisher/build", { state: "success", target_url: "https://runs/build" }],
    [
      "publisher/cross-platform",
      { state: cross, target_url: `https://runs/${cross}` },
    ],
    ["publisher/main-thread", { state: main, target_url: "https://runs/mt" }],
  ]);
const ALL = [
  "publisher/build",
  "publisher/cross-platform",
  "publisher/main-thread",
];
const run = (workflow: string, status: string) => ({
  workflow,
  status,
  url: `https://runs/${workflow}`,
});

describe("the gate state of each commit since the last release", () => {
  it("stops at the newest commit that passed, the one a release takes", async () => {
    const byCommit = new Map([
      [sha("c"), new Map()],
      [sha("b"), marks("failure", "success")],
      [sha("a"), marks("success", "success")],
    ]);
    const states = await gateStates(
      [commit("c"), commit("b"), commit("a"), commit("0")],
      async (s: string) => byCommit.get(s) ?? new Map(),
      (s: string) =>
        s === sha("c") ? [run("Release gates", "in_progress")] : [],
    );
    expect(states.map((s) => [s.sha[0], s.gate])).toEqual([
      ["c", "running"],
      ["b", "failed"],
      ["a", "passed"],
    ]);
    expect(states[1]).toMatchObject({
      failures: ["publisher/cross-platform"],
      url: "https://runs/failure",
    });
  });

  it("reads a finished run that left no mark as no run", async () => {
    const [state] = await gateStates(
      [commit("c")],
      async () => new Map(),
      () => [run("Release gates", "completed")],
    );
    expect(state).toMatchObject({ gate: "none", missing: ALL });
  });

  it("reads a running build as pending while the build mark is missing", async () => {
    const [state] = await gateStates(
      [commit("c")],
      async () =>
        new Map([
          ["publisher/cross-platform", { state: "success" }],
          ["publisher/main-thread", { state: "success" }],
        ]),
      () => [run("Release gates", "completed"), run("build", "in_progress")],
    );
    expect(state).toMatchObject({
      gate: "running",
      runs: [run("build", "in_progress")],
    });
  });

  it("does not wait on a run whose marks the commit already has", async () => {
    const [state] = await gateStates(
      [commit("c")],
      async () => new Map([["publisher/build", { state: "success" }]]),
      () => [run("build", "in_progress")],
    );
    expect(state).toMatchObject({
      gate: "none",
      missing: ["publisher/cross-platform", "publisher/main-thread"],
    });
  });
});

describe("the Next release issue", () => {
  const base = {
    head: sha("c"),
    since: "v0.18.12",
    plan: null,
    notes: "",
    held: false,
    repoUrl: "https://github.com/o/r",
  };

  it("says nothing can release when no commit has passed, and names the failed run", () => {
    const body = previewBody({
      ...base,
      states: [
        {
          ...commit("c"),
          gate: "failed",
          failures: ["publisher/cross-platform"],
          url: "https://runs/x",
        },
      ],
    });
    expect(body).toContain("**Nothing can release.**");
    expect(body).toContain("**failed** cross-platform ([run](https://runs/x))");
    expect(body).not.toContain("[!TIP]");
  });

  it("splits what ships from what waits", () => {
    const body = previewBody({
      ...base,
      states: [
        {
          ...commit("c"),
          gate: "running",
          runs: [run("build", "in_progress")],
        },
        { ...commit("a"), gate: "passed" },
      ],
      plan: {
        releases: [
          {
            line: "publisher",
            packages: ["@malloy-publisher/server"],
            previous: "v0.18.12",
            version: "0.18.13",
            level: "patch",
          },
        ],
      },
      notes: "### Fixes\n\n- change a",
    });
    const [ships, waits] = body.split("## Waiting on the release gates");
    expect(ships).toContain("A release now tags **aaaaaaa**");
    expect(ships).toContain("**0.18.13** (patch)");
    expect(ships).toContain("- change a");
    expect(waits).toContain("change c");
    expect(waits).toContain("**running** ([build](https://runs/build))");
    expect(waits).not.toContain("change a");
  });

  it("asks for a gate run when nothing is testing main's head", () => {
    const body = previewBody({
      ...base,
      states: [
        { ...commit("c", false), gate: "none", missing: ALL },
        {
          ...commit("b"),
          gate: "failed",
          failures: ["publisher/cross-platform"],
          url: "https://runs/b",
        },
      ],
    });
    expect(body).toContain("change c _(ships nothing)_");
    expect(body).toContain("[!TIP]");
    expect(body).toContain("actions/workflows/release-gates.yml");
  });

  it("does not ask while a gate run is queued", () => {
    const body = previewBody({
      ...base,
      states: [
        { ...commit("c"), gate: "none", missing: ALL },
        {
          ...commit("b"),
          gate: "queued",
          runs: [run("Release gates", "queued")],
        },
      ],
    });
    expect(body).not.toContain("[!TIP]");
  });

  it("does not point at the Release gates when only the build mark is missing", () => {
    const body = previewBody({
      ...base,
      states: [{ ...commit("c"), gate: "none", missing: ["publisher/build"] }],
    });
    expect(body).toContain("no build result");
    expect(body).not.toContain("[!TIP]");
  });

  it("says when releases are held", () => {
    const body = previewBody({ ...base, held: true, states: [] });
    expect(body).toContain(`carries \`${HOLD}\``);
  });
});
