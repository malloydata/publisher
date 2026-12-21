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
    [
      "publisher/cross-platform",
      { state: cross, target_url: `https://runs/${cross}` },
    ],
    ["publisher/main-thread", { state: main, target_url: "https://runs/mt" }],
    ["publisher/upgrade", { state: main, target_url: "https://runs/up" }],
    ["publisher/mixed-version", { state: main, target_url: "https://runs/mv" }],
    ["publisher/hammer", { state: main, target_url: "https://runs/hm" }],
    [
      "publisher/warehouse-conformance",
      { state: main, target_url: "https://runs/wc" },
    ],
  ]);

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
        s === sha("c")
          ? { status: "in_progress", url: "https://runs/c" }
          : null,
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

  it("names the upgrade gate when it alone failed", async () => {
    const [state] = await gateStates(
      [commit("c")],
      async () =>
        new Map([
          ["publisher/cross-platform", { state: "success" }],
          ["publisher/main-thread", { state: "success" }],
          [
            "publisher/upgrade",
            { state: "failure", target_url: "https://runs/up" },
          ],
        ]),
      () => null,
    );
    expect(state).toMatchObject({
      gate: "failed",
      failures: ["publisher/upgrade"],
      url: "https://runs/up",
    });
  });

  it("reads a commit the gates marked before the upgrade gate as no run, not passed", async () => {
    const [state] = await gateStates(
      [commit("c")],
      async () =>
        new Map([
          ["publisher/cross-platform", { state: "success" }],
          ["publisher/main-thread", { state: "success" }],
        ]),
      () => null,
    );
    expect(state.gate).toBe("none");
  });

  it("reads a finished run that left no mark as no run", async () => {
    const [state] = await gateStates(
      [commit("c")],
      async () => new Map(),
      () => ({ status: "completed", url: "https://runs/c" }),
    );
    expect(state.gate).toBe("none");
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
        { ...commit("c"), gate: "running", url: "https://runs/c" },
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
    expect(waits).toContain("**running** ([run](https://runs/c))");
    expect(waits).not.toContain("change a");
  });

  it("asks for a gate run when nothing is testing main's head", () => {
    const body = previewBody({
      ...base,
      states: [
        { ...commit("c", false), gate: "none" },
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
        { ...commit("c"), gate: "none" },
        { ...commit("b"), gate: "queued", url: "https://runs/b" },
      ],
    });
    expect(body).not.toContain("[!TIP]");
  });

  it("says when releases are held", () => {
    const body = previewBody({ ...base, held: true, states: [] });
    expect(body).toContain(`carries \`${HOLD}\``);
  });
});
