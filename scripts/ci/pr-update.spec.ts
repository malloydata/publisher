// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { commentBody, decide, shouldRequeue } from "./pr-update.mjs";

const BUNDLE = "packages/server/src/service/skills/skills_bundle.json";

describe("decide", () => {
  it("leaves a PR that merges cleanly alone, even when it is behind main", () => {
    expect(decide([])).toBe("none");
  });

  it("regenerates when every conflict is in a generated file", () => {
    expect(decide([BUNDLE])).toBe("regenerate");
  });

  it("leaves a conflict in real code to a person, generated files and all", () => {
    expect(decide([BUNDLE, "docs/upgrading-to-0.26.md"])).toBe("comment");
  });
});

describe("commentBody", () => {
  it("names each conflicting file", () => {
    expect(commentBody(["a.ts", "b.md"], false)).toBe(
      [
        "This PR conflicts with `main` in:",
        "",
        "- `a.ts`",
        "- `b.md`",
        "",
        "Merge `main` into the branch and resolve them. The update bot resolves only conflicts in generated files it can rebuild, so it has left this one to you.",
      ].join("\n"),
    );
  });

  it("says the conflict is resolved only on a PR that had a comment", () => {
    expect(commentBody(null, true)).toBe(
      "The conflict with `main` is resolved.",
    );
    expect(commentBody(null, false)).toBeNull();
  });
});

describe("shouldRequeue", () => {
  const pr = { isInMergeQueue: false, autoMergeRequest: null };
  const added = (login: string) => ({
    __typename: "AddedToMergeQueueEvent",
    enqueuer: { login },
  });
  const removed = (reason: string, login = "github-merge-queue") => ({
    __typename: "RemovedFromMergeQueueEvent",
    reason,
    actor: { login },
  });

  it("re-queues a PR a person queued and the queue dropped", () => {
    const events = [added("nathan"), removed("checks_timed_out")];
    expect(shouldRequeue(pr, events, "pr-update")).toBe(true);
  });

  it("does not re-queue a PR the bot queued and the queue dropped again", () => {
    const events = [
      added("nathan"),
      removed("failed_checks"),
      added("pr-update[bot]"),
      removed("failed_checks"),
    ];
    expect(shouldRequeue(pr, events, "pr-update")).toBe(false);
  });

  it("does not re-queue a PR a person took out, or one that merged", () => {
    expect(
      shouldRequeue(pr, [added("nathan"), removed("manual", "kyle")], "b"),
    ).toBe(false);
    expect(shouldRequeue(pr, [added("nathan"), removed("merged")], "b")).toBe(
      false,
    );
  });

  it("does not re-queue a PR already queued or set to auto-merge", () => {
    const events = [added("nathan"), removed("checks_timed_out")];
    expect(shouldRequeue({ ...pr, isInMergeQueue: true }, events, "b")).toBe(
      false,
    );
    expect(
      shouldRequeue(
        { ...pr, autoMergeRequest: { enabledAt: "t" } },
        events,
        "b",
      ),
    ).toBe(false);
  });

  it("does not re-queue when the last word was a person's, after the drop", () => {
    const events = [
      added("nathan"),
      removed("checks_timed_out"),
      { __typename: "AutoMergeDisabledEvent" },
    ];
    expect(shouldRequeue(pr, events, "b")).toBe(false);
  });
});
