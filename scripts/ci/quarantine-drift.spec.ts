// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The drift tier's quarantine check (`bun run test:drift`). A quarantined
// test is out of required CI for at most 7 days: once its entry expires, the
// required runs stop skipping it and this check fails, naming the issue, until
// the fix removes the entry (`bun scripts/ci/flake.mjs release <issue>`).
// readQuarantine also refuses a malformed list and any spec on a security path.
import { describe, expect, it } from "bun:test";
import { isExpired, readQuarantine } from "./quarantine.mjs";

describe("the checked-in quarantine list", () => {
  it("lists no spec on a security path, and is well formed", () => {
    expect(() => readQuarantine()).not.toThrow();
  });

  it("holds no expired entry", () => {
    const expired = readQuarantine()
      .filter((f: { expiresAt: string }) => isExpired(f))
      .map(
        (f: { path: string; issue: number; expiresAt: string }) =>
          `${f.path}: quarantine for #${f.issue} expired on ${f.expiresAt}; it blocks again. Fix #${f.issue} and run \`bun scripts/ci/flake.mjs release ${f.issue}\``,
      );
    expect(expired).toEqual([]);
  });
});
