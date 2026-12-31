// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { shippedOf } from "./draft.mjs";

const record = {
  sha: "0123456789abcdef0123456789abcdef01234567",
  tags: ["v0.19.5", "@malloy-publisher/skills@0.2.0"],
  tarballs: [],
  digest: "",
};

describe("what of a release shipped", () => {
  it("is nothing when no version reached npm and the image is untagged", () => {
    expect(
      shippedOf(record, { onNpm: () => false, imageExists: () => false }),
    ).toEqual([]);
  });

  it("names each version on npm and the image's version tag", () => {
    expect(
      shippedOf(record, {
        onNpm: (name: string) => name === "@malloy-publisher/skills",
        imageExists: (version: string) => version === "0.19.5",
      }),
    ).toEqual([
      "the image's 0.19.5 tag exists",
      "@malloy-publisher/skills@0.2.0 is on npm",
    ]);
  });
});
