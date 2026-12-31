// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { LIMIT, NOTES_FILE, releaseBody } from "./release-body.mjs";

const PUBLISHER = {
  line: "publisher",
  version: "0.19.1",
  packages: ["@malloy-publisher/sdk", "@malloy-publisher/server"],
};
const SKILLS = {
  line: "skills",
  version: "0.1.66",
  packages: ["@malloy-publisher/skills"],
};

describe("releaseBody", () => {
  it("puts install lines for every released package above the notes", () => {
    const { body, cut } = releaseBody({
      releases: [PUBLISHER, SKILLS],
      notes: "### Fixes",
    });
    expect(body).toContain("npm i @malloy-publisher/server@0.19.1");
    expect(body).toContain("docker pull ms2data/malloy-publisher:0.19.1");
    expect(body).toContain("npm i @malloy-publisher/skills@0.1.66");
    expect(body).toContain("### Fixes");
    expect(cut).toBe(false);
  });

  it("cuts notes too long for GitHub to an index and says the full notes are attached", () => {
    const notes = `### Features\n\n#### A big change\n\n${"x".repeat(LIMIT)}`;
    const { body, cut } = releaseBody({ releases: [PUBLISHER], notes });
    expect(cut).toBe(true);
    expect(body.length).toBeLessThanOrEqual(LIMIT);
    expect(body).toContain(NOTES_FILE);
    expect(body).toContain("- A big change");
  });
});
