// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { resolveWorkspaceRanges } from "./pack-npm.mjs";
import { publishTag } from "./publish-npm.mjs";

describe("resolveWorkspaceRanges", () => {
  const versions = new Map([["@malloy-publisher/sdk", "0.18.9"]]);

  it("pins a workspace dependency to the version this checkout declares", () => {
    const text =
      '{\n  "dependencies": {\n    "@malloy-publisher/sdk": "workspace:*",\n    "react": "^19"\n  }\n}\n';
    expect(resolveWorkspaceRanges(text, versions)).toBe(
      '{\n  "dependencies": {\n    "@malloy-publisher/sdk": "^0.18.9",\n    "react": "^19"\n  }\n}\n',
    );
  });

  it("refuses a workspace no package declares", () => {
    expect(() =>
      resolveWorkspaceRanges(
        '{"@malloy-publisher/gone": "workspace:*"}',
        versions,
      ),
    ).toThrow(/no workspace declares/);
  });
});

describe("publishTag", () => {
  it("sets the tag for a newer version, or when the tag names nothing yet", () => {
    expect(publishTag("canary", "0.19.1-canary.2.b", "0.19.1-canary.1.a")).toBe(
      "canary",
    );
    expect(publishTag("canary", "0.19.1-canary.1.a", null)).toBe("canary");
    expect(publishTag("latest", "0.19.1", null)).toBe("latest");
  });

  it("leaves the tag alone for a version no newer than what it names", () => {
    expect(publishTag("canary", "0.19.1-canary.1.a", "0.19.1-canary.2.b")).toBe(
      "build",
    );
    expect(publishTag("canary", "0.19.1-canary.1.a", "0.19.1-canary.1.a")).toBe(
      "build",
    );
  });
});
