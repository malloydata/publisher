// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { resolveWorkspaceRanges } from "./publish-npm.mjs";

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
