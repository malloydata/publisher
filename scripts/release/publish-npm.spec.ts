// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { resolveWorkspaceRanges } from "./pack-npm.mjs";
import { distTag, inPublishOrder, publishTag } from "./publish-npm.mjs";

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

describe("distTag", () => {
  const failing = (stderr: string) => () => {
    throw Object.assign(new Error("npm failed"), { stderr });
  };

  it("reads the version a tag names, or null for a tag or package that does not exist", () => {
    const run = () => '{"latest":"0.19.4","canary":"0.19.5-canary.1.ga"}';
    expect(distTag("@malloy-publisher/server", "canary", run)).toBe(
      "0.19.5-canary.1.ga",
    );
    expect(distTag("@malloy-publisher/server", "next", run)).toBeNull();
    expect(
      distTag(
        "@malloy-publisher/new",
        "canary",
        failing("npm error code E404"),
      ),
    ).toBeNull();
  });

  it("fails on any other error, which must not read as no tag", () => {
    expect(() =>
      distTag("@malloy-publisher/server", "canary", failing("ETIMEDOUT")),
    ).toThrow(/could not read/);
  });
});

describe("inPublishOrder", () => {
  it("publishes a package after what it depends on, and the scaffolder last", () => {
    // The order the tarballs' file names glob in.
    const globbed = [
      "@malloy-publisher/app",
      "@malloy-publisher/cli",
      "@malloy-publisher/create-malloy-package",
      "@malloy-publisher/sdk",
      "@malloy-publisher/server",
      "@malloy-publisher/skills",
    ].map((name) => ({ name, tarball: `${name}.tgz` }));
    expect(inPublishOrder(globbed).map((t) => t.name)).toEqual([
      "@malloy-publisher/sdk",
      "@malloy-publisher/server",
      "@malloy-publisher/cli",
      "@malloy-publisher/app",
      "@malloy-publisher/skills",
      "@malloy-publisher/create-malloy-package",
    ]);
  });
});
