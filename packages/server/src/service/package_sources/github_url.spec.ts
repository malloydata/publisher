// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { isGitHubURL } from "./git_source";
import { gitHubTreeRef, parseGitHubUrl } from "./github_url";

describe("gitHubTreeRef", () => {
   it("reads the branch or tag a tree location names", () => {
      expect(
         gitHubTreeRef(
            "https://github.com/malloydata/publisher/tree/v0.18.9/examples/storefront",
         ),
      ).toBe("v0.18.9");
      expect(gitHubTreeRef("https://github.com/owner/repo/tree/main")).toBe(
         "main",
      );
   });

   it("is undefined for a location that names no ref", () => {
      expect(gitHubTreeRef("https://github.com/owner/repo")).toBeUndefined();
      expect(gitHubTreeRef("git@github.com:owner/repo.git")).toBeUndefined();
      expect(
         gitHubTreeRef("https://github.com/owner/repo/blob/main/x"),
      ).toBeUndefined();
   });
});

describe("a GitHub location's host is read in any case", () => {
   it("parses and names the ref of https://GitHub.com/... as it does github.com", () => {
      expect(parseGitHubUrl("https://GitHub.com/o/r/tree/main/pkg")).toEqual(
         parseGitHubUrl("https://github.com/o/r/tree/main/pkg"),
      );
      expect(gitHubTreeRef("https://GITHUB.com/o/r/tree/main")).toBe("main");
   });
});

describe("one rule for a GitHub location's host", () => {
   it.each([
      "https://github.com:443/o/r",
      "https://GitHub.com/o/r",
      "https://github.com./o/r",
      "https://GITHUB.COM.:443/o/r",
   ])("%s is a GitHub location that parses and clones", (location) => {
      expect(isGitHubURL(location)).toBe(true);
      expect(parseGitHubUrl(location)).toMatchObject({
         owner: "o",
         repoName: "r",
      });
      expect(gitHubTreeRef(`${location}/tree/main`)).toBe("main");
   });

   it("is not GitHub's at another port, which a .zip there downloads as an archive", () => {
      expect(isGitHubURL("https://github.com:8443/o/r.zip")).toBe(false);
   });
});
