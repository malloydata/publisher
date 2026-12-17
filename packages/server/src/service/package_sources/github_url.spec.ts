// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { assertNoGitHubQuery, isGitHubURL } from "./git_source";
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
      "https://www.github.com/o/r",
      "https://WWW.GitHub.com.:443/o/r",
   ])("%s is a GitHub location that parses and clones", (location) => {
      expect(isGitHubURL(location)).toBe(true);
      expect(parseGitHubUrl(location)).toMatchObject({
         owner: "o",
         repoName: "r",
      });
      expect(gitHubTreeRef(`${location}/tree/main`)).toBe("main");
   });

   it.each(["git@GitHub.com:o/r", "git@GITHUB.COM:o/r.git"])(
      "%s, an ssh form in any case, is a GitHub location that parses",
      (location) => {
         expect(isGitHubURL(location)).toBe(true);
         expect(parseGitHubUrl(location)).toMatchObject({
            owner: "o",
            repoName: "r",
         });
         expect(() => assertNoGitHubQuery(`${location}?x=1`)).toThrow(
            "A GitHub package location takes no query",
         );
      },
   );

   it.each([
      "https://notgithub.com/o/r",
      "https://notgithub.com:443/o/r",
      "https://github.com.evil.test/o/r",
      "https://evil.test/github.com/o/r",
      "https://github.com:8443/o/r",
      "https://www.www.github.com/o/r",
      "https://ww.github.com/o/r",
      "git@gitlab.com:o/r",
      "git@www.github.com:o/r",
      "ssh://git@github.com:o/r",
      "github.com/o/r",
   ])(
      "%s is no GitHub location, so nothing is cloned from github.com for it",
      (location) => {
         expect(isGitHubURL(location)).toBe(false);
         expect(parseGitHubUrl(location)).toBeNull();
         expect(() => assertNoGitHubQuery(`${location}?x=1`)).not.toThrow();
      },
   );

   it("is not GitHub's at another port, which a .zip there downloads as an archive", () => {
      expect(isGitHubURL("https://github.com:8443/o/r.zip")).toBe(false);
   });
});
