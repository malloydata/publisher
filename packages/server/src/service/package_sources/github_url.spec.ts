// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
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
