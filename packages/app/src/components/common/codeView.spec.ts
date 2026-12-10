// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   codeViewHref,
   codeViewRead,
   isCodeSearch,
   withCodeView,
   withoutCodeView,
} from "./codeView";

describe("codeViewRead", () => {
   it("waits for the version listing", () => {
      expect(codeViewRead({ listed: false, writable: false })).toEqual({
         ready: false,
         includeHiddenFilesAndSources: false,
      });
   });

   it("reads hidden text only for a package whose files may be written", () => {
      expect(codeViewRead({ listed: true, writable: true })).toEqual({
         ready: true,
         includeHiddenFilesAndSources: true,
      });
      // A published version, or a listing that failed.
      expect(codeViewRead({ listed: true, writable: false })).toEqual({
         ready: true,
         includeHiddenFilesAndSources: false,
      });
   });
});

describe("the Code view's search string", () => {
   it("adds and removes view=code, keeping the source and givens", () => {
      expect(withCodeView("?source=sites&REGION=CA")).toBe(
         "?source=sites&REGION=CA&view=code",
      );
      expect(isCodeSearch("?source=sites&view=code")).toBe(true);
      expect(isCodeSearch("?view=model")).toBe(false);
      expect(withoutCodeView("?source=sites&view=code")).toBe("?source=sites");
      expect(withoutCodeView("?view=code")).toBe("");
   });
});

describe("codeViewHref", () => {
   it("opens another file's Code view on the version on screen", () => {
      expect(codeViewHref("e", "p", undefined, "shared/base.malloy")).toBe(
         "/e/p/shared/base.malloy?view=code",
      );
      expect(codeViewHref("e", "p", "1.0.0", "my file.malloy")).toBe(
         "/e/p/1.0.0/my%20file.malloy?view=code",
      );
   });
});
