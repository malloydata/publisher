// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   codeViewHref,
   codeViewRead,
   isCodeSearch,
   reportPageHref,
   withCodeView,
   withoutCodeView,
} from "./codeView";

describe("codeViewRead", () => {
   it("waits for the version listing, the watch status and /status", () => {
      expect(
         codeViewRead({
            listed: false,
            writable: false,
            watched: true,
            accepted: true,
         }),
      ).toEqual({ ready: false, includeHiddenFilesAndSources: false });
      expect(
         codeViewRead({
            listed: true,
            writable: true,
            watched: undefined,
            accepted: true,
         }),
      ).toEqual({ ready: false, includeHiddenFilesAndSources: false });
   });

   it("reads hidden text only for an unversioned package in the watched environment", () => {
      expect(
         codeViewRead({
            listed: true,
            writable: true,
            watched: true,
            accepted: true,
         }),
      ).toEqual({ ready: true, includeHiddenFilesAndSources: true });
   });

   it("does not read hidden text for an unversioned package that is not watched", () => {
      // A package installed from a location by an earlier release has no
      // versions, but the server refuses to write it.
      expect(
         codeViewRead({
            listed: true,
            writable: true,
            watched: false,
            accepted: true,
         }),
      ).toEqual({ ready: true, includeHiddenFilesAndSources: false });
   });

   it("waits for /status, and never asks a server that refuses hidden text", () => {
      expect(
         codeViewRead({
            listed: true,
            writable: true,
            watched: true,
            accepted: undefined,
         }),
      ).toEqual({ ready: false, includeHiddenFilesAndSources: false });
      // rest.includeHiddenFilesAndSources off: the server would answer 400.
      expect(
         codeViewRead({
            listed: true,
            writable: true,
            watched: true,
            accepted: false,
         }),
      ).toEqual({ ready: true, includeHiddenFilesAndSources: false });
   });

   it("does not read hidden text for a published version or a failed listing", () => {
      expect(
         codeViewRead({
            listed: true,
            writable: false,
            watched: true,
            accepted: true,
         }),
      ).toEqual({ ready: true, includeHiddenFilesAndSources: false });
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

describe("reportPageHref", () => {
   it("is the report's route, its file path without .malloy, on the version on screen", () => {
      expect(reportPageHref("e", "p", undefined, "sales/q3.malloy")).toBe(
         "/e/p/sales/q3",
      );
      expect(reportPageHref("e", "p", "1.0.0", "my report.malloy")).toBe(
         "/e/p/1.0.0/my%20report",
      );
   });
});
