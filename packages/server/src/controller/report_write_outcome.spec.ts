// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A report write that ran out of time is counted `rolled_back` only when it
 * wrote and was undone; one that ran out before anything was written (a
 * cold package's first load) rolled nothing back.
 */
import { describe, expect, it } from "bun:test";
import { PackageLoadTimeoutError } from "../errors";
import { reportWriteOutcomeOf } from "./report.controller";

const timeout = (rolledBack?: string) =>
   new PackageLoadTimeoutError(
      "pkg",
      "compiling",
      "packageLoad.timeoutMs",
      240_000,
      undefined,
      rolledBack,
   );

describe("a report write that ran out of time", () => {
   it("is rolled_back when its write was undone", () => {
      expect(
         reportWriteOutcomeOf(
            timeout("the write was rolled back: the previous report serves"),
         ),
      ).toEqual({ outcome: "rolled_back", reason: "reload_failed" });
   });

   it("is not rolled_back when it ran out before writing", () => {
      expect(reportWriteOutcomeOf(timeout()).outcome).not.toBe("rolled_back");
   });
});
