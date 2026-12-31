// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A load failure's code (`[package-load-timeout]`, `[persist-unknown-key]`)
 * reaches `loadErrors[].codes` however the entry's message is composed: a
 * message with sentences joined after it, and a stale entry's parts joined
 * into one.
 */
import { describe, expect, it } from "bun:test";
import { PackageLoadTimeoutError } from "../../errors";
import {
   codesOfLines,
   joinLoadMessages,
} from "../core/annotations/annotation_reader";
import { packageLoadProblems } from "./environment_store";

const TIMEOUT = new PackageLoadTimeoutError(
   "pkg",
   "discovering reports",
   "packageLoad.timeoutMs",
   240_000,
).message;
const AFTER = "Its stored tables keep serving within their bound.";

describe("a load failure's code", () => {
   it("survives sentences joined after its coded line", () => {
      const message = joinLoadMessages([TIMEOUT, AFTER]);
      expect(codesOfLines(message)).toEqual(["package-load-timeout"]);
      expect(message).toContain(AFTER);
   });

   it("leaves messages without a coded line joined with a space, as before", () => {
      expect(joinLoadMessages(["One.", "", "Two."])).toBe("One. Two.");
   });

   it("reaches a stale loadErrors entry joined from several parts", () => {
      const env = {
         getFailedPackages: () => new Map<string, string>(),
         getFailedExtractFindings: () => new Map(),
         getStaleCompileErrors: () =>
            new Map([
               [
                  "pkg",
                  {
                     // The coded line alone: the store's own join must
                     // keep it the last of its line.
                     message: TIMEOUT,
                     failedAt: "2026-12-11T00:00:00.000Z",
                  },
               ],
            ]),
         // A second part, joined after the coded line: a manifest bind the
         // retries gave up on.
         getUnreadTables: () => [],
         getExhaustedTransientFailures: () => [
            {
               work: "bind",
               packageName: "pkg",
               serving: true,
               failure: {
                  attempts: 4,
                  firstFailedAt: 0,
                  lastError: "connection reset",
                  lastErrorObject: new Error("connection reset"),
                  failedAt: "2026-12-11T00:00:00.000Z",
                  exhausted: true,
               },
            },
         ],
      } as unknown as Parameters<typeof packageLoadProblems>[1];
      const [entry] = packageLoadProblems("env", env);
      expect(entry).toMatchObject({
         package: "pkg",
         stale: true,
         codes: ["package-load-timeout"],
      });
      expect(entry.message).toContain("could not be bound");
      // The message keeps the coded line a line of its own, as `codes` is
      // documented to be read from it.
      expect(codesOfLines(entry.message ?? "")).toEqual([
         "package-load-timeout",
      ]);
   });

   it("reaches an entry whose only part is a store rebind that ran out of time, said as a timeout", async () => {
      const timeout = new PackageLoadTimeoutError(
         "pkg",
         "compiling",
         "packageLoad.jobTimeoutMs",
         240_000,
      );
      const env = {
         getFailedPackages: () => new Map<string, string>(),
         getFailedExtractFindings: () => new Map(),
         getStaleCompileErrors: () => new Map(),
         getUnreadTables: () => [],
         getExhaustedTransientFailures: () => [
            {
               work: "rebind",
               packageName: "pkg",
               versionId: "1.0.0",
               serving: true,
               failure: {
                  attempts: 4,
                  firstFailedAt: 0,
                  lastError: timeout.message,
                  lastErrorObject: timeout,
                  failedAt: "2026-12-11T00:00:00.000Z",
                  exhausted: true,
               },
            },
         ],
      } as unknown as Parameters<typeof packageLoadProblems>[1];
      const [entry] = packageLoadProblems("env", env);
      expect(entry.codes).toEqual(["package-load-timeout"]);
      expect(entry.message).toContain("ran out of time");
      // Only the last failure is known: earlier attempts may have failed
      // another way, so the message claims nothing about them.
      expect(entry.message).toContain("the retry window expired");
      expect(entry.message).toContain("its last attempt's recompile");
      expect(entry.message).not.toContain("every attempt");
      expect(entry.message).not.toContain("transient database error");
   });
});
