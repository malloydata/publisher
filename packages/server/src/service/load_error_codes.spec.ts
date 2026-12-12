// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A load failure's code (`[package-load-timeout]`, `[persist-unknown-key]`)
 * reaches `loadErrors[].codes` however the entry's message is composed: a
 * failed reload's message with the upstream withdrawal sentences after it,
 * and a stale entry's parts joined into one.
 */
import { describe, expect, it } from "bun:test";
import { PackageLoadTimeoutError } from "../errors";
import { codesOfLines, joinLoadMessages } from "./annotation_reader";
import { packageLoadProblems } from "./environment_store";

const TIMEOUT = new PackageLoadTimeoutError(
   "pkg",
   "discovering reports",
   "packageLoad.timeoutMs",
   240_000,
).message;
const WITHDRAWN =
   "Its stored tables built from an upstream table that changed answer live until they are rebuilt.";

describe("a load failure's code", () => {
   it("survives sentences joined after its coded line", () => {
      const message = joinLoadMessages([TIMEOUT, WITHDRAWN]);
      expect(codesOfLines(message)).toEqual(["package-load-timeout"]);
      expect(message).toContain(WITHDRAWN);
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
         getExhaustedTransientFailures: () => [],
         getKeptUnreadUpstreams: () => [
            {
               packageName: "pkg",
               sources: ["orders"],
               since: "2026-12-11T00:00:00.000Z",
            },
         ],
      } as unknown as Parameters<typeof packageLoadProblems>[1];
      const [entry] = packageLoadProblems("env", env);
      expect(entry).toMatchObject({
         package: "pkg",
         stale: true,
         codes: ["package-load-timeout"],
      });
      expect(entry.message).toContain("upstream_unread");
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
         getKeptUnreadUpstreams: () => [],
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
