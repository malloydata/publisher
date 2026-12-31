// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   ModelCompilationError,
   PackageAdmissionRefusedError,
   PackageLoadTimeoutError,
   VersionFilesMissingError,
   VersionLoadRefusedError,
} from "../../errors";
import { isVersionFault } from "./load_fault";

describe("isVersionFault", () => {
   it("is false for a failure that may pass on its own", () => {
      for (const error of [
         new PackageAdmissionRefusedError("under memory pressure"),
         new Error("Package-load worker timed out after 240000ms (package=p)"),
         Object.assign(new Error("connect ECONNREFUSED"), {
            code: "ECONNREFUSED",
         }),
         new VersionFilesMissingError("could not be fetched again", true),
         new PackageLoadTimeoutError(
            "p",
            "compiling",
            "packageLoad.timeoutMs",
            60_000,
         ),
      ]) {
         expect({ error: error.message, fault: isVersionFault(error) }).toEqual(
            { error: error.message, fault: false },
         );
      }
   });

   it("is true for a failure in the version", () => {
      expect(isVersionFault(new Error("model.malloy does not compile"))).toBe(
         true,
      );
      expect(
         isVersionFault(new VersionFilesMissingError("no longer holds it")),
      ).toBe(true);
      // The version's own text may say "timed out": a refusal of it, or
      // its compile error, is still the version's.
      expect(
         isVersionFault(
            new VersionLoadRefusedError([
               {
                  code: "load-curation-refused",
                  message:
                     "The version's curation file timed out.malloy did not compile, so the version is refused.",
                  why: "line 1: unexpected token",
               } as never,
            ]),
         ),
      ).toBe(true);
      expect(
         isVersionFault(
            new ModelCompilationError({
               message: "line 3: 'timed out' is not defined",
            }),
         ),
      ).toBe(true);
   });
});
