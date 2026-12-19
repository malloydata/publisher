// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package, manifest or version location can carry a credential in its
 * userinfo, query or fragment, whatever its scheme. Every error and answer
 * that names one names it as redactLocation shows it.
 */

import { describe, expect, it } from "bun:test";
import type { components } from "../api";
import { ManifestBindFailedError } from "../errors";
import { admitPatch } from "./package/package_patch";

type ApiPackage = components["schemas"]["Package"];

const SECRET = "s3cr3t-key";
const LOCATIONS = [
   `gs://u:${SECRET}@bucket/pkg?key=${SECRET}#${SECRET}`,
   `s3://bucket/pkg.zip?X-Amz-Credential=${SECRET}`,
];

describe("a location named in an error or an answer", () => {
   it("is named without its credential by a refused manifest bind", () => {
      for (const location of LOCATIONS) {
         const error = new ManifestBindFailedError(
            location,
            new Error("fetch failed"),
            false,
         );
         expect(error.message).toContain("bucket/pkg");
         expect(error.message).not.toContain(SECRET);
      }
   });

   it("is named without its credential by a PATCH refused for a package installed from it", () => {
      for (const location of LOCATIONS) {
         const target = { name: "pkg", location } as ApiPackage;
         let message = "";
         try {
            admitPatch("pkg", { ...target, description: "changed" }, target);
         } catch (error) {
            message = (error as Error).message;
         }
         expect(message).toContain("bucket/pkg");
         expect(message).not.toContain(SECRET);
      }
   });
});
