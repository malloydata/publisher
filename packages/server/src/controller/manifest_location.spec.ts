// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as path from "path";
import { pathToFileURL } from "url";
import { BadRequestError } from "../errors";
import { MANIFEST_HTTPS_FOR_TESTS } from "../service/materialization/run/manifest_loader";
import {
   isGuardedHttpsManifest,
   readableManifestLocation,
} from "../service/package_sources/https_fetch";
import {
   isManifestLocation,
   versionManifestRequest,
} from "./manifest_location";

// A file URL for an absolute path on the platform the test runs on. On Windows
// file:///srv/... has no drive letter, so it is not absolute there and the
// manifest loader cannot read it.
const fileUrl = (p: string) => pathToFileURL(path.resolve(p)).href;

describe("isManifestLocation", () => {
   it("takes what the manifest loader reads: object storage, a file URL, an absolute path", () => {
      for (const location of [
         "gs://bucket/pkg/manifest.json",
         "s3://bucket/pkg/manifest.json",
         "https://storage.example.com/pkg/manifest.json?sig=abc",
         "https://acct.blob.core.windows.net/packages/pkg/manifest.json",
         "https://acct.blob.core.windows.net:443/packages/pkg/manifest.json",
         "https://acct.blob.core.windows.net./packages/pkg/manifest.json",
         // An Azure SAS link is a signed https URL.
         "https://acct.blob.core.windows.net/packages/pkg/manifest.json?sv=sas&sig=x",
         "https://acct.blob.core.windows.net:443/packages/pkg/manifest.json?sig=x",
         fileUrl("/srv/manifests/pkg.json"),
         "/srv/manifests/pkg.json",
         "/tmp/gcs_mock/bucket/pkg___1.0.0.manifest.json",
      ]) {
         expect([location, isManifestLocation(location)]).toEqual([
            location,
            true,
         ]);
      }
   });

   it("refuses a relative path, another scheme, and a URI with no object", () => {
      // A relative path would resolve against the server's working directory,
      // which the caller cannot know.
      for (const location of [
         "manifest.json",
         "./manifests/pkg.json",
         "../manifests/pkg.json",
         "http://example.com/manifest.json",
         "https://",
         "https:///manifest.json",
         "https://?x=1",
         // An Azure Blob URL with no query is the server's Azure identity's, and must name a blob.
         "https://acct.blob.core.windows.net/packages",
         "https://acct.blob.core.windows.net:443/packages/pkg/",
         "ftp://example.com/manifest.json",
         "gs://",
         "gs://bucket",
         "s3://bucket/",
         // An Azure container or folder, an account it cannot name.
         "https://acct.blob.core.windows.net/packages",
         "https://acct.blob.core.windows.net/packages/pkg/",
         "abfss://packages@ACCT.dfs.core.windows.net/m.json",
         // The ADLS Gen2 form is DuckLake storage's, not a manifest's.
         "abfss://packages@acct.dfs.core.windows.net/pkg/manifest.json",
         // A file URL without `//` resolves to an absolute path, but the
         // manifest loader reads only `file://` and would take this as a
         // relative path, binding nothing.
         "file:/srv/manifests/pkg.json",
         // On Windows a file URL with a host is a UNC share path, which the
         // manifest loader reads.
         ...(process.platform === "win32" ? [] : ["file://host/manifest.json"]),
         "",
      ]) {
         expect([location, isManifestLocation(location)]).toEqual([
            location,
            false,
         ]);
      }
   });
});

describe("versionManifestRequest", () => {
   it("passes a manifest location through, and reads null or empty as serve live", () => {
      expect(versionManifestRequest("/srv/m.json")).toEqual({
         location: "/srv/m.json",
      });
      expect(versionManifestRequest(fileUrl("/srv/m.json"))).toEqual({
         location: fileUrl("/srv/m.json"),
      });
      expect(versionManifestRequest(null)).toEqual({ location: null });
      expect(versionManifestRequest("")).toEqual({ location: null });
      expect(versionManifestRequest(undefined)).toEqual({
         location: undefined,
      });
   });

   it("refuses a relative path or a non-string with a 400 naming what it takes", () => {
      for (const value of ["m.json", 3, ["gs://b/k"]]) {
         let error: unknown;
         try {
            versionManifestRequest(value);
         } catch (err) {
            error = err;
         }
         expect(error).toBeInstanceOf(BadRequestError);
         expect((error as Error).message).toContain("an absolute path");
      }
   });
});

describe("a signed https manifest location", () => {
   const signed =
      "https://u:p@storage.example.com/pkg/manifest.json?sig=s3cr3t#frag";
   const stored = "https://storage.example.com/pkg/manifest.json";

   it("is stored without userinfo, query and fragment, and its read is the only holder of them", async () => {
      const requests: string[] = [];
      const original = MANIFEST_HTTPS_FOR_TESTS.fetch;
      MANIFEST_HTTPS_FOR_TESTS.fetch = async (url) => {
         requests.push(url);
         return Response.json({ entries: {} });
      };
      try {
         const { location, preread } = versionManifestRequest(signed);
         expect(location).toBe(stored);
         expect(preread?.location).toBe(stored);
         expect(JSON.stringify({ location, preread })).not.toContain("s3cr3t");
         await preread!.read!();
         expect(requests).toEqual([signed]);
      } finally {
         MANIFEST_HTTPS_FOR_TESTS.fetch = original;
      }
   });

   it("takes an Azure SAS link as a signed https URL: stored as the bare blob URL, the SAS query held by its read alone", async () => {
      const sas =
         "https://acct.blob.core.windows.net/packages/pkg/manifest.json?sv=2024&sig=s3cr3t";
      const bare =
         "https://acct.blob.core.windows.net/packages/pkg/manifest.json";
      const requests: string[] = [];
      const original = MANIFEST_HTTPS_FOR_TESTS.fetch;
      MANIFEST_HTTPS_FOR_TESTS.fetch = async (url) => {
         requests.push(url);
         return Response.json({ entries: {} });
      };
      try {
         const { location, preread } = versionManifestRequest(sas);
         expect(location).toBe(bare);
         expect(preread?.location).toBe(bare);
         expect(JSON.stringify({ location, preread })).not.toContain("s3cr3t");
         await preread!.read!();
         expect(requests).toEqual([sas]);
         // With no query it is the Azure identity's: nothing to strip, no read held.
         expect(versionManifestRequest(bare)).toEqual({ location: bare });
      } finally {
         MANIFEST_HTTPS_FOR_TESTS.fetch = original;
      }
   });

   it("reads an upper-case scheme as https, stored in lower case", () => {
      const { location, preread } = versionManifestRequest(
         "HTTPS://storage.example.com/pkg/manifest.json?sig=s3cr3t",
      );
      expect(location).toBe(stored);
      expect(preread).toBeDefined();
      expect(
         versionManifestRequest("HTTPS://storage.example.com/pkg/m.json")
            .location,
      ).toBe("https://storage.example.com/pkg/m.json");
   });

   it("has no read when it carries nothing to strip", () => {
      const plain = "https://storage.example.com/pkg/other-manifest.json";
      expect(versionManifestRequest(plain)).toEqual({ location: plain });
   });

   it("has no read when only the spelling normalizes, since no credential was removed", () => {
      for (const [sent, kept] of [
         [
            "https://STORAGE.example.test/manifest.json",
            "https://storage.example.test/manifest.json",
         ],
         [
            "HTTPS://storage.example.test/manifest.json",
            "https://storage.example.test/manifest.json",
         ],
         [
            "https://storage.example.test:443/manifest.json",
            "https://storage.example.test/manifest.json",
         ],
      ]) {
         expect(versionManifestRequest(sent)).toEqual({ location: kept });
      }
   });

   it("is refused when it names no host", () => {
      expect(() => versionManifestRequest("https://")).toThrow(BadRequestError);
   });
});

describe("isGuardedHttpsManifest", () => {
   it("is true for every https URL but a plain Azure Blob URL the server's own identity reads", () => {
      for (const location of [
         "https://h.example.com/m.json",
         "HTTPS://h.example.com/m.json",
         "  https://h.example.com/m.json",
         "https://user:pw@h.example.com/m.json",
         "https://h.example.com/m.json?sig=abc",
         // A SAS link, and every other spelling of the Azure host: what cannot be told apart fails closed.
         "https://acct.blob.core.windows.net/cont/m.json?sig=abc",
         "https://acct.blob.core.windows.net:443/cont/m.json",
         "https://acct.blob.core.windows.net./cont/m.json",
         "https://user@acct.blob.core.windows.net/cont/m.json",
         "https://acct.blob.core.windows.net/cont/m.json#f",
         "https://acct.blob.core.windows.net/cont/folder/",
      ]) {
         expect(isGuardedHttpsManifest(location)).toBe(true);
      }
   });

   it("is false for an Azure Blob URL the server reads as its own identity, and for every other scheme", () => {
      for (const location of [
         "https://acct.blob.core.windows.net/cont/m.json",
         "HTTPS://acct.blob.core.windows.net/cont/dir/m.json",
         "gs://bucket/m.json",
         "s3://bucket/m.json",
         fileUrl("/srv/m.json"),
         "/srv/m.json",
      ]) {
         expect(isGuardedHttpsManifest(location)).toBe(false);
      }
   });
});

describe("readableManifestLocation", () => {
   const guarded = "https://content.example.test/m.json";
   const identity = "https://acct.blob.core.windows.net/cont/m.json";

   it("is null for a package with no versions that names a guarded https manifest, and for no location", () => {
      expect(readableManifestLocation(undefined, guarded)).toBeNull();
      expect(
         readableManifestLocation(
            undefined,
            "https://acct.blob.core.windows.net/cont/m.json?sig=x",
         ),
      ).toBeNull();
      expect(readableManifestLocation(undefined, null)).toBeNull();
      expect(readableManifestLocation("1.0.0", "")).toBeNull();
   });

   it("is the location otherwise: a version's own, an Azure identity URL, and the other schemes", () => {
      expect(readableManifestLocation("1.0.0", guarded)).toBe(guarded);
      expect(readableManifestLocation(undefined, identity)).toBe(identity);
      for (const location of ["gs://b/m.json", "s3://b/m.json", "/m.json"]) {
         expect(readableManifestLocation(undefined, location)).toBe(location);
      }
   });
});
