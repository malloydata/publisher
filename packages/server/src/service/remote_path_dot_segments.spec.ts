// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * DuckDB's `allowed_directories` and a secret's SCOPE match a remote path by
 * its text, and the object store resolves `.` and `..` after: `…/dir/../other/`
 * passes a check for `…/dir/` and reads `…/other/`. So a remote path with
 * such a segment, percent-encoded or not, never reaches either: the locked
 * instance's gate refuses the statement, an allow-list entry or a secret
 * scope with one is refused, and an Azure attachment's URL or blob path with
 * one resolves to nothing.
 */
import { describe, expect, it } from "bun:test";
import { azureQualifiedPath } from "./azure_paths";
import { buildCloudStorageSecretSQL } from "./connections/cloud_storage_secret";
import {
   allowForLockdown,
   allowedForLockdown,
   refusedOnLockedInstance,
   remotePathHasDotSegment,
} from "./duckdb/duckdb_lockdown";

const CLIMBING = [
   "az://acct.blob.core.windows.net/c/dir/../other/x.parquet",
   "https://acct.blob.core.windows.net/c/dir/../other/x.parquet?sv=1",
   "s3://bucket/dir/../other/x.parquet",
   "gs://bucket/dir/./x.parquet",
   "s3://bucket/dir/%2e%2e/other/x.parquet",
   "s3://bucket/dir/%2E%2E%2Fother/x.parquet",
   "az://c/dir/..\\other/x.parquet",
   "s3://bucket/dir/..",
];

describe("remotePathHasDotSegment", () => {
   it("finds a '.' or '..' segment in any scheme's path, encoded or not", () => {
      for (const url of CLIMBING) {
         expect(remotePathHasDotSegment(url), url).toBe(true);
      }
   });

   it("leaves dots inside a name, in the host, and in the query alone", () => {
      for (const url of [
         "az://acct.blob.core.windows.net/c/dir/x..y.parquet",
         "s3://bucket/dir/.hidden/x.parquet",
         "https://acct.blob.core.windows.net/c/dir/x.parquet?a=../b",
         "data/../local.parquet",
      ]) {
         expect(remotePathHasDotSegment(url), url).toBe(false);
      }
   });
});

describe("a locked instance's statement gate", () => {
   it("decodes an E-string's escapes as DuckDB does, and each valid percent escape on its own", () => {
      for (const sql of [
         "SELECT * FROM E'az://a.blob.core.windows.net/c/dir/\\x2e\\x2e/o/y'",
         "SELECT * FROM E'az://a.blob.core.windows.net/c/dir/\\056\\056/o/y'",
         "SELECT * FROM e's3://bucket/dir/\\x2E./o/y'",
         "SELECT * FROM 's3://bucket/dir/%zz/%2e%2e/o/y'",
         "SELECT * FROM 's3://bucket/dir/%2e%2e/o/y%'",
      ]) {
         expect(refusedOnLockedInstance(sql), sql).toContain("'..'");
      }
      for (const sql of [
         "SELECT * FROM 's3://bucket/dir/%252e%252e/o/y'",
         "SELECT * FROM 'https://h/a.b/c'",
         "SELECT * FROM 's3://b/x..y/z'",
         "SELECT * FROM E's3://bucket/dir/x\\x2ey/z'",
         "SELECT * FROM 's3://bucket/dir/%zz/x.parquet'",
      ]) {
         expect(refusedOnLockedInstance(sql), sql).toBeUndefined();
      }
      expect(
         azureQualifiedPath(
            "https://acct.blob.core.windows.net/c/%zz/%2e%2e/o/",
         ),
      ).toBeUndefined();
   });

   it("reads a string to its end, past a space, a doubled quote or a quote inside dollar quotes", () => {
      for (const sql of [
         "SELECT * FROM 'az://acct.blob.core.windows.net/c/dir/x /../../o/y'",
         "SELECT * FROM 'az://acct.blob.core.windows.net/c/dir/x''/../../o/y'",
         "SELECT * FROM $$az://acct.blob.core.windows.net/c/dir/x'/../../o/y$$",
         'SELECT * FROM $t$s3://bucket/dir/x"/../o/y$t$',
         "SELECT * FROM 's3://bucket/dir/x?/../o/y'",
      ]) {
         expect(refusedOnLockedInstance(sql), sql).toContain("'..'");
      }
   });

   it("refuses a remote path with a dot segment, in a string or a quoted identifier", () => {
      for (const url of CLIMBING) {
         const literal = url.replace(/'/g, "''");
         for (const sql of [
            `SELECT * FROM '${literal}'`,
            `SELECT * FROM read_parquet('${literal}')`,
            `SELECT * FROM "${url}"`,
         ]) {
            expect(refusedOnLockedInstance(sql), sql).toContain("'..'");
         }
      }
   });

   it("admits the same reads without one", () => {
      expect(
         refusedOnLockedInstance(
            "SELECT * FROM 'az://acct.blob.core.windows.net/c/dir/x.parquet'",
         ),
      ).toBeUndefined();
      expect(
         refusedOnLockedInstance(
            "SELECT * FROM read_parquet('s3://bucket/dir/x.parquet')",
         ),
      ).toBeUndefined();
   });
});

describe("an allow-list entry or a secret scope", () => {
   it("is refused with a dot segment, and recorded without one", () => {
      const connection = {};
      expect(() => allowForLockdown(connection, "s3://bucket/dir/../")).toThrow(
         "'..'",
      );
      expect(() =>
         allowForLockdown(connection, "az://acct.blob.core.windows.net/c/./"),
      ).toThrow("'..'");
      allowForLockdown(connection, "s3://bucket/dir/");
      expect(allowedForLockdown(connection)).toEqual(["s3://bucket/dir/"]);
   });

   it("refuses a secret scoped to a path with one", () => {
      const credentials = {
         type: "s3" as const,
         accessKeyId: "AKIAFAKE",
         secretAccessKey: "fake",
      };
      expect(() =>
         buildCloudStorageSecretSQL("s", {
            ...credentials,
            scope: ["s3://bucket/dir/../"],
         }),
      ).toThrow("'..'");
      expect(
         buildCloudStorageSecretSQL("s", {
            ...credentials,
            scope: ["s3://bucket/dir/"],
         }),
      ).toContain("SCOPE ['s3://bucket/dir/']");
   });
});

describe("an Azure attachment's path", () => {
   it("resolves to nothing with a dot segment", () => {
      expect(
         azureQualifiedPath(
            "https://acct.blob.core.windows.net/c/dir/../other/",
         ),
      ).toBeUndefined();
      expect(
         azureQualifiedPath("az://c/dir/%2e%2e/other/x.parquet", "acct"),
      ).toBeUndefined();
   });
});
