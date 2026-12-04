// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { createHash } from "crypto";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { testFileURL } from "../../test_helpers/test_file_url";
import {
   duckdbReadFinding,
   duckdbReadIdentity,
   type DuckdbReadRefusal,
   type FileDigestCache,
   globRegExp,
} from "./duckdb_read_identity";

const sha = (s: string) => createHash("sha256").update(s).digest("hex");

describe("duckdbReadIdentity", () => {
   let root: string;
   let outside: string;

   beforeAll(() => {
      const base = fs.mkdtempSync(path.join(os.tmpdir(), "extract-ident-"));
      root = path.join(base, "pkg");
      outside = path.join(base, "elsewhere");
      fs.mkdirSync(path.join(root, "data", "2026"), { recursive: true });
      fs.mkdirSync(outside);
      fs.writeFileSync(path.join(root, "data", "a.parquet"), "aaa");
      fs.writeFileSync(path.join(root, "data", "b.parquet"), "bb");
      fs.writeFileSync(path.join(root, "data", "2026", "c.parquet"), "c");
      fs.writeFileSync(path.join(root, "data", "notes.txt"), "n");
      fs.writeFileSync(path.join(outside, "secret.parquet"), "s");
      fs.symlinkSync(
         path.join(outside, "secret.parquet"),
         path.join(root, "data", "link.parquet"),
      );
   });

   afterAll(() => {
      fs.rmSync(path.dirname(root), { recursive: true, force: true });
   });

   it("names a package file by its relative path, size and SHA-256", async () => {
      expect(await duckdbReadIdentity("data/a.parquet", root)).toEqual({
         kind: "file",
         path: "data/a.parquet",
         files: [{ path: "data/a.parquet", size: 3, sha256: sha("aaa") }],
      });
      // `./` and a redundant segment name the same path.
      expect(
         await duckdbReadIdentity("./data/../data/b.parquet", root),
      ).toEqual({
         kind: "file",
         path: "data/b.parquet",
         files: [{ path: "data/b.parquet", size: 2, sha256: sha("bb") }],
      });
   });

   it("names every file a glob matches, and refuses one that reaches out through a link", async () => {
      expect(await duckdbReadIdentity("data/2026/*.parquet", root)).toEqual({
         kind: "file",
         path: "data/2026/*.parquet",
         files: [{ path: "data/2026/c.parquet", size: 1, sha256: sha("c") }],
      });
      expect(await duckdbReadIdentity("data/**/*.parquet", root)).toEqual({
         refused: "outside_package",
         part: "path inside the package",
      });
      expect(await duckdbReadIdentity("data/[ab].parquet", root)).toMatchObject(
         {
            kind: "file",
            files: [{ path: "data/a.parquet" }, { path: "data/b.parquet" }],
         },
      );
   });

   it("hashes a version's files once, and again when a file changes", async () => {
      const cache: FileDigestCache = new Map();
      await duckdbReadIdentity("data/a.parquet", root, cache);
      expect(cache.size).toBe(1);
      await duckdbReadIdentity("data/a.parquet", root, cache);
      expect(cache.size).toBe(1);
      fs.writeFileSync(path.join(root, "data", "a.parquet"), "changed");
      const after = await duckdbReadIdentity("data/a.parquet", root, cache);
      expect(after).toMatchObject({
         files: [{ size: 7, sha256: sha("changed") }],
      });
      fs.writeFileSync(path.join(root, "data", "a.parquet"), "aaa");
   });

   it("refuses an absolute path, one that leaves the package, a link out, and one that matches nothing", async () => {
      expect(
         await duckdbReadIdentity(path.join(outside, "secret.parquet"), root),
      ).toEqual({ refused: "absolute_path", part: "path inside the package" });
      expect(
         await duckdbReadIdentity("../elsewhere/secret.parquet", root),
      ).toEqual({
         refused: "outside_package",
         part: "path inside the package",
      });
      expect(await duckdbReadIdentity("data/link.parquet", root)).toEqual({
         refused: "outside_package",
         part: "path inside the package",
      });
      expect(await duckdbReadIdentity("data/none.parquet", root)).toEqual({
         refused: "no_file",
         part: "path inside the package",
      });
      expect(
         await duckdbReadIdentity(testFileURL("etc", "passwd"), root),
      ).toEqual({
         refused: "absolute_path",
         part: "path inside the package",
      });
   });

   it("names a URL by the URL alone (refused only through a proxy)", async () => {
      for (const url of [
         "https://example.com/d/rows.parquet",
         "s3://bucket/d/*.parquet",
      ]) {
         expect(await duckdbReadIdentity(url, root)).toEqual({
            kind: "url",
            url,
         });
      }
   });

   it("refuses userinfo on a scheme other than http(s), and a dot segment or escape in an object key", async () => {
      for (const [url, refused] of [
         [
            "abfss://container@account.dfs.core.windows.net/x.parquet",
            "url_userinfo",
         ],
         ["s3://key:secret@bucket/x.parquet", "url_userinfo"],
         ["s3://bucket/a/../x.parquet", "url_unnormalized"],
         ["s3://bucket/./x.parquet", "url_unnormalized"],
         ["gs://bucket/a%2Fb.parquet", "url_unnormalized"],
         ["hf://datasets/x/%2e%2e/y.parquet", "url_unnormalized"],
      ] as const) {
         const r = await duckdbReadIdentity(url, root);
         expect((r as DuckdbReadRefusal).refused, url).toBe(refused);
         expect(
            duckdbReadFinding(url, r as DuckdbReadRefusal, {
               connectionName: "duckdb",
            }).code,
         ).toBe("extract-origin-unsupported");
      }
      expect(
         duckdbReadFinding(
            "abfss://container:key@account.dfs.core.windows.net/x.parquet",
            { refused: "url_userinfo", part: "URL without userinfo" },
            { connectionName: "duckdb" },
         ).message,
      ).toContain("abfss://<userinfo>@account.dfs.core.windows.net/x.parquet");
      expect(await duckdbReadIdentity("s3://bucket/a/x.parquet", root)).toEqual(
         { kind: "url", url: "s3://bucket/a/x.parquet" },
      );
   });

   it("names a URL in its normalized form, and refuses one that does not parse", async () => {
      expect(
         await duckdbReadIdentity("HTTPS://Example.COM/a b.parquet", root),
      ).toEqual({ kind: "url", url: "https://example.com/a%20b.parquet" });
      const refusal = await duckdbReadIdentity("http://[::1/x.parquet", root);
      expect(refusal).toEqual({
         refused: "url_unreadable",
         part: "URL that parses",
      });
      expect(
         duckdbReadFinding(
            "http://[::1/x.parquet",
            refusal as DuckdbReadRefusal,
            {
               connectionName: "duckdb",
            },
         ).code,
      ).toBe("extract-origin-unsupported");
   });

   it("strips a URL's userinfo, and refuses one with a query string without echoing it", async () => {
      expect(
         await duckdbReadIdentity("https://u:pw@example.com/d/x.parquet", root),
      ).toEqual({ kind: "url", url: "https://example.com/d/x.parquet" });
      for (const url of [
         "https://example.com/x.parquet?X-Amz-Signature=s3cr3t",
         "https://u:pw@example.com/x.parquet?version=2",
         "s3://bucket/x.parquet#frag",
      ]) {
         const refusal = await duckdbReadIdentity(url, root);
         expect(refusal, url).toEqual({
            refused: "url_query",
            part: "URL without a query string",
         });
         const f = duckdbReadFinding(url, refusal as DuckdbReadRefusal, {
            connectionName: "duckdb",
            target: { queryName: "q" },
         });
         expect(f.code).toBe("extract-origin-unsupported");
         expect(f.message).not.toMatch(/s3cr3t|version=2|pw|frag/);
      }
   });

   it("reads a quoted, dotted name as the file its parts join to, as DuckDB does", async () => {
      expect(await duckdbReadIdentity('"data/a"."parquet"', root)).toEqual({
         kind: "file",
         path: "data/a.parquet",
         files: [{ path: "data/a.parquet", size: 3, sha256: sha("aaa") }],
      });
      expect(await duckdbReadIdentity('"x"."csv"', root)).toEqual({
         refused: "no_file",
         part: "path inside the package",
      });
   });

   it("requires a table to name its database and schema", async () => {
      expect(await duckdbReadIdentity("db.main.orders", root)).toEqual({
         kind: "table",
         table: "db.main.orders",
      });
      expect(await duckdbReadIdentity("main.orders", root)).toEqual({
         refused: "unqualified_table",
         part: "database",
      });
      expect(await duckdbReadIdentity("orders", root)).toEqual({
         refused: "unqualified_table",
         part: "database and schema",
      });
   });
});

describe("duckdbReadFinding", () => {
   const ctx = { connectionName: "duckdb", target: { queryName: "q" } };

   it("words a file outside the package and an unqualified table as the contract does", () => {
      expect(
         duckdbReadFinding(
            "/data/x.parquet",
            { refused: "absolute_path", part: "path inside the package" },
            ctx,
         ),
      ).toEqual({
         code: "extract-file-outside-package",
         severity: "error",
         location: { queryName: "q" },
         message:
            "q reads the file /data/x.parquet on duckdb, outside the package: an extract reads a file by a path inside the package or by a URL",
         why: "an extract's table name hashes a file by its path in the package and its content, which a file outside the package does not have: the same path can hold other data on another server, or tomorrow",
         fix: [],
      });
      const t = duckdbReadFinding(
         "main.orders",
         { refused: "unqualified_table", part: "database" },
         ctx,
      );
      expect(t.code).toBe("extract-table-unqualified");
      expect(t.message).toBe(
         "q reads main.orders on duckdb without naming its database: an extract's table name hashes the dataset duckdb reaches, never a default schema or search path, so name the table in full, as duckdb.table('<database>.main.orders')",
      );
      expect(t.fix).toEqual([]);
   });
});

describe("globRegExp", () => {
   it("reads DuckDB's glob syntax", () => {
      expect(globRegExp("data/*.csv").test("data/a.csv")).toBe(true);
      expect(globRegExp("data/*.csv").test("data/x/a.csv")).toBe(false);
      expect(globRegExp("data/**/*.csv").test("data/x/y/a.csv")).toBe(true);
      expect(globRegExp("data/**/*.csv").test("data/a.csv")).toBe(true);
      expect(globRegExp("d/{a,b}.csv").test("d/b.csv")).toBe(true);
      expect(globRegExp("d/?.csv").test("d/ab.csv")).toBe(false);
   });
});
