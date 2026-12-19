// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { BlobClient, RestError } from "@azure/storage-blob";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { createHash } from "crypto";
import * as fs from "fs/promises";
import os from "os";
import path from "path";
import { pathToFileURL } from "url";
import { ManifestBindFailedError } from "../../../errors";
import { logger } from "../../../logger";
import { ManifestEntry } from "../domain/types";
import {
   fetchManifestEntries,
   isManifestNotFound,
   isTransientManifestFetchError,
   LocationNotAFileError,
   ManifestFetchTimeoutError,
   ManifestUnusableError,
   readLocationBounded,
   splitManifestEntries,
} from "./manifest_loader";

describe("fetchManifestEntries", () => {
   let dir: string;

   beforeEach(async () => {
      dir = await fs.mkdtemp(path.join(os.tmpdir(), "manifest-loader-"));
   });

   afterEach(async () => {
      await fs.rm(dir, { recursive: true, force: true }).catch(() => {});
   });

   async function writeManifest(contents: unknown): Promise<string> {
      const file = path.join(dir, "manifest.json");
      await fs.writeFile(file, JSON.stringify(contents), "utf8");
      return file;
   }

   it("maps physicalTableName to the Malloy runtime tableName (database entries)", async () => {
      const file = await writeManifest({
         builtAt: new Date().toISOString(),
         strict: false,
         entries: {
            b1: { sourceEntityId: "b1", physicalTableName: "schema.orders_mz" },
            b2: {
               sourceEntityId: "b2",
               physicalTableName: "schema.daily_mz",
               connectionName: "bq",
            },
         },
      });

      const { tableNameManifest, extractEntries } =
         await fetchManifestEntries(file);

      expect(tableNameManifest).toEqual({
         b1: { tableName: "schema.orders_mz" },
         // connectionName is carried through so the bind step can quote the
         // table path for that connection's dialect (Package.quoteBoundTableNames).
         b2: { tableName: "schema.daily_mz", connectionName: "bq" },
      });
      expect(extractEntries).toEqual({});
   });

   it("routes storage= entries (with storageDestinationName) to extractEntries, not the tableName manifest", async () => {
      const schema = [
         { name: "d", type: "DATE" },
         { name: "n", type: "BIGINT" },
      ];
      const file = await writeManifest({
         entries: {
            // database: in-warehouse substitution
            wh: {
               sourceEntityId: "wh",
               physicalTableName: "orders_v1",
               connectionName: "bq",
            },
            // storage tier: cross-connection serve binding (full entry retained)
            lake: {
               sourceEntityId: "lake",
               sourceName: "daily_orders",
               physicalTableName: "daily_orders",
               connectionName: "bq",
               storageDestinationName: "lake",
               schema,
            },
         },
      });

      const { tableNameManifest, extractEntries } =
         await fetchManifestEntries(file);

      // The storage entry must NOT enter the same-connection tableName manifest.
      expect(tableNameManifest).toEqual({
         wh: { tableName: "orders_v1", connectionName: "bq" },
      });
      // …and is preserved as a full entry (schema + sourceName + destination).
      expect(extractEntries).toEqual({
         lake: {
            sourceEntityId: "lake",
            sourceName: "daily_orders",
            physicalTableName: "daily_orders",
            connectionName: "bq",
            storageDestinationName: "lake",
            schema,
         },
      });
   });

   it("binds an entry's dataAsOf and ignores any window, fallback or max a host still sends, valid or not", async () => {
      // The declaration alone decides a table's freshness: a host that sends
      // these fields (as before 0.25.0) is neither obeyed nor refused.
      const dataAsOf = "2026-07-07T00:00:00.000Z";
      for (const sent of [
         { freshnessWindowSeconds: 3600, freshnessFallback: "refuse" },
         { freshnessWindowSeconds: 3600, freshnessFallback: "stale_ok" },
         { freshnessFallback: "fail" },
         { freshnessFallback: "bogus" },
         { freshnessWindowSeconds: 0 },
         { freshnessWindowSeconds: -60 },
         { freshnessWindowSeconds: "3600" },
         { freshnessMaxSeconds: 60 },
         { freshnessMaxSeconds: null },
      ]) {
         const file = await writeManifest({
            entries: {
               gated: {
                  sourceEntityId: "gated",
                  physicalTableName: "schema.gated_mz",
                  dataAsOf,
                  ...sent,
               },
               ungated: {
                  sourceEntityId: "ungated",
                  physicalTableName: "schema.ungated_mz",
                  ...sent,
               },
            },
         });

         const { tableNameManifest } = await fetchManifestEntries(file);

         expect(tableNameManifest).toEqual({
            gated: { tableName: "schema.gated_mz", dataAsOf },
            ungated: { tableName: "schema.ungated_mz" },
         });
      }
   });

   it("reads via a file:// URI", async () => {
      const file = await writeManifest({
         entries: { b1: { sourceEntityId: "b1", physicalTableName: "t1" } },
      });

      const { tableNameManifest } = await fetchManifestEntries(
         pathToFileURL(file).href,
      );

      expect(tableNameManifest).toEqual({ b1: { tableName: "t1" } });
   });

   it("skips entries without a physicalTableName", async () => {
      const file = await writeManifest({
         entries: {
            good: { sourceEntityId: "good", physicalTableName: "t1" },
            bad: { sourceEntityId: "bad" },
         },
      });

      const { tableNameManifest } = await fetchManifestEntries(file);

      expect(tableNameManifest).toEqual({ good: { tableName: "t1" } });
   });

   it("refuses an entry whose table name is present and no string as an invalid manifest, never a TypeError", async () => {
      for (const physicalTableName of [5, true, {}, ["t"]]) {
         const file = await writeManifest({
            entries: { bad: { sourceEntityId: "bad", physicalTableName } },
         });
         const error = await fetchManifestEntries(file).catch(
            (e: unknown) => e,
         );
         expect(error, JSON.stringify(physicalTableName)).toBeInstanceOf(
            ManifestUnusableError,
         );
         expect((error as ManifestUnusableError).problem).toBe("invalid");
         // A fixed detail: the entry's key is the body's text, never quoted back.
         expect((error as Error).message).toContain("physicalTableName");
         expect((error as Error).message).not.toContain("bad");
      }
   });

   describe("digest: the sha256 of the bytes as stored", () => {
      const sha256 = (bytes: Uint8Array) =>
         createHash("sha256").update(bytes).digest("hex");
      const json = (builtAt: string) =>
         JSON.stringify({ builtAt, entries: {} });

      it("hashes the file's bytes, non-ASCII included", async () => {
         const file = path.join(dir, "manifest.json");
         const bytes = Buffer.from(json("2026-01-01T00:00:00Z — é ✓"), "utf8");
         await fs.writeFile(file, bytes);
         expect((await fetchManifestEntries(file)).digest).toBe(sha256(bytes));
      });

      it("refuses bytes that are not UTF-8, which a decode would change, rather than bind a digest no host can match", async () => {
         const file = path.join(dir, "manifest.json");
         // An invalid byte (0xFF) inside a JSON string: a lenient decode
         // turns it into U+FFFD, so re-encoding the text gives other bytes.
         const bytes = Buffer.concat([
            Buffer.from('{"builtAt":"a', "utf8"),
            Buffer.from([0xff]),
            Buffer.from('b","entries":{}}', "utf8"),
         ]);
         await fs.writeFile(file, bytes);
         const refused = await fetchManifestEntries(file).then(
            () => undefined,
            (err: unknown) => err,
         );
         expect(refused).toBeInstanceOf(ManifestUnusableError);
         expect((refused as ManifestUnusableError).problem).toBe("invalid");
      });

      it("reads a manifest that starts with a byte-order mark, its digest covering the mark", async () => {
         const file = path.join(dir, "manifest.json");
         const bytes = Buffer.concat([
            Buffer.from([0xef, 0xbb, 0xbf]),
            Buffer.from(json("2026-01-01T00:00:00Z"), "utf8"),
         ]);
         await fs.writeFile(file, bytes);
         const fetched = await fetchManifestEntries(file);
         expect(fetched.tableNameManifest).toEqual({});
         expect(fetched.digest).toBe(sha256(bytes));
      });
   });

   it("returns empty maps when there are no entries", async () => {
      const file = await writeManifest({ entries: {} });
      expect(await fetchManifestEntries(file)).toEqual({
         tableNameManifest: {},
         extractEntries: {},
         digest: createHash("sha256")
            .update(await fs.readFile(file, "utf8"))
            .digest("hex"),
         bytes: (await fs.stat(file)).size,
      });

      const file2 = await writeManifest({});
      expect(await fetchManifestEntries(file2)).toMatchObject({
         tableNameManifest: {},
         extractEntries: {},
      });
   });

   it("throws on malformed JSON, naming no text of the file", async () => {
      const file = path.join(dir, "bad.json");
      await fs.writeFile(file, '{ "internal-host-secret": nope', "utf8");
      const error = (await fetchManifestEntries(file).catch(
         (e: unknown) => e,
      )) as ManifestUnusableError;
      expect(error).toBeInstanceOf(ManifestUnusableError);
      expect(error.problem).toBe("invalid");
      expect(error.message).toMatch(/is not a JSON manifest/);
      // The parser's text quotes the body; it stays in the cause, for the log.
      expect(error.message).not.toContain("internal-host-secret");
      expect(error.message).not.toMatch(/Unexpected|JSON\.parse|position/);
      expect((error.cause as Error).message).toMatch(/JSON|Unexpected/);
   });

   it("throws when the file does not exist", async () => {
      const missing = await fetchManifestEntries(
         path.join(dir, "missing.json"),
      ).catch((error: unknown) => error);
      expect(missing).toBeInstanceOf(ManifestUnusableError);
      expect((missing as ManifestUnusableError).problem).toBe("not_found");
   });

   it("reads malformed JSON, a non-object, a non-object entries or a directory as invalid", async () => {
      const bad = path.join(dir, "bad.json");
      await fs.writeFile(bad, "{ not json", "utf8");
      const refusals: unknown[] = [
         await fetchManifestEntries(bad).catch((error: unknown) => error),
         await fetchManifestEntries(dir).catch((error: unknown) => error),
      ];
      for (const contents of [
         [],
         "a string",
         null,
         { entries: "x" },
         { entries: [] },
      ]) {
         const file = await writeManifest(contents);
         refusals.push(
            await fetchManifestEntries(file).catch((error: unknown) => error),
         );
      }
      for (const refused of refusals) {
         expect(refused).toBeInstanceOf(ManifestUnusableError);
         expect((refused as ManifestUnusableError).problem).toBe("invalid");
      }
   });

   it("reads an object store's 404 as not found, and a refusal as neither", () => {
      // Classified on the error's shape, as each client throws it.
      expect(isManifestNotFound({ code: 404 })).toBe(true);
      expect(isManifestNotFound({ name: "NoSuchKey" })).toBe(true);
      expect(isManifestNotFound({ name: "NoSuchBucket" })).toBe(true);
      expect(isManifestNotFound({ $metadata: { httpStatusCode: 404 } })).toBe(
         true,
      );
      expect(
         isManifestNotFound(new RestError("missing", { statusCode: 404 })),
      ).toBe(true);
      expect(
         isManifestNotFound(new RestError("denied", { statusCode: 403 })),
      ).toBe(false);
      expect(isManifestNotFound({ code: 403 })).toBe(false);
      expect(isManifestNotFound({ name: "AccessDenied" })).toBe(false);
      expect(isManifestNotFound({ code: "EACCES" })).toBe(false);
      expect(isManifestNotFound(new Error("Timed out after 1ms"))).toBe(false);
   });

   it("rejects a malformed gs:// URI without a key", async () => {
      await expect(fetchManifestEntries("gs://bucket-only")).rejects.toThrow(
         /Malformed manifest URI/,
      );
   });
});

describe("splitManifestEntries", () => {
   it("binds a stored entry with the generation that last wrote its table, and one written before generations without", () => {
      const split = splitManifestEntries(
         {
            current: {
               sourceEntityId: "current",
               physicalTableName: "orders_current",
               connectionName: "wh",
               builtAddress: "current",
               generation: 4,
            },
            older: {
               sourceEntityId: "older",
               physicalTableName: "orders_older",
               connectionName: "wh",
            },
         },
         "test",
      );
      expect(split.tableNameManifest.current?.generation).toBe(4);
      expect("generation" in split.tableNameManifest.older!).toBe(false);
   });

   it("skips an entry with no table name rather than serving it", () => {
      // The split reads `physicalTableName` to decide an entry is servable, so a
      // malformed entry that carries no name must be dropped rather than bound to
      // an empty one.
      const split = splitManifestEntries(
         {
            ok: {
               sourceEntityId: "ok",
               sourceName: "healthy",
               physicalTableName: "healthy_v1",
               connectionName: "wh",
            },
            nameless: {
               sourceEntityId: "nameless",
               sourceName: "malformed",
            } as unknown as ManifestEntry,
         },
         "test",
      );

      expect(Object.keys(split.tableNameManifest)).toEqual(["ok"]);
      expect(
         split.extractEntries.nameless,
         "an entry with no table name must not reach a serve binding either",
      ).toBeUndefined();
      // Counted as left out, as an unusable name is, so a re-read that drops it is not taken for the whole manifest.
      expect(split.skippedEntries).toEqual(["nameless"]);
   });

   it("logs a skipped entry, unless the split is quiet", () => {
      const entries = {
         nameless: { sourceEntityId: "nameless" } as unknown as ManifestEntry,
      };
      const warn = spyOn(logger, "warn");
      try {
         const quiet = splitManifestEntries(entries, "test", {
            quiet: true,
         });
         expect(warn.mock.calls.length).toBe(0);
         const loud = splitManifestEntries(entries, "test");
         expect(warn.mock.calls.map((c) => String(c[0]))).toEqual([
            "Manifest entry has no physicalTableName; skipping",
         ]);
         expect(quiet).toEqual(loud);
      } finally {
         warn.mockRestore();
      }
   });
});

describe("splitManifestEntries: table names it cannot read safely", () => {
   const entry = (physicalTableName: string, storage?: string) =>
      ({
         sourceEntityId: "x",
         sourceName: "s",
         physicalTableName,
         connectionName: "duckdb",
         ...(storage ? { storageDestinationName: storage } : {}),
      }) as never;

   it("refuses a backslash, quotes that do not parse, or an empty part, on either tier", () => {
      const split = splitManifestEntries(
         {
            a: entry("t\\'; DROP TABLE x --"),
            b: entry('"s.t'),
            c: entry('s"x.t'),
            d: entry("sch\\.t", "lake"),
            e: entry("a..b"),
            f: entry(".t"),
            g: entry("s.", "lake"),
         },
         "test",
      );
      expect(split.tableNameManifest).toEqual({});
      expect(split.extractEntries).toEqual({});
   });

   it("keeps every name a writer sends", () => {
      const split = splitManifestEntries(
         {
            a: entry("analytics.orders__g001__0a1b2c3d"),
            b: entry("s.t"),
            c: entry("proj-1.ds.t"),
            d: entry("it's.t"),
            // An author's own manifestLocation manifest, or a legacy one.
            e: entry('"My Schema"."T x"'),
            f: entry("`proj.ds.t`"),
         },
         "test",
      );
      expect(Object.keys(split.tableNameManifest).sort()).toEqual([
         "a",
         "b",
         "c",
         "d",
         "e",
         "f",
      ]);
   });
});

describe("splitManifestEntries: an incremental entry's ledger", () => {
   it("keeps every bound entry's ledger, not only an extension's", () => {
      // A carried incremental parent that is no extension itself: an
      // extension over it records which build of its table it read from
      // this ledger (incremental_upstream.ts), so dropping it costs a reseed.
      const ledger = {
         connectionName: "wh",
         physicalTableName: "ev_t",
         coveredThrough: "2024-06-01 00:00:00",
         coveredThroughType: "timestamp",
         watermark: "ts",
         strategy: "merge",
         sourceEntityId: "ev",
         advancedBy: "run-1",
         seededBy: "run-1",
         advances: [],
      };
      const split = splitManifestEntries(
         {
            ev: {
               sourceEntityId: "ev",
               physicalTableName: "ev_t",
               connectionName: "wh",
               builtAt: "2024-06-01T00:00:10.000Z",
               ledger,
            } as unknown as ManifestEntry,
         },
         "test",
      );
      expect(split.tableNameManifest.ev?.ledger).toEqual(ledger as never);
   });
});

describe("splitManifestEntries: an incremental entry's repeated merge key", () => {
   it("binds mergeKeyNotUnique, which every replica warns of, and binds none for an entry without it", () => {
      const split = splitManifestEntries(
         {
            ev: {
               sourceEntityId: "ev",
               physicalTableName: "ev_t",
               connectionName: "wh",
               mergeKeyNotUnique: { mergeKeys: ["id"] },
            } as unknown as ManifestEntry,
            older: {
               sourceEntityId: "older",
               physicalTableName: "older_t",
               connectionName: "wh",
            } as unknown as ManifestEntry,
         },
         "test",
      );
      expect(split.tableNameManifest.ev?.mergeKeyNotUnique).toEqual({
         mergeKeys: ["id"],
      });
      expect("mergeKeyNotUnique" in split.tableNameManifest.older!).toBe(false);
   });
});

describe("readLocationBounded on a local location", () => {
   let dir: string;
   beforeEach(async () => {
      dir = await fs.mkdtemp(path.join(os.tmpdir(), "bounded-read-"));
   });
   afterEach(async () => {
      await fs.rm(dir, { recursive: true, force: true });
   });

   // Windows has no mkfifo.
   it.skipIf(process.platform === "win32")(
      "refuses a FIFO with no writer at once, rather than waiting on its open",
      async () => {
         const { execFileSync } = await import("child_process");
         const fifo = path.join(dir, "contract.json");
         execFileSync("mkfifo", [fifo]);
         const started = Date.now();
         await expect(
            readLocationBounded(fifo, { maxBytes: 1024, timeoutMs: 5_000 }),
         ).rejects.toThrow(/not a regular file/);
         expect(Date.now() - started).toBeLessThan(2_000);
      },
   );

   // Windows has no UNIX socket file a path open reaches.
   it.skipIf(process.platform === "win32")(
      "refuses a UNIX socket, whose open itself fails, as not a regular file",
      async () => {
         const net = await import("net");
         const socket = path.join(dir, "s.sock");
         const server = net.createServer();
         await new Promise<void>((resolve) => server.listen(socket, resolve));
         try {
            await expect(
               readLocationBounded(socket, {
                  maxBytes: 1024,
                  timeoutMs: 5_000,
               }),
            ).rejects.toBeInstanceOf(LocationNotAFileError);
         } finally {
            await new Promise<void>((resolve) => server.close(() => resolve()));
         }
      },
   );

   // A caller resolves every symlink before it checks the path it reads, so
   // a link at the path now was put there after that check.
   it.skipIf(process.platform === "win32")(
      "refuses a symlink at the path, never reading the file it points to",
      async () => {
         const target = path.join(dir, "elsewhere.json");
         await fs.writeFile(target, "{}");
         const link = path.join(dir, "linked.json");
         await fs.symlink(target, link);
         await expect(
            readLocationBounded(link, { maxBytes: 1024, timeoutMs: 5_000 }),
         ).rejects.toBeInstanceOf(LocationNotAFileError);
      },
   );

   it("refuses a directory, and reads a regular file", async () => {
      await expect(
         readLocationBounded(dir, { maxBytes: 1024, timeoutMs: 5_000 }),
      ).rejects.toThrow(/not a regular file/);
      const file = path.join(dir, "c.json");
      await fs.writeFile(file, "{}");
      expect(
         Buffer.from(
            await readLocationBounded(file, {
               maxBytes: 1024,
               timeoutMs: 5_000,
            }),
         ).toString(),
      ).toBe("{}");
   });
});

describe("readLocationBounded on a gs:// location", () => {
   it("aborts the download when the read times out, not only its stream", async () => {
      const { GoogleAuth } = await import("google-auth-library");
      const { PassThrough } = await import("stream");
      let seen: AbortSignal | undefined;
      // A download that never ends on its own: only its signal stops it.
      const request = spyOn(GoogleAuth.prototype, "request").mockImplementation(
         (async (opts: { signal?: AbortSignal }) => {
            seen = opts.signal;
            const body = new PassThrough();
            body.write("{");
            return { data: body, status: 200 };
         }) as never,
      );
      try {
         const started = Date.now();
         await expect(
            readLocationBounded("gs://bucket/contract.json", {
               maxBytes: 1024,
               timeoutMs: 100,
            }),
         ).rejects.toThrow(/Timed out/);
         expect(Date.now() - started).toBeLessThan(2_000);
         expect(seen?.aborted).toBe(true);
      } finally {
         request.mockRestore();
      }
   });

   it("reads a missing object as not found, code 404", async () => {
      const { GoogleAuth } = await import("google-auth-library");
      const request = spyOn(GoogleAuth.prototype, "request").mockImplementation(
         (async () => {
            throw Object.assign(new Error("No such object"), {
               response: { status: 404 },
            });
         }) as never,
      );
      try {
         const error = await readLocationBounded("gs://bucket/missing.json", {
            maxBytes: 1024,
            timeoutMs: 5_000,
         }).catch((e: unknown) => e);
         expect((error as { code?: unknown }).code).toBe(404);
      } finally {
         request.mockRestore();
      }
   });
});

describe("a location named in a read's or a bind's error", () => {
   const SECRETS = ["SECRET1", "SECRET2", "SECRET3"];
   const LOCATION = "gs://u:SECRET1@bucket/c.json?key=SECRET2#SECRET3";

   it("is named without its userinfo, query or fragment when the read times out", async () => {
      const { GoogleAuth } = await import("google-auth-library");
      const { PassThrough } = await import("stream");
      const request = spyOn(GoogleAuth.prototype, "request").mockImplementation(
         (async () => ({ data: new PassThrough(), status: 200 })) as never,
      );
      try {
         const error = (await readLocationBounded(LOCATION, {
            maxBytes: 1024,
            timeoutMs: 1,
         }).catch((e: unknown) => e)) as Error;
         expect(error.message).toContain("Timed out");
         expect(error.message).toContain("gs://bucket/c.json");
         for (const secret of SECRETS) {
            expect(error.message).not.toContain(secret);
         }
      } finally {
         request.mockRestore();
      }
   });

   it("is named without its credential by a malformed manifest location, the cause a bind refusal quotes", async () => {
      for (const location of [
         "gs://u:SECRET1@bucket/",
         "s3://u:SECRET1@bucket?key=SECRET2",
      ]) {
         const error = (await fetchManifestEntries(location).catch(
            (e: unknown) => e,
         )) as Error;
         const quoted = new ManifestBindFailedError(location, error, false);
         expect(error.message).toContain("Malformed manifest URI");
         for (const secret of SECRETS) {
            expect(`${error.message} ${quoted.message}`).not.toContain(secret);
         }
      }
   });
});

describe("an Azure Blob Storage manifest", () => {
   it("aborts the download when the read times out, not only its stream", async () => {
      const { PassThrough } = await import("stream");
      let seen: AbortSignal | undefined;
      // A download that never ends on its own: only its signal stops it.
      const download = spyOn(
         BlobClient.prototype,
         "download",
      ).mockImplementation((async (
         _o?: number,
         _c?: number,
         opts?: { abortSignal?: AbortSignal },
      ) => {
         seen = opts?.abortSignal;
         const body = new PassThrough();
         body.write("{");
         return { readableStreamBody: body };
      }) as never);
      try {
         const started = Date.now();
         await expect(
            readLocationBounded(
               "https://acct.blob.core.windows.net/packages/contract.json",
               { maxBytes: 1024, timeoutMs: 100 },
            ),
         ).rejects.toThrow(/Timed out/);
         expect(Date.now() - started).toBeLessThan(2_000);
         expect(seen?.aborted).toBe(true);
      } finally {
         download.mockRestore();
      }
   });

   it("reads a manifest, its digest the bytes', and a missing blob as not found", async () => {
      const { PassThrough } = await import("stream");
      const body = JSON.stringify({ entries: {} });
      const names: string[] = [];
      const download = spyOn(
         BlobClient.prototype,
         "download",
      ).mockImplementation(async function (this: {
         name: string;
         containerName: string;
         accountName: string;
      }) {
         names.push(`${this.accountName}/${this.containerName}/${this.name}`);
         if (this.name.includes("missing")) {
            throw new RestError("The specified blob does not exist.", {
               statusCode: 404,
               code: "BlobNotFound",
            });
         }
         const stream = new PassThrough();
         stream.end(body);
         return { readableStreamBody: stream };
      } as never);
      try {
         for (const uri of [
            "https://acct.blob.core.windows.net/packages/pkg/m.json",
         ]) {
            const fetched = await fetchManifestEntries(uri, {
               timeoutMs: 5_000,
            });
            expect(fetched.tableNameManifest).toEqual({});
            expect(fetched.digest).toBe(
               createHash("sha256").update(body).digest("hex"),
            );
         }
         expect(names).toEqual(["acct/packages/pkg/m.json"]);
         const missing = await fetchManifestEntries(
            "https://acct.blob.core.windows.net/packages/missing.json",
            { timeoutMs: 5_000 },
         ).catch((e: unknown) => e);
         expect(missing).toBeInstanceOf(ManifestUnusableError);
         expect((missing as ManifestUnusableError).problem).toBe("not_found");
      } finally {
         download.mockRestore();
      }
   });
});

describe("fetchManifestEntries with a deadline", () => {
   it("gives up a gs:// fetch at its deadline and aborts the download, not only the wait", async () => {
      const { GoogleAuth } = await import("google-auth-library");
      const { PassThrough } = await import("stream");
      let seen: AbortSignal | undefined;
      // A download that never ends on its own: only its signal stops it.
      const request = spyOn(GoogleAuth.prototype, "request").mockImplementation(
         (async (opts: { signal?: AbortSignal }) => {
            seen = opts.signal;
            const body = new PassThrough();
            body.write("{");
            return { data: body, status: 200 };
         }) as never,
      );
      try {
         const started = Date.now();
         const error = await fetchManifestEntries("gs://bucket/manifest.json", {
            timeoutMs: 100,
         }).catch((e: unknown) => e);
         expect(error).toBeInstanceOf(ManifestFetchTimeoutError);
         expect((error as Error).message).toContain("Timed out after 100ms");
         expect(Date.now() - started).toBeLessThan(2_000);
         expect(seen?.aborted).toBe(true);
      } finally {
         request.mockRestore();
      }
   });

   it("reads a gs:// manifest through the same request, and a missing one as not found", async () => {
      const { GoogleAuth } = await import("google-auth-library");
      const { PassThrough } = await import("stream");
      const request = spyOn(GoogleAuth.prototype, "request").mockImplementation(
         (async (opts: { url: string }) => {
            if (opts.url.includes("missing")) {
               throw Object.assign(new Error("No such object"), {
                  response: { status: 404 },
               });
            }
            const body = new PassThrough();
            body.end(JSON.stringify({ entries: {} }));
            return { data: body, status: 200 };
         }) as never,
      );
      try {
         const fetched = await fetchManifestEntries("gs://bucket/m.json", {
            timeoutMs: 5_000,
         });
         expect(fetched.tableNameManifest).toEqual({});
         expect(fetched.digest).toBe(
            createHash("sha256")
               .update(JSON.stringify({ entries: {} }))
               .digest("hex"),
         );
         const missing = await fetchManifestEntries(
            "gs://bucket/missing.json",
            { timeoutMs: 5_000 },
         ).catch((e: unknown) => e);
         expect(missing).toBeInstanceOf(ManifestUnusableError);
         expect((missing as ManifestUnusableError).problem).toBe("not_found");
      } finally {
         request.mockRestore();
      }
   });
});

describe("isTransientManifestFetchError", () => {
   it.each([
      [
         "a fetch past its deadline",
         new ManifestFetchTimeoutError("gs://b/m", 1),
      ],
      [
         "a GCS ApiError 503",
         Object.assign(new Error("Service Unavailable"), { code: 503 }),
      ],
      [
         "a GCS ApiError 429",
         Object.assign(new Error("Too Many Requests"), { code: 429 }),
      ],
      [
         "a gaxios 502",
         Object.assign(new Error("Bad Gateway"), {
            response: { status: 502 },
         }),
      ],
      [
         "an S3 ServiceUnavailable",
         Object.assign(new Error("Service Unavailable"), {
            name: "ServiceUnavailable",
            $metadata: { httpStatusCode: 503 },
         }),
      ],
      [
         "an S3 SlowDown",
         Object.assign(new Error("Slow Down"), { name: "SlowDown" }),
      ],
      [
         "an Azure ServerBusy",
         Object.assign(new Error("Server Busy"), {
            code: "ServerBusy",
            statusCode: 503,
         }),
      ],
      [
         "an Azure request that got no answer",
         Object.assign(new Error("connect ECONNREFUSED"), {
            code: "REQUEST_SEND_ERROR",
         }),
      ],
      [
         "a reset connection",
         Object.assign(new Error("socket hang up"), { code: "ECONNRESET" }),
      ],
      [
         "a DNS failure that passes",
         Object.assign(new Error("getaddrinfo EAI_AGAIN"), {
            code: "EAI_AGAIN",
         }),
      ],
      [
         "a transient error as the cause",
         new Error("wrapped", {
            cause: Object.assign(new Error("x"), { code: 500 }),
         }),
      ],
   ])("reads %s as transient", (_label, error) => {
      expect(isTransientManifestFetchError(error)).toBe(true);
   });

   it.each([
      [
         "nothing at the location",
         new ManifestUnusableError("not_found", "No build manifest at x"),
      ],
      ["not a manifest", new ManifestUnusableError("invalid", "not JSON")],
      ["a refusal (403)", Object.assign(new Error("Forbidden"), { code: 403 })],
      [
         "an S3 AccessDenied",
         Object.assign(new Error("Access Denied"), {
            name: "AccessDenied",
            $metadata: { httpStatusCode: 403 },
         }),
      ],
      [
         "a database error",
         Object.assign(new Error("too many clients"), { code: "53300" }),
      ],
      ["a plain error", new Error("boom")],
      ["not an error", "boom"],
      [
         "a clock skew (S3 RequestTimeTooSkewed), which a retry meets again",
         Object.assign(new Error("skewed"), {
            name: "RequestTimeTooSkewed",
            $metadata: { httpStatusCode: 403 },
         }),
      ],
   ])("does not read %s as transient", (_label, error) => {
      expect(isTransientManifestFetchError(error)).toBe(false);
   });
});
