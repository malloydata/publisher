// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { createHash } from "crypto";
import * as fs from "fs/promises";
import os from "os";
import path from "path";
import { pathToFileURL } from "url";
import { logger } from "../../../logger";
import { ManifestEntry } from "../domain/types";
import {
   fetchManifestEntries,
   isManifestNotFound,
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

   it("carries the host-supplied freshness fields verbatim (database)", async () => {
      const dataAsOf = "2026-07-07T00:00:00.000Z";
      const file = await writeManifest({
         entries: {
            gated: {
               sourceEntityId: "gated",
               physicalTableName: "schema.gated_mz",
               dataAsOf,
               freshnessWindowSeconds: 3600,
               freshnessFallback: "stale_ok",
            },
            ungated: {
               sourceEntityId: "ungated",
               physicalTableName: "schema.ungated_mz",
            },
         },
      });

      const { tableNameManifest } = await fetchManifestEntries(file);

      // Filter-free: freshness fields are retained for the serve-path gate; a
      // window-less entry is left un-gated.
      expect(tableNameManifest).toEqual({
         gated: {
            tableName: "schema.gated_mz",
            dataAsOf,
            freshnessWindowSeconds: 3600,
            freshnessFallback: "stale_ok",
         },
         ungated: { tableName: "schema.ungated_mz" },
      });
   });

   it("refuses a manifest whose entry carries the retired freshnessFallback fail, rather than read it as another fallback", async () => {
      const file = await writeManifest({
         entries: {
            ok: {
               sourceEntityId: "ok",
               physicalTableName: "schema.ok_mz",
               freshnessFallback: "live",
            },
            retired: {
               sourceEntityId: "retired",
               physicalTableName: "schema.retired_mz",
               dataAsOf: "2026-07-07T00:00:00.000Z",
               freshnessWindowSeconds: 3600,
               freshnessFallback: "fail",
            },
         },
      });
      const refused = await fetchManifestEntries(file).then(
         () => undefined,
         (error: unknown) => error,
      );
      expect(refused).toBeInstanceOf(ManifestUnusableError);
      expect((refused as ManifestUnusableError).problem).toBe("invalid");
      expect((refused as Error).message).toContain(
         '(retired) whose freshnessFallback is "fail", which is not one of "live", "refuse" ("fail" is no longer supported)',
      );
   });

   it("refuses a manifest whose entry carries a freshnessWindowSeconds that is not a positive whole number", async () => {
      for (const window of [0, -60, 1.5, "3600"]) {
         const file = await writeManifest({
            entries: {
               odd: {
                  sourceEntityId: "odd",
                  physicalTableName: "schema.odd_mz",
                  freshnessWindowSeconds: window,
               },
            },
         });
         const refused = await fetchManifestEntries(file).then(
            () => undefined,
            (error: unknown) => error,
         );
         expect(refused).toBeInstanceOf(ManifestUnusableError);
         expect((refused as ManifestUnusableError).problem).toBe("invalid");
         expect((refused as Error).message).toContain(
            `(odd) whose freshnessWindowSeconds is ${JSON.stringify(window)}, which is not a whole number of seconds greater than zero`,
         );
      }
   });

   it("refuses a null freshnessMaxSeconds rather than read it as zero, and keeps an omitted one valid", async () => {
      const entry = (extra: Record<string, unknown>) => ({
         entries: {
            odd: {
               sourceEntityId: "odd",
               physicalTableName: "schema.odd_mz",
               freshnessWindowSeconds: 3600,
               ...extra,
            },
         },
      });
      const refused = await fetchManifestEntries(
         await writeManifest(entry({ freshnessMaxSeconds: null })),
      ).then(
         () => undefined,
         (error: unknown) => error,
      );
      expect(refused).toBeInstanceOf(ManifestUnusableError);
      expect((refused as Error).message).toContain(
         "(odd) whose freshnessMaxSeconds is null, which is not a whole number of seconds greater than zero",
      );
      await fetchManifestEntries(await writeManifest(entry({})));
   });

   it("refuses a manifest whose entry carries any other freshnessFallback outside live and refuse", async () => {
      const file = await writeManifest({
         entries: {
            odd: {
               sourceEntityId: "odd",
               physicalTableName: "schema.odd_mz",
               freshnessFallback: "bogus",
            },
         },
      });
      const refused = await fetchManifestEntries(file).then(
         () => undefined,
         (error: unknown) => error,
      );
      expect(refused).toBeInstanceOf(ManifestUnusableError);
      expect((refused as ManifestUnusableError).problem).toBe("invalid");
      expect((refused as Error).message).toContain(
         '(odd) whose freshnessFallback is "bogus", which is not one of "live", "refuse"',
      );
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
      });

      const file2 = await writeManifest({});
      expect(await fetchManifestEntries(file2)).toMatchObject({
         tableNameManifest: {},
         extractEntries: {},
      });
   });

   it("throws on malformed JSON", async () => {
      const file = path.join(dir, "bad.json");
      await fs.writeFile(file, "{ not json", "utf8");
      await expect(fetchManifestEntries(file)).rejects.toThrow(
         /Failed to parse build manifest/,
      );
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
   it("keeps a legacy failed entry out of both the serve manifest and the storage set", () => {
      // A manifest written by 0.0.245-0.0.246 records a failed source among its
      // entries, with the required `physicalTableName` naming a table the build
      // never created. Those manifests are at rest in the store and in bound
      // manifest files, so this read boundary sees them after an upgrade.
      //
      // The name is the danger: auto-run names are stable, so it resolves to the
      // PRIOR generation's real table and a binding would serve it as fresh --
      // worse than a miss, because nothing reports it. Delete this test with the
      // field it tolerates.
      const split = splitManifestEntries(
         {
            ok: {
               sourceEntityId: "ok",
               sourceName: "healthy",
               physicalTableName: "healthy_v1",
               connectionName: "wh",
            },
            legacyFailed: {
               sourceEntityId: "legacyFailed",
               sourceName: "broken",
               physicalTableName: "broken_v1_prior_generation",
               connectionName: "wh",
               error: "Permission denied while writing to dataset analytics",
            } as unknown as ManifestEntry,
         },
         "test",
      );

      expect(Object.keys(split.tableNameManifest)).toEqual(["ok"]);
      expect(
         split.extractEntries.legacyFailed,
         "a legacy failed entry must not reach a serve binding either",
      ).toBeUndefined();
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
   });

   it("logs a skipped entry, unless the split is quiet", () => {
      const entries = {
         legacyFailed: {
            sourceEntityId: "legacyFailed",
            physicalTableName: "broken_v1",
            error: "failed",
         } as unknown as ManifestEntry,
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
            "Manifest entry records a failed source; skipping",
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
