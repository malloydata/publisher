// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import type { S3 } from "@aws-sdk/client-s3";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   BadRequestError,
   internalErrorToHttpError,
   PackageNotFoundError,
} from "../../errors";
import { PackageSources } from "./index";
import { S3PackageSource } from "./s3_source";
import { FOLDER_DOWNLOAD_CONCURRENCY } from "./types";

/**
 * An S3 download streams each object's body to disk. An error mid-transfer
 * must reject the fetch, as any other download failure does, and never
 * escape as an unhandled rejection (which crashes the process under Node's
 * default).
 */

const encoder = new TextEncoder();

/** A body that yields `text`, then errors when `fail` is set. */
function body(text: string, fail: boolean) {
   return {
      transformToWebStream: () => {
         let sent = false;
         return new ReadableStream<Uint8Array>({
            pull(controller) {
               if (!sent) {
                  sent = true;
                  controller.enqueue(encoder.encode(text));
                  return;
               }
               if (fail) {
                  controller.error(new Error("connection reset mid-stream"));
               } else {
                  controller.close();
               }
            },
         });
      },
   };
}

function client(fail: boolean): () => S3 {
   return () =>
      ({
         listObjectsV2: async () => ({
            Contents: [{ Key: "pkg/model.malloy" }],
         }),
         send: async () => ({
            Body: body("source: x is duckdb.sql('select 1')\n", fail),
         }),
      }) as unknown as S3;
}

let root: string;
const unhandled: unknown[] = [];
const onUnhandled = (reason: unknown) => {
   unhandled.push(reason);
};

beforeEach(() => {
   root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "s3-src-")));
   unhandled.length = 0;
   process.on("unhandledRejection", onUnhandled);
});

afterEach(() => {
   process.off("unhandledRejection", onUnhandled);
   fs.rmSync(root, { recursive: true, force: true });
});

/** Let any stray rejection reach the process before asserting there was none. */
const settle = () => new Promise((resolve) => setTimeout(resolve, 50));

describe("S3PackageSource", () => {
   it("writes every object under the prefix", async () => {
      const target = path.join(root, "pkg");
      await new S3PackageSource(client(false)).fetch(
         "s3://bucket/pkg",
         target,
         {
            environmentName: "env",
         } as never,
      );
      expect(
         fs.readFileSync(path.join(target, "model.malloy"), "utf-8"),
      ).toContain("source: x");
   });

   it("writes a body of many chunks whole, in order", async () => {
      // 64 chunks of 64 KiB, each filled with its own index.
      const chunks = Array.from({ length: 64 }, (_, i) =>
         new Uint8Array(64 * 1024).fill(i),
      );
      const s3 = () =>
         ({
            listObjectsV2: async () => ({
               Contents: [{ Key: "pkg/data.bin" }],
            }),
            send: async () => ({
               Body: {
                  transformToWebStream: () => {
                     let next = 0;
                     return new ReadableStream<Uint8Array>({
                        pull(controller) {
                           if (next < chunks.length) {
                              controller.enqueue(chunks[next++]);
                           } else {
                              controller.close();
                           }
                        },
                     });
                  },
               },
            }),
         }) as unknown as S3;
      const target = path.join(root, "pkg");
      await new S3PackageSource(s3).fetch("s3://bucket/pkg", target, {
         environmentName: "env",
      } as never);
      expect(
         new Uint8Array(fs.readFileSync(path.join(target, "data.bin"))),
      ).toEqual(new Uint8Array(Buffer.concat(chunks)));
   });

   it("rejects a directory download whose body errors mid-stream", async () => {
      const target = path.join(root, "pkg");
      await expect(
         new S3PackageSource(client(true)).fetch("s3://bucket/pkg", target, {
            environmentName: "env",
         } as never),
      ).rejects.toThrow("connection reset mid-stream");
      await settle();
      expect(unhandled).toEqual([]);
   });

   it("answers a prefix that holds nothing as the package not found, 404 PACKAGE_NOT_FOUND, on a publish", async () => {
      const empty = (() => ({
         listObjectsV2: async () => ({ Contents: [] }),
      })) as unknown as () => S3;
      const sources = new PackageSources(
         { s3Client: empty() },
         (location) => location,
      );
      const error = await sources
         .fetchForPublish("env", "pkg", "s3://bucket/pkg", path.join(root, "p"))
         .then(
            () => undefined,
            (e: Error) => e,
         );
      expect(error).toBeInstanceOf(PackageNotFoundError);
      const answer = internalErrorToHttpError(error!, { log: false });
      expect(answer.status).toBe(404);
      expect(answer.json).toMatchObject({ reason: "PACKAGE_NOT_FOUND" });
      expect(error!.message).toContain("s3://bucket/pkg");
   });

   it("rejects a zip download whose body errors mid-stream", async () => {
      const target = path.join(root, "pkg");
      await expect(
         new S3PackageSource(client(true)).fetch(
            "s3://bucket/pkg.zip",
            target,
            { environmentName: "env" } as never,
         ),
      ).rejects.toThrow("connection reset mid-stream");
      await settle();
      expect(unhandled).toEqual([]);
   });
});

describe("S3PackageSource cancellation", () => {
   it("aborts each request with the load's signal", async () => {
      const options: unknown[] = [];
      const s3 = () =>
         ({
            listObjectsV2: async (_input: unknown, opts: unknown) => {
               options.push(opts);
               return { Contents: [{ Key: "pkg/model.malloy" }] };
            },
            send: async (_command: unknown, opts: unknown) => {
               options.push(opts);
               return {
                  Body: body("source: x is duckdb.sql('select 1')\n", false),
               };
            },
         }) as unknown as S3;
      const controller = new AbortController();
      await new S3PackageSource(s3).fetch(
         "s3://bucket/pkg",
         path.join(root, "pkg"),
         {
            environmentName: "env",
            packageName: "pkg",
            signal: controller.signal,
         },
      );
      // The listing takes the load's signal; each object's request takes its
      // group's, which aborts with the load's.
      const [listing, object] = options as { abortSignal: AbortSignal }[];
      expect(listing.abortSignal).toBe(controller.signal);
      expect(object.abortSignal.aborted).toBe(false);
   });

   it("aborts every sibling request at the first object's failure, and answers it at once", async () => {
      const failure = new Error("object read failed");
      const siblings: AbortSignal[] = [];
      // The bad object fails only once the slow one's request is in flight,
      // however long its directory write took.
      let slowStarted!: () => void;
      const slowInFlight = new Promise<void>((r) => (slowStarted = r));
      const s3 = () =>
         ({
            listObjectsV2: async () => ({
               Contents: [
                  { Key: "pkg/slow.malloy" },
                  { Key: "pkg/bad.malloy" },
               ],
            }),
            send: async (
               command: { input: { Key: string } },
               opts: { abortSignal: AbortSignal },
            ) => {
               if (command.input.Key === "pkg/bad.malloy") {
                  await slowInFlight;
                  throw failure;
               }
               // A transfer that ends only when its request is aborted.
               siblings.push(opts.abortSignal);
               slowStarted();
               return new Promise(() => {});
            },
         }) as unknown as S3;
      // No load signal: a configured mount's fetch carries none.
      const fetching = new S3PackageSource(s3).fetch(
         "s3://bucket/pkg",
         path.join(root, "pkg"),
         { environmentName: "env", packageName: "pkg" },
      );
      const outcome = await Promise.race([
         fetching.then(
            () => "resolved",
            (error: unknown) => error,
         ),
         new Promise((r) => setTimeout(() => r("still waiting"), 1_000)),
      ]);
      expect(outcome).toBe(failure);
      expect(siblings.map((signal) => signal.aborted)).toEqual([true]);
   });

   it("stops waiting on a request that ignores the abort (credentials still resolving)", async () => {
      const s3 = () =>
         ({
            // Never settles, whatever the signal says.
            listObjectsV2: () => new Promise(() => {}),
         }) as unknown as S3;
      const controller = new AbortController();
      const why = new Error("cancelled");
      const fetching = new S3PackageSource(s3).fetch(
         "s3://bucket/pkg",
         path.join(root, "pkg"),
         {
            environmentName: "env",
            packageName: "pkg",
            signal: controller.signal,
         },
      );
      setTimeout(() => controller.abort(why), 20);
      await expect(fetching).rejects.toBe(why);
   });

   it("does not start a fetch for a load already cancelled", async () => {
      const controller = new AbortController();
      const why = new Error("cancelled");
      controller.abort(why);
      let calls = 0;
      const counted = () => {
         calls += 1;
         return client(false)();
      };
      await expect(
         new S3PackageSource(counted).fetch(
            "s3://bucket/pkg",
            path.join(root, "pkg"),
            {
               environmentName: "env",
               packageName: "pkg",
               signal: controller.signal,
            },
         ),
      ).rejects.toBe(why);
      // No client made, no listing sent.
      expect(calls).toBe(0);
   });

   it("sends no object request once the load is cancelled during its directory work", async () => {
      const controller = new AbortController();
      const why = new Error("client disconnected");
      let sent = 0;
      const s3 = () =>
         ({
            listObjectsV2: async () => ({
               Contents: [{ Key: "pkg/model.malloy" }],
            }),
            send: async () => {
               sent += 1;
               return {
                  Body: body("source: x is duckdb.sql('select 1')\n", false),
               };
            },
         }) as unknown as S3;
      // The cancel lands while the object's directory is made.
      const realMkdir = fs.promises.mkdir;
      const mkdir = spyOn(fs.promises, "mkdir").mockImplementation((async (
         target: fs.PathLike,
         options?: fs.MakeDirectoryOptions,
      ) => {
         const made = await realMkdir(target, options);
         controller.abort(why);
         return made;
      }) as typeof fs.promises.mkdir);
      try {
         await expect(
            new S3PackageSource(s3).fetch(
               "s3://bucket/pkg",
               path.join(root, "pkg"),
               {
                  environmentName: "env",
                  packageName: "pkg",
                  signal: controller.signal,
               },
            ),
         ).rejects.toBe(why);
      } finally {
         mkdir.mockRestore();
      }
      expect(sent).toBe(0);
   });

   it("answers a cancel only once every file's directory work has settled", async () => {
      const controller = new AbortController();
      const s3 = () =>
         ({
            listObjectsV2: async () => ({
               Contents: [
                  { Key: "pkg/a.malloy" },
                  { Key: "pkg/slow/b.malloy" },
               ],
            }),
            send: async () => {
               // The load is cancelled as the first object's request goes out.
               controller.abort(new Error("client disconnected"));
               throw controller.signal.reason;
            },
         }) as unknown as S3;
      // The second object's directory is slow to make.
      const realMkdir = fs.promises.mkdir;
      let slowMade = false;
      const mkdir = spyOn(fs.promises, "mkdir").mockImplementation((async (
         target: fs.PathLike,
         options?: fs.MakeDirectoryOptions,
      ) => {
         if (String(target).endsWith(`${path.sep}slow`)) {
            await new Promise((r) => setTimeout(r, 200));
            const made = await realMkdir(target, options);
            slowMade = true;
            return made;
         }
         return realMkdir(target, options);
      }) as typeof fs.promises.mkdir);
      try {
         await expect(
            new S3PackageSource(s3).fetch(
               "s3://bucket/pkg",
               path.join(root, "pkg"),
               {
                  environmentName: "env",
                  packageName: "pkg",
                  signal: controller.signal,
               },
            ),
         ).rejects.toThrow("client disconnected");
         // The caller removes the staging tree now: nothing still writes it.
         expect(slowMade).toBe(true);
      } finally {
         mkdir.mockRestore();
      }
   });
});

describe("S3PackageSource folder downloads (#2643)", () => {
   it("transfers no more than a bounded number of objects at once, and writes them all", async () => {
      const keys = Array.from({ length: 40 }, (_, i) => `pkg/m${i}.malloy`);
      let active = 0;
      let peak = 0;
      const s3 = () =>
         ({
            listObjectsV2: async () => ({
               Contents: keys.map((Key) => ({ Key })),
            }),
            send: async (command: { input: { Key: string } }) => {
               active += 1;
               peak = Math.max(peak, active);
               const key = command.input.Key;
               return {
                  Body: {
                     transformToWebStream: () =>
                        new ReadableStream<Uint8Array>({
                           async pull(controller) {
                              // Held open a while, as a real transfer is.
                              await new Promise((r) => setTimeout(r, 5));
                              controller.enqueue(encoder.encode(key));
                              controller.close();
                              active -= 1;
                           },
                        }),
                  },
               };
            },
         }) as unknown as S3;
      const target = path.join(root, "pkg");
      await new S3PackageSource(s3).fetch("s3://bucket/pkg", target, {
         environmentName: "env",
         packageName: "pkg",
      });
      expect(peak).toBeGreaterThan(1);
      expect(peak).toBeLessThanOrEqual(FOLDER_DOWNLOAD_CONCURRENCY);
      expect(fs.readdirSync(target).length).toBe(keys.length);
   });

   it("starts no further object after the first failure", async () => {
      const keys = Array.from({ length: 40 }, (_, i) => `pkg/m${i}.malloy`);
      let sent = 0;
      const s3 = () =>
         ({
            listObjectsV2: async () => ({
               Contents: keys.map((Key) => ({ Key })),
            }),
            send: async () => {
               sent += 1;
               throw new Error("object read failed");
            },
         }) as unknown as S3;
      await expect(
         new S3PackageSource(s3).fetch(
            "s3://bucket/pkg",
            path.join(root, "pkg"),
            { environmentName: "env", packageName: "pkg" },
         ),
      ).rejects.toThrow("object read failed");
      expect(sent).toBeGreaterThan(0);
      expect(sent).toBeLessThanOrEqual(FOLDER_DOWNLOAD_CONCURRENCY);
   });
});

describe("S3PackageSource folder listing (#2644)", () => {
   it("follows the listing past its first page of 1,000 keys", async () => {
      const pages = [
         Array.from({ length: 1000 }, (_, i) => `pkg/a/m${i}.malloy`),
         Array.from({ length: 3 }, (_, i) => `pkg/b/m${i}.malloy`),
      ];
      const inputs: Record<string, unknown>[] = [];
      const s3 = () =>
         ({
            listObjectsV2: async (input: Record<string, unknown>) => {
               inputs.push(input);
               const page = input.ContinuationToken === "page-2" ? 1 : 0;
               return {
                  Contents: pages[page].map((Key) => ({ Key })),
                  IsTruncated: page === 0,
                  NextContinuationToken: page === 0 ? "page-2" : undefined,
               };
            },
            send: async () => ({ Body: body("x", false) }),
         }) as unknown as S3;
      const target = path.join(root, "pkg");
      await new S3PackageSource(s3).fetch("s3://bucket/pkg", target, {
         environmentName: "env",
         packageName: "pkg",
      });
      expect(inputs).toEqual([
         { Bucket: "bucket", Prefix: "pkg/" },
         { Bucket: "bucket", Prefix: "pkg/", ContinuationToken: "page-2" },
      ]);
      expect(fs.readdirSync(path.join(target, "a")).length).toBe(1000);
      expect(fs.readdirSync(path.join(target, "b")).length).toBe(3);
   });
});

/** Whether the volume holding `dir` stores `A` and `a` as one file. */
function caseInsensitiveVolume(dir: string): boolean {
   const probe = path.join(dir, "case-probe");
   fs.writeFileSync(probe, "");
   try {
      return fs.existsSync(path.join(dir, "CASE-PROBE"));
   } finally {
      fs.rmSync(probe, { force: true });
   }
}

describe("S3PackageSource local names (#2643)", () => {
   it("refuses, before any download, two objects written to one local file", async () => {
      let sent = 0;
      const s3 = () =>
         ({
            listObjectsV2: async () => ({
               Contents: [{ Key: "pkg/a.malloy" }, { Key: "pkg//a.malloy" }],
            }),
            send: async () => {
               sent += 1;
               return { Body: body("x", false) };
            },
         }) as unknown as S3;
      const attempt = new S3PackageSource(s3).fetch(
         "s3://bucket/pkg",
         path.join(root, "pkg"),
         { environmentName: "env", packageName: "pkg" },
      );
      await expect(attempt).rejects.toBeInstanceOf(BadRequestError);
      await expect(attempt).rejects.toThrow(
         /"pkg\/a\.malloy" and "pkg\/\/a\.malloy" would be written to one local file/,
      );
      expect(sent).toBe(0);
   });

   it("refuses names that differ only in case on a case-insensitive volume, and keeps both on a case-sensitive one", async () => {
      const s3 = () =>
         ({
            listObjectsV2: async () => ({
               Contents: [
                  { Key: "pkg/Model.malloy" },
                  { Key: "pkg/model.malloy" },
               ],
            }),
            send: async (command: { input: { Key: string } }) => ({
               Body: body(command.input.Key, false),
            }),
         }) as unknown as S3;
      const target = path.join(root, "pkg");
      const attempt = new S3PackageSource(s3).fetch("s3://bucket/pkg", target, {
         environmentName: "env",
         packageName: "pkg",
      });
      if (caseInsensitiveVolume(root)) {
         await expect(attempt).rejects.toBeInstanceOf(BadRequestError);
      } else {
         await attempt;
         expect(fs.readdirSync(target).sort()).toEqual([
            "Model.malloy",
            "model.malloy",
         ]);
      }
   });
});

describe("S3PackageSource folder matching (#2644)", () => {
   it("lists the folder by whole path segments, never a sibling that shares its characters", async () => {
      const prefixes: unknown[] = [];
      const s3 = () =>
         ({
            // A listing that answers more than the prefix asked for, as a
            // raw-prefix match of `sales` would.
            listObjectsV2: async (input: { Prefix: string }) => {
               prefixes.push(input.Prefix);
               return {
                  Contents: [
                     { Key: "sales/model.malloy" },
                     { Key: "sales-old/stale.malloy" },
                  ],
               };
            },
            send: async (command: { input: { Key: string } }) => ({
               Body: body(command.input.Key, false),
            }),
         }) as unknown as S3;
      const target = path.join(root, "pkg");
      await new S3PackageSource(s3).fetch("s3://bucket/sales", target, {
         environmentName: "env",
         packageName: "pkg",
      });
      expect(prefixes).toEqual(["sales/"]);
      expect(fs.readdirSync(target)).toEqual(["model.malloy"]);
   });
});
