// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import type { Storage } from "@google-cloud/storage";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { PassThrough } from "stream";
import {
   BadRequestError,
   internalErrorToHttpError,
   PayloadTooLargeError,
} from "../../errors";
import { logger } from "../../logger";
import { storedZip } from "../../test_helpers/stored_zip";
import { GcsPackageSource } from "./gcs_source";
import { FOLDER_DOWNLOAD_CONCURRENCY } from "./types";

const FIXTURE_ZIP = path.join(
   __dirname,
   "../../../tests/fixtures/publish-locations/zips/sales-1.0.0.zip",
);

/**
 * `storage` with each listed file read as the client reads one: a stream,
 * which answers what the mock's `download` resolves to, or fails as it
 * rejects. A file's `download` runs when its stream is opened.
 */
function streamed(storage: () => Storage): () => Storage {
   type Mock = { name: string; download: () => Promise<Buffer[]> };
   return () => {
      const bucket = (
         storage() as unknown as {
            bucket: (name: string) => {
               getFiles: (query: unknown) => Promise<[Mock[]]>;
            };
         }
      ).bucket;
      return {
         bucket: (name: string) => ({
            getFiles: async (query: unknown) => {
               const [files] = await bucket(name).getFiles(query);
               return [
                  files.map((file) => ({
                     name: file.name,
                     createReadStream: () => {
                        const stream = new PassThrough();
                        file.download().then(
                           (buffers) => stream.end(Buffer.concat(buffers)),
                           (error: Error) => stream.destroy(error),
                        );
                        return stream;
                     },
                  })),
               ];
            },
         }),
      } as unknown as Storage;
   };
}

describe("GcsPackageSource logging", () => {
   it("logs a location without a query or fragment", async () => {
      const storage = () =>
         ({
            bucket: () => ({
               // Answers under the prefix it is asked for, as GCS does.
               getFiles: async ({ prefix }: { prefix: string }) => [
                  [
                     {
                        name: `${prefix}a.malloy`,
                        download: async () => [Buffer.from("x")],
                     },
                  ],
               ],
            }),
         }) as unknown as Storage;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));
      const info = spyOn(logger, "info").mockImplementation(
         (() => logger) as never,
      );
      try {
         await new GcsPackageSource(streamed(storage)).fetch(
            "gs://bucket/pkg?token=s3cr3t#frag",
            path.join(dir, "pkg"),
            { environmentName: "env", packageName: "pkg" },
         );
         const logged = JSON.stringify(info.mock.calls);
         expect(logged).toContain("gs://bucket/pkg");
         expect(logged).not.toContain("s3cr3t");
      } finally {
         info.mockRestore();
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});

describe("GcsPackageSource cancellation", () => {
   it("stops a .zip's extract when the load is cancelled during it, removing the partial extract", async () => {
      const controller = new AbortController();
      const why = new Error("the load's deadline passed");
      const zip = storedZip(
         [1, 2, 3, 4, 5].map((n) => ({ name: `f${n}`, content: "x" })),
      );
      const storage = () =>
         ({
            bucket: () => ({
               getFiles: async () => [
                  [{ name: "pkg.zip", download: async () => [zip] }],
               ],
            }),
         }) as unknown as Storage;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));
      let created = 0;
      const create = fs.createWriteStream;
      const spy = spyOn(fs, "createWriteStream").mockImplementation(((
         ...args: Parameters<typeof fs.createWriteStream>
      ) => {
         created += 1;
         if (created === 2) controller.abort(why);
         return create(...args);
      }) as never);
      try {
         await expect(
            new GcsPackageSource(streamed(storage)).fetch(
               "gs://bucket/pkg.zip",
               path.join(dir, "pkg"),
               {
                  environmentName: "env",
                  packageName: "pkg",
                  signal: controller.signal,
               },
            ),
         ).rejects.toBe(why);
         expect(created).toBe(2);
         expect(fs.existsSync(path.join(dir, "pkg"))).toBe(false);
      } finally {
         spy.mockRestore();
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("stops waiting on the GCS client, which takes no signal, when the load is cancelled", async () => {
      // A listing that never answers: only the load's signal ends the fetch.
      const storage = () =>
         ({
            bucket: () => ({ getFiles: () => new Promise(() => {}) }),
         }) as unknown as Storage;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));
      const controller = new AbortController();
      const why = new Error("the load's deadline passed");
      try {
         const fetching = new GcsPackageSource(streamed(storage)).fetch(
            "gs://bucket/pkg",
            path.join(dir, "pkg"),
            {
               environmentName: "env",
               packageName: "pkg",
               signal: controller.signal,
            },
         );
         controller.abort(why);
         await expect(fetching).rejects.toBe(why);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("starts no download once the load is cancelled, though files of the prefix are still to come", async () => {
      const controller = new AbortController();
      let downloads = 0;
      const file = (name: string) => ({
         name,
         download: async () => {
            downloads += 1;
            // The load is cancelled while the first download runs.
            controller.abort(new Error("the load's deadline passed"));
            return [Buffer.from("x")];
         },
      });
      const storage = () =>
         ({
            bucket: () => ({
               getFiles: async () => [
                  [
                     file("pkg/a.malloy"),
                     file("pkg/b.malloy"),
                     file("pkg/c.malloy"),
                  ],
               ],
            }),
         }) as unknown as Storage;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));
      try {
         await expect(
            new GcsPackageSource(streamed(storage)).fetch(
               "gs://bucket/pkg",
               path.join(dir, "pkg"),
               {
                  environmentName: "env",
                  packageName: "pkg",
                  signal: controller.signal,
               },
            ),
         ).rejects.toThrow("the load's deadline passed");
         expect(downloads).toBe(1);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("answers a cancel only once every file's directory work has settled", async () => {
      const controller = new AbortController();
      const file = (name: string, aborts: boolean) => ({
         name,
         download: async () => {
            if (aborts) controller.abort(new Error("client disconnected"));
            return [Buffer.from("x")];
         },
      });
      const storage = () =>
         ({
            bucket: () => ({
               getFiles: async () => [
                  [
                     file("pkg/a.malloy", true),
                     file("pkg/slow/b.malloy", false),
                  ],
               ],
            }),
         }) as unknown as Storage;
      // The second file's directory is slow to make.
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
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));
      try {
         await expect(
            new GcsPackageSource(streamed(storage)).fetch(
               "gs://bucket/pkg",
               path.join(dir, "pkg"),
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
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("answers one file's failure without waiting for a sibling still downloading", async () => {
      const failure = new Error("object read failed");
      let slowStarted!: () => void;
      const slowInFlight = new Promise<void>((r) => (slowStarted = r));
      const file = (name: string, download: () => Promise<Buffer[]>) => ({
         name,
         download,
      });
      const storage = () =>
         ({
            bucket: () => ({
               getFiles: async () => [
                  [
                     // A transfer that never ends, on a client with no signal.
                     file("pkg/slow.malloy", () => {
                        slowStarted();
                        return new Promise(() => {});
                     }),
                     // Fails only once the slow transfer is in flight.
                     file("pkg/bad.malloy", async () => {
                        await slowInFlight;
                        throw failure;
                     }),
                  ],
               ],
            }),
         }) as unknown as Storage;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));
      try {
         // No load signal: a configured mount's fetch carries none.
         const fetching = new GcsPackageSource(streamed(storage)).fetch(
            "gs://bucket/pkg",
            path.join(dir, "pkg"),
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
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});

describe("GcsPackageSource failures answer PACKAGE_FETCH_FAILED", () => {
   const dir = () => fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));

   /** What a client is answered when the listing fails with `listing`. */
   async function answerFor(listing: () => Promise<unknown>) {
      const storage = () =>
         ({
            bucket: () => ({ getFiles: listing }),
         }) as unknown as Storage;
      const root = dir();
      try {
         const error = await new GcsPackageSource(streamed(storage))
            .fetch("gs://bucket/pkg", path.join(root, "pkg"), {
               environmentName: "env",
               packageName: "pkg",
            })
            .then(
               () => undefined,
               (e: Error) => e,
            );
         const { status, json } = internalErrorToHttpError(error!, {
            log: false,
         });
         return {
            status,
            reason: (json as { reason?: string }).reason,
            message: error!.message,
         };
      } finally {
         fs.rmSync(root, { recursive: true, force: true });
      }
   }

   it("a prefix that holds nothing is refused, 424", async () => {
      expect(await answerFor(async () => [[]])).toMatchObject({
         status: 424,
         reason: "PACKAGE_FETCH_FAILED",
      });
   });

   it.each([
      ["a 403", { code: 403 }, 424],
      ["a 400, ExpiredToken", { code: 400 }, 424],
      ["a 404", { code: 404 }, 424],
      ["a 429", { code: 429 }, 502],
      ["a 503", { code: 503 }, 502],
      ["a reset", { code: "ECONNRESET" }, 502],
   ])(
      "%s answers %i without the SDK's status or text",
      async (_label, fields, status) => {
         const answer = await answerFor(async () => {
            throw Object.assign(new Error("SDK text: Forbidden"), fields);
         });
         expect(answer).toMatchObject({
            status,
            reason: "PACKAGE_FETCH_FAILED",
         });
         expect(answer.message).not.toMatch(/40\d|42\d|50\d|ECONN|SDK text/);
      },
   );
});

describe("GcsPackageSource credentials", () => {
   it("names an unreadable credentials file in the answer, rather than a generic 500", async () => {
      const denied = Object.assign(
         new Error(
            "EACCES: permission denied, open '/var/secrets/google/credentials.json'",
         ),
         {
            code: "EACCES",
            syscall: "open",
            path: "/var/secrets/google/credentials.json",
         },
      );
      const storage = () =>
         ({
            bucket: () => ({
               getFiles: async () => {
                  throw denied;
               },
            }),
         }) as unknown as Storage;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));
      try {
         const error = await new GcsPackageSource(streamed(storage))
            .fetch("gs://bucket/orders.zip", path.join(dir, "pkg"), {
               environmentName: "env",
               packageName: "pkg",
            })
            .catch((e: Error) => e);
         const answer = internalErrorToHttpError(error as Error, {
            log: false,
         });
         expect(JSON.stringify(answer.json)).toMatch(/EACCES/);
         expect(answer.json).not.toMatchObject({
            message: "Internal server error.",
         });
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});

describe("GcsPackageSource folder downloads (#2643)", () => {
   it("transfers no more than a bounded number of objects at once, and writes them all", async () => {
      let active = 0;
      let peak = 0;
      const file = (name: string) => ({
         name,
         download: async () => {
            active += 1;
            peak = Math.max(peak, active);
            await new Promise((r) => setTimeout(r, 5));
            active -= 1;
            return [Buffer.from(name)];
         },
      });
      const names = Array.from({ length: 40 }, (_, i) => `pkg/m${i}.malloy`);
      const storage = () =>
         ({
            bucket: () => ({ getFiles: async () => [names.map(file)] }),
         }) as unknown as Storage;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));
      try {
         const target = path.join(dir, "pkg");
         await new GcsPackageSource(streamed(storage)).fetch(
            "gs://bucket/pkg",
            target,
            {
               environmentName: "env",
               packageName: "pkg",
            },
         );
         expect(peak).toBeGreaterThan(1);
         expect(peak).toBeLessThanOrEqual(FOLDER_DOWNLOAD_CONCURRENCY);
         expect(fs.readdirSync(target).length).toBe(names.length);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});

describe("GcsPackageSource listing (#2644)", () => {
   it("downloads the one archive a .zip location names, not another key it prefixes", async () => {
      const downloaded: string[] = [];
      const file = (name: string) => ({
         name,
         download: async () => {
            downloaded.push(name);
            return [fs.readFileSync(FIXTURE_ZIP)];
         },
      });
      const storage = () =>
         ({
            bucket: () => ({
               getFiles: async () => [
                  [file("pkgs/sales.zip"), file("pkgs/sales.zip.bak")],
               ],
            }),
         }) as unknown as Storage;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));
      try {
         const target = path.join(dir, "pkg");
         await new GcsPackageSource(streamed(storage)).fetch(
            "gs://bucket/pkgs/sales.zip",
            target,
            { environmentName: "env", packageName: "pkg" },
         );
         expect(downloaded).toEqual(["pkgs/sales.zip"]);
         expect(fs.existsSync(path.join(target, "publisher.json"))).toBe(true);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});

describe("GcsPackageSource local names (#2643)", () => {
   it("refuses, before any download, two objects written to one local file", async () => {
      let downloads = 0;
      const file = (name: string) => ({
         name,
         download: async () => {
            downloads += 1;
            return [Buffer.from("x")];
         },
      });
      const storage = () =>
         ({
            bucket: () => ({
               getFiles: async () => [
                  [file("pkg/sub/a.malloy"), file("pkg/sub/./a.malloy")],
               ],
            }),
         }) as unknown as Storage;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));
      try {
         const attempt = new GcsPackageSource(streamed(storage)).fetch(
            "gs://bucket/pkg",
            path.join(dir, "pkg"),
            { environmentName: "env", packageName: "pkg" },
         );
         await expect(attempt).rejects.toBeInstanceOf(BadRequestError);
         await expect(attempt).rejects.toThrow(
            /would be written to one local file/,
         );
         expect(downloads).toBe(0);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});

describe("GcsPackageSource folder matching (#2644)", () => {
   it("lists a folder by whole path segments, never a sibling that shares its characters", async () => {
      const prefixes: unknown[] = [];
      const file = (name: string) => ({
         name,
         download: async () => [Buffer.from(name)],
      });
      const storage = () =>
         ({
            bucket: () => ({
               getFiles: async ({ prefix }: { prefix: string }) => {
                  prefixes.push(prefix);
                  return [
                     [
                        file("sales/model.malloy"),
                        file("sales-old/stale.malloy"),
                     ],
                  ];
               },
            }),
         }) as unknown as Storage;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));
      try {
         const target = path.join(dir, "pkg");
         await new GcsPackageSource(streamed(storage)).fetch(
            "gs://bucket/sales",
            target,
            {
               environmentName: "env",
               packageName: "pkg",
            },
         );
         expect(prefixes).toEqual(["sales/"]);
         expect(fs.readdirSync(target)).toEqual(["model.malloy"]);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});

describe("GcsPackageSource download size", () => {
   it("refuses a .zip over the archive limit with a 413, and leaves nothing behind", async () => {
      const storage = () =>
         ({
            bucket: () => ({
               getFiles: async () => [
                  [
                     {
                        name: "pkgs/sales.zip",
                        download: async () => [fs.readFileSync(FIXTURE_ZIP)],
                     },
                  ],
               ],
            }),
         }) as unknown as Storage;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));
      try {
         const target = path.join(dir, "pkg");
         const error = await new GcsPackageSource(streamed(storage), 100)
            .fetch("gs://bucket/pkgs/sales.zip", target, {
               environmentName: "env",
               packageName: "pkg",
            })
            .catch((e: Error) => e);
         expect(error).toBeInstanceOf(PayloadTooLargeError);
         expect((error as Error).message).toContain(
            "gs://bucket/pkgs/sales.zip",
         );
         expect(fs.existsSync(target)).toBe(false);
         expect(fs.existsSync(`${target}.zip`)).toBe(false);
         // The default limit passes the fixture.
         await new GcsPackageSource(streamed(storage)).fetch(
            "gs://bucket/pkgs/sales.zip",
            target,
            { environmentName: "env", packageName: "pkg" },
         );
         expect(fs.existsSync(path.join(target, "publisher.json"))).toBe(true);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("streams an object to disk rather than reading it whole", async () => {
      let read = false;
      const storage = () =>
         ({
            bucket: () => ({
               getFiles: async () => [
                  [
                     {
                        name: "pkg/a.malloy",
                        download: async () => {
                           read = true;
                           return [Buffer.from("x")];
                        },
                        createReadStream: () =>
                           new PassThrough().end(Buffer.from("streamed")),
                     },
                  ],
               ],
            }),
         }) as unknown as Storage;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gcs-src-"));
      try {
         const target = path.join(dir, "pkg");
         await new GcsPackageSource(storage).fetch("gs://bucket/pkg", target, {
            environmentName: "env",
            packageName: "pkg",
         });
         expect(read).toBe(false);
         expect(fs.readFileSync(path.join(target, "a.malloy"), "utf8")).toBe(
            "streamed",
         );
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});
