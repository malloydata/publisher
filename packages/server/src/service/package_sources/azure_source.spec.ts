// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { RestError, type BlobServiceClient } from "@azure/storage-blob";
import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { Readable } from "stream";
import {
   BadRequestError,
   internalErrorToHttpError,
   PackageFetchFailedError,
} from "../../errors";
import {
   isAzureBlobObject,
   isAzureBlobURL,
   isAzureIdentityURL,
   parseAzureBlobLocation,
} from "../azure_blob";
import { AzureBlobPackageSource } from "./azure_source";
import { PackageSources } from "./index";

interface FakeBlob {
   content?: string | Buffer;
   metadata?: Record<string, string>;
}

/**
 * A Blob service over `blobs` (by "container/name"), shaped as the source
 * calls it, recording each account endpoint it is asked for.
 */
function fakeService(
   blobs: Record<string, FakeBlob>,
   accounts: string[] = [],
): (accountUrl: string) => BlobServiceClient {
   return (accountUrl) => {
      accounts.push(accountUrl);
      return {
         getContainerClient: (container: string) => ({
            listBlobsFlat: ({ prefix = "" }: { prefix?: string }) =>
               (async function* () {
                  for (const [key, blob] of Object.entries(blobs)) {
                     const name = key.slice(container.length + 1);
                     if (
                        key.startsWith(`${container}/`) &&
                        name.startsWith(prefix)
                     ) {
                        yield { name, metadata: blob.metadata };
                     }
                  }
               })(),
            getBlobClient: (name: string) => ({
               download: async () => {
                  const blob = blobs[`${container}/${name}`];
                  if (!blob) {
                     throw new RestError("The specified blob does not exist.", {
                        statusCode: 404,
                     });
                  }
                  return {
                     readableStreamBody: Readable.from([
                        Buffer.isBuffer(blob.content)
                           ? blob.content
                           : Buffer.from(blob.content ?? ""),
                     ]),
                  };
               },
            }),
         }),
      } as unknown as BlobServiceClient;
   };
}

/** A Blob service whose every download rejects with `error`. */
function rejectingService(
   error: Error,
): (accountUrl: string) => BlobServiceClient {
   return (() => ({
      getContainerClient: () => ({
         getBlobClient: () => ({ download: async () => Promise.reject(error) }),
      }),
   })) as unknown as (accountUrl: string) => BlobServiceClient;
}

/** The error `promise` rejects with. */
async function rejection(promise: Promise<unknown>): Promise<Error> {
   const error = await promise.then(
      () => undefined,
      (err: unknown) => err,
   );
   expect(error).toBeInstanceOf(Error);
   return error as Error;
}

/** What a client is answered for `error`: its status and reason. */
function answered(error: Error) {
   const { status, json } = internalErrorToHttpError(error, { log: false });
   return { status, reason: (json as { reason?: string }).reason };
}

function withDir<T>(fn: (dir: string) => Promise<T>): Promise<T> {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "azure-src-"));
   return fn(dir).finally(() =>
      fs.rmSync(dir, { recursive: true, force: true }),
   );
}

/** Every file under `dir`, relative and sorted. */
function filesUnder(dir: string): string[] {
   return (fs.readdirSync(dir, { recursive: true }) as string[])
      .filter((f) => fs.statSync(path.join(dir, f)).isFile())
      .map((f) => f.split(path.sep).join("/"))
      .sort();
}

const OPTS = { environmentName: "env", packageName: "pkg" };

/** A real package archive: model.malloy, models/more.malloy, publisher.json. */
const SALES_ZIP = fs.readFileSync(
   path.join(
      __dirname,
      "../../../tests/fixtures/publish-locations/zips/sales-1.0.0.zip",
   ),
);
const SALES_FILES = ["model.malloy", "models/more.malloy", "publisher.json"];

describe("Azure package locations", () => {
   it("claims the Blob and ADLS Gen2 forms, and nothing GCS, S3 or Git claims", () => {
      for (const location of [
         "https://acct.blob.core.windows.net/packages/sales",
         "https://acct.blob.core.windows.net/packages/sales.zip",
         "abfss://packages@acct.dfs.core.windows.net/sales",
      ]) {
         expect([location, isAzureBlobURL(location)]).toEqual([location, true]);
      }
      for (const location of [
         "https://github.com/example/sales",
         "https://example.com/acct.blob.core.windows.net/x",
         "gs://bucket/sales",
         "s3://bucket/sales",
         "/abs/sales",
      ]) {
         expect([location, isAzureBlobURL(location)]).toEqual([
            location,
            false,
         ]);
      }
   });

   it("claims a host written with :443 or a trailing dot as it claims the plain one, and reads the same account from it", () => {
      for (const host of [
         "acct.blob.core.windows.net",
         "acct.blob.core.windows.net:443",
         "acct.blob.core.windows.net.",
         "acct.blob.core.windows.net.:443",
      ]) {
         const location = `https://${host}/packages/sales.zip`;
         expect([location, isAzureBlobURL(location)]).toEqual([location, true]);
         expect([location, isAzureIdentityURL(location)]).toEqual([
            location,
            true,
         ]);
         expect(parseAzureBlobLocation(location)).toMatchObject({
            accountUrl: "https://acct.blob.core.windows.net",
            container: "packages",
            path: "sales.zip",
         });
      }
      expect(
         isAzureBlobURL("https://acct.blob.core.windows.net:8443/p/x"),
      ).toBe(false);
   });

   it("reads an upper-case host as the account it names, and refuses a path that smuggles a query in as %3F", () => {
      expect(
         parseAzureBlobLocation(
            "https://ACCT.Blob.Core.Windows.NET/packages/sales.zip",
         ),
      ).toMatchObject({
         accountUrl: "https://acct.blob.core.windows.net",
         container: "packages",
         path: "sales.zip",
      });
      for (const location of [
         "https://acct.blob.core.windows.net/packages/m.json%3Fsv=1%26sig=SECRET",
         "https://acct.blob.core.windows.net/packages/m.json%3fsig=SECRET",
      ]) {
         const error = (() => {
            try {
               parseAzureBlobLocation(location);
            } catch (e) {
               return e as Error;
            }
         })();
         expect(error, location).toBeInstanceOf(BadRequestError);
         expect(error?.message).not.toContain("SECRET");
         expect(isAzureBlobObject(location)).toBe(false);
      }
   });

   it("reads a blob URL that carries a query as a signed https link, and one with none, or an abfss:// one, as the server's Azure identity", () => {
      for (const location of [
         "https://acct.blob.core.windows.net/packages/sales.zip?sv=2024&sig=SECRET",
         "https://acct.blob.core.windows.net:443/packages/sales.zip?sig=SECRET",
         "https://acct.blob.core.windows.net./packages/sales.zip?sig=SECRET",
         "https://acct.blob.core.windows.net/packages/sales.zip\t?sig=SECRET",
      ]) {
         expect([location, isAzureIdentityURL(location)]).toEqual([
            location,
            false,
         ]);
      }
      for (const location of [
         "https://acct.blob.core.windows.net/packages/sales.zip",
         "abfss://packages@acct.dfs.core.windows.net/sales.zip",
      ]) {
         expect([location, isAzureIdentityURL(location)]).toEqual([
            location,
            true,
         ]);
      }
   });

   it("reads the Blob form's account, container and path, and refuses the ADLS Gen2 form, which is DuckLake storage's", () => {
      const expected = {
         accountUrl: "https://acct.blob.core.windows.net",
         account: "acct",
         container: "packages",
         path: "team/sales",
      };
      expect(
         parseAzureBlobLocation(
            "https://acct.blob.core.windows.net/packages/team/sales",
         ),
      ).toEqual(expected);
      expect(() =>
         parseAzureBlobLocation(
            "abfss://packages@acct.dfs.core.windows.net/team/sales",
         ),
      ).toThrow(BadRequestError);
      expect(() =>
         parseAzureBlobLocation(
            "abfss://packages@acct.dfs.core.windows.net/team/sales",
         ),
      ).toThrow("https://<account>.blob.core.windows.net/<container>/<path>");
      expect(
         parseAzureBlobLocation("https://acct.blob.core.windows.net/packages"),
      ).toEqual({ ...expected, path: "" });
   });

   it("refuses a SAS token without quoting it back", () => {
      const sas =
         "https://acct.blob.core.windows.net/packages/sales.zip?sv=2024&sig=SECRET";
      let refused: unknown;
      try {
         parseAzureBlobLocation(sas);
      } catch (error) {
         refused = error;
      }
      expect(refused).toBeInstanceOf(BadRequestError);
      expect((refused as Error).message).not.toContain("SECRET");
   });

   it("reads the path as URL text: percent-encoding is decoded, a malformed one refused", () => {
      expect(
         parseAzureBlobLocation(
            "https://acct.blob.core.windows.net/packages/sales%20data/q%2B1",
         ).path,
      ).toBe("sales data/q+1");
      expect(() =>
         parseAzureBlobLocation(
            "https://acct.blob.core.windows.net/packages/sales%zz",
         ),
      ).toThrow(BadRequestError);
   });

   it("logs a configured location without its query or fragment", () => {
      const sources = new PackageSources(
         { azureBlobService: fakeService({}) },
         (location) => location,
      );
      const selected = sources.forConfiguredLocation(
         "https://acct.blob.core.windows.net/packages/sales?sv=2024&sig=SECRET#more",
         "/t",
      );
      expect(selected?.source).toBe(sources.azure);
      for (const text of [selected!.starting, selected!.subject]) {
         expect(text).toContain(
            "https://acct.blob.core.windows.net/packages/sales",
         );
         expect(text).not.toContain("sv=");
         expect(text).not.toContain("SECRET");
         expect(text).not.toContain("more");
      }
   });

   it("refuses a malformed account or container with the forms it takes", () => {
      for (const location of [
         "https://acct.blob.core.windows.net/Packages/sales",
         "https://acct.blob.core.windows.net/",
         "abfss://packages@acct.blob.core.windows.net/sales",
      ]) {
         expect(() => parseAzureBlobLocation(location)).toThrow(
            "https://<account>.blob.core.windows.net/<container>/<path>",
         );
      }
   });

   it("is chosen for a configured location and for a publish, ahead of a Git clone", async () => {
      const accounts: string[] = [];
      const sources = new PackageSources(
         {
            azureBlobService: fakeService(
               { "packages/sales.zip": { content: SALES_ZIP } },
               accounts,
            ),
         },
         (location) => location,
      );
      const location = "https://acct.blob.core.windows.net/packages/sales.zip";
      expect(sources.forConfiguredLocation(location, "/t")?.source).toBe(
         sources.azure,
      );
      expect(
         sources.forConfiguredLocation(
            "abfss://packages@acct.dfs.core.windows.net/sales.zip",
            "/t",
         )?.source,
      ).toBe(sources.azure);
      await withDir(async (dir) => {
         const target = path.join(dir, "pkg");
         await sources.fetchForPublish("env", "pkg", location, target);
         expect(filesUnder(target)).toEqual(SALES_FILES);
      });
      expect(accounts).toEqual(["https://acct.blob.core.windows.net"]);
   });

   it("keeps a blob URL with no query on the Azure identity route, with :443 and a trailing dot as with the plain host", async () => {
      const accounts: string[] = [];
      const sources = new PackageSources(
         {
            azureBlobService: fakeService(
               { "packages/sales.zip": { content: SALES_ZIP } },
               accounts,
            ),
            fetch: async () => {
               throw new Error("the signed https route was used");
            },
         },
         (location) => location,
      );
      for (const host of [
         "acct.blob.core.windows.net:443",
         "acct.blob.core.windows.net.",
      ]) {
         const location = `https://${host}/packages/sales.zip`;
         expect(sources.forConfiguredLocation(location, "/t")?.source).toBe(
            sources.azure,
         );
         await withDir(async (dir) => {
            const target = path.join(dir, "pkg");
            await sources.fetchForPublish("env", "pkg", location, target);
            expect(filesUnder(target)).toEqual(SALES_FILES);
         });
      }
      expect(accounts).toEqual([
         "https://acct.blob.core.windows.net",
         "https://acct.blob.core.windows.net",
      ]);
   });
});

describe("an Azure identity location's .zip suffix", () => {
   it("is read in any case, as a SAS link's and an https archive's are", async () => {
      const sources = new PackageSources(
         {
            azureBlobService: fakeService({
               "packages/Sales.ZIP": { content: SALES_ZIP },
            }),
         },
         (location) => location,
      );
      await withDir(async (dir) => {
         const target = path.join(dir, "pkg");
         await sources.fetchForPublish(
            "env",
            "pkg",
            "https://acct.blob.core.windows.net/packages/Sales.ZIP",
            target,
         );
         expect(filesUnder(target)).toEqual(SALES_FILES);
      });
   });
});

describe("AzureBlobPackageSource", () => {
   it("downloads one archive and extracts it, leaving nothing beside the target", async () => {
      const source = new AzureBlobPackageSource(
         fakeService({ "packages/team/sales.zip": { content: SALES_ZIP } }),
      );
      await withDir(async (dir) => {
         const target = path.join(dir, "pkg");
         await source.fetch(
            "https://acct.blob.core.windows.net/packages/team/sales.zip",
            target,
            OPTS,
         );
         expect(filesUnder(target)).toEqual(SALES_FILES);
         expect(fs.readdirSync(dir)).toEqual(["pkg"]);
      });
   });

   it("refuses a location that is not one .zip archive, before any request", async () => {
      const accounts: string[] = [];
      const source = new AzureBlobPackageSource(fakeService({}, accounts));
      await withDir(async (dir) => {
         for (const location of [
            "https://acct.blob.core.windows.net/packages/sales",
            "https://acct.blob.core.windows.net/packages/sales/",
            "https://acct.blob.core.windows.net/packages",
            "abfss://packages@acct.dfs.core.windows.net/sales/model.malloy",
         ]) {
            await expect(
               source.fetch(location, path.join(dir, "pkg"), OPTS),
            ).rejects.toBeInstanceOf(BadRequestError);
         }
         expect(fs.readdirSync(dir)).toEqual([]);
      });
      expect(accounts).toEqual([]);
   });

   it("reads a percent-encoded archive name", async () => {
      const source = new AzureBlobPackageSource(
         fakeService({ "packages/sales data/v1.zip": { content: SALES_ZIP } }),
      );
      await withDir(async (dir) => {
         const target = path.join(dir, "pkg");
         await source.fetch(
            "https://acct.blob.core.windows.net/packages/sales%20data/v1.zip",
            target,
            OPTS,
         );
         expect(filesUnder(target)).toEqual(SALES_FILES);
      });
   });

   it("answers a missing archive as 424 PACKAGE_FETCH_FAILED, naming the location and leaving nothing beside the target", async () => {
      const source = new AzureBlobPackageSource(fakeService({}));
      await withDir(async (dir) => {
         const error = await rejection(
            source.fetch(
               "https://acct.blob.core.windows.net/packages/sales.zip",
               path.join(dir, "pkg"),
               OPTS,
            ),
         );
         expect(error).toBeInstanceOf(PackageFetchFailedError);
         expect(error.message).toContain(
            "https://acct.blob.core.windows.net/packages/sales.zip",
         );
         expect(answered(error)).toEqual({
            status: 424,
            reason: "PACKAGE_FETCH_FAILED",
         });
         expect(fs.readdirSync(dir)).toEqual([]);
      });
   });

   it("answers what Azure refuses as 424 and what it or the network cannot serve as 502, naming no status or SDK text, and a local failure stays a 500", async () => {
      const location = "https://acct.blob.core.windows.net/packages/sales.zip";
      const rest = (statusCode: number) =>
         new RestError("AuthorizationFailure: secret detail", { statusCode });
      const cases: [string, Error, number | undefined][] = [
         ["a 403", rest(403), 424],
         ["a 401", rest(401), 424],
         ["a 503", rest(503), 502],
         ["a 429", rest(429), 502],
         [
            "a send failure",
            new RestError("connect ECONNREFUSED", {
               code: "REQUEST_SEND_ERROR",
            }),
            502,
         ],
         ["an unexpected local error", new TypeError("bug"), undefined],
      ];
      for (const [label, cause, status] of cases) {
         await withDir(async (dir) => {
            const error = await rejection(
               new AzureBlobPackageSource(rejectingService(cause)).fetch(
                  location,
                  path.join(dir, "pkg"),
                  OPTS,
               ),
            );
            if (status === undefined) {
               expect(error, label).toBe(cause);
               expect(answered(error).status, label).toBe(500);
            } else {
               expect(error, label).toBeInstanceOf(PackageFetchFailedError);
               expect(answered(error), label).toEqual({
                  status,
                  reason: "PACKAGE_FETCH_FAILED",
               });
               expect(error.message, label).toContain(location);
               expect(error.message, label).not.toMatch(
                  /secret|\b[45]\d\d\b|ECONNREFUSED|REQUEST_SEND/,
               );
            }
            expect(fs.readdirSync(dir), label).toEqual([]);
         });
      }
   });

   it("rejects, without an unhandled stream error, when the download's file cannot be opened", async () => {
      const source = new AzureBlobPackageSource(
         fakeService({ "packages/sales.zip": { content: SALES_ZIP } }),
      );
      await withDir(async (dir) => {
         const target = path.join(dir, "pkg");
         // A directory where the archive is written makes the open fail.
         fs.mkdirSync(`${target}.zip`);
         const unhandled: unknown[] = [];
         const onUncaught = (error: unknown) => unhandled.push(error);
         process.on("uncaughtException", onUncaught);
         try {
            await expect(
               source.fetch(
                  "https://acct.blob.core.windows.net/packages/sales.zip",
                  target,
                  OPTS,
               ),
            ).rejects.toMatchObject({ code: "EISDIR" });
            await new Promise((resolve) => setTimeout(resolve, 20));
         } finally {
            process.off("uncaughtException", onUncaught);
         }
         expect(unhandled).toEqual([]);
      });
   });

   it("stops waiting on a download when the load is cancelled", async () => {
      const service = (() => ({
         getContainerClient: () => ({
            getBlobClient: () => ({
               download: () => new Promise<never>(() => {}),
            }),
         }),
      })) as unknown as (accountUrl: string) => BlobServiceClient;
      const controller = new AbortController();
      const why = new Error("the load's deadline passed");
      await withDir(async (dir) => {
         const fetching = new AzureBlobPackageSource(service).fetch(
            "https://acct.blob.core.windows.net/packages/sales.zip",
            path.join(dir, "pkg"),
            { ...OPTS, signal: controller.signal },
         );
         controller.abort(why);
         await expect(fetching).rejects.toBe(why);
      });
   });
});
