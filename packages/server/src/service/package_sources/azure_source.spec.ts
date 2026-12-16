// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { RestError, type BlobServiceClient } from "@azure/storage-blob";
import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { Readable } from "stream";
import { BadRequestError, EnvironmentNotFoundError } from "../../errors";
import { isAzureBlobURL, parseAzureBlobLocation } from "../azure_blob";
import { AzureBlobPackageSource } from "./azure_source";
import { PackageSources } from "./index";

interface FakeBlob {
   content?: string;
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
                        Buffer.from(blob.content ?? ""),
                     ]),
                  };
               },
            }),
         }),
      } as unknown as BlobServiceClient;
   };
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

   it("reads both forms as the same account, container and path", () => {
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
      expect(
         parseAzureBlobLocation(
            "abfss://packages@acct.dfs.core.windows.net/team/sales",
         ),
      ).toEqual(expected);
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
      for (const location of [
         "https://acct.blob.core.windows.net/packages/sales%20data/q%2B1",
         "abfss://packages@acct.dfs.core.windows.net/sales%20data/q%2B1",
      ]) {
         expect(parseAzureBlobLocation(location).path).toBe("sales data/q+1");
      }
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
         "https://ACCT.blob.core.windows.net/packages/sales",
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
               { "packages/sales/model.malloy": { content: "x" } },
               accounts,
            ),
         },
         (location) => location,
      );
      const location = "https://acct.blob.core.windows.net/packages/sales";
      expect(sources.forConfiguredLocation(location, "/t")?.source).toBe(
         sources.azure,
      );
      expect(
         sources.forConfiguredLocation(
            "abfss://packages@acct.dfs.core.windows.net/sales",
            "/t",
         )?.source,
      ).toBe(sources.azure);
      await withDir(async (dir) => {
         const target = path.join(dir, "pkg");
         await sources.fetchForPublish("env", "pkg", location, target);
         expect(filesUnder(target)).toEqual(["model.malloy"]);
      });
      expect(accounts).toEqual(["https://acct.blob.core.windows.net"]);
   });
});

describe("AzureBlobPackageSource", () => {
   it("downloads a folder's blobs by whole folder, leaving out a sibling's and ADLS directory markers", async () => {
      const source = new AzureBlobPackageSource(
         fakeService({
            "packages/sales/publisher.json": { content: "{}" },
            "packages/sales/model.malloy": { content: "source: s is x" },
            "packages/sales/models": { metadata: { hdi_isfolder: "true" } },
            "packages/sales/models/more.malloy": { content: "source: t" },
            "packages/sales-old/stale.malloy": { content: "old" },
         }),
      );
      await withDir(async (dir) => {
         const target = path.join(dir, "pkg");
         await source.fetch(
            "https://acct.blob.core.windows.net/packages/sales/",
            target,
            OPTS,
         );
         expect(filesUnder(target)).toEqual([
            "model.malloy",
            "models/more.malloy",
            "publisher.json",
         ]);
         expect(
            fs.readFileSync(path.join(target, "model.malloy"), "utf8"),
         ).toBe("source: s is x");
      });
   });

   it("answers an empty folder and a missing archive as not found", async () => {
      const source = new AzureBlobPackageSource(fakeService({}));
      await withDir(async (dir) => {
         for (const location of [
            "https://acct.blob.core.windows.net/packages/sales",
            "https://acct.blob.core.windows.net/packages/sales.zip",
         ]) {
            await expect(
               source.fetch(location, path.join(dir, "pkg"), OPTS),
            ).rejects.toBeInstanceOf(EnvironmentNotFoundError);
         }
         // The archive download leaves nothing beside the target.
         expect(fs.readdirSync(dir)).toEqual([]);
      });
   });

   it("fetches a folder whose location is percent-encoded", async () => {
      const source = new AzureBlobPackageSource(
         fakeService({ "packages/sales data/model.malloy": { content: "x" } }),
      );
      await withDir(async (dir) => {
         const target = path.join(dir, "pkg");
         await source.fetch(
            "https://acct.blob.core.windows.net/packages/sales%20data",
            target,
            OPTS,
         );
         expect(filesUnder(target)).toEqual(["model.malloy"]);
      });
   });

   it("answers a blob removed between the listing and its download as not found", async () => {
      const service = (() => ({
         getContainerClient: () => ({
            listBlobsFlat: () =>
               (async function* () {
                  yield { name: "sales/model.malloy" };
               })(),
            getBlobClient: () => ({
               download: async () => {
                  throw new RestError("The specified blob does not exist.", {
                     statusCode: 404,
                  });
               },
            }),
         }),
      })) as unknown as (accountUrl: string) => BlobServiceClient;
      await withDir(async (dir) => {
         await expect(
            new AzureBlobPackageSource(service).fetch(
               "https://acct.blob.core.windows.net/packages/sales",
               path.join(dir, "pkg"),
               OPTS,
            ),
         ).rejects.toBeInstanceOf(EnvironmentNotFoundError);
      });
   });

   it("rejects, without an unhandled stream error, when the download's file cannot be opened", async () => {
      const source = new AzureBlobPackageSource(
         fakeService({ "packages/sales.zip": { content: "PK" } }),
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

   it("stops waiting on a listing when the load is cancelled", async () => {
      const service = (() => ({
         getContainerClient: () => ({
            listBlobsFlat: () =>
               (async function* () {
                  yield await new Promise<never>(() => {});
               })(),
         }),
      })) as unknown as (accountUrl: string) => BlobServiceClient;
      const controller = new AbortController();
      const why = new Error("the load's deadline passed");
      await withDir(async (dir) => {
         const fetching = new AzureBlobPackageSource(service).fetch(
            "https://acct.blob.core.windows.net/packages/sales",
            path.join(dir, "pkg"),
            { ...OPTS, signal: controller.signal },
         );
         controller.abort(why);
         await expect(fetching).rejects.toBe(why);
      });
   });
});
