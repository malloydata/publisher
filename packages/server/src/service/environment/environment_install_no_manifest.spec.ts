// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A tree an install stages with no publisher.json is the location's fault, a
 * 400, and a staging folder that is gone is this server's, a 500; a resident package that lost its own manifest is the server's copy
 * gone, a 404 a router places again.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import {
   BadRequestError,
   internalErrorToHttpError,
   PackageNotFoundError,
} from "../../errors";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "./environment";
import { parsePackageName } from "../core/identity";

describe("a package with no publisher.json", () => {
   let rootDir: string;
   let envPath: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(
         path.join(os.tmpdir(), "publisher-nomanifest-"),
      );
      envPath = path.join(rootDir, "env");
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "m.malloy": `source: base is duckdb.sql("SELECT 1 AS a")\n` },
         { manifest: { name: "pkg" } },
      );
      env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
   });

   afterEach(async () => {
      await env.closeAllConnections().catch(() => undefined);
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("is a plain 400 when an install stages a tree without one", async () => {
      const error = await env
         .installPackage("other", async (staging) => {
            await fs.mkdir(staging, { recursive: true });
            await fs.writeFile(path.join(staging, "m.malloy"), "// empty\n");
         })
         .catch((e: unknown) => e as Error);
      expect(error).toBeInstanceOf(BadRequestError);
      expect(
         internalErrorToHttpError(error as Error, { log: false }),
      ).toMatchObject({
         status: 400,
      });
      expect(
         (
            internalErrorToHttpError(error as Error, { log: false }).json as {
               reason?: string;
            }
         ).reason,
      ).toBeUndefined();
      expect((error as Error).message).not.toContain(rootDir);
   });

   it("is a 500, this server's own failure, when the staging folder is gone before the load, and still a 400 for a tree with no manifest", async () => {
      const dryRun = (downloader: (staging: string) => Promise<void>) =>
         env
            .dryRunInstall("other", downloader, {
               describe: () => undefined,
            })
            .catch((e: unknown) => e as Error);
      // The downloader leaves nothing where it was to write.
      const gone = await dryRun(async () => undefined);
      expect(gone).not.toBeInstanceOf(BadRequestError);
      expect(
         internalErrorToHttpError(gone as Error, { log: false }).status,
      ).toBe(500);
      const noManifest = await dryRun(async (staging) => {
         await fs.mkdir(staging, { recursive: true });
      });
      expect(
         internalErrorToHttpError(noManifest as Error, { log: false }).status,
      ).toBe(400);
   });

   it("keeps its old 404 when a resident package's own manifest is gone", async () => {
      await fs.rm(path.join(envPath, "pkg", "publisher.json"));
      const error = await Environment.create("again", envPath, [])
         .then(async (fresh) => {
            try {
               return await fresh.getPackage(parsePackageName("pkg"), false);
            } finally {
               await fresh.closeAllConnections().catch(() => undefined);
            }
         })
         .catch((e: unknown) => e as Error);
      expect(error).toBeInstanceOf(PackageNotFoundError);
   });
});
