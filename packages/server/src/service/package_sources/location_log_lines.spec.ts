// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package location can carry a credential (GitHub userinfo, a query), and
 * git echoes the URL it is given in its errors: no download or clone line, and
 * no error, may name one.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { S3 } from "@aws-sdk/client-s3";
import type { Storage } from "@google-cloud/storage";
import type { simpleGit } from "simple-git";
import { internalErrorToHttpError } from "../../errors";
import { logger } from "../../logger";
import { PackageSources } from "./index";

const SECRET = "s3cr3t-token";

describe("a package location in a download or clone line", () => {
   const dirs: string[] = [];
   const lines: string[] = [];
   const spies: Array<{ mockRestore(): void }> = [];

   beforeEach(() => {
      for (const level of ["info", "warn", "error"] as const) {
         spies.push(
            spyOn(logger, level).mockImplementation(((
               message: unknown,
               meta?: unknown,
            ) => {
               lines.push(`${String(message)} ${JSON.stringify(meta ?? {})}`);
               return logger;
            }) as never),
         );
      }
   });
   afterEach(() => {
      for (const spy of spies.splice(0)) spy.mockRestore();
      lines.length = 0;
      for (const dir of dirs.splice(0)) {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   // A git that, like the real one, echoes the URL it was asked to clone.
   const echoingGit = (() => ({
      env() {
         return this;
      },
      clone: (
         url: string,
         _dir: string,
         _options: unknown,
         callback: (err: Error | null) => void,
      ) => callback(new Error(`fatal: repository '${url}/' not found`)),
   })) as unknown as typeof simpleGit;

   const sources = () =>
      new PackageSources({ simpleGit: echoingGit }, (location) => location);

   it("names a GCS, GitHub or S3 location without its query or fragment, and still hands the source the whole location", () => {
      const s = sources();
      for (const [location, shown] of [
         [
            `https://github.com/o/r/tree/main/pkg?access_token=${SECRET}#frag`,
            "https://github.com/o/r/tree/main/pkg",
         ],
         ["gs://bucket/dir", "gs://bucket/dir"],
         ["s3://bucket/dir", "s3://bucket/dir"],
         [`gs://bucket/dir?sig=${SECRET}#f`, "gs://bucket/dir"],
         [
            `s3://bucket/dir.zip?X-Amz-Signature=${SECRET}`,
            "s3://bucket/dir.zip",
         ],
         [`gs://user:${SECRET}@bucket/dir`, "gs://bucket/dir"],
         [`S3://user:${SECRET}@bucket/dir?x=1`, "s3://bucket/dir"],
      ]) {
         const selected = s.forConfiguredLocation(location, "/target");
         expect(selected, location).toBeDefined();
         expect(selected!.location).toBe(location);
         expect(selected!.subject).toBe(shown);
         expect(`${selected!.subject} ${selected!.starting}`).not.toContain(
            SECRET,
         );
      }
   });

   it("reads gs:// and s3:// in any case on a configured path, as a publish does", () => {
      const s = sources();
      expect(s.forConfiguredLocation("GS://bucket/dir", "/t")?.source).toBe(
         s.gcs,
      );
      expect(s.forConfiguredLocation("S3://bucket/dir", "/t")?.source).toBe(
         s.s3,
      );
   });

   it("keeps a query and userinfo out of the warning a failed object-store download logs", async () => {
      const refused = Object.assign(new Error("denied"), { code: 403 });
      const gcs = {
         bucket: () => ({ getFiles: () => Promise.reject(refused) }),
      } as unknown as Storage;
      const s3 = {
         listObjectsV2: () =>
            Promise.reject(
               Object.assign(new Error("denied"), {
                  $metadata: { httpStatusCode: 403 },
               }),
            ),
      } as unknown as S3;
      const withClients = new PackageSources(
         { gcsClient: gcs, s3Client: s3 },
         (location) => location,
      );
      for (const location of [
         `gs://user:${SECRET}@bucket/dir?sig=${SECRET}`,
         `s3://user:${SECRET}@bucket/dir?sig=${SECRET}`,
      ]) {
         await withClients
            .fetchForPublish("env", "p", location, "/tmp/never-written/pkg")
            .catch(() => undefined);
      }
      const warnings = lines.filter((line) =>
         line.startsWith("Failed to download the package"),
      );
      expect(warnings).toHaveLength(2);
      expect(warnings.join("\n")).not.toContain(SECRET);
      expect(warnings[0]).toContain("gs://bucket/dir");
   });

   it("keeps a query and userinfo out of the error a failed or empty object-store download answers", async () => {
      const refused = Object.assign(new Error("denied"), { code: 403 });
      const cases: Array<[string, Storage | undefined, S3 | undefined]> = [
         // Nothing under the prefix.
         [
            `gs://user:${SECRET}@bucket/dir?sig=${SECRET}#${SECRET}`,
            {
               bucket: () => ({ getFiles: async () => [[]] }),
            } as unknown as Storage,
            undefined,
         ],
         [
            `s3://user:${SECRET}@bucket/dir?sig=${SECRET}`,
            undefined,
            { listObjectsV2: async () => ({ Contents: [] }) } as unknown as S3,
         ],
         // The listing refused.
         [
            `gs://bucket/dir?key=${SECRET}`,
            {
               bucket: () => ({ getFiles: () => Promise.reject(refused) }),
            } as unknown as Storage,
            undefined,
         ],
         // Two objects that would be written to one local file.
         [
            `gs://user:${SECRET}@bucket/dir`,
            {
               bucket: () => ({
                  getFiles: async () => [
                     [
                        { name: "dir/a.malloy", download: async () => [""] },
                        { name: "dir/./a.malloy", download: async () => [""] },
                     ],
                  ],
               }),
            } as unknown as Storage,
            undefined,
         ],
      ];
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "location-lines-"));
      dirs.push(dir);
      for (const [i, [location, gcs, s3]] of cases.entries()) {
         const error = await new PackageSources(
            { gcsClient: gcs, s3Client: s3 },
            (location) => location,
         )
            .fetchForPublish("env", "p", location, path.join(dir, `p${i}`))
            .then(
               () => undefined,
               (e: Error) => e,
            );
         expect(error, location).toBeInstanceOf(Error);
         if (i === 3) expect(error!.message).toContain("one local file");
         const answer = internalErrorToHttpError(error!, { log: false });
         expect(error!.message).toContain("bucket/dir");
         expect(
            `${error!.message} ${JSON.stringify(answer.json)}`,
         ).not.toContain(SECRET);
      }
   });

   it("keeps userinfo out of a GitHub clone's error, its logs and its stack, for a publish", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "location-lines-"));
      dirs.push(dir);
      const location = `https://x-access-token:${SECRET}@github.com/owner/repo`;
      const error = await sources()
         .fetchForPublish("env", "p", location, path.join(dir, "pkg"))
         .then(
            () => {
               throw new Error("the clone should have failed");
            },
            (e: Error) => e,
         );
      expect(error.message).not.toContain(SECRET);
      expect(String(error.stack)).not.toContain(SECRET);
      expect(lines.join("\n")).not.toContain(SECRET);
   });

   it("keeps userinfo out of the warning that a ref is not a branch or a tag", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "location-lines-"));
      dirs.push(dir);
      const results: (Error | null)[] = [
         new Error("fatal: Remote branch gone not found in upstream origin"),
         null,
      ];
      const git = (() => ({
         env() {
            return this;
         },
         clone: (
            _url: string,
            _dir: string,
            _options: unknown,
            callback: (err: Error | null) => void,
         ) => callback(results.shift() ?? null),
      })) as unknown as typeof simpleGit;
      const location = `https://x-access-token:${SECRET}@github.com/owner/repo/tree/gone`;
      await new PackageSources({ simpleGit: git }, (l) => l).fetchForPublish(
         "env",
         "p",
         location,
         path.join(dir, "pkg"),
      );
      const warning = lines.find((line) => line.includes("not a branch"));
      expect(warning).toContain("https://github.com/owner/repo/tree/gone");
      expect(lines.join("\n")).not.toContain(SECRET);
   });
});
