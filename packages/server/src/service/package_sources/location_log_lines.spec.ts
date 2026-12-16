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
import type { simpleGit } from "simple-git";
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
