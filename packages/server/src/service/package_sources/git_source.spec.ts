// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { simpleGit } from "simple-git";
import { assertNoGitHubQuery, GitPackageSource } from "./git_source";

/** A simple-git stand-in: each clone answers with the next result. */
function fakeGit(results: (Error | null)[]) {
   const calls: Record<string, unknown>[] = [];
   const factory = () => ({
      clone(
         _url: string,
         _dir: string,
         options: Record<string, unknown>,
         callback: (err: Error | null) => void,
      ) {
         calls.push(options);
         callback(results.shift() ?? null);
      },
   });
   return { git: factory as unknown as typeof simpleGit, calls };
}

describe("GitPackageSource", () => {
   const dirs: string[] = [];
   const target = () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "git-source-"));
      dirs.push(dir);
      return path.join(dir, "pkg");
   };
   afterEach(() => {
      for (const dir of dirs.splice(0)) {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("clones a /tree/ location at the ref it names", async () => {
      const { git, calls } = fakeGit([null]);
      await new GitPackageSource(git).fetch(
         "https://github.com/owner/repo/tree/v0.18.9",
         target(),
      );
      expect(calls).toHaveLength(1);
      expect(calls[0]["--branch"]).toBe("v0.18.9");
   });

   it("serves the default branch when the ref is not a branch or a tag", async () => {
      const { git, calls } = fakeGit([
         new Error("fatal: Remote branch main not found in upstream origin"),
         null,
      ]);
      await new GitPackageSource(git).fetch(
         "https://github.com/owner/repo/tree/main",
         target(),
      );
      expect(calls).toHaveLength(2);
      expect(calls[1]["--branch"]).toBeUndefined();
   });

   it.each([
      ["https://github.com/o/r/tree/rélease/données", "rélease", "données"],
      [
         "https://tok:pw@github.com/o/r/tree/rélease/données",
         "rélease",
         "données",
      ],
      [
         "https:///tok:pw@github.com/o/r/tree/feat{1}/my pkg",
         "feat{1}",
         "my pkg",
      ],
   ])(
      "hands git the ref and the directory of %s as written, not as the URL parser spells them",
      async (location, ref, directory) => {
         const calls: { url: string; options: Record<string, unknown> }[] = [];
         const git = (() => ({
            clone(
               url: string,
               dir: string,
               options: Record<string, unknown>,
               callback: (err: Error | null) => void,
            ) {
               calls.push({ url, options });
               fs.mkdirSync(path.join(dir, directory));
               callback(null);
            },
         })) as unknown as typeof simpleGit;
         await new GitPackageSource(git).fetch(location, target());
         expect(calls).toHaveLength(1);
         expect(calls[0].options["--branch"]).toBe(ref);
         expect(calls[0].url).not.toContain("pw");
      },
   );

   it("does not retry any other clone failure", async () => {
      const { git, calls } = fakeGit([
         new Error("fatal: repository not found"),
      ]);
      await expect(
         new GitPackageSource(git).fetch(
            "https://github.com/owner/repo/tree/main",
            target(),
         ),
      ).rejects.toThrow("repository not found");
      expect(calls).toHaveLength(1);
   });

   it("keeps a `#` in a ref: the branch name is the whole segment", async () => {
      const calls: Record<string, unknown>[] = [];
      const git = (() => ({
         clone(
            _url: string,
            dir: string,
            options: Record<string, unknown>,
            callback: (err: Error | null) => void,
         ) {
            calls.push(options);
            fs.mkdirSync(path.join(dir, "pkg"));
            callback(null);
         },
      })) as unknown as typeof simpleGit;
      await new GitPackageSource(git).fetch(
         "https://github.com/owner/repo/tree/fix#1/pkg",
         target(),
      );
      expect(calls).toHaveLength(1);
      expect(calls[0]["--branch"]).toBe("fix#1");
   });

   it("never hands git a location with userinfo", async () => {
      const urls: string[] = [];
      const git = (() => ({
         clone(
            url: string,
            _dir: string,
            _options: unknown,
            callback: (err: Error | null) => void,
         ) {
            urls.push(url);
            callback(null);
         },
      })) as unknown as typeof simpleGit;
      await new GitPackageSource(git).fetch(
         "https://x-access-token:s3cr3t@github.com/owner/repo",
         target(),
      );
      expect(urls).toEqual(["https://github.com/owner/repo"]);
   });
});

describe("assertNoGitHubQuery", () => {
   it("refuses a GitHub location with a query, naming it without the query or userinfo and the /tree/<ref> form", () => {
      for (const location of [
         "https://github.com/owner/repo?ref=v1.2",
         "https://github.com/owner/repo/tree/main/pkg?x=1",
         "https://x-access-token:s3cr3t@github.com/owner/repo?ref=v1.2",
         "git@github.com:owner/repo?ref=v1.2",
      ]) {
         let message = "";
         try {
            assertNoGitHubQuery(location);
         } catch (error) {
            message = (error as Error).message;
         }
         expect(message).toContain("takes no query");
         expect(message).toContain("tree/<ref>");
         expect(message).not.toContain("ref=v1.2");
         expect(message).not.toContain("s3cr3t");
      }
   });

   it("refuses a GitHub location with a query however its scheme and host are cased", () => {
      for (const location of [
         "HTTPS://GitHub.com/owner/repo?ref=v1.2",
         "https://GITHUB.COM/owner/repo/tree/main?x=1",
         "git@GitHub.com:owner/repo?ref=v1.2",
      ]) {
         expect(() => assertNoGitHubQuery(location), location).toThrow(
            "A GitHub package location takes no query",
         );
      }
   });

   it("names a location with a `#` in its ref whole, cutting only at the query", () => {
      expect(() =>
         assertNoGitHubQuery("https://u:p@github.com/o/r/tree/fix#1/pkg?x=1"),
      ).toThrow('"https://github.com/o/r/tree/fix#1/pkg"');
   });

   it("lets a `#`, a plain location and a non-GitHub location with a query through", () => {
      for (const location of [
         "https://github.com/owner/repo/tree/fix#1/pkg",
         "https://github.com/owner/repo",
         "git@github.com:owner/repo",
         "https://signed.example.test/sales.zip?sig=abc",
      ]) {
         expect(() => assertNoGitHubQuery(location)).not.toThrow();
      }
   });
});

describe("GitPackageSource cancellation", () => {
   it("kills the clone's git process when the load is cancelled, and fails with why", async () => {
      // simple-git kills the child and fails the clone when its `abort`
      // signal fires; this stand-in does the same.
      let given: AbortSignal | undefined;
      let cloning!: () => void;
      const cloneStarted = new Promise<void>((r) => (cloning = r));
      const factory = (options: { abort?: AbortSignal }) => ({
         clone(
            _url: string,
            _dir: string,
            _options: unknown,
            callback: (err: Error | null) => void,
         ) {
            given = options.abort;
            options.abort?.addEventListener("abort", () =>
               callback(new Error("GitPluginError: Abort signal received")),
            );
            cloning();
         },
      });
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "git-source-"));
      const controller = new AbortController();
      const why = new Error("the load's deadline passed");
      try {
         const fetching = new GitPackageSource(
            factory as unknown as typeof simpleGit,
         ).fetch("https://github.com/owner/repo", path.join(dir, "pkg"), {
            signal: controller.signal,
         });
         // The clone is running, however long the directory setup took.
         await cloneStarted;
         expect(given).toBe(controller.signal);
         controller.abort(why);
         await expect(fetching).rejects.toBe(why);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});
