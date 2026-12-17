// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { simpleGit } from "simple-git";
import { GitPackageSource } from "./git_source";

/**
 * A simple-git stand-in: each clone answers with the next result. One that
 * succeeds checks out its `--branch`, or the default branch `trunk`.
 */
function fakeGit(results: (Error | null)[]) {
   const calls: Record<string, unknown>[] = [];
   const factory = () => ({
      clone(
         _url: string,
         dir: string,
         options: Record<string, unknown>,
         callback: (err: Error | null) => void,
      ) {
         calls.push(options);
         const result = results.shift() ?? null;
         if (result === null) {
            fs.mkdirSync(path.join(dir, ".git"), { recursive: true });
            fs.writeFileSync(
               path.join(dir, ".git", "HEAD"),
               `ref: refs/heads/${(options["--branch"] as string | undefined) ?? "trunk"}\n`,
            );
         }
         callback(result);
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
      const fetched = await new GitPackageSource(git).fetch(
         "https://github.com/owner/repo/tree/v0.18.9",
         target(),
      );
      expect(calls).toHaveLength(1);
      expect(calls[0]["--branch"]).toBe("v0.18.9");
      expect(fetched).toEqual({ gitRef: "v0.18.9" });
   });

   it("answers no ref for a location that names none", async () => {
      const { git } = fakeGit([null]);
      expect(
         await new GitPackageSource(git).fetch(
            "https://github.com/owner/repo",
            target(),
         ),
      ).toEqual({});
   });

   it("serves the default branch when the ref is not a branch or a tag", async () => {
      const { git, calls } = fakeGit([
         new Error("fatal: Remote branch main not found in upstream origin"),
         null,
      ]);
      const fetched = await new GitPackageSource(git).fetch(
         "https://github.com/owner/repo/tree/main",
         target(),
      );
      expect(calls).toHaveLength(2);
      expect(calls[1]["--branch"]).toBeUndefined();
      // The default branch it fell back to, for the version to record (#2225).
      expect(fetched).toEqual({ gitRef: "trunk" });
   });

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
