// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { simpleGit } from "simple-git";
import { GitPackageSource } from "./git_source";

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
