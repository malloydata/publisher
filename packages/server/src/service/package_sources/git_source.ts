// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import * as fs from "fs";
import type { simpleGit } from "simple-git";
import { logger } from "../../logger";
import {
   assertSafeEnvironmentPath,
   safeJoinUnderRoot,
} from "../../path_safety";
import { extractErrorDataFromError } from "../db_utils";
import {
   CloneProgressReporter,
   cloneProgressLabel,
   GIT_CLONE_OPTIONS,
   stripGitProgressNoise,
} from "./clone_progress";
import { gitHubTreeRef, parseGitHubUrl } from "./github_url";
import type {
   PackageFetched,
   PackageFetchOptions,
   PackageSource,
} from "./types";

/** A `https://github.com/...` or `git@github.com:...` location. */
export function isGitHubURL(location: string): boolean {
   return (
      location.startsWith("https://github.com/") ||
      location.startsWith("git@github.com:")
   );
}

/**
 * A shallow clone of a GitHub repository, with the package subdirectory (the
 * last path segment after the repo) hoisted to the target's root.
 */
export class GitPackageSource implements PackageSource {
   /** `git` is the simple-git factory; a test injects a fake. */
   constructor(private readonly git: typeof simpleGit) {}

   async fetch(
      githubUrl: string,
      absoluteDirPath: string,
      opts?: Pick<PackageFetchOptions, "progress" | "signal">,
   ): Promise<PackageFetched> {
      const progressContext = opts?.progress;
      const signal = opts?.signal;
      signal?.throwIfAborted();
      assertSafeEnvironmentPath(absoluteDirPath);
      // Clone the whole repo, then hoist the package subdirectory (if any).
      const githubInfo = parseGitHubUrl(githubUrl);
      if (!githubInfo) {
         throw new Error(`Invalid GitHub URL: ${githubUrl}`);
      }
      const { owner, repoName, packagePath } = githubInfo;
      // A `/tree/<ref>` location is cloned at that branch or tag; without one,
      // at the repository's default branch.
      const ref = gitHubTreeRef(githubUrl);
      const cloneOptions = ref
         ? { ...GIT_CLONE_OPTIONS, "--branch": ref }
         : GIT_CLONE_OPTIONS;
      // `packagePath` is captured with a leading `/`; strip it so the
      // value is a relative segment usable with `safeJoinUnderRoot`. A
      // location that is only the repository at a ref has no package path:
      // its last segment is the ref.
      const repositoryAtRef =
         ref !== undefined && /\/tree\/[^/]+\/?$/.test(githubUrl);
      const cleanPackagePath = repositoryAtRef
         ? ""
         : (packagePath?.replace("/tree/main", "") || "").replace(/^\/+/, "");

      await fs.promises.rm(absoluteDirPath, {
         recursive: true,
         force: true,
      });
      await fs.promises.mkdir(absoluteDirPath, { recursive: true });
      const repoUrl = `https://github.com/${owner}/${repoName}`;
      const clone = (options: typeof cloneOptions) => {
         const reporter = new CloneProgressReporter(
            cloneProgressLabel(`${owner}/${repoName}`, progressContext),
         );
         return new Promise<void>((resolve, reject) => {
            this.git({
               progress: (event) => reporter.onProgress(event),
               // Kills the clone's git process when the load is cancelled.
               ...(signal ? { abort: signal } : {}),
            }).clone(repoUrl, absoluteDirPath, options, (err) => {
               reporter.done();
               if (signal?.aborted) {
                  reject(signal.reason);
                  return;
               }
               if (err) {
                  err.message = stripGitProgressNoise(err.message);
                  if (err.stack) {
                     // V8 captures the message into the stack at construction,
                     // so the spew survives there unless stripped too.
                     err.stack = stripGitProgressNoise(err.stack);
                  }
                  reject(err);
                  return;
               }
               resolve();
            });
         });
      };

      // The ref the files come from, for a location that names one.
      let gitRef = ref;
      try {
         await clone(cloneOptions);
      } catch (err) {
         // git clones a branch or a tag by name, never a commit. A location
         // naming a ref the repository does not have (a commit, a deleted
         // branch, `tree/main` on a repository whose default is `master`)
         // loaded from the default branch before refs were honored, and still
         // does, with a warning.
         if (signal?.aborted) throw signal.reason;
         const notFound =
            ref !== undefined &&
            err instanceof Error &&
            /Remote branch .* not found/.test(err.message);
         if (!notFound) {
            logger.error(
               `Failed to clone GitHub repository "${repoUrl}"`,
               extractErrorDataFromError(err),
            );
            throw err;
         }
         logger.warn(
            `"${ref}" in ${githubUrl} is not a branch or a tag of ${owner}/${repoName}; serving its default branch instead`,
         );
         await fs.promises.rm(absoluteDirPath, {
            recursive: true,
            force: true,
         });
         await fs.promises.mkdir(absoluteDirPath, { recursive: true });
         try {
            await clone(GIT_CLONE_OPTIONS);
         } catch (fallbackErr) {
            logger.error(
               `Failed to clone GitHub repository "${repoUrl}"`,
               extractErrorDataFromError(fallbackErr),
            );
            throw fallbackErr;
         }
         gitRef = await clonedBranch(absoluteDirPath);
      }
      const fetched: PackageFetched = gitRef !== undefined ? { gitRef } : {};

      if (!cleanPackagePath) {
         logger.info(
            `Successfully cloned entire repository to: ${absoluteDirPath}`,
         );
         return fetched;
      }

      // Replace the clone with the subdirectory's contents, e.g.
      // <dir>/imdb/publisher.json becomes <dir>/publisher.json.
      const packageFullPath = safeJoinUnderRoot(
         absoluteDirPath,
         cleanPackagePath,
      );

      const packageExists = await fs.promises
         .access(packageFullPath)
         .then(() => true)
         .catch(() => false);

      if (!packageExists) {
         throw new Error(
            `Package path "${cleanPackagePath}" does not exist in the cloned repository.`,
         );
      }

      const dirContents = await fs.promises.readdir(absoluteDirPath);
      for (const entry of dirContents) {
         if (entry !== cleanPackagePath.replace(/^\/+/, "").split("/")[0]) {
            await fs.promises.rm(safeJoinUnderRoot(absoluteDirPath, entry), {
               recursive: true,
               force: true,
            });
         }
      }

      const packageContents = await fs.promises.readdir(packageFullPath);
      for (const entry of packageContents) {
         await fs.promises.rename(
            safeJoinUnderRoot(packageFullPath, entry),
            safeJoinUnderRoot(absoluteDirPath, entry),
         );
      }

      await fs.promises.rm(packageFullPath, { recursive: true, force: true });
      return fetched;
   }
}

/**
 * The branch a clone checked out, read from its `.git/HEAD`
 * (`ref: refs/heads/<branch>`): a clone with no `--branch` checks out the
 * repository's default branch. `HEAD` when it cannot be read.
 */
async function clonedBranch(cloneDir: string): Promise<string> {
   const head = await fs.promises
      .readFile(safeJoinUnderRoot(cloneDir, ".git", "HEAD"), "utf8")
      .catch(() => "");
   return /^ref: refs\/heads\/(.+)$/m.exec(head)?.[1]?.trim() || "HEAD";
}
