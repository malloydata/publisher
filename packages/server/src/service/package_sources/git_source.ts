// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import * as fs from "fs";
import type { simpleGit } from "simple-git";
import { BadRequestError } from "../../errors";
import { logger } from "../../logger";
import { redactLocation } from "../../redaction";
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
import {
   asFetchFailure,
   nothingAt,
   type PackageFetchOptions,
   type PackageSource,
} from "./types";

/**
 * A `git@github.com:...` location, or an https one on github.com, by its
 * parsed host (any case, one trailing dot, port 443 or none) and with no userinfo: a location that names
 * a user is a signed download, which an archive is read as.
 */
export function isGitHubURL(location: string): boolean {
   if (location.startsWith("git@github.com:")) return true;
   try {
      const url = new URL(location.replace(/[\t\n\r]/g, ""));
      // The one host rule (github_url.ts reads the same): any case, one trailing dot, port 443.
      return (
         url.protocol === "https:" &&
         url.hostname.replace(/\.$/, "") === "github.com" &&
         url.port === "" &&
         url.username === "" &&
         url.password === ""
      );
   } catch {
      return location.startsWith("https://github.com/");
   }
}

/**
 * What git says of the remote, never of this disk: the clone is always https, so a `Permission denied` or an
 * `SSL`/`TLS` in a path is the server's own failure and stays a 500. A host that does not resolve is refused
 * as an https one is (a wrong host, which a retry does not mend).
 */
const CLONE_REFUSED =
   /Repository not found|repository '[^']*' not found|could not read Username|terminal prompts disabled|Authentication failed|returned error: (?:401|403|404)|Could not resolve host/i;
const CLONE_UNREACHABLE =
   /Failed to connect|Connection (?:reset|timed out|refused)|Operation timed out|RPC failed|early EOF|remote end hung up|returned error: (?:408|429|5\d\d)|SSL certificate problem|SSL_(?:connect|read|write)|GnuTLS|TLS connect error/i;

/** A failed clone as the contract answers it (424 refused, 502 unreachable); git text it cannot place is rethrown as it was. */
function asCloneFailure(
   repoUrl: string,
   signal: AbortSignal | undefined,
): (error: unknown) => never {
   const fail = asFetchFailure(repoUrl, signal);
   return (error) => {
      const text = error instanceof Error ? error.message : "";
      const status = CLONE_REFUSED.test(text)
         ? 403
         : CLONE_UNREACHABLE.test(text)
           ? 503
           : undefined;
      if (status === undefined) throw error;
      return fail(
         Object.assign(new Error("git clone failed", { cause: error }), {
            status,
         }),
      );
   };
}

const GITHUB_LOCATION =
   /^(?:https:\/\/(?:[^/?#]*@)?github\.com\/|git@github\.com:)/i;

/**
 * Refuses a location with a query, whatever its host. A ref is written `/tree/<ref>` (spelled in the
 * message without a leading slash, which a caller-visible message would read as a path), and a git
 * ref cannot contain `?`, so a `?` is a query that would otherwise be dropped (serving
 * the default branch), read as part of a path, or echoed by git in its errors.
 * `#` is left alone: it can be in a ref.
 */
function refuseQuery(location: string): void {
   if (!location.includes("?")) return;
   const named = redactLocation(location, { userinfoOnly: true }).split("?")[0];
   throw new BadRequestError(
      GITHUB_LOCATION.test(location)
         ? `A GitHub package location takes no query: "${named}". Name a branch or tag as owner/repo/tree/<ref>.`
         : `A package location takes no query: "${named}". An https location whose path does not end in .zip is cloned as a GitHub repository, which takes none; name a branch or tag as owner/repo/tree/<ref>.`,
   );
}

/** {@link refuseQuery} for a location on github.com: the configured grouping and a publish call it before the location is parsed. */
export function assertNoGitHubQuery(location: string): void {
   if (GITHUB_LOCATION.test(location)) refuseQuery(location);
}

/**
 * A shallow clone of a GitHub repository, with the package subdirectory (the
 * last path segment after the repo) hoisted to the target's root.
 */
export class GitPackageSource implements PackageSource {
   /** `git` is the simple-git factory; a test injects a fake. */
   constructor(private readonly git: typeof simpleGit) {}

   async fetch(
      location: string,
      absoluteDirPath: string,
      opts?: Pick<PackageFetchOptions, "progress" | "signal">,
   ): Promise<void> {
      // Every location here is cloned as GitHub's (parseGitHubUrl matches the host anywhere), and git echoes the URL
      // it is given in its errors, so a query is refused whatever the host and userinfo is stripped.
      refuseQuery(location);
      const githubUrl = redactLocation(location, { userinfoOnly: true });
      const progressContext = opts?.progress;
      const signal = opts?.signal;
      signal?.throwIfAborted();
      assertSafeEnvironmentPath(absoluteDirPath);
      // Clone the whole repo, then hoist the package subdirectory (if any).
      const githubInfo = parseGitHubUrl(githubUrl);
      if (!githubInfo) {
         throw new BadRequestError(
            `Invalid GitHub URL: ${redactLocation(location)}`,
         );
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
            return asCloneFailure(repoUrl, signal)(err);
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
            return asCloneFailure(repoUrl, signal)(fallbackErr);
         }
      }

      if (!cleanPackagePath) {
         logger.info(
            `Successfully cloned entire repository to: ${absoluteDirPath}`,
         );
         return;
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
         logger.error(
            `Package path "${cleanPackagePath}" does not exist in the cloned repository.`,
         );
         throw nothingAt(githubUrl);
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
   }
}
