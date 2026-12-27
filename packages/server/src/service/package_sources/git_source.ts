// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import * as fs from "fs";
import { isGitEnvKey } from "@simple-git/argv-parser";
import type { simpleGit } from "simple-git";
import { BadRequestError } from "../../errors";
import { logger } from "../../logger";
import { redactLocation } from "../../redaction";
import { inheritedEnv } from "../../settings/external";
import {
   assertSafeEnvironmentPath,
   safeJoinUnderRoot,
} from "../../path_safety";
import { extractErrorDataFromError } from "../connections/db_utils";
import {
   CloneProgressReporter,
   cloneProgressLabel,
   GIT_CLONE_OPTIONS,
   stripGitProgressNoise,
} from "./clone_progress";
import type { FetchFailureClass } from "./https_fetch";
import { gitHubHost, gitHubTreeRef, parseGitHubUrl } from "./github_url";
import {
   asFetchFailure,
   nothingAt,
   type PackageFetched,
   type PackageFetchOptions,
   type PackageSource,
} from "./types";

/**
 * The variables simple-git refuses when they are set explicitly on `.env()`
 * (its allowEnvironment guard: `GIT_*` and what `isGitEnvKey` lists, such as
 * `EDITOR`). It strips the ambient ones itself, so git never saw them.
 */
const isSimpleGitGuarded = (name: string): boolean => {
   const key = name.toLowerCase().trim();
   return key.startsWith("git_") || isGitEnvKey(key);
};

/** A `git@github.com:...` location, or an https one on github.com or www.github.com, with no userinfo: a location that names a user is a signed download, which an archive is read as. */
export function isGitHubURL(location: string): boolean {
   return gitHubHost(location)?.userinfo === false;
}

/**
 * What git says of the remote, read line by line and only in the shapes git
 * itself prints, never in a path of this disk: the clone is always https, so a
 * `Permission denied` or an `Authentication failed.md` in a file name is the
 * server's own failure and stays a 500. A host that does not resolve is
 * unreachable: the clone host is always github.com, so the lookup that failed is
 * this server's own.
 */
const GIT_REFUSED_LINE =
   /^(?:remote: Repository not found|fatal: repository '[^']*' not found|fatal: could not read (?:Username|Password) for |fatal: Authentication failed for )/;
/** Git hands curl's text on after these prefixes (`unable to access` names the URL first). */
const GIT_TRANSPORT_LINE =
   /^(?:fatal: unable to access '[^']*': |error: RPC failed; )(.*)$/;
const GIT_UNREACHABLE_LINE =
   /^fatal: (?:early EOF|the remote end hung up unexpectedly)/;
const CURL_REFUSED = /returned error: (?:401|403|404)\b/;
const CURL_UNREACHABLE =
   /Failed to connect|Connection (?:reset|timed out|refused)|Operation timed out|Could not resolve host|Resolving timed out|Empty reply from server|HTTP\/2 stream \d+ was not closed cleanly|server certificate verification failed|SSL certificate problem|SSL peer certificate or SSH remote key was not OK|SSL_(?:connect|read|write)|GnuTLS|gnutls_|TLS connect error|returned error: (?:408|429|5\d\d)\b/i;

/** One line of git's output as the contract places it; undefined when it says nothing of the remote. */
function cloneLineFailure(line: string): FetchFailureClass | undefined {
   if (GIT_REFUSED_LINE.test(line)) return "refused";
   if (GIT_UNREACHABLE_LINE.test(line)) return "unreachable";
   const transport = GIT_TRANSPORT_LINE.exec(line);
   if (!transport) return undefined;
   if (CURL_REFUSED.test(transport[1])) return "refused";
   // A failed RPC is a transfer that did not complete, whatever curl added.
   return CURL_UNREACHABLE.test(transport[1]) || line.startsWith("error: RPC")
      ? "unreachable"
      : undefined;
}

/** A failed clone as the contract answers it (424 refused, 502 unreachable); git text it cannot place is rethrown as it was. */
function asCloneFailure(
   repoUrl: string,
   signal: AbortSignal | undefined,
): (error: unknown) => never {
   const fail = asFetchFailure(repoUrl, signal);
   return (error) => {
      const lines = (error instanceof Error ? error.message : "")
         .split(/\r?\n/)
         .map(cloneLineFailure);
      const failure = lines.includes("refused")
         ? "refused"
         : lines.includes("unreachable")
           ? "unreachable"
           : undefined;
      if (failure === undefined) throw error;
      return fail(error, failure);
   };
}

/**
 * Refuses a GitHub location with a query, which the configured grouping and a publish check before the location is parsed.
 * A ref is written `/tree/<ref>` (spelled in the message without a leading slash, which a
 * caller-visible message would read as a path), and a git ref cannot contain `?`, so a `?` is a
 * query that would otherwise be dropped (serving the default branch), read as part of a path, or
 * echoed by git in its errors. `#` is left alone: it can be in a ref.
 */
export function assertNoGitHubQuery(location: string): void {
   if (!gitHubHost(location) || !location.includes("?")) return;
   const named = redactLocation(location, { userinfoOnly: true }).split("?")[0];
   throw new BadRequestError(
      `A GitHub package location takes no query: "${named}". Name a branch or tag as owner/repo/tree/<ref>.`,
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
      location: string,
      absoluteDirPath: string,
      opts?: Pick<PackageFetchOptions, "progress" | "signal">,
   ): Promise<PackageFetched> {
      // Git echoes the URL it is given in its errors, so a query is refused and userinfo is stripped.
      assertNoGitHubQuery(location);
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
            })
               // The failure classes below match git's English text, whatever the host's locale.
               .env(inheritedEnv({ LC_ALL: "C" }, isSimpleGitGuarded))
               .clone(repoUrl, absoluteDirPath, options, (err) => {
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
