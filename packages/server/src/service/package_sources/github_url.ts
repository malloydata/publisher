// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one host rule for a GitHub location, which every reader of one applies:
 * `git@github.com:` in any case, or an https URL whose parsed host is
 * github.com or www.github.com (any case, one trailing dot) at port 443 or none.
 * Userinfo is reported, not judged: a location that names a user is a signed download,
 * which an archive is read as.
 */
export function gitHubHost(
   location: string,
): { userinfo: boolean } | undefined {
   if (/^git@github\.com:/i.test(location)) return { userinfo: false };
   try {
      const url = new URL(location.replace(/[\t\n\r]/g, ""));
      if (
         url.protocol === "https:" &&
         /^(?:www\.)?github\.com$/.test(url.hostname.replace(/\.$/, "")) &&
         url.port === ""
      ) {
         return { userinfo: url.username !== "" || url.password !== "" };
      }
   } catch {
      // Not a URL: not GitHub's.
   }
   return undefined;
}

/**
 * The last `/segment` of the run of non-empty path segments at the start of
 * `afterRepo`, or undefined (the capture semantics of a `(\/[^/]+)*` group).
 */
function lastGitHubPathSegment(afterRepo: string): string | undefined {
   if (!afterRepo.startsWith("/")) return undefined;
   const run: string[] = [];
   for (const seg of afterRepo.slice(1).split("/")) {
      if (seg === "") break;
      run.push(seg);
   }
   return run.length > 0 ? `/${run[run.length - 1]}` : undefined;
}

/**
 * Parse a GitHub package location into owner, repo, and (optionally) the
 * subdirectory path segment.
 *
 * String ops rather than a `(\/[^/]+)*` regex, which backtracks
 * polynomially (ReDoS) on a user-supplied location. `packagePath` is only the
 * LAST path segment after the repo, a quirk callers rely on;
 * environment_store.spec.ts fuzzes this against the reference regexes.
 */
export function parseGitHubUrl(
   githubUrl: string,
): { owner: string; repoName: string; packagePath?: string } | null {
   // Only a GitHub location, by the one host rule: nothing else is cloned as GitHub's.
   if (!gitHubHost(githubUrl)) return null;
   // HTTPS: https://github.com/owner/repo/tree/branch/subdir, as redacted (no userinfo).
   const httpsMatch =
      /^https:\/\/(?:www\.)?github\.com\.?(?::443)?\/([^/]+)\/([^/]+)/i.exec(
         githubUrl,
      );
   if (httpsMatch) {
      const afterRepo = githubUrl.slice(httpsMatch[0].length);
      return {
         owner: httpsMatch[1],
         repoName: httpsMatch[2],
         packagePath: lastGitHubPathSegment(afterRepo),
      };
   }

   // SSH: git@github.com:owner/repo(.git)?(/subdir)*, $-anchored: a trailing
   // slash or empty segment fails the parse.
   const SSH_PREFIX = "git@github.com:";
   if (githubUrl.slice(0, SSH_PREFIX.length).toLowerCase() === SSH_PREFIX) {
      const rest = githubUrl.slice(SSH_PREFIX.length);
      const firstSlash = rest.indexOf("/");
      if (firstSlash > 0) {
         const owner = rest.slice(0, firstSlash);
         const afterOwner = rest.slice(firstSlash + 1);
         const secondSlash = afterOwner.indexOf("/");
         const repoSeg =
            secondSlash === -1 ? afterOwner : afterOwner.slice(0, secondSlash);
         const afterRepo =
            secondSlash === -1 ? "" : afterOwner.slice(secondSlash);
         // A repo segment containing whitespace is not a GitHub URL.
         if (repoSeg.length > 0 && !/\s/.test(repoSeg)) {
            const repoName =
               repoSeg.length > 4 && repoSeg.endsWith(".git")
                  ? repoSeg.slice(0, -4)
                  : repoSeg;
            if (afterRepo === "") {
               return { owner, repoName };
            }
            const segments = afterRepo.slice(1).split("/");
            // $-anchored: every trailing segment must be non-empty.
            if (!segments.includes("")) {
               return {
                  owner,
                  repoName,
                  packagePath: `/${segments[segments.length - 1]}`,
               };
            }
         }
      }
   }

   return null;
}

/**
 * The ref a `https://github.com/<owner>/<repo>/tree/<ref>[/...]` location
 * names, or undefined when it names none. The ref is one path segment, so a
 * branch or tag with a `/` in its name is not addressable this way.
 */
export function gitHubTreeRef(location: string): string | undefined {
   const match =
      /^https:\/\/(?:www\.)?github\.com\.?(?::443)?\/[^/]+\/[^/]+\/tree\/([^/]+)/i.exec(
         location,
      );
   return match ? match[1] : undefined;
}
