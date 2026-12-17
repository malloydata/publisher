// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import * as path from "path";

import { BadRequestError } from "./errors";

/**
 * Directory-traversal defenses for paths built from request data, in two
 * layers: the `assertSafe*` allowlists reject hostile input (400) at the entry
 * of every public service method, and `safeJoinUnderRoot` resolves and
 * contains at the sink, so a caller that forgets the first still cannot
 * escape. Both are shapes CodeQL's `js/path-injection` recognises.
 */

// One segment. No leading `.`, so the server's own dirs under an environment
// (`.staging`, `.retired`, `.legacy`, `.install-records`,
// `.storage-destinations`) and editor/VCS dirs cannot be addressed by name,
// and the watch-mode watcher can skip them as no package's.
const SAFE_NAME_RE = /^(?!\.\.?$)(?!\.)[A-Za-z0-9._-]{1,255}$/;

const MAX_MODEL_PATH_LEN = 1024;

// An environment path is server-controlled, but CodeQL treats it as tainted;
// this regex plus the `..`/NUL/length checks is the barrier it recognises.
// Printable ASCII, absolute POSIX or Windows.
const SAFE_ENVIRONMENT_PATH_RE = /^(?:\/|[A-Za-z]:[\\/])[\x20-\x7E]*$/;
const MAX_ENVIRONMENT_PATH_LEN = 4096;

/**
 * The key a name is locked by: its folded form. A package's or an
 * environment's folder is named after it, and on a case-insensitive file
 * system (macOS, Windows) `Sales` and `sales` are one folder, so the locks
 * over it must be one lock. Names are ASCII (SAFE_NAME_RE), so lower case is
 * the whole fold.
 */
export function lockKeyOf(name: string): string {
   return name.toLowerCase();
}

/**
 * The name in `existing` that differs from `name` only in letter case, if
 * any. An environment's directory is named after it, so on a case-insensitive
 * file system (macOS, Windows) the two resolve to one directory.
 */
export function caseVariantOf(
   name: string,
   existing: Iterable<string>,
): string | undefined {
   const folded = name.toLowerCase();
   for (const other of existing) {
      if (other !== name && other.toLowerCase() === folded) return other;
   }
   return undefined;
}

/**
 * The first two names in `names` that differ only in letter case, if any: a
 * pair of packages that would share one folder on a case-insensitive file
 * system (SD-A6).
 */
export function caseVariantPairOf(
   names: Iterable<string>,
): [string, string] | undefined {
   const seen = new Map<string, string>();
   for (const name of names) {
      const earlier = seen.get(name.toLowerCase());
      if (earlier !== undefined && earlier !== name) return [earlier, name];
      seen.set(name.toLowerCase(), name);
   }
   return undefined;
}

/**
 * Reject an environment name that differs only in case from one in
 * `existing`: on a case-insensitive file system both would resolve to one
 * directory, and share its files.
 */
export function assertNoCaseVariantEnvironment(
   name: string,
   existing: Iterable<string>,
): void {
   const variant = caseVariantOf(name, existing);
   if (variant !== undefined) {
      throw new BadRequestError(
         `Environment name "${name}" differs only in letter case from the ` +
            `existing environment "${variant}". Environment names must ` +
            `differ in more than case; choose another name.`,
      );
   }
}

/**
 * Reject a request body whose `name` names another `kind` than the URL does:
 * a write applies only to the resource its URL names, which is what a gateway
 * authorizes by. A body that omits `name`, or repeats the URL's, passes.
 */
export function assertBodyNamesPath(
   kind: "environment" | "connection",
   pathName: string,
   body: unknown,
): void {
   const bodyName =
      body !== null && typeof body === "object"
         ? (body as { name?: unknown }).name
         : undefined;
   if (bodyName === undefined || bodyName === pathName) return;
   if (typeof bodyName !== "string") {
      throw new BadRequestError(`The body's name must be a string.`);
   }
   throw new BadRequestError(
      `The body names ${kind} ${JSON.stringify(bodyName)}, but the URL names ` +
         `${JSON.stringify(pathName)}. A ${kind} write applies only to the ` +
         `${kind} its URL names, and cannot rename it.`,
   );
}

/** Whether `name` is a plausible single-segment package name. */
export function isSafePackageName(name: unknown): name is string {
   return typeof name === "string" && SAFE_NAME_RE.test(name);
}

/** Reject anything that is not a plausible single-segment package name. */
export function assertSafePackageName(
   packageName: unknown,
): asserts packageName is string {
   if (!isSafePackageName(packageName)) {
      throw new BadRequestError(
         `Invalid package name: must be 1-255 characters of letters, digits, "-", "_", or "." and must not start with "."`,
      );
   }
}

/**
 * Reject anything that is not a relative model path inside a package: forward
 * slashes only, no absolute path, NUL, empty, dot or dot-prefixed segment.
 */
export function assertSafeRelativeModelPath(
   modelPath: unknown,
): asserts modelPath is string {
   if (
      typeof modelPath !== "string" ||
      modelPath.length === 0 ||
      modelPath.length > MAX_MODEL_PATH_LEN ||
      modelPath.includes("\0") ||
      modelPath.includes("\\") ||
      path.isAbsolute(modelPath) ||
      modelPath.startsWith("/")
   ) {
      throw new BadRequestError(`Invalid model path`);
   }

   const segments = modelPath.split("/");
   for (const segment of segments) {
      if (segment === "" || segment === "." || segment === "..") {
         throw new BadRequestError(`Invalid model path`);
      }
      if (segment.startsWith(".")) {
         throw new BadRequestError(`Invalid model path`);
      }
   }
}

/**
 * Reject anything that does not look like a server-controlled absolute path.
 * Applied at the `Environment` constructor so every downstream join sees an
 * allowlisted value.
 */
export function assertSafeEnvironmentPath(
   environmentPath: unknown,
): asserts environmentPath is string {
   if (typeof environmentPath !== "string") {
      throw new BadRequestError(`Invalid environment path: must be a string`);
   }
   if (
      environmentPath.length === 0 ||
      environmentPath.length > MAX_ENVIRONMENT_PATH_LEN
   ) {
      throw new BadRequestError(`Invalid environment path: bad length`);
   }
   if (environmentPath.indexOf("\0") !== -1) {
      throw new BadRequestError(`Invalid environment path: contains NUL byte`);
   }
   // This exact shape is what CodeQL recognises as a traversal guard.
   if (environmentPath.indexOf("..") !== -1) {
      throw new BadRequestError(
         `Invalid environment path: contains ".." traversal segment`,
      );
   }
   if (!SAFE_ENVIRONMENT_PATH_RE.test(environmentPath)) {
      throw new BadRequestError(
         `Invalid environment path: must be an absolute path of printable ASCII characters`,
      );
   }
}

/**
 * Resolve `root` joined with `segments` and throw `BadRequestError` unless the
 * result is `root` or inside it. Lexical only (symlinks are not resolved), and
 * the second line of defense: validate user segments first.
 */
export function safeJoinUnderRoot(root: string, ...segments: string[]): string {
   const resolvedRoot = path.resolve(root);
   const joined = path.resolve(resolvedRoot, ...segments);
   const rootWithSep = resolvedRoot.endsWith(path.sep)
      ? resolvedRoot
      : resolvedRoot + path.sep;
   if (joined !== resolvedRoot && !joined.startsWith(rootWithSep)) {
      throw new BadRequestError(`Resolved path is outside of root`);
   }
   return joined;
}

/**
 * Whether a path relative to the package root steps outside it: `..` itself or
 * a path that starts with `..` as a whole segment. A name that merely begins
 * with two dots (`..prompts`) is an ordinary name and stays inside.
 */
export function stepsOutside(within: string): boolean {
   return (
      within === ".." ||
      within.startsWith(`..${path.sep}`) ||
      path.isAbsolute(within)
   );
}
