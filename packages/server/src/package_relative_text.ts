// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A message with every mention of a package's directory on this server, as a
 * path or a `file:` URL, made package-relative: `/srv/data/env/pkg/m.malloy`
 * and `file:///srv/data/env/pkg/m.malloy` both read `m.malloy`, and the
 * directory itself reads `pkg`. A compile error names the file it failed in
 * by the URL it was loaded from, and an API-visible message (a run's failure
 * or recompute reason, a load error) must not tell its reader where the
 * server keeps its files.
 *
 * Every spelling a Windows server produces is found too: backslashes or
 * forward slashes, a drive letter in either case (`C:\…`, `c:/…`), and a
 * `file:///C:/…` URL with the drive's colon plain or encoded (`C%3A`). A
 * relative path is written `/`-separated on every platform, as the package's
 * model paths are.
 *
 * Pure but for the `realpath` of the package directory (macOS's `/var` is
 * `/private/var`; a Windows short name is expanded), read only for the host's
 * own path module. Text that names no part of the directory is returned as it
 * is.
 */

import * as fs from "fs";
import * as path from "path";
import { pathToFileURL } from "url";
import { ExtractDeclarationsRefusedError, InputsRefusedError } from "./errors";
import { inPackageFolder } from "./service/core/compile_root";

/** The parts of a path module this reads; `path.win32` in a test. */
type PathModule = Pick<
   typeof path,
   "resolve" | "basename" | "sep" | "isAbsolute"
>;

/** `text` with `packagePath` and everything under it named package-relative. */
export function packageRelativeText(
   text: string,
   packagePath: string,
   pathModule: PathModule = path,
): string {
   if (!text || !packagePath) return text;
   text = inPackageFolder(text, packagePath);
   const windows = pathModule.sep === "\\";
   const roots = new Set<string>();
   const addRoot = (root: string) => {
      const trimmed = root.replace(/[\\/]+$/, "");
      if (trimmed !== "") roots.add(trimmed);
   };
   addRoot(packagePath);
   addRoot(pathModule.resolve(packagePath));
   if (pathModule === path) {
      for (const real of [fs.realpathSync, fs.realpathSync.native]) {
         try {
            addRoot(real(packagePath));
         } catch {
            // The directory is gone: its spellings as given are all there is.
         }
      }
   }
   const spellings = new Set<string>();
   for (const root of roots) {
      const slashed = root.split("\\").join("/");
      spellings.add(root);
      spellings.add(slashed);
      const urlPath = slashed.startsWith("/") ? slashed : `/${slashed}`;
      // A URL as its reader printed it: encoded, or decoded (a space).
      // Every spelling is wanted here, so these are built by hand.
      /* eslint-disable no-restricted-syntax */
      spellings.add(`file://${urlPath}`);
      spellings.add(`file://${encodeURI(urlPath)}`);
      // A drive's colon, encoded.
      if (/^\/[A-Za-z]:/.test(urlPath)) {
         spellings.add(
            `file://${encodeURI(urlPath).replace(/^\/([A-Za-z]):/, "/$1%3A")}`,
         );
      }
      /* eslint-enable no-restricted-syntax */
      if (pathModule === path && pathModule.isAbsolute(root)) {
         try {
            spellings.add(pathToFileURL(root).href);
         } catch {
            // Not a path this platform can spell as a URL.
         }
      }
   }
   const name = pathModule.basename(pathModule.resolve(packagePath));
   // A drive letter, and a Windows path's case, are not significant.
   const flags = windows ? "gi" : "g";
   // A path's tail. On POSIX a backslash is part of a name (`a\b.csv`)
   // except before a quote, so an escaped quote after the path (`'\''`, as
   // Malloy spells a string) stays outside it.
   const tail = windows
      ? "[^\\s'\"`<>|*?:]*"
      : "(?:[^\\s'\"`<>|*?:\\\\]|\\\\(?!'))*";
   // Longest first, so a URL is taken whole before the path inside it.
   let out = text;
   for (const spelling of [...spellings].sort((a, b) => b.length - a.length)) {
      // Not the tail of a longer path (`/a/srv/pkg` is not `/srv/pkg`).
      const root = `(?<![\\w./\\\\-])${escapeRegExp(spelling)}`;
      // A file under the directory: its path from there, `/`-separated.
      out = out.replace(
         new RegExp(`${root}[\\\\/](${tail})`, flags),
         // Windows separators read as `/`; a POSIX name keeps its backslash.
         (_whole, rest: string) =>
            windows ? rest.split("\\").join("/") : rest,
      );
      // The directory itself, where nothing under it is named: by its name.
      out = out.replace(new RegExp(`${root}(?![\\w.-])`, flags), name);
   }
   return out;
}

function escapeRegExp(text: string): string {
   return text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/** What a path outside the package reads as in a caller-visible message. */
export const OUTSIDE_PACKAGE = "<outside package>";

// A `file:` URL, to the end of its token.
const FILE_URL = /file:\/\/[^\s'"`<>|]+/gi;
// An absolute POSIX path of two or more segments, not the tail of a longer
// token (`a/b/c`, `../q/x`, `https://h/p`, `1/2/3` are not one).
const POSIX_ABSOLUTE = /(?<![\w.:/\\~@%+-])\/(?:[\w.@%+~-]+\/)+[\w.@%+~-]*/g;
// An absolute Windows path: a drive and a separator, or a UNC share.
const WINDOWS_ABSOLUTE =
   /(?<![\w.:/\\-])(?:[A-Za-z]:[\\/]|\\\\)(?:[^\s'"`<>|*?:\\/]+[\\/])*[^\s'"`<>|*?:\\/]*/g;

/**
 * `text` as a caller may read it: the package's own files package-relative
 * ({@link packageRelativeText}), and every other absolute path or `file:` URL
 * (another package, the environment's folder, the server root, a configured
 * location) replaced by {@link OUTSIDE_PACKAGE}. A message that reaches an API
 * caller must not tell them where this server keeps anything.
 */
export function callerVisibleText(
   text: string,
   packagePath: string | undefined,
   pathModule: PathModule = path,
): string {
   if (!text) return text;
   const relative = packagePath
      ? packageRelativeText(text, packagePath, pathModule)
      : text;
   return withoutAbsolutePaths(relative);
}

/** `text` with every absolute path and `file:` URL read {@link OUTSIDE_PACKAGE}. */
export function withoutAbsolutePaths(text: string): string {
   if (!text) return text;
   return text
      .replace(FILE_URL, OUTSIDE_PACKAGE)
      .replace(WINDOWS_ABSOLUTE, OUTSIDE_PACKAGE)
      .replace(POSIX_ABSOLUTE, OUTSIDE_PACKAGE);
}

/**
 * Rewrite `error`'s message in place with `rewrite`. An error whose message
 * cannot be written (frozen, or a getter) is left as it is: the rewrite must
 * never replace the error it describes with one of its own.
 */
export function rewriteErrorMessage(
   error: unknown,
   rewrite: (message: string) => string,
): void {
   if (!(error instanceof Error)) return;
   try {
      error.message = rewrite(error.message);
   } catch {
      // Not writable: the original error is the answer.
   }
}

/**
 * Run `load`, and if it throws, name the package's files package-relative in
 * the error's message, and any other server path as outside the package,
 * before rethrowing it. The one wrapper every package load goes through (a
 * boot, a reload, a published version, a staged publish), so no surface that
 * reports the failure (/status `loadErrors`, the package resource, a publish
 * or reload answer, MCP) can tell its reader where this server keeps its
 * files, and no load path can drift from another.
 */
export async function withPackageRelativeErrors<T>(
   packagePath: string,
   load: () => Promise<T>,
): Promise<T> {
   try {
      return await load();
   } catch (error) {
      const visible = (text: string) => callerVisibleText(text, packagePath);
      rewriteErrorMessage(error, visible);
      if (error instanceof InputsRefusedError && error.withFiles) {
         rewriteErrorMessage(error.withFiles, visible);
      }
      // An extract declaration's findings ride the error beside its message,
      // to /status: each names the package's files as the message does.
      if (error instanceof ExtractDeclarationsRefusedError) {
         Object.assign(error, {
            findings: error.findings.map((f) => ({
               ...f,
               message: visible(f.message),
               ...(f.detail !== undefined ? { detail: visible(f.detail) } : {}),
            })),
         });
      }
      throw error;
   }
}
