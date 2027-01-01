// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { fileURLToPath, pathToFileURL } from "url";

/**
 * The key a `files` overlay holds a file under, for the file at `url` (the
 * URL the compiler asks a reader for) or at an absolute path. Every file URL
 * is put in `pathToFileURL`'s form first: a hand-built `file://${path}`
 * escapes `%`, `#` and `?` differently and does not hold a Windows drive, so
 * the same file would otherwise have two keys.
 */
export function overlayKey(url: URL | string): string {
   const parsed = typeof url === "string" ? new URL(url) : url;
   if (parsed.protocol !== "file:") return parsed.href;
   try {
      return pathToFileURL(fileURLToPath(parsed)).href;
   } catch {
      return parsed.href;
   }
}

/** {@link overlayKey}, or `url` as it is where it is no URL. */
export function fileKey(url: string): string {
   try {
      return overlayKey(url);
   } catch {
      return url;
   }
}

/**
 * Whether two URLs name one file. Malloy keeps the URL of the file it compiles as
 * given and writes that of an import decoded, and `new URL` and `pathToFileURL` escape
 * different characters (`~`, `[`, `]`), so the texts alone do not say.
 */
export function sameFileURL(a: string, b: string): boolean {
   return a === b || fileKey(a) === fileKey(b);
}

/** {@link overlayKey} of the file at absolute path `filePath`. */
export function overlayKeyOfPath(filePath: string): string {
   return pathToFileURL(filePath).href;
}

/** `files` (by URL) as an overlay, each keyed by {@link overlayKey}. */
export function keyedOverlay(
   files: Iterable<readonly [string, string]>,
): Map<string, string> {
   return new Map([...files].map(([url, text]) => [overlayKey(url), text]));
}
