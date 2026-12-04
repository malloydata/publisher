// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The suffixes a declaring-file variant names its copy of the declaring
 * file by (`<file><copySuffix>`, declaring_file_variant.ts): the copy holds
 * the file's other names, so a compile reads it as the file it copies (an
 * extract's re-root included, model_runtime.ts).
 */
export const VIEW_AUTHOR_COPY_SUFFIX = ".view-author.malloy";
export const ROLLUP_COPY_SUFFIX = ".rollup-copy.malloy";
export const ROLLUP_AUTHOR_COPY_SUFFIX = ".rollup-author.malloy";

const COPY_SUFFIXES = [
   VIEW_AUTHOR_COPY_SUFFIX,
   ROLLUP_COPY_SUFFIX,
   ROLLUP_AUTHOR_COPY_SUFFIX,
];

/**
 * The package-relative path of the file a variant's copy at `relative`
 * copies, or `relative` itself when it is no such copy.
 */
export function copiedFileOf(relative: string): string {
   for (const suffix of COPY_SUFFIXES) {
      if (relative.endsWith(suffix)) {
         const copied = relative.slice(0, -suffix.length);
         if (copied.endsWith(".malloy")) return copied;
      }
   }
   return relative;
}
