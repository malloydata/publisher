// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The suffixes a declaring-file variant names its copy of the declaring
 * file by (`<file><copySuffix>`, declaring_file_variant.ts): the copy holds
 * the file's other names, so a compile reads it as the file it copies (an
 * extract's re-root included, model_runtime.ts).
 */
export const VIEW_AUTHOR_COPY_SUFFIX = ".view-author.malloy";
const ROLLUP_COPY_SUFFIX = ".rollup-copy.malloy";
export const ROLLUP_AUTHOR_COPY_SUFFIX = ".rollup-author.malloy";

const COPY_SUFFIXES = [
   VIEW_AUTHOR_COPY_SUFFIX,
   ROLLUP_COPY_SUFFIX,
   ROLLUP_AUTHOR_COPY_SUFFIX,
];

/**
 * The path or URL of the file a variant's copy at `relative`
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

/**
 * The URL of the author's file that `url`, a file generated from its text with every
 * field kept, was written from: a variant's copy, or a rollup's build copy (of the file,
 * or of its copy). Undefined for any other file.
 */
export function rewrittenFileOf(url: string): string | undefined {
   const built = /^(.*\.malloy)\..+\.rollup-build\.malloy$/s.exec(url)?.[1];
   const file = copiedFileOf(built ?? url);
   return file === url ? undefined : file;
}
