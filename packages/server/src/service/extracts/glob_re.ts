// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package-relative file pattern as a regular expression: a leaf, so the
 * package-load worker reads it without the extract binder.
 */

/** `pattern` (a package-relative path, `*`, `?` and `**` allowed) as a regular expression. */
export function globRe(pattern: string): RegExp {
   let re = "";
   for (let i = 0; i < pattern.length; i++) {
      const c = pattern[i];
      if (c === "*" && pattern[i + 1] === "*") {
         re += ".*";
         i++;
         if (pattern[i + 1] === "/") i++;
      } else if (c === "*") re += "[^/]*";
      else if (c === "?") re += "[^/]";
      else re += c.replace(/[.+^${}()|[\]\\]/g, "\\$&");
   }
   return new RegExp(`^${re}$`);
}
