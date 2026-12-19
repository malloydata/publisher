// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A published version's file manifest, as a stored source that reads its
 * files folds it (docs/addressing-design.md §1.1): computed once at publish,
 * in the same read as its content hash (`hashPackageTreeWithFiles`), and
 * kept with the version, so no load reads the files again.
 *
 * Where it is kept is a {@link VersionFileStore}'s business. A version with
 * none kept, or whose files exceed the caps, folds its id in their place.
 */

import type { FileEntry } from "../address/digest";
import { globRe } from "../extracts/extract_binding";
import type { VersionFiles } from "./package_content_hash";

/** Where a published version's file manifest is kept. */
export interface VersionFileStore {
   /** The manifest `versionId` of `packageName` was published with; undefined when none was kept. */
   filesOf(
      packageName: string,
      versionId: string,
   ): Promise<VersionFiles | undefined>;
}

/**
 * `pattern` as DuckDB reads a table path's glob: `*`, `?` and `**` as
 * {@link globRe} reads them, and a bracket class (`[ab]`, `[!ab]`, `[a-c]`)
 * as one character of the class, never `/`. A `[` with no closing `]` is
 * itself.
 */
function duckdbGlobRe(pattern: string): RegExp {
   let re = "";
   let rest = pattern;
   for (;;) {
      const at = rest.search(/\[[^\]/]+\]/);
      if (at === -1) break;
      const end = rest.indexOf("]", at);
      const body = rest.slice(at + 1, end);
      const negated = body.startsWith("!") || body.startsWith("^");
      const members = (negated ? body.slice(1) : body).replace(
         /[\\\]^]/g,
         "\\$&",
      );
      re += globRe(rest.slice(0, at)).source.slice(1, -1);
      re += negated ? `[^/${members}]` : `[${members}]`;
      rest = rest.slice(end + 1);
   }
   re += globRe(rest).source.slice(1, -1);
   return new RegExp(`^${re}$`);
}

/**
 * The manifest's files a read of `pattern` (a package-relative path, glob,
 * or directory) covers: each named by content, sorted, and each that could
 * not be named, by path. A directory covers every file beneath it.
 */
export function selectFiles(
   manifest: VersionFiles,
   pattern: string,
): { entries: FileEntry[]; refused: string[] } {
   const trimmed = pattern.replace(/\/+$/, "");
   const isDirectory =
      !/[*?[]/.test(trimmed) &&
      !manifest.files.has(trimmed) &&
      !manifest.refused.has(trimmed) &&
      [...manifest.files.keys(), ...manifest.refused.keys()].some((f) =>
         f.startsWith(`${trimmed}/`),
      );
   const re = duckdbGlobRe(isDirectory ? `${trimmed}/**` : trimmed);
   const entries: FileEntry[] = [...manifest.files]
      .filter(([file]) => re.test(file))
      .map(([file, { size, sha256 }]) => [file, size, sha256] as const);
   entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
   const refused = [...manifest.refused.keys()]
      .filter((f) => re.test(f))
      .sort();
   return { entries, refused };
}
