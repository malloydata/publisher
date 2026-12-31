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

import { digest, type FileEntry } from "../address/digest";
import { globRe } from "../extracts/glob_re";
import type { DroppedEntry } from "./normalize_package_tree";
import type { VersionFiles } from "./package_content_hash";

/** How a manifest records an entry its publish removed. */
const DROPPED_PREFIX = "dropped: ";

/** What a link the manifest's own walk found is recorded as (never followed). */
const A_LINK = "is a link";

/**
 * `files` (a plain tree's manifest) with each entry its publish removed
 * (`normalizePackageTree`) recorded as refused, by path and reason.
 */
export function withDropped(
   files: VersionFiles,
   dropped: readonly DroppedEntry[],
): VersionFiles {
   if (dropped.length === 0 || files.overCaps) return files;
   const refused = new Map(files.refused);
   for (const d of dropped) {
      if (d.path.split("/").some((part) => part.startsWith("."))) continue;
      refused.set(d.path, `${DROPPED_PREFIX}${d.reason}`);
   }
   return {
      ...files,
      refused: new Map(
         [...refused].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
      ),
   };
}

/**
 * A package warning per entry `files`' publish removed: a link out of the
 * package, a dangling link, a loop, or a special file
 * (`package-link-dropped`), by path, never its target.
 */
export function droppedEntryWarnings(
   files: VersionFiles | undefined,
): { code: string; subject: string; message: string; severity: "warn" }[] {
   return [...(files?.refused ?? [])]
      .filter(([, reason]) => reason.startsWith(DROPPED_PREFIX))
      .map(([file, reason]) => {
         const why = reason.slice(DROPPED_PREFIX.length);
         // One wording for every link, whatever it led to: what a link out
         // of the package leads to is never reported.
         const what =
            why === "special-file"
               ? "it is not a regular file"
               : "it is a link that leads to no file or directory in the package";
         return {
            code: "package-link-dropped",
            subject: file,
            message: `${file} was removed when this version was published: ${what}. A published version holds only regular files and directories, and a link inside the package is published as a copy of its target. Fix: put the file itself in the package.`,
            severity: "warn" as const,
         };
      });
}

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

/** A file that holds no rows a source reads: model text, and the manifest, whose version always differs. */
const NOT_DATA = /\.(malloy|malloynb)$|^publisher\.json$/;

/**
 * One digest of the files a version holds beside its model text, by path and
 * content: equal for two versions whose sources read the same rows from them.
 * Undefined when a file could not be named by its content.
 */
export function dataFilesDigest(
   files: VersionFiles | undefined,
): string | undefined {
   if (!files || files.overCaps || files.refused.size > 0) return undefined;
   const data = [...files.files]
      .filter(([file]) => !NOT_DATA.test(file))
      .map(([file, { size, sha256 }]) => [file, size, sha256])
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
   return digest(["package-data-files/1", ...data]);
}

const FORMAT = 1;

type Encoded = {
   format: number;
   files: [string, number, string][];
   refused: [string, string][];
   overCaps?: true;
};

/** `manifest` as `versions.files` keeps it: canonical, so two equal manifests encode alike. */
export function encodeVersionFiles(manifest: VersionFiles): string {
   const byPath = <T>(entries: [string, T][]) =>
      entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
   const encoded: Encoded = {
      format: FORMAT,
      files: byPath(
         [...manifest.files].map(([file, { size, sha256 }]) => [
            file,
            [size, sha256] as const,
         ]),
      ).map(([file, [size, sha256]]) => [file, size, sha256]),
      refused: byPath([...manifest.refused]),
      ...(manifest.overCaps ? { overCaps: true as const } : {}),
   };
   return JSON.stringify(encoded);
}

/** A kept manifest; undefined for none, or one this release cannot read. */
export function decodeVersionFiles(
   text: string | null | undefined,
): VersionFiles | undefined {
   if (!text) return undefined;
   let encoded: Encoded;
   try {
      encoded = JSON.parse(text) as Encoded;
   } catch {
      return undefined;
   }
   if (encoded.format !== FORMAT) return undefined;
   return {
      files: new Map(
         encoded.files.map(([file, size, sha256]) => [file, { size, sha256 }]),
      ),
      refused: new Map(encoded.refused),
      ...(encoded.overCaps ? { overCaps: true as const } : {}),
   };
}

/**
 * The paths whose content `kept` (the manifest a version was published
 * with) and `now` (its files as just written to disk) disagree on, sorted:
 * empty when they agree.
 */
export function versionFilesDiffer(
   kept: VersionFiles,
   now: VersionFiles,
): string[] {
   if (Boolean(kept.overCaps) !== Boolean(now.overCaps)) return ["(the caps)"];
   const differ = new Set<string>();
   // A link an earlier manifest recorded unfollowed is what normalizing
   // copies or removes: any entry at its path, or none, is the same.
   // A directory link stands for every path beneath it too.
   const keptLink = (file: string) => {
      const parts = file.split("/");
      return parts.some(
         (_, i) => kept.refused.get(parts.slice(0, i + 1).join("/")) === A_LINK,
      );
   };
   for (const [file, entry] of kept.files) {
      const other = now.files.get(file);
      if (
         !other ||
         other.size !== entry.size ||
         other.sha256 !== entry.sha256
      ) {
         differ.add(file);
      }
   }
   for (const file of now.files.keys()) {
      if (!kept.files.has(file) && !keptLink(file)) differ.add(file);
   }
   for (const file of new Set([
      ...kept.refused.keys(),
      ...now.refused.keys(),
   ])) {
      if (keptLink(file)) continue;
      // A removed entry is the same version whatever its reason: a link out
      // of the package that dangles at the next publish places the same tree.
      const removed = (reason: string | undefined) =>
         reason?.startsWith(DROPPED_PREFIX) ? DROPPED_PREFIX : reason;
      if (removed(kept.refused.get(file)) !== removed(now.refused.get(file))) {
         differ.add(file);
      }
   }
   return [...differ].sort();
}
