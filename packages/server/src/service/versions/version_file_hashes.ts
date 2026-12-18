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
   const re = globRe(isDirectory ? `${trimmed}/**` : trimmed);
   const entries: FileEntry[] = [...manifest.files]
      .filter(([file]) => re.test(file))
      .map(([file, { size, sha256 }]) => [file, size, sha256] as const);
   entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
   const refused = [...manifest.refused.keys()]
      .filter((f) => re.test(f))
      .sort();
   return { entries, refused };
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
      if (!kept.files.has(file)) differ.add(file);
   }
   for (const file of new Set([
      ...kept.refused.keys(),
      ...now.refused.keys(),
   ])) {
      if (kept.refused.get(file) !== now.refused.get(file)) differ.add(file);
   }
   return [...differ].sort();
}
